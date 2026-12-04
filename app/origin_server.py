"""Local HTTP origin for the edge cache.

Serves an in-memory catalog of named video-like files, each with one or more
*versions* of identical size but different bytes and therefore different
strong ETags.  The active version of a same-named file can be swapped at any
time (immediately, or scripted to fire after the Nth range request), and
range responses can be injected with failures / verification defects.

These controls exist so the cache's partial-hit, version-switch-abort and
retry behaviour can be exercised deterministically end to end.
"""

from __future__ import annotations

import argparse
import asyncio
import collections
import hashlib
import os
import time
from dataclasses import dataclass, field
from typing import Any

from aiohttp import web

from .interval import parse_closed_range

# Failure injection modes understood by ``POST /control/fail``.
FAIL_MODES = (
    "http500",        # origin answers 500 instead of 206
    "bad_status",     # origin answers 200 instead of 206
    "bad_range",      # 206 with a shifted / wrong Content-Range
    "short_body",     # 206 + correct headers but a truncated body
    "bad_etag",       # 206 + correct range/length but wrong strong ETag
)

BLOCK = 4096


def build_version_content(tag: bytes, size: int) -> bytes:
    """Build deterministic, distinct pseudo-video bytes for a version."""
    tag = tag[:64]
    block = bytearray(BLOCK)
    block[: len(tag)] = tag
    for i in range(len(tag), BLOCK):
        block[i] = (i * 131 + (i >> 3) * 17 + (i & 0x0F)) & 0xFF
    base = bytes(block)
    return (base * (size // BLOCK + 1))[:size]


def strong_etag(content: bytes) -> str:
    return '"' + hashlib.sha256(content).hexdigest() + '"'


@dataclass
class Version:
    version: str
    tag: bytes
    size: int
    content: bytes
    etag: str


def make_version(version_id: str, tag: bytes, size: int) -> Version:
    content = build_version_content(tag, size)
    return Version(
        version=version_id,
        tag=tag,
        size=size,
        content=content,
        etag=strong_etag(content),
    )


def default_catalog(clip_size: int = 1 << 20) -> dict[str, list[Version]]:
    """Seed catalog: ``clip.mp4`` has v1/v2, ``trailer.mp4`` has v1."""
    return {
        "clip.mp4": [
            make_version("v1", b"GSB-EDGE-CLIP-V1-AAAAAAAA", clip_size),
            make_version("v2", b"GSB-EDGE-CLIP-V2-BBBBBBBB", clip_size),
        ],
        "trailer.mp4": [
            make_version("v1", b"GSB-EDGE-TRAILER-V1-CCCC", 256 * 1024),
        ],
    }


@dataclass
class FailureRule:
    mode: str
    remaining: int
    file: str | None = None
    skip: int = 0  # matching range requests to pass through before firing


@dataclass
class HoldRule:
    """Pause matching range requests until ``/control/release`` is called.

    Used by the self-test/demo to stop a backfill *between* the origin
    response and the cache commit, so ``DELETE /admin/cache/{file}`` can be
    issued deterministically while a first fetch / patch is in flight.
    """

    remaining: int
    file: str | None = None
    skip: int = 0
    reached: asyncio.Event = field(default_factory=asyncio.Event)
    release: asyncio.Event = field(default_factory=asyncio.Event)


@dataclass
class SwitchAction:
    file: str
    version: str
    after_requests: int
    baseline: int = 0
    fired: bool = False


@dataclass
class OriginState:
    catalog: dict[str, list[Version]]
    active: dict[str, str] = field(default_factory=dict)
    failure: FailureRule | None = None
    hold: HoldRule | None = None
    switches: list[SwitchAction] = field(default_factory=list)
    counts: dict[str, int] = field(default_factory=dict)
    total_raw_requests: int = 0
    seq: int = 0
    log: collections.deque[dict[str, Any]] = field(
        default_factory=lambda: collections.deque(maxlen=300)
    )
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)

    def __post_init__(self) -> None:
        if not self.active:
            self.active = {
                name: versions[0].version for name, versions in self.catalog.items()
            }
        if not self.counts:
            self.counts = {name: 0 for name in self.catalog}

    def current(self, file: str) -> Version | None:
        versions = self.catalog.get(file)
        if not versions:
            return None
        wanted = self.active.get(file, versions[0].version)
        for version in versions:
            if version.version == wanted:
                return version
        return versions[0]

    def set_active(self, file: str, version_id: str) -> bool:
        versions = self.catalog.get(file)
        if not versions or not any(v.version == version_id for v in versions):
            return False
        self.active[file] = version_id
        return True

    def arm_failure(
        self, mode: str, times: int, file: str | None, skip: int
    ) -> None:
        self.failure = FailureRule(
            mode=mode, remaining=times, file=file, skip=skip
        )

    def arm_switch_after(
        self, file: str, version: str, after_requests: int
    ) -> None:
        self.switches.append(
            SwitchAction(
                file=file,
                version=version,
                after_requests=after_requests,
                baseline=self.counts.get(file, 0),
            )
        )

    def take_failure(self, file: str) -> str | None:
        """Consume one matching request's injection (called once per raw GET)."""
        rule = self.failure
        if rule is None:
            return None
        if rule.file is not None and rule.file != file:
            return None
        if rule.skip > 0:
            rule.skip -= 1
            return None
        if rule.remaining <= 0:
            self.failure = None
            return None
        rule.remaining -= 1
        mode = rule.mode
        if rule.remaining <= 0:
            self.failure = None
        return mode

    async def maybe_hold(self, file: str) -> None:
        """Block this raw range request while a hold rule applies to it."""
        rule = self.hold
        if rule is None:
            return
        if rule.file is not None and rule.file != file:
            return
        if rule.skip > 0:
            rule.skip -= 1
            return
        if rule.remaining <= 0:
            self.hold = None
            return
        rule.remaining -= 1
        rule.reached.set()
        try:
            await asyncio.wait_for(rule.release.wait(), timeout=30.0)
        finally:
            if rule.remaining <= 0:
                self.hold = None

    def arm_hold(self, times: int, file: str | None, skip: int) -> HoldRule:
        rule = HoldRule(remaining=times, file=file, skip=skip)
        self.hold = rule
        return rule

    def release_holds(self) -> bool:
        rule = self.hold
        if rule is None:
            return False
        rule.release.set()
        return True

    def record(
        self,
        *,
        file: str,
        range_header: str | None,
        status: int,
        etag_sent: str | None,
        bytes_sent: int,
        injection: str | None,
    ) -> dict[str, Any]:
        self.seq += 1
        self.total_raw_requests += 1
        self.counts[file] = self.counts.get(file, 0) + 1
        entry = {
            "seq": self.seq,
            "time": round(time.time(), 6),
            "file": file,
            "range": range_header,
            "status": status,
            "etag": etag_sent,
            "bytes_sent": bytes_sent,
            "injection": injection,
            "count_for_file": self.counts[file],
        }
        self.log.append(entry)
        return entry

    def fire_due_switches(self, file: str) -> list[str]:
        """Fire scripted switches whose ``after_requests`` count is reached.

        Called after a raw request for ``file`` has been fully handled, so the
        switch lands strictly between two consecutive backfill fetches.
        """
        fired: list[str] = []
        count = self.counts.get(file, 0)
        for action in self.switches:
            if action.fired or action.file != file:
                continue
            if count - action.baseline >= action.after_requests:
                if self.set_active(action.file, action.version):
                    action.fired = True
                    fired.append(action.version)
        self.switches = [a for a in self.switches if not a.fired]
        return fired

    def reset(self) -> None:
        self.failure = None
        if self.hold is not None:
            self.hold.release.set()
        self.hold = None
        self.switches.clear()
        self.log.clear()
        self.seq = 0
        self.total_raw_requests = 0
        self.counts = {name: 0 for name in self.catalog}
        for name, versions in self.catalog.items():
            self.active[name] = versions[0].version

    def state_snapshot(self) -> dict[str, Any]:
        return {
            "active": dict(self.active),
            "total_raw_requests": self.total_raw_requests,
            "counts": dict(self.counts),
            "failure": (
                None
                if self.failure is None
                else {
                    "mode": self.failure.mode,
                    "remaining": self.failure.remaining,
                    "file": self.failure.file,
                    "skip": self.failure.skip,
                }
            ),
            "pending_switches": [
                {
                    "file": a.file,
                    "version": a.version,
                    "after_requests": a.after_requests,
                }
                for a in self.switches
            ],
            "hold": (
                None
                if self.hold is None
                else {
                    "remaining": self.hold.remaining,
                    "file": self.hold.file,
                    "skip": self.hold.skip,
                }
            ),
            "files": {
                name: [
                    {
                        "version": v.version,
                        "size": v.size,
                        "etag": v.etag,
                        "active": self.active.get(name) == v.version,
                    }
                    for v in versions
                ]
                for name, versions in self.catalog.items()
            },
            "recent_requests": list(self.log)[-20:],
        }


def _json_error(status: int, error: str, **extra: Any) -> web.Response:
    payload = {"error": error, **extra}
    return web.json_response(payload, status=status)


def build_origin_app(state: OriginState | None = None) -> web.Application:
    if state is None:
        state = OriginState(default_catalog())

    app = web.Application()
    app["state"] = state

    async def healthz(_request: web.Request) -> web.Response:
        return web.json_response({"status": "ok", "service": "origin"})

    async def index(_request: web.Request) -> web.Response:
        return web.json_response(
            {
                "service": "gsb-origin",
                "routes": [
                    "GET /healthz",
                    "GET /files/{file}/versions",
                    "GET /files/{file}/raw [Range: bytes=lo-hi]",
                    "GET /control/state",
                    "GET /control/requests",
                    "POST /control/version/{file} {\"version\": \"v2\"}",
                    "POST /control/fail {\"mode\": \"http500\", \"times\": 1}",
                    "POST /control/hold {\"times\": 1, \"file\": \"clip.mp4\"} "
                    "(then POST /control/release; GET reports status)",
                    "POST /control/script {\"actions\":[...]}",
                    "POST /control/reset",
                ],
            }
        )

    async def versions(request: web.Request) -> web.Response:
        file = request.match_info["file"]
        catalog = state.catalog.get(file)
        if catalog is None:
            return _json_error(404, "unknown_file", file=file)
        return web.json_response(
            {
                "file": file,
                "active_version": state.active.get(file),
                "versions": [
                    {
                        "version": v.version,
                        "size": v.size,
                        "etag": v.etag,
                    }
                    for v in catalog
                ],
            }
        )

    async def raw(request: web.Request) -> web.Response:
        file = request.match_info["file"]
        version = state.current(file)
        if version is None:
            state.record(
                file=file,
                range_header=request.headers.get("Range"),
                status=404,
                etag_sent=None,
                bytes_sent=0,
                injection=None,
            )
            return _json_error(404, "unknown_file", file=file)

        range_header = request.headers.get("Range")
        parsed = parse_closed_range(range_header) if range_header else "full"

        # No Range header: serve the whole object with 200 (handy for oracle
        # downloads and manual inspection; the cache never does this).
        if parsed == "full":
            response = web.Response(
                status=200,
                body=version.content,
                headers={
                    "ETag": version.etag,
                    "Accept-Ranges": "bytes",
                    "Content-Type": "video/mp4",
                },
            )
            state.record(
                file=file,
                range_header=range_header,
                status=200,
                etag_sent=version.etag,
                bytes_sent=len(version.content),
                injection=None,
            )
            state.fire_due_switches(file)
            return response

        if parsed is None:
            response = _json_error(
                416,
                "invalid_range",
                file=file,
                range=range_header,
                hint="use a single closed interval: bytes=lo-hi",
            )
            state.record(
                file=file,
                range_header=range_header,
                status=416,
                etag_sent=None,
                bytes_sent=len(response.body),
                injection=None,
            )
            return response

        lo, hi = parsed
        size = version.size
        if lo > hi or hi >= size:
            response = web.Response(
                status=416,
                headers={"Content-Range": f"bytes */{size}"},
                body=f"range {range_header} not satisfiable (size {size})".encode(),
            )
            state.record(
                file=file,
                range_header=range_header,
                status=416,
                etag_sent=version.etag,
                bytes_sent=len(response.body),
                injection=None,
            )
            return response

        slice_data = version.content[lo : hi + 1]
        injection = state.take_failure(file)

        # ---- Injected failures / verification defects -----------------
        if injection == "http500":
            body = (
                b'{"error":"injected_origin_failure","mode":"http500"}'
            )
            response = web.Response(
                status=500,
                body=body,
                headers={"Content-Type": "application/json"},
            )
            state.record(
                file=file,
                range_header=range_header,
                status=500,
                etag_sent=None,
                bytes_sent=len(body),
                injection=injection,
            )
            state.fire_due_switches(file)
            return response

        if injection == "bad_status":
            # 200 instead of 206 (body still the requested slice).
            response = web.Response(
                status=200,
                body=slice_data,
                headers={
                    "ETag": version.etag,
                    "Content-Type": "video/mp4",
                },
            )
            state.record(
                file=file,
                range_header=range_header,
                status=200,
                etag_sent=version.etag,
                bytes_sent=len(slice_data),
                injection=injection,
            )
            state.fire_due_switches(file)
            return response

        if injection == "bad_range":
            shifted_hi = min(hi + 1, size - 1)
            shifted_lo = lo + 1 if shifted_hi - lo >= 1 else lo
            response = web.Response(
                status=206,
                body=slice_data,
                headers={
                    "ETag": version.etag,
                    "Content-Range": f"bytes {shifted_lo}-{shifted_hi}/{size}",
                    "Accept-Ranges": "bytes",
                    "Content-Type": "video/mp4",
                },
            )
            state.record(
                file=file,
                range_header=range_header,
                status=206,
                etag_sent=version.etag,
                bytes_sent=len(slice_data),
                injection=injection,
            )
            state.fire_due_switches(file)
            return response

        if injection == "short_body":
            cut = min(37, len(slice_data))
            short_data = slice_data[: len(slice_data) - cut]
            response = web.Response(
                status=206,
                body=short_data,
                headers={
                    "ETag": version.etag,
                    # Content-Range still claims the full requested span...
                    "Content-Range": f"bytes {lo}-{hi}/{size}",
                    "Accept-Ranges": "bytes",
                    "Content-Type": "video/mp4",
                },
            )
            state.record(
                file=file,
                range_header=range_header,
                status=206,
                etag_sent=version.etag,
                bytes_sent=len(short_data),
                injection=injection,
            )
            state.fire_due_switches(file)
            return response

        if injection == "bad_etag":
            wrong_etag = '"' + ("0" * 64) + '"'
            response = web.Response(
                status=206,
                body=slice_data,
                headers={
                    "ETag": wrong_etag,
                    "Content-Range": f"bytes {lo}-{hi}/{size}",
                    "Accept-Ranges": "bytes",
                    "Content-Type": "video/mp4",
                },
            )
            state.record(
                file=file,
                range_header=range_header,
                status=206,
                etag_sent=wrong_etag,
                bytes_sent=len(slice_data),
                injection=injection,
            )
            state.fire_due_switches(file)
            return response

        # ---- Happy path: exact 206 with strong ETag --------------------
        # Deterministic interleaving hook for the eviction self-test: this
        # blocks the *origin response* (already computed) before it is sent,
        # so the cache request is parked mid-backfill and the test can issue
        # DELETE /admin/cache/{file} while the fetch is provably in flight.
        await state.maybe_hold(file)
        response = web.Response(
            status=206,
            body=slice_data,
            headers={
                "ETag": version.etag,
                "Content-Range": f"bytes {lo}-{hi}/{size}",
                "Accept-Ranges": "bytes",
                "Content-Type": "video/mp4",
                "X-Origin-Version": version.version,
            },
        )
        state.record(
            file=file,
            range_header=range_header,
            status=206,
            etag_sent=version.etag,
            bytes_sent=len(slice_data),
            injection=None,
        )
        # Scripted version swaps fire after this request is fully handled,
        # i.e. strictly before the cache issues its next segment fetch.
        state.fire_due_switches(file)
        return response

    async def control_state(_request: web.Request) -> web.Response:
        return web.json_response(state.state_snapshot())

    async def control_requests(_request: web.Request) -> web.Response:
        return web.json_response(
            {"requests": list(state.log), "total": state.total_raw_requests}
        )

    async def control_version(request: web.Request) -> web.Response:
        file = request.match_info["file"]
        body: dict[str, Any] = {}
        if request.can_read_body:
            try:
                body = await request.json()
            except Exception:
                body = {}
        version_id = body.get("version") or request.query.get("version")
        if not version_id:
            return _json_error(
                400, "missing_version", hint='JSON {"version": "v2"}'
            )
        if not state.set_active(file, str(version_id)):
            return _json_error(
                404,
                "unknown_version",
                file=file,
                version=version_id,
                available=[v.version for v in state.catalog.get(file, [])],
            )
        return web.json_response(
            {
                "ok": True,
                "file": file,
                "active_version": state.active[file],
                "etag": state.current(file).etag,  # type: ignore[union-attr]
            }
        )

    async def control_fail(request: web.Request) -> web.Response:
        try:
            payload = await request.json()
        except Exception:
            return _json_error(400, "invalid_json")
        mode = str(payload.get("mode", ""))
        if mode not in FAIL_MODES:
            return _json_error(
                400,
                "unknown_mode",
                modes=list(FAIL_MODES),
            )
        times = int(payload.get("times", 1))
        skip = int(payload.get("skip", 0))
        if not 1 <= times <= 100 or skip < 0 or skip > 1000:
            return _json_error(400, "bad_times_or_skip")
        file = payload.get("file")
        if file is not None and file not in state.catalog:
            return _json_error(404, "unknown_file", file=file)
        state.arm_failure(mode, times, file, skip)
        return web.json_response(
            {"ok": True, "failure": state.state_snapshot()["failure"]}
        )

    async def control_script(request: web.Request) -> web.Response:
        try:
            payload = await request.json()
        except Exception:
            return _json_error(400, "invalid_json")
        actions = payload.get("actions")
        if actions is None:
            # Convenience shorthand: {"file": ..., "version": ...,
            #                        "after_requests": 1}
            if "file" in payload and "version" in payload:
                actions = [payload]
            else:
                return _json_error(400, "missing_actions")
        armed = []
        for action in actions:
            file = action.get("file")
            version_id = action.get("version")
            after = int(action.get("after_requests", 1))
            if file not in state.catalog:
                return _json_error(404, "unknown_file", file=file)
            if not any(
                v.version == version_id for v in state.catalog[file]
            ):
                return _json_error(
                    404, "unknown_version", file=file, version=version_id
                )
            if after < 1:
                return _json_error(400, "bad_after_requests")
            state.arm_switch_after(file, str(version_id), after)
            armed.append(
                {"file": file, "version": version_id, "after_requests": after}
            )
        return web.json_response({"ok": True, "armed": armed})

    async def control_reset(_request: web.Request) -> web.Response:
        state.reset()
        return web.json_response({"ok": True, "state": state.state_snapshot()})

    async def control_hold(request: web.Request) -> web.Response:
        try:
            payload = await request.json()
        except Exception:
            return _json_error(400, "invalid_json")
        times = int(payload.get("times", 1))
        skip = int(payload.get("skip", 0))
        if not 1 <= times <= 100 or skip < 0 or skip > 1000:
            return _json_error(400, "bad_times_or_skip")
        file = payload.get("file")
        if file is not None and file not in state.catalog:
            return _json_error(404, "unknown_file", file=file)
        state.arm_hold(times, file, skip)
        return web.json_response(
            {"ok": True, "hold": state.state_snapshot()["hold"]}
        )

    async def control_release(_request: web.Request) -> web.Response:
        released = state.release_holds()
        return web.json_response({"ok": True, "released": released})

    async def control_hold_status(_request: web.Request) -> web.Response:
        rule = state.hold
        return web.json_response(
            {
                "armed": rule is not None,
                "reached": rule is not None and rule.reached.is_set(),
                "released": rule is not None and rule.release.is_set(),
                "remaining": rule.remaining if rule is not None else 0,
                "file": rule.file if rule is not None else None,
                "skip": rule.skip if rule is not None else 0,
            }
        )

    app.router.add_get("/healthz", healthz)
    app.router.add_get("/", index)
    app.router.add_get("/files/{file}/versions", versions)
    app.router.add_get("/files/{file}/raw", raw)
    app.router.add_get("/control/state", control_state)
    app.router.add_get("/control/requests", control_requests)
    app.router.add_post("/control/version/{file}", control_version)
    app.router.add_post("/control/fail", control_fail)
    app.router.add_post("/control/script", control_script)
    app.router.add_post("/control/reset", control_reset)
    app.router.add_post("/control/hold", control_hold)
    app.router.add_get("/control/hold", control_hold_status)
    app.router.add_post("/control/release", control_release)
    return app


def main() -> None:
    parser = argparse.ArgumentParser(description="GSB local HTTP origin")
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=8081)
    parser.add_argument(
        "--clip-size",
        type=int,
        default=int(os.environ.get("ORIGIN_CLIP_SIZE", 1 << 20)),
    )
    args = parser.parse_args()

    catalog = default_catalog(clip_size=args.clip_size)
    app = build_origin_app(OriginState(catalog))
    web.run_app(app, host=args.host, port=args.port)


if __name__ == "__main__":
    main()
