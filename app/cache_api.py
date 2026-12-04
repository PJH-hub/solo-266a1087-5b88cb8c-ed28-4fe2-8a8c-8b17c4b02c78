"""Aiohttp edge-cache API.

Main endpoint::

    GET /cache/{file}
        Range: bytes=lo-hi          # exactly one closed interval (required)
        If-Match: "<strong-etag>"   # pinned version (required; X-ETag / ?etag=
                                    # accepted as fallbacks)
        X-Fetch-Strategy: segments|merge   # default segments
        X-Merge-Budget: <bytes>            # default 0

Successful responses are ``206`` with the exact requested bytes, the pinned
strong ``ETag`` / ``Content-Range`` and observability headers:

    X-Cache-Status: HIT | PARTIAL | MISS
    X-Origin-Requests: <number of origin HTTP requests performed>
    X-Origin-Bytes: <total response body bytes received from origin>
    X-Merge-Overfetch-Bytes: <cached bytes re-fetched by merged spans>

Any segment failure or verification mismatch aborts the whole request with
``502`` and a JSON error body carrying the same counters; nothing from the
failed backfill is committed and previous cache contents stay usable.
"""

from __future__ import annotations

import argparse
import json
import os
import re
from typing import Any

from aiohttp import web

from .cache_store import CacheStore
from .interval import (
    canonical_etag,
    missing_runs,
    parse_closed_range,
    plan_merged_fetch,
)
from .metrics import Metrics
from .origin_client import OriginClient, OriginFetchError

FILE_RE = re.compile(r"^[A-Za-z0-9._\-]+$")
STRATEGIES = ("segments", "merge")


def _metrics_headers(
    origin_requests: int, origin_bytes: int, **extra: str | int
) -> dict[str, str]:
    headers = {
        "X-Origin-Requests": str(origin_requests),
        "X-Origin-Bytes": str(origin_bytes),
    }
    for key, value in extra.items():
        headers[key] = str(value)
    return headers


def _error_response(
    status: int,
    error: str,
    *,
    origin_requests: int,
    origin_bytes: int,
    detail: dict[str, Any] | None = None,
    headers: dict[str, str] | None = None,
) -> web.Response:
    payload: dict[str, Any] = {"error": error, "committed": False}
    if detail:
        payload.update(detail)
    response_headers = _metrics_headers(
        origin_requests, origin_bytes, **(headers or {})
    )
    return web.json_response(payload, status=status, headers=response_headers)


def build_cache_app(
    origin_url: str,
    *,
    store: CacheStore | None = None,
    metrics: Metrics | None = None,
    origin_client: OriginClient | None = None,
) -> web.Application:
    app = web.Application()
    store = store or CacheStore()
    metrics = metrics or Metrics()
    client = origin_client or OriginClient(origin_url)
    app["store"] = store
    app["metrics"] = metrics
    app["origin_client"] = client
    app["origin_url"] = origin_url

    async def _close_client(_app: web.Application) -> None:
        await client.aclose()

    app.on_cleanup.append(_close_client)

    # ------------------------------------------------------------------
    # Health / observability / administration
    # ------------------------------------------------------------------
    async def healthz(_request: web.Request) -> web.Response:
        return web.json_response(
            {"status": "ok", "service": "cache-api", "origin": origin_url}
        )

    async def index(_request: web.Request) -> web.Response:
        return web.json_response(
            {
                "service": "gsb-cache-api",
                "origin": origin_url,
                "endpoints": [
                    "GET /healthz",
                    "GET /cache/{file}  (Range + If-Match)",
                    "GET /admin/stats",
                    "GET /admin/cache",
                    "DELETE /admin/cache/{file}?etag=<quoted>",
                    "POST /admin/reset",
                ],
            }
        )

    async def admin_stats(_request: web.Request) -> web.Response:
        return web.json_response(
            {
                "stats": metrics.snapshot(),
                "cache_entries": store.entries_snapshot(),
                "origin": origin_url,
            }
        )

    async def admin_cache(_request: web.Request) -> web.Response:
        return web.json_response({"entries": store.entries_snapshot()})

    async def admin_evict(request: web.Request) -> web.Response:
        file = request.match_info["file"]
        etag_raw = request.query.get("etag")
        etag = None
        if etag_raw:
            etag = canonical_etag(etag_raw)
        removed = store.evict(file, etag)
        return web.json_response({"ok": True, "removed_keys": removed})

    async def admin_reset(request: web.Request) -> web.Response:
        clear_cache = request.query.get("cache", "true").lower() != "false"
        reset_stats = request.query.get("stats", "true").lower() != "false"
        if clear_cache:
            store.clear()
        if reset_stats:
            metrics.reset()
        return web.json_response(
            {
                "ok": True,
                "cache_cleared": clear_cache,
                "stats_reset": reset_stats,
                "stats": metrics.snapshot(),
            }
        )

    # ------------------------------------------------------------------
    # Main caching endpoint
    # ------------------------------------------------------------------
    async def cache_get(request: web.Request) -> web.Response:
        file = request.match_info["file"]
        if not FILE_RE.fullmatch(file):
            return _error_response(
                400, "invalid_file_name", origin_requests=0, origin_bytes=0,
                detail={"file": file},
            )

        range_header = request.headers.get("Range")
        parsed_range = parse_closed_range(range_header)
        if parsed_range is None:
            return _error_response(
                400,
                "invalid_range",
                origin_requests=0,
                origin_bytes=0,
                detail={
                    "hint": "Send exactly one closed interval, e.g. "
                            "'Range: bytes=1000-2999'.",
                    "range": range_header,
                },
            )
        lo, hi = parsed_range
        requested_len = hi - lo + 1

        etag_raw = (
            request.headers.get("If-Match")
            or request.headers.get("X-ETag")
            or request.query.get("etag")
        )
        try:
            etag = canonical_etag(etag_raw)
        except ValueError as exc:
            return _error_response(
                400,
                "weak_etag_not_allowed",
                origin_requests=0,
                origin_bytes=0,
                detail={"error": str(exc), "etag": etag_raw},
            )
        if etag is None:
            return _error_response(
                400,
                "missing_strong_etag",
                origin_requests=0,
                origin_bytes=0,
                detail={
                    "hint": "Pin the version with 'If-Match: \"<sha256>\"' "
                            "(or X-ETag / ?etag=).",
                },
            )

        strategy = (
            request.headers.get("X-Fetch-Strategy")
            or request.query.get("strategy")
            or "segments"
        ).strip().lower()
        if strategy not in STRATEGIES:
            return _error_response(
                400,
                "invalid_strategy",
                origin_requests=0,
                origin_bytes=0,
                detail={"strategy": strategy, "allowed": list(STRATEGIES)},
            )

        budget_raw = (
            request.headers.get("X-Merge-Budget")
            or request.query.get("merge_budget")
            or "0"
        )
        try:
            budget = int(str(budget_raw).strip())
            if budget < 0:
                raise ValueError
        except (TypeError, ValueError):
            return _error_response(
                400,
                "invalid_merge_budget",
                origin_requests=0,
                origin_bytes=0,
                detail={"merge_budget": budget_raw,
                        "hint": "Non-negative integer byte budget."},
            )

        lock = store.lock_for(file, etag)
        async with lock:
            entry = store.get(file, etag)

            # Unsatisfiable against an already-known total size.
            if entry is not None and entry.total_size is not None:
                if hi >= entry.total_size:
                    return web.Response(
                        status=416,
                        headers={
                            "Content-Range": f"bytes */{entry.total_size}",
                            **_metrics_headers(0, 0),
                        },
                        body=json.dumps(
                            {
                                "error": "range_not_satisfiable",
                                "file": file,
                                "etag": etag,
                                "range": range_header,
                                "total_size": entry.total_size,
                            }
                        ).encode(),
                        content_type="application/json",
                    )

            extents = entry.extents if entry is not None else []
            missing = missing_runs(extents, lo, hi)

            # ---- Full hit: every requested byte is already cached ------
            if not missing:
                assert entry is not None and entry.total_size is not None
                body = store.slice(file, etag, lo, hi)
                metrics.record_success(
                    "HIT", 0, 0, len(body), requested_len
                )
                return web.Response(
                    status=206,
                    body=body,
                    headers={
                        "ETag": etag,
                        "Content-Range": f"bytes {lo}-{hi}/{entry.total_size}",
                        "Accept-Ranges": "bytes",
                        "Cache-Control": "no-store",
                        **_metrics_headers(
                            0,
                            0,
                            **{
                                "X-Cache-Status": "HIT",
                                "X-Cache": "HIT",
                                "X-Fetch-Strategy": strategy,
                                "X-Merge-Overfetch-Bytes": 0,
                            },
                        ),
                    },
                )

            # ---- Plan the origin backfill ------------------------------
            if strategy == "merge":
                plan = plan_merged_fetch(missing, budget)
                groups = list(plan.groups)
                overfetch = plan.overfetch_bytes
            else:
                groups = list(missing)
                overfetch = 0

            # Budget is a hard contract of the planner; double-check.
            if overfetch > budget:  # pragma: no cover - planner guarantees
                return _error_response(
                    400,
                    "merge_budget_exceeded_by_plan",
                    origin_requests=0,
                    origin_bytes=0,
                    detail={"overfetch": overfetch, "budget": budget},
                )

            # ---- Fetch + verify every segment before any commit ---------
            fetched: list[tuple[int, int, bytes, int]] = []
            origin_requests = 0
            origin_bytes = 0
            expected_total = entry.total_size if entry is not None else None
            failure_detail: dict[str, Any] | None = None

            for index, (seg_lo, seg_hi) in enumerate(groups):
                try:
                    result = await client.fetch_segment(
                        file,
                        seg_lo,
                        seg_hi,
                        expected_etag=etag,
                        expected_total=expected_total,
                    )
                except OriginFetchError as exc:
                    # The origin HTTP request was actually performed: count the
                    # attempt and every response body byte received before
                    # the verification failure (e.g. a 500 error body).
                    origin_requests += 1
                    origin_bytes += int(
                        exc.detail.get("received_bytes", 0) or 0
                    )
                    failure_detail = {
                        "file": file,
                        "etag": etag,
                        "range": range_header,
                        "strategy": strategy,
                        "merge_budget": budget,
                        "planned_segments": [
                            f"bytes={a}-{b}" for a, b in groups
                        ],
                        "failed_segment": {
                            "index": index,
                            "range": f"bytes={seg_lo}-{seg_hi}",
                            "reason": exc.reason,
                            **exc.detail,
                        },
                        "overfetch_planned_bytes": overfetch,
                    }
                    metrics.record_error(origin_requests, origin_bytes)
                    return _error_response(
                        502,
                        "backfill_failed",
                        origin_requests=origin_requests,
                        origin_bytes=origin_bytes,
                        detail=failure_detail,
                        headers={
                            "X-Cache-Status": "ERROR",
                            "X-Cache": "MISS",
                        },
                    )

                origin_requests += 1
                origin_bytes += result.received_bytes
                expected_total = result.total_size
                fetched.append(
                    (result.lo, result.hi, result.data, result.total_size)
                )

            # ---- All segments verified: commit atomically --------------
            try:
                store.commit_all(file, etag, fetched)
            except ValueError as exc:
                metrics.record_error(origin_requests, origin_bytes)
                return _error_response(
                    502,
                    "cache_commit_failed",
                    origin_requests=origin_requests,
                    origin_bytes=origin_bytes,
                    detail={"error": str(exc), "committed": False},
                    headers={"X-Cache-Status": "ERROR"},
                )

            body = store.slice(file, etag, lo, hi)
            missing_bytes = sum(hi_s - lo_s + 1 for lo_s, hi_s in missing)
            cached_requested_bytes = requested_len - missing_bytes
            cache_status = (
                "MISS" if cached_requested_bytes == 0 else "PARTIAL"
            )
            metrics.record_success(
                cache_status,
                origin_requests,
                origin_bytes,
                len(body),
                requested_len,
            )
            total_size = expected_total or (
                entry.total_size if entry is not None else None
            )
            return web.Response(
                status=206,
                body=body,
                headers={
                    "ETag": etag,
                    "Content-Range": f"bytes {lo}-{hi}/{total_size}",
                    "Accept-Ranges": "bytes",
                    "Cache-Control": "no-store",
                    **_metrics_headers(
                        origin_requests,
                        origin_bytes,
                        **{
                            "X-Cache-Status": cache_status,
                            "X-Cache": cache_status,
                            "X-Fetch-Strategy": strategy,
                            "X-Merge-Overfetch-Bytes": overfetch,
                            "X-Cached-Requested-Bytes": cached_requested_bytes,
                        },
                    ),
                },
            )

    app.router.add_get("/healthz", healthz)
    app.router.add_get("/", index)
    app.router.add_get("/admin/stats", admin_stats)
    app.router.add_get("/admin/cache", admin_cache)
    app.router.add_delete("/admin/cache/{file}", admin_evict)
    app.router.add_post("/admin/reset", admin_reset)
    app.router.add_get("/cache/{file}", cache_get)
    return app


def main() -> None:
    parser = argparse.ArgumentParser(description="GSB aiohttp range cache API")
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=8080)
    parser.add_argument(
        "--origin",
        default=os.environ.get("ORIGIN_URL", "http://127.0.0.1:8081"),
        help="Base URL of the local HTTP origin",
    )
    parser.add_argument(
        "--origin-timeout", type=float, default=30.0
    )
    args = parser.parse_args()

    client = OriginClient(args.origin, timeout_seconds=args.origin_timeout)
    app = build_cache_app(args.origin, origin_client=client)
    web.run_app(app, host=args.host, port=args.port)


if __name__ == "__main__":
    main()
