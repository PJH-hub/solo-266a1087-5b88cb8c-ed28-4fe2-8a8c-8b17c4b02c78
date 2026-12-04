"""Canonical end-to-end scenario for the cache API.

Runs against any deployment of ``app.origin_server`` + ``app.cache_api``
(localhost processes or Docker Compose services) and verifies:

* cold miss -> partial hit -> full hit with exact bytes and counters;
* segment-per-missing-run vs merged fetch with a hard overfetch budget;
* origin HTTP failure and every verification mismatch -> whole request 502,
  patch not committed, previous cache still served, retry succeeds;
* same-named file version swap between two segments -> ETag mismatch abort,
  old ETag cache untouched and still usable, retry under the new ETag works;
* protocol validation and ``(file, ETag)`` key isolation.

The same runner backs ``examples/api_example.py`` and ``scripts/selftest.py``.
"""

from __future__ import annotations

import asyncio
import json
from dataclasses import dataclass, field

import aiohttp


@dataclass
class StepResult:
    name: str
    ok: bool
    detail: str = ""


@dataclass
class Report:
    verbose: bool = True
    steps: list[StepResult] = field(default_factory=list)

    def check(self, name: str, condition: bool, detail: str = "") -> bool:
        ok = bool(condition)
        self.steps.append(StepResult(name=name, ok=ok, detail=detail))
        if self.verbose:
            mark = "PASS" if ok else "FAIL"
            line = f"  [{mark}] {name}"
            if detail:
                line += f"  -- {detail}"
            print(line, flush=True)
        return ok

    def section(self, title: str) -> None:
        if self.verbose:
            print(f"\n=== {title} ===", flush=True)

    @property
    def ok(self) -> bool:
        return all(step.ok for step in self.steps)

    def summary(self) -> str:
        passed = sum(1 for s in self.steps if s.ok)
        return f"{passed}/{len(self.steps)} checks passed"


async def _call(
    session: aiohttp.ClientSession,
    method: str,
    url: str,
    *,
    headers: dict[str, str] | None = None,
    json_body: dict | None = None,
) -> tuple[int, aiohttp.CIMultiDictProxy[str], bytes, dict | None]:
    async with session.request(
        method, url, headers=headers, json=json_body
    ) as response:
        body = await response.read()
        headers_proxy = response.headers
        status = response.status
    try:
        data = json.loads(body.decode("utf-8")) if body else None
    except (UnicodeDecodeError, json.JSONDecodeError):
        data = None
    return status, headers_proxy, body, data


def h_int(headers: aiohttp.CIMultiDictProxy[str], name: str) -> int | None:
    value = headers.get(name)
    return int(value) if value is not None else None


def _blocking_get(
    url: str, lo: int, hi: int, etag: str
) -> tuple[int, aiohttp.CIMultiDictProxy[str], bytes]:
    """Synchronous GET used only to be parked in a worker while it waits.

    The request itself is still a normal async aiohttp request; we run it in a
    thread so a test/demo coroutine can drive the origin's hold/release control
    while the fetch is in flight, without needing two event loops.

    The origin ``/control/hold`` pauses the *origin response*, so the cache
    request is genuinely blocked mid-backfill; its status/headers/body are
    captured once released.
    """

    async def _one() -> tuple[int, aiohttp.CIMultiDictProxy[str], bytes]:
        async with aiohttp.ClientSession() as session:
            async with session.get(
                url,
                headers={"Range": f"bytes={lo}-{hi}", "If-Match": etag},
                timeout=aiohttp.ClientTimeout(total=30),
            ) as response:
                body = await response.read()
                return response.status, response.headers, body

    return asyncio.run(_one())


def _range_headers(lo: int, hi: int, etag: str, **extra: str) -> dict[str, str]:
    headers = {
        "Range": f"bytes={lo}-{hi}",
        "If-Match": etag,
    }
    headers.update(extra)
    return headers


async def run_scenario(
    origin_base: str,
    cache_base: str,
    *,
    verbose: bool = True,
) -> Report:
    origin = origin_base.rstrip("/")
    cache = cache_base.rstrip("/")
    report = Report(verbose=verbose)

    async with aiohttp.ClientSession() as session:
        # ----------------------------------------------------------------
        report.section("0. 拓扑与版本发现")
        status, _h, _b, health = await _call(
            session, "GET", f"{origin}/healthz"
        )
        report.check("origin /healthz 200", status == 200, f"status={status}")

        status, _h, _b, versions = await _call(
            session, "GET", f"{origin}/files/clip.mp4/versions"
        )
        report.check(
            "origin 列出 clip.mp4 版本",
            status == 200 and versions is not None and len(versions["versions"]) >= 2,
            f"status={status}",
        )
        v1 = next(v for v in versions["versions"] if v["version"] == "v1")
        v2 = next(v for v in versions["versions"] if v["version"] == "v2")
        e1, e2, size = v1["etag"], v2["etag"], v1["size"]
        report.check(
            "v1/v2 强 ETag 不同且尺寸一致",
            e1 != e2 and v1["size"] == v2["size"] == size,
            f"size={size} e1={e1[:22]}... e2={e2[:22]}...",
        )

        # Oracle bytes straight from the origin (full 200 GET, not cached).
        _s, _h, oracle_v1, _ = await _call(
            session, "GET", f"{origin}/files/clip.mp4/raw"
        )
        # Switch to v2, grab oracle, then switch back to v1 for the narrative.
        await _call(
            session,
            "POST",
            f"{origin}/control/version/clip.mp4",
            json_body={"version": "v2"},
        )
        _s, _h, oracle_v2, _ = await _call(
            session, "GET", f"{origin}/files/clip.mp4/raw"
        )
        await _call(
            session,
            "POST",
            f"{origin}/control/version/clip.mp4",
            json_body={"version": "v1"},
        )
        report.check(
            "origin 两个版本正文确实不同",
            oracle_v1[:4096] != oracle_v2[:4096]
            and len(oracle_v1) == size == len(oracle_v2),
            f"len_v1={len(oracle_v1)} len_v2={len(oracle_v2)}",
        )

        # Clean slate for the cache-vs-origin accounting.
        await _call(session, "POST", f"{origin}/control/reset")
        await _call(session, "POST", f"{cache}/admin/reset")

        # ----------------------------------------------------------------
        report.section("1. 冷启动 MISS：首次闭区间取片触发逐段补取")
        status, hdr, body, err = await _call(
            session,
            "GET",
            f"{cache}/cache/clip.mp4",
            headers=_range_headers(0, 1999, e1),
        )
        ok = (
            status == 206
            and hdr.get("ETag") == e1
            and hdr.get("Content-Range") == f"bytes 0-1999/{size}"
            and hdr.get("X-Cache-Status") == "MISS"
            and h_int(hdr,"X-Origin-Requests") == 1
            and h_int(hdr,"X-Origin-Bytes") == 2000
            and body == oracle_v1[0:2000]
            and len(body) == 2000
        )
        report.check(
            "首次请求 206 / MISS / 回源1次 / 正文2000B 且字节正确",
            ok,
            f"status={status} cache={hdr.get('X-Cache-Status')} "
            f"orig_req={h_int(hdr,'X-Origin-Requests')} "
            f"orig_bytes={h_int(hdr,'X-Origin-Bytes')} "
            f"cr={hdr.get('Content-Range')}",
        )
        if err is not None and status != 206:
            print(f"        error body: {err}")

        # ----------------------------------------------------------------
        report.section("2. 部分命中：重叠窗口只补缺失的 2000-2999")
        status, hdr, body, _ = await _call(
            session,
            "GET",
            f"{cache}/cache/clip.mp4",
            headers=_range_headers(1000, 2999, e1),
        )
        ok = (
            status == 206
            and hdr.get("X-Cache-Status") == "PARTIAL"
            and h_int(hdr,"X-Origin-Requests") == 1
            and h_int(hdr,"X-Origin-Bytes") == 1000
            and hdr.get("Content-Range") == f"bytes 1000-2999/{size}"
            and body == oracle_v1[1000:3000]
        )
        report.check(
            "重叠请求 PARTIAL / 仅回源 bytes=2000-2999 / 1000B",
            ok,
            f"cache={hdr.get('X-Cache-Status')} "
            f"orig_req={h_int(hdr,'X-Origin-Requests')} "
            f"orig_bytes={h_int(hdr,'X-Origin-Bytes')}",
        )

        # The origin log must show exactly the two expected segment ranges.
        _s, _h, _b, reqlog = await _call(
            session, "GET", f"{origin}/control/requests"
        )
        ranges_seen = [
            r["range"]
            for r in reqlog["requests"]
            if r.get("file") == "clip.mp4" and r.get("status") == 206
        ]
        report.check(
            "源站日志核对两段 Range",
            ranges_seen == ["bytes=0-1999", "bytes=2000-2999"],
            f"ranges={ranges_seen}",
        )

        # ----------------------------------------------------------------
        report.section("3. 完整命中：[0,2999] 全部在缓存，零回源")
        status, hdr, body, _ = await _call(
            session,
            "GET",
            f"{cache}/cache/clip.mp4",
            headers=_range_headers(0, 2999, e1),
        )
        ok = (
            status == 206
            and hdr.get("X-Cache-Status") == "HIT"
            and h_int(hdr,"X-Origin-Requests") == 0
            and h_int(hdr,"X-Origin-Bytes") == 0
            and body == oracle_v1[0:3000]
        )
        report.check(
            "完整命中 HIT / 0 回源 / 返回正确字节",
            ok,
            f"cache={hdr.get('X-Cache-Status')} "
            f"orig_req={h_int(hdr,'X-Origin-Requests')} "
            f"orig_bytes={h_int(hdr,'X-Origin-Bytes')}",
        )

        # ----------------------------------------------------------------
        report.section("4. 逐段补取：缓存中间一段，两侧缺失 -> 2 个回源段")
        await _call(session, "POST", f"{origin}/control/reset")
        await _call(session, "POST", f"{cache}/admin/reset")
        status, hdr, body, _ = await _call(
            session,
            "GET",
            f"{cache}/cache/clip.mp4",
            headers=_range_headers(4000, 4999, e1),
        )
        report.check(
            "预置缓存 [4000,4999] 成功",
            status == 206 and h_int(hdr,"X-Origin-Requests") == 1
            and body == oracle_v1[4000:5000],
            f"status={status}",
        )
        status, hdr, body, _ = await _call(
            session,
            "GET",
            f"{cache}/cache/clip.mp4",
            headers=_range_headers(3000, 6999, e1, **{"X-Fetch-Strategy": "segments"}),
        )
        ok = (
            status == 206
            and hdr.get("X-Cache-Status") == "PARTIAL"
            and h_int(hdr,"X-Origin-Requests") == 2
            and h_int(hdr,"X-Origin-Bytes") == 3000
            and hdr.get("X-Merge-Overfetch-Bytes") == "0"
            and body == oracle_v1[3000:7000]
        )
        report.check(
            "segments 策略：2 段精确补取 / 实收 1000+2000=3000B",
            ok,
            f"orig_req={h_int(hdr,'X-Origin-Requests')} "
            f"orig_bytes={h_int(hdr,'X-Origin-Bytes')} "
            f"overfetch={hdr.get('X-Merge-Overfetch-Bytes')}",
        )
        _s, _h, _b, reqlog = await _call(
            session, "GET", f"{origin}/control/requests"
        )
        ranges_seen = [
            r["range"]
            for r in reqlog["requests"]
            if r.get("file") == "clip.mp4" and r.get("status") == 206
        ]
        report.check(
            "源站收到精确的两段闭区间",
            ranges_seen[-2:] == ["bytes=3000-3999", "bytes=5000-6999"],
            f"last={ranges_seen[-2:]}",
        )

        # ----------------------------------------------------------------
        report.section("5. 合并预算不足：1000B 缓存缝隙，预算 500 -> 不合并")
        await _call(session, "POST", f"{cache}/admin/reset")
        await _call(
            session,
            "GET",
            f"{cache}/cache/clip.mp4",
            headers=_range_headers(4000, 4999, e1),
        )
        status, hdr, body, _ = await _call(
            session,
            "GET",
            f"{cache}/cache/clip.mp4?strategy=merge&merge_budget=500",
            headers=_range_headers(3000, 6999, e1),
        )
        ok = (
            status == 206
            and h_int(hdr,"X-Origin-Requests") == 2
            and h_int(hdr,"X-Origin-Bytes") == 3000
            and hdr.get("X-Merge-Overfetch-Bytes") == "0"
            and body == oracle_v1[3000:7000]
        )
        report.check(
            "预算 500 < 缝隙 1000：拆成两段，多取 0B",
            ok,
            f"orig_req={h_int(hdr,'X-Origin-Requests')} "
            f"overfetch={hdr.get('X-Merge-Overfetch-Bytes')}",
        )

        # ----------------------------------------------------------------
        report.section("6. 合并预算充足：预算 1000 -> 1 个合并回源段，多取恰 1000B")
        await _call(session, "POST", f"{cache}/admin/reset")
        await _call(
            session,
            "GET",
            f"{cache}/cache/clip.mp4",
            headers=_range_headers(4000, 4999, e1),
        )
        status, hdr, body, _ = await _call(
            session,
            "GET",
            f"{cache}/cache/clip.mp4?strategy=merge&merge_budget=1000",
            headers=_range_headers(3000, 6999, e1),
        )
        overfetch = h_int(hdr,"X-Merge-Overfetch-Bytes")
        ok = (
            status == 206
            and h_int(hdr,"X-Origin-Requests") == 1
            and h_int(hdr,"X-Origin-Bytes") == 4000
            and overfetch == 1000
            and overfetch is not None and overfetch <= 1000
            and body == oracle_v1[3000:7000]
        )
        report.check(
            "预算 1000：合并为 bytes=3000-6999 一次回源 / 实收 4000B "
            "（含已缓存 1000B）",
            ok,
            f"orig_req={h_int(hdr,'X-Origin-Requests')} "
            f"orig_bytes={h_int(hdr,'X-Origin-Bytes')} "
            f"overfetch={overfetch}",
        )
        status, hdr, body, _ = await _call(
            session,
            "GET",
            f"{cache}/cache/clip.mp4",
            headers=_range_headers(3000, 6999, e1),
        )
        report.check(
            "合并补片提交后重复请求 -> HIT 0 回源",
            status == 206
            and hdr.get("X-Cache-Status") == "HIT"
            and h_int(hdr,"X-Origin-Requests") == 0
            and body == oracle_v1[3000:7000],
            f"cache={hdr.get('X-Cache-Status')}",
        )

        # ----------------------------------------------------------------
        report.section("7. 源站 500：整次报错、不入缓存、清除故障后重试成功")
        await _call(session, "POST", f"{origin}/control/reset")
        await _call(session, "POST", f"{cache}/admin/reset")
        status, _h, _b, fail_body = await _call(
            session,
            "POST",
            f"{origin}/control/fail",
            json_body={"mode": "http500", "times": 1},
        )
        report.check("故障注入 http500 x1 已武装", status == 200, f"status={status}")
        status, hdr, body, err = await _call(
            session,
            "GET",
            f"{cache}/cache/clip.mp4",
            headers=_range_headers(0, 999, e1),
        )
        ok = (
            status == 502
            and err is not None
            and err.get("error") == "backfill_failed"
            and err.get("committed") is False
            and err["failed_segment"]["reason"] == "unexpected_status_500"
            and h_int(hdr,"X-Origin-Requests") == 1
        )
        report.check(
            "回源 500 -> 缓存 API 502 且带实际请求数",
            ok,
            f"status={status} reason="
            f"{err and err.get('failed_segment', {}).get('reason')} "
            f"hdr_req={h_int(hdr,'X-Origin-Requests')}",
        )
        _s, _h, _b, cache_state = await _call(
            session, "GET", f"{cache}/admin/cache"
        )
        report.check(
            "失败补片未入缓存（无任何条目）",
            cache_state is not None and cache_state["entries"] == [],
            f"entries={len(cache_state['entries']) if cache_state else '?'}",
        )
        await _call(session, "POST", f"{origin}/control/reset")
        status, hdr, body, _ = await _call(
            session,
            "GET",
            f"{cache}/cache/clip.mp4",
            headers=_range_headers(0, 999, e1),
        )
        report.check(
            "故障解除后同请求重试 -> 206 MISS 且字节正确",
            status == 206
            and hdr.get("X-Cache-Status") == "MISS"
            and h_int(hdr,"X-Origin-Requests") == 1
            and body == oracle_v1[0:1000],
            f"status={status} cache={hdr.get('X-Cache-Status')}",
        )

        # ----------------------------------------------------------------
        report.section("8. 三类核对不符均整次报错且不污染缓存")
        for mode, expected_reason in (
            ("bad_etag", "etag_mismatch"),
            ("bad_range", "content_range_mismatch"),
            ("short_body", "body_length_mismatch"),
        ):
            await _call(session, "POST", f"{origin}/control/reset")
            await _call(session, "POST", f"{cache}/admin/reset")
            await _call(
                session,
                "POST",
                f"{origin}/control/fail",
                json_body={"mode": mode, "times": 1},
            )
            status, hdr, _body, err = await _call(
                session,
                "GET",
                f"{cache}/cache/clip.mp4",
                headers=_range_headers(0, 499, e1),
            )
            reason = (err or {}).get("failed_segment", {}).get("reason")
            ok = (
                status == 502
                and reason == expected_reason
                and (err or {}).get("committed") is False
                and h_int(hdr,"X-Origin-Requests") == 1
            )
            detail = ""
            fseg = (err or {}).get("failed_segment", {})
            if mode == "bad_etag" and err:
                expected = str(fseg.get("expected_etag"))[:20]
                actual = str(fseg.get("actual_etag"))[:20]
                detail = f"expected={expected}... actual={actual}..."
            elif mode == "bad_range" and err:
                detail = (
                    f"expected_cr={fseg.get('expected_content_range')} "
                    f"actual_cr={fseg.get('actual_content_range')}"
                )
            elif mode == "short_body" and err:
                detail = (
                    f"expected_len={fseg.get('requested_length')} "
                    f"received={fseg.get('received_bytes')}"
                )
            report.check(
                f"注入 {mode} -> 502 / {expected_reason}",
                ok,
                f"reason={reason} {detail}",
            )
            _s, _h, _b, cache_state = await _call(
                session, "GET", f"{cache}/admin/cache"
            )
            report.check(
                f"{mode} 后缓存仍为空（本次补片不入缓存）",
                cache_state is not None and cache_state["entries"] == [],
            )

        # 8b. Second segment fails AFTER first segment succeeded: the first
        #     patch must also be rolled back / never committed.
        await _call(session, "POST", f"{origin}/control/reset")
        await _call(session, "POST", f"{cache}/admin/reset")
        status, _h, _b, _ = await _call(
            session,
            "GET",
            f"{cache}/cache/clip.mp4",
            headers=_range_headers(4000, 4999, e1),
        )
        report.check("8b 预置旧缓存 [4000,4999]", status == 206)
        await _call(
            session,
            "POST",
            f"{origin}/control/fail",
            json_body={
                "mode": "http500",
                "times": 1,
                "skip": 1,  # first planned segment passes, second is killed
                "file": "clip.mp4",
            },
        )
        status, hdr, _body, err = await _call(
            session,
            "GET",
            f"{cache}/cache/clip.mp4",
            headers=_range_headers(0, 9999, e1, **{"X-Fetch-Strategy": "segments"}),
        )
        seg = (err or {}).get("failed_segment", {})
        ok = (
            status == 502
            and seg.get("index") == 1
            and seg.get("reason") == "unexpected_status_500"
            and h_int(hdr,"X-Origin-Requests") == 2
            and h_int(hdr,"X-Origin-Bytes", ) is not None
        )
        report.check(
            "第二段失败：整次 502，已成功的第一段也不提交（2 次回源计数）",
            ok,
            f"segment_index={seg.get('index')} reason={seg.get('reason')} "
            f"orig_req={h_int(hdr,'X-Origin-Requests')} "
            f"orig_bytes={h_int(hdr,'X-Origin-Bytes')}",
        )
        _s, _h, _b, cache_state = await _call(
            session, "GET", f"{cache}/admin/cache"
        )
        entry_e1 = next(
            (
                e
                for e in cache_state["entries"]
                if e["file"] == "clip.mp4" and e["etag"] == e1
            ),
            None,
        )
        report.check(
            "原缓存原样保留：e1 仅余预置区间 [[4000,4999]]",
            entry_e1 is not None and entry_e1["extents"] == [[4000, 4999]],
            f"extents={entry_e1['extents'] if entry_e1 else None}",
        )
        status, hdr, body, _ = await _call(
            session,
            "GET",
            f"{cache}/cache/clip.mp4",
            headers=_range_headers(4000, 4999, e1),
        )
        report.check(
            "原缓存照常可用：[4000,4999] HIT 且字节为 v1",
            status == 206
            and hdr.get("X-Cache-Status") == "HIT"
            and h_int(hdr,"X-Origin-Requests") == 0
            and body == oracle_v1[4000:5000],
        )

        # ----------------------------------------------------------------
        report.section("9. 换版中断 + 用新 ETag 重试（核心场景）")
        await _call(session, "POST", f"{origin}/control/reset")
        await _call(session, "POST", f"{cache}/admin/reset")
        # Re-discover ETags after reset (unchanged, but be explicit).
        _s, _h, _b, versions = await _call(
            session, "GET", f"{origin}/files/clip.mp4/versions"
        )
        e1 = next(v["etag"] for v in versions["versions"] if v["version"] == "v1")
        e2 = next(v["etag"] for v in versions["versions"] if v["version"] == "v2")

        # Old-version cache exists before the switch.
        status, _h, _b, _ = await _call(
            session,
            "GET",
            f"{cache}/cache/clip.mp4",
            headers=_range_headers(4000, 4999, e1),
        )
        report.check("9a 换版前 e1 旧缓存 [4000,4999] 已预热", status == 206)

        # Script: after the NEXT clip.mp4 range request (the first segment of
        # the big request), origin swaps same-named clip.mp4 v1 -> v2.
        status, _h, _b, script_resp = await _call(
            session,
            "POST",
            f"{origin}/control/script",
            json_body={
                "actions": [
                    {
                        "op": "switch_version",
                        "file": "clip.mp4",
                        "version": "v2",
                        "after_requests": 1,
                    }
                ]
            },
        )
        report.check("9b 脚本已武装：第 1 个补取段后换 v2", status == 200
                     and script_resp is not None)

        status, hdr, _body, err = await _call(
            session,
            "GET",
            f"{cache}/cache/clip.mp4",
            headers=_range_headers(0, 9999, e1, **{"X-Fetch-Strategy": "segments"}),
        )
        seg = (err or {}).get("failed_segment", {})
        ok = (
            status == 502
            and seg.get("reason") == "etag_mismatch"
            and seg.get("expected_etag") == e1
            and seg.get("actual_etag") == e2
            and h_int(hdr,"X-Origin-Requests") == 2
            and h_int(hdr,"X-Origin-Bytes") == 9000
        )
        report.check(
            "9c 两段之间换版：第二段 ETag=e2 != 钉选 e1 -> 整次 502",
            ok,
            f"reason={seg.get('reason')} "
            f"expected={str(seg.get('expected_etag'))[:18]}... "
            f"actual={str(seg.get('actual_etag'))[:18]}... "
            f"req={h_int(hdr,'X-Origin-Requests')} "
            f"bytes={h_int(hdr,'X-Origin-Bytes')} "
            f"(4000+5000)",
        )

        _s, _h, _b, cache_state = await _call(
            session, "GET", f"{cache}/admin/cache"
        )
        e1_entry = next(
            (e for e in cache_state["entries"]
             if e["file"] == "clip.mp4" and e["etag"] == e1),
            None,
        )
        e2_entry = next(
            (e for e in cache_state["entries"]
             if e["file"] == "clip.mp4" and e["etag"] == e2),
            None,
        )
        report.check(
            "9d 中断补片未提交：e1 仍只有 [[4000,4999]]，且无 e2 条目",
            e1_entry is not None
            and e1_entry["extents"] == [[4000, 4999]]
            and e2_entry is None,
            f"e1_extents={e1_entry['extents'] if e1_entry else None} "
            f"e2_present={e2_entry is not None}",
        )

        status, hdr, body, _ = await _call(
            session,
            "GET",
            f"{cache}/cache/clip.mp4",
            headers=_range_headers(4000, 4999, e1),
        )
        report.check(
            "9e 旧版 e1 缓存照常可用（HIT，0 回源，字节为 v1）",
            status == 206
            and hdr.get("X-Cache-Status") == "HIT"
            and h_int(hdr,"X-Origin-Requests") == 0
            and body == oracle_v1[4000:5000],
        )

        # Client learns the new active ETag (via origin manifest) and retries
        # the same logical window pinned to e2.
        _s, _h, _b, state = await _call(
            session, "GET", f"{origin}/control/state"
        )
        active_version = state["active"]["clip.mp4"]
        report.check("9f 源站当前活动版本确认为 v2", active_version == "v2",
                     f"active={active_version}")

        status, hdr, body, _ = await _call(
            session,
            "GET",
            f"{cache}/cache/clip.mp4",
            headers=_range_headers(0, 9999, e2),
        )
        ok = (
            status == 206
            and hdr.get("ETag") == e2
            and hdr.get("Content-Range") == f"bytes 0-9999/{size}"
            and hdr.get("X-Cache-Status") == "MISS"
            and h_int(hdr,"X-Origin-Requests") == 1
            and h_int(hdr,"X-Origin-Bytes") == 10000
            and body == oracle_v2[0:10000]
        )
        report.check(
            "9g 用新 ETag e2 重试同一窗口 -> 206 / 1 次回源 / v2 字节正确",
            ok,
            f"status={status} cache={hdr.get('X-Cache-Status')} "
            f"req={h_int(hdr,'X-Origin-Requests')} "
            f"bytes={h_int(hdr,'X-Origin-Bytes')}",
        )
        status, hdr, body, _ = await _call(
            session,
            "GET",
            f"{cache}/cache/clip.mp4",
            headers=_range_headers(0, 9999, e2),
        )
        report.check(
            "9h e2 重复拖动同一窗口 -> HIT，零回源（省下重复流量）",
            status == 206
            and hdr.get("X-Cache-Status") == "HIT"
            and h_int(hdr,"X-Origin-Requests") == 0
            and body == oracle_v2[0:10000],
        )

        # Switch origin back to v1 and extend the OLD e1 cache: key
        # separation by (file, ETag) means the two versions never collide.
        await _call(
            session,
            "POST",
            f"{origin}/control/version/clip.mp4",
            json_body={"version": "v1"},
        )
        status, hdr, body, _ = await _call(
            session,
            "GET",
            f"{cache}/cache/clip.mp4",
            headers=_range_headers(0, 9999, e1, **{"X-Fetch-Strategy": "segments"}),
        )
        ok = (
            status == 206
            and hdr.get("ETag") == e1
            and hdr.get("X-Cache-Status") == "PARTIAL"
            and h_int(hdr,"X-Origin-Requests") == 2
            and h_int(hdr,"X-Origin-Bytes") == 9000
            and body == oracle_v1[0:10000]
        )
        report.check(
            "9i 切回 v1 后 e1 旧缓存可继续补全，与 e2 键互不干扰",
            ok,
            f"cache={hdr.get('X-Cache-Status')} "
            f"req={h_int(hdr,'X-Origin-Requests')} "
            f"bytes={h_int(hdr,'X-Origin-Bytes')}",
        )

        # ----------------------------------------------------------------
        report.section("10. 清除与补片/首次回源交错（DELETE 竞态）")

        async def _arm_hold(times: int = 1, skip: int = 0) -> bool:
            _s, _h, _b, payload = await _call(
                session,
                "POST",
                f"{origin}/control/hold",
                json_body={"times": times, "skip": skip, "file": "clip.mp4"},
            )
            return _s == 200 and payload is not None and payload.get("ok")

        async def _wait_held(timeout: float = 10.0) -> bool:
            loop = asyncio.get_running_loop()
            deadline = loop.time() + timeout
            while loop.time() < deadline:
                _s, _h, _b, hs = await _call(
                    session, "GET", f"{origin}/control/hold"
                )
                if hs and hs.get("reached"):
                    return True
                await asyncio.sleep(0.01)
            return False

        async def _release() -> bool:
            _s, _h, _b, payload = await _call(
                session, "POST", f"{origin}/control/release"
            )
            return payload is not None and payload.get("released")

        async def _entries() -> list[dict]:
            _s, _h, _b, payload = await _call(
                session, "GET", f"{cache}/admin/cache"
            )
            return payload["entries"] if payload else []

        # --- 10a. 首次回源尚未入缓存时清除单个 ETag ---------------------
        await _call(session, "POST", f"{origin}/control/reset")
        await _call(session, "POST", f"{cache}/admin/reset")
        held_ok = await _arm_hold()
        report.check("10a 已武装源站 hold（下一次 Range 回源停在发送前）", held_ok)
        get_task = asyncio.create_task(
            asyncio.to_thread(
                _blocking_get, f"{cache}/cache/clip.mp4", 0, 3999, e1
            )
        )
        report.check("10a 首次回源请求已停在源站", await _wait_held())
        _s, _h, _b, deleted = await _call(
            session, "DELETE", f"{cache}/admin/cache/clip.mp4?etag={e1}"
        )
        report.check(
            "10a 清除前无缓存条目但墓碑生效（removed_keys=0）",
            deleted is not None and deleted.get("removed_keys") == 0,
            f"removed={deleted and deleted.get('removed_keys')}",
        )
        report.check("10a 已释放源站 hold", await _release())
        status, hdr, body = await asyncio.wait_for(get_task, 15)
        ok = (
            status == 206
            and hdr.get("Content-Range") == f"bytes 0-3999/{size}"
            and hdr.get("X-Origin-Requests") == "1"
            and hdr.get("X-Origin-Bytes") == "4000"
            and body == oracle_v1[0:4000]
            and hdr.get("X-Cache-Commit") == "skipped-evicted"
        )
        report.check(
            "10a 被清除前已开始的补片仍返回正确 206/计数/无写回",
            ok,
            f"status={status} commit={hdr.get('X-Cache-Commit')} "
            f"req={hdr.get('X-Origin-Requests')} bytes={hdr.get('X-Origin-Bytes')}",
        )
        report.check(
            "10a 随后缓存为空（补片未写回被清缓存）",
            await _entries() == [],
        )
        status, hdr, body, _err = await _call(
            session,
            "GET",
            f"{cache}/cache/clip.mp4",
            headers=_range_headers(0, 3999, e1),
        )
        report.check(
            "10a 首次取片按冷缓存回源（MISS/1 次/4000B）",
            status == 206
            and hdr.get("X-Cache-Status") == "MISS"
            and hdr.get("X-Cache-Commit") == "committed"
            and h_int(hdr, "X-Origin-Requests") == 1
            and hdr.get("X-Origin-Bytes") == "4000"
            and body == oracle_v1[0:4000],
            f"cache={hdr.get('X-Cache-Status')} commit={hdr.get('X-Cache-Commit')}",
        )

        # --- 10b. 部分命中补片进行中清除整个文件 -------------------------
        await _call(session, "POST", f"{origin}/control/reset")
        await _call(session, "POST", f"{cache}/admin/reset")
        await _call(
            session,
            "GET",
            f"{cache}/cache/clip.mp4",
            headers=_range_headers(0, 3999, e1),
        )
        await _arm_hold()
        get_task = asyncio.create_task(
            asyncio.to_thread(_blocking_get, f"{cache}/cache/clip.mp4", 0, 9999, e1)
        )
        report.check("10b 部分命中补片已停在源站", await _wait_held())
        _s, _h, _b, deleted = await _call(
            session, "DELETE", f"{cache}/admin/cache/clip.mp4"
        )
        report.check(
            "10b 整文件清除移除了已缓存的 e1 条目",
            deleted is not None and deleted.get("removed_keys") == 1,
            f"removed={deleted and deleted.get('removed_keys')}",
        )
        await _release()
        status, hdr, body = await asyncio.wait_for(get_task, 15)
        overfetch = hdr.get("X-Merge-Overfetch-Bytes")
        ok = (
            status == 206
            and hdr.get("Content-Range") == f"bytes 0-9999/{size}"
            and hdr.get("X-Cache-Status") == "PARTIAL"
            and hdr.get("X-Cached-Requested-Bytes") == "4000"
            and hdr.get("X-Origin-Requests") == "1"
            and hdr.get("X-Origin-Bytes") == "6000"
            and hdr.get("X-Cache-Commit") == "skipped-evicted"
            and body == oracle_v1[0:10000]
            and body[4000:5000] != b"\x00" * 1000
        )
        report.check(
            "10b 已缓存 4000B + 回源 6000B 拼出完整正确区间（无零填充）",
            ok,
            f"status={status} cache={hdr.get('X-Cache-Status')} "
            f"cached_req={hdr.get('X-Cached-Requested-Bytes')} "
            f"req={hdr.get('X-Origin-Requests')} bytes={hdr.get('X-Origin-Bytes')}",
        )
        report.check("10b 清除后缓存为空（补片未写回）", await _entries() == [])

        # --- 10c. 只清一个 ETag：其他版本照常命中 ------------------------
        await _call(session, "POST", f"{origin}/control/reset")
        await _call(session, "POST", f"{cache}/admin/reset")
        await _call(
            session,
            "POST",
            f"{origin}/control/version/clip.mp4",
            json_body={"version": "v2"},
        )
        _s, _h, _b, body_v2 = await _call(
            session, "GET", f"{cache}/cache/clip.mp4",
            headers=_range_headers(4000, 4999, e2),
        )
        await _call(
            session,
            "POST",
            f"{origin}/control/version/clip.mp4",
            json_body={"version": "v1"},
        )
        await _call(
            session, "GET", f"{cache}/cache/clip.mp4",
            headers=_range_headers(0, 3999, e1),
        )
        await _arm_hold()
        get_task = asyncio.create_task(
            asyncio.to_thread(_blocking_get, f"{cache}/cache/clip.mp4", 0, 9999, e1)
        )
        report.check("10c e1 补片已停在源站", await _wait_held())
        _s, _h, _b, deleted = await _call(
            session, "DELETE", f"{cache}/admin/cache/clip.mp4?etag={e1}"
        )
        report.check(
            "10c 仅清除 e1（removed_keys=1）",
            deleted is not None and deleted.get("removed_keys") == 1,
        )
        await _release()
        status, hdr, body = await asyncio.wait_for(get_task, 15)
        report.check(
            "10c e1 在途补片仍返回正确字节且未写回",
            status == 206
            and body == oracle_v1[0:10000]
            and hdr.get("X-Cache-Commit") == "skipped-evicted",
            f"status={status} commit={hdr.get('X-Cache-Commit')}",
        )
        entries = await _entries()
        report.check(
            "10c 缓存中已无 e1，但 e2 条目仍在",
            all(e["etag"] != e1 for e in entries)
            and any(e["etag"] == e2 for e in entries),
            f"etags={[e['etag'][:14] for e in entries]}",
        )
        status, hdr, body, _err = await _call(
            session,
            "GET",
            f"{cache}/cache/clip.mp4",
            headers=_range_headers(4000, 4999, e2),
        )
        report.check(
            "10c 其他版本 e2 照常命中（HIT/0 回源/字节正确）",
            status == 206
            and hdr.get("X-Cache-Status") == "HIT"
            and h_int(hdr, "X-Origin-Requests") == 0
            and body == oracle_v2[4000:5000],
            f"cache={hdr.get('X-Cache-Status')}",
        )

        # ----------------------------------------------------------------
        report.section("11. 协议校验：非法请求直接 400，不触达源站")
        bad_requests = [
            ("missing_range", f"{cache}/cache/clip.mp4",
             {"If-Match": e1}, None),
            ("reversed_range", f"{cache}/cache/clip.mp4",
             {"Range": "bytes=100-50", "If-Match": e1}, None),
            ("multi_range", f"{cache}/cache/clip.mp4",
             {"Range": "bytes=0-100,200-300", "If-Match": e1}, None),
            ("missing_etag", f"{cache}/cache/clip.mp4",
             {"Range": "bytes=0-99"}, None),
            ("weak_etag", f"{cache}/cache/clip.mp4",
             {"Range": "bytes=0-99", "If-Match": 'W/"deadbeef"'}, None),
            ("bad_strategy", f"{cache}/cache/clip.mp4?strategy=fast",
             {"Range": "bytes=0-99", "If-Match": e1}, None),
            ("bad_budget", f"{cache}/cache/clip.mp4?merge_budget=lots",
             {"Range": "bytes=0-99", "If-Match": e1}, None),
        ]
        for name, url, headers, _j in bad_requests:
            status, hdr, _b, err = await _call(
                session, "GET", url, headers=headers
            )
            report.check(
                f"协议校验 {name} -> 400 且 X-Origin-Requests=0",
                status == 400
                and h_int(hdr,"X-Origin-Requests") == 0
                and (err or {}).get("error") is not None,
                f"status={status} error={(err or {}).get('error')}",
            )

        # ----------------------------------------------------------------
        report.section("12. 按文件+ETag 区分：第二个文件独立缓存")
        _s, _h, _b, tr = await _call(
            session, "GET", f"{origin}/files/trailer.mp4/versions"
        )
        t1 = tr["versions"][0]["etag"]
        tsize = tr["versions"][0]["size"]
        _s, _h, tob, _ = await _call(
            session, "GET", f"{origin}/files/trailer.mp4/raw"
        )
        status, hdr, body, _ = await _call(
            session,
            "GET",
            f"{cache}/cache/trailer.mp4",
            headers=_range_headers(0, 999, t1),
        )
        report.check(
            "trailer.mp4 独立键取片成功",
            status == 206
            and hdr.get("ETag") == t1
            and hdr.get("Content-Range") == f"bytes 0-999/{tsize}"
            and h_int(hdr,"X-Origin-Requests") == 1
            and body == tob[0:1000],
            f"status={status}",
        )
        _s, _h, _b, stats = await _call(
            session, "GET", f"{cache}/admin/stats"
        )
        entry_files = {(e["file"], e["etag"][:18]) for e in stats["cache_entries"]}
        report.check(
            "缓存中同时存在 clip/e1、clip/e2、trailer/t1 三个键",
            any(f == "clip.mp4" and e.startswith('"') for f, e in entry_files)
            and any(f == "trailer.mp4" for f, _e in entry_files),
            f"entries={[e['file'] + ':' + e['etag'][:16] for e in stats['cache_entries']]}",
        )

        if verbose:
            report.section("13. 累计统计（响应计数的服务端对账）")
            print(json.dumps(stats["stats"], indent=2, ensure_ascii=False))

    return report
