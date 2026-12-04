#!/usr/bin/env python3
"""Runnable *concurrency* example for the GSB range-cache.

Two live demonstrations against an already-running origin + cache stack:

1. **Parallel cold windows** - many clients drag different (and overlapping)
   windows of the same file at the same time.  Asserted properties:
   every response is a correct 206 with the exact requested bytes, and the
   per-key lock means overlapping/same keys are de-duplicated while
   different windows still make real origin fetches.

2. **DELETE racing an in-flight first fetch** - the origin's ``/control/hold``
   parks a cold first fetch mid-backfill (response computed, not yet sent);
   while it is parked we issue ``DELETE /admin/cache/{file}`` and then release.
   Asserted properties:
   - the in-flight request still returns the correct Range bytes with the real
     origin request/byte counters (it does not zero-fill);
   - it does **not** write back into the cleared cache
     (``X-Cache-Commit: skipped-evicted``, ``/admin/cache`` stays empty);
   - the next fetch of that Range is a cold origin miss;

3. **DELETE one ETag while another version is in flight** - the other ETag
   stays cached and keeps hitting.

Usage (after ``docker compose up -d --build``)::

    python examples/concurrency_example.py
    # inside compose (network names):
    python examples/concurrency_example.py --origin http://origin:8081 \
                                           --cache http://cache:8080

Exit code is non-zero if any assertion fails.
"""

from __future__ import annotations

import argparse
import asyncio
import os
import sys

import aiohttp

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


async def _get(session, cache, file, lo, hi, etag):
    headers = {"Range": f"bytes={lo}-{hi}", "If-Match": etag}
    async with session.get(f"{cache}/cache/{file}", headers=headers) as r:
        return r.status, r.headers, await r.read()


async def _oracle(session, origin, file):
    async with session.get(f"{origin}/files/{file}/raw") as r:
        return await r.read()


async def _versions(session, origin, file):
    async with session.get(f"{origin}/files/{file}/versions") as r:
        return (await r.json())["versions"]


async def _entries(session, cache):
    async with session.get(f"{cache}/admin/cache") as r:
        return (await r.json())["entries"]


async def _wait_held(session, origin, timeout=10.0):
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while loop.time() < deadline:
        async with session.get(f"{origin}/control/hold") as r:
            status = await r.json()
        if status.get("reached"):
            return True
        await asyncio.sleep(0.01)
    return False


class Checks:
    def __init__(self) -> None:
        self.steps: list[tuple[str, bool, str]] = []

    def check(self, name: str, ok: bool, detail: str = "") -> bool:
        self.steps.append((name, bool(ok), detail))
        mark = "PASS" if ok else "FAIL"
        line = f"  [{mark}] {name}"
        if detail:
            line += f"  -- {detail}"
        print(line, flush=True)
        return bool(ok)

    @property
    def ok(self) -> bool:
        return all(ok for _n, ok, _d in self.steps)

    def summary(self) -> str:
        passed = sum(1 for _n, ok, _d in self.steps if ok)
        return f"{passed}/{len(self.steps)} checks passed"


async def part_parallel_windows(session, origin, cache, checks):
    print("\n=== A. 并发拖动多个窗口（冷缓存） ===", flush=True)
    await session.post(f"{origin}/control/reset")
    await session.post(f"{cache}/admin/reset")

    versions = await _versions(session, origin, "clip.mp4")
    e1, size = versions[0]["etag"], versions[0]["size"]
    oracle = await _oracle(session, origin, "clip.mp4")

    # Baseline right before the concurrent phase so the oracle's full 200 GET
    # is not attributed to the cache's backfills.
    async with session.get(f"{origin}/control/requests") as r:
        baseline = (await r.json())["total"]

    windows = [
        (0, 3999),
        (2000, 5999),      # overlaps the first -> PARTIAL after it commits
        (8000, 11999),
        (0, 3999),         # duplicate of the first
        (4000, 7999),
    ]

    async def one(lo, hi):
        return await _get(session, cache, "clip.mp4", lo, hi, e1)

    results = await asyncio.gather(*(one(lo, hi) for lo, hi in windows))
    for (lo, hi), (status, hdr, body) in zip(windows, results):
        correct = (
            status == 206
            and hdr.get("Content-Range") == f"bytes {lo}-{hi}/{size}"
            and len(body) == hi - lo + 1
            and body == oracle[lo : hi + 1]
        )
        checks.check(
            f"并发窗口 bytes={lo}-{hi} 返回正确 206 字节",
            correct,
            f"status={status} cache={hdr.get('X-Cache-Status')} "
            f"req={hdr.get('X-Origin-Requests')}",
        )
    async with session.get(f"{origin}/control/requests") as r:
        state = await r.json()
    segment_requests = state["requests"][baseline:]
    requested_bytes = sum(hi - lo + 1 for lo, hi in windows)
    checks.check(
        "并发去重生效：回源正文总字节 < 各窗口请求字节之和",
        len(segment_requests) <= len(windows)
        and sum(rec["bytes_sent"] for rec in segment_requests) < requested_bytes,
        f"origin_requests={len(segment_requests)} windows={len(windows)} "
        f"origin_bytes={sum(rec['bytes_sent'] for rec in segment_requests)} "
        f"requested={requested_bytes}",
    )
    # The exact-duplicate window must have been satisfied from the committed
    # bytes of the first one (HIT/zero origin traffic).
    dup_status, dup_hdr, _dup_body = results[3]
    checks.check(
        "重复窗口由已提交缓存命中（HIT/0 回源）",
        dup_status == 206
        and dup_hdr.get("X-Cache-Status") == "HIT"
        and dup_hdr.get("X-Origin-Requests") == "0",
        f"cache={dup_hdr.get('X-Cache-Status')} "
        f"req={dup_hdr.get('X-Origin-Requests')}",
    )


async def part_delete_vs_first_fetch(session, origin, cache, checks):
    print("\n=== B. DELETE 与首次回源交错（确定性 hold） ===", flush=True)
    await session.post(f"{origin}/control/reset")
    await session.post(f"{cache}/admin/reset")
    versions = await _versions(session, origin, "clip.mp4")
    e1, size = versions[0]["etag"], versions[0]["size"]
    oracle = await _oracle(session, origin, "clip.mp4")

    async with session.post(
        f"{origin}/control/hold", json={"times": 1, "file": "clip.mp4"}
    ) as r:
        checks.check("hold 已武装", r.status == 200)

    get_task = asyncio.create_task(
        _get(session, cache, "clip.mp4", 0, 3999, e1)
    )
    checks.check("首次回源已停在源站（尚未返回）", await _wait_held(session, origin))

    async with session.delete(
        f"{cache}/admin/cache/clip.mp4", params={"etag": e1}
    ) as r:
        deleted = await r.json()
    checks.check(
        "缓存尚无条目但 DELETE 仍写下墓碑（removed_keys=0）",
        deleted.get("removed_keys") == 0,
        f"removed_keys={deleted.get('removed_keys')}",
    )
    async with session.post(f"{origin}/control/release") as r:
        released = await r.json()
    checks.check("源站已放行", released.get("released") is True)

    status, hdr, body = await asyncio.wait_for(get_task, 15)
    checks.check(
        "在途首次回源仍返回正确的 Range 字节与真实计数",
        status == 206
        and hdr.get("Content-Range") == f"bytes 0-3999/{size}"
        and hdr.get("X-Origin-Requests") == "1"
        and hdr.get("X-Origin-Bytes") == "4000"
        and body == oracle[0:4000]
        and len(body) == 4000,
        f"status={status} req={hdr.get('X-Origin-Requests')} "
        f"bytes={hdr.get('X-Origin-Bytes')}",
    )
    checks.check(
        "该次补片未写回被清缓存（skipped-evicted）",
        hdr.get("X-Cache-Commit") == "skipped-evicted",
        f"commit={hdr.get('X-Cache-Commit')}",
    )
    checks.check("清除后缓存为空", await _entries(session, cache) == [])

    status, hdr, body = await _get(session, cache, "clip.mp4", 0, 3999, e1)
    checks.check(
        "随后首次取片按冷缓存回源（MISS/1 次/4000B/已提交）",
        status == 206
        and hdr.get("X-Cache-Status") == "MISS"
        and hdr.get("X-Origin-Requests") == "1"
        and hdr.get("X-Origin-Bytes") == "4000"
        and hdr.get("X-Cache-Commit") == "committed"
        and body == oracle[0:4000],
        f"cache={hdr.get('X-Cache-Status')} commit={hdr.get('X-Cache-Commit')}",
    )


async def part_partial_race(session, origin, cache, checks):
    print("\n=== C. 部分命中补片中被清除：拼接字节且不写回 ===", flush=True)
    await session.post(f"{origin}/control/reset")
    await session.post(f"{cache}/admin/reset")
    versions = await _versions(session, origin, "clip.mp4")
    e1, size = versions[0]["etag"], versions[0]["size"]
    oracle = await _oracle(session, origin, "clip.mp4")

    status, _h, body = await _get(session, cache, "clip.mp4", 0, 3999, e1)
    checks.check("预热 e1 [0,3999]", status == 206 and body == oracle[0:4000])

    await session.post(
        f"{origin}/control/hold", json={"times": 1, "file": "clip.mp4"}
    )
    get_task = asyncio.create_task(
        _get(session, cache, "clip.mp4", 0, 9999, e1)
    )
    checks.check("补片已停在源站", await _wait_held(session, origin))

    async with session.delete(f"{cache}/admin/cache/clip.mp4") as r:
        deleted = await r.json()
    checks.check(
        "整文件清除移除了 e1 条目",
        deleted.get("removed_keys") == 1,
        f"removed_keys={deleted.get('removed_keys')}",
    )
    await session.post(f"{origin}/control/release")
    status, hdr, body = await asyncio.wait_for(get_task, 15)

    checks.check(
        "在途部分命中补片返回完整正确区间（缓存快照+源站字节，无零填充）",
        status == 206
        and hdr.get("Content-Range") == f"bytes 0-9999/{size}"
        and hdr.get("X-Cache-Status") == "PARTIAL"
        and hdr.get("X-Cached-Requested-Bytes") == "4000"
        and hdr.get("X-Origin-Requests") == "1"
        and hdr.get("X-Origin-Bytes") == "6000"
        and body == oracle[0:10000]
        and body[4000:5000] != b"\x00" * 1000,
        f"status={status} cached_req={hdr.get('X-Cached-Requested-Bytes')} "
        f"req={hdr.get('X-Origin-Requests')} bytes={hdr.get('X-Origin-Bytes')}",
    )
    checks.check("补片未写回被清缓存", await _entries(session, cache) == [])


async def part_delete_one_etag(session, origin, cache, checks):
    print("\n=== D. 只清一个 ETag：其他版本照常命中 ===", flush=True)
    await session.post(f"{origin}/control/reset")
    await session.post(f"{cache}/admin/reset")
    versions = await _versions(session, origin, "clip.mp4")
    e1, e2 = versions[0]["etag"], versions[1]["etag"]
    oracle1 = await _oracle(session, origin, "clip.mp4")

    # Cache e2 while the origin serves v2.
    await session.post(
        f"{origin}/control/version/clip.mp4", json={"version": "v2"}
    )
    oracle2 = await _oracle(session, origin, "clip.mp4")
    status, _h, body = await _get(session, cache, "clip.mp4", 4000, 4999, e2)
    checks.check("预热 e2 [4000,4999]", status == 206 and body == oracle2[4000:5000])

    await session.post(
        f"{origin}/control/version/clip.mp4", json={"version": "v1"}
    )
    await _get(session, cache, "clip.mp4", 0, 3999, e1)

    await session.post(
        f"{origin}/control/hold", json={"times": 1, "file": "clip.mp4"}
    )
    get_task = asyncio.create_task(
        _get(session, cache, "clip.mp4", 0, 9999, e1)
    )
    checks.check("e1 补片已停在源站", await _wait_held(session, origin))

    async with session.delete(
        f"{cache}/admin/cache/clip.mp4", params={"etag": e1}
    ) as r:
        deleted = await r.json()
    checks.check(
        "只移除 e1", deleted.get("removed_keys") == 1,
        f"removed_keys={deleted.get('removed_keys')}",
    )
    await session.post(f"{origin}/control/release")
    status, hdr, body = await asyncio.wait_for(get_task, 15)
    checks.check(
        "e1 在途补片仍返回正确字节且不写回",
        status == 206
        and hdr.get("X-Cache-Commit") == "skipped-evicted"
        and body == oracle1[0:10000],
        f"commit={hdr.get('X-Cache-Commit')}",
    )
    entries = await _entries(session, cache)
    checks.check(
        "e1 已不在缓存、e2 条目仍在",
        all(e["etag"] != e1 for e in entries)
        and any(e["etag"] == e2 for e in entries),
    )
    status, hdr, body = await _get(session, cache, "clip.mp4", 4000, 4999, e2)
    checks.check(
        "其他版本 e2 照常 HIT、零回源、字节正确",
        status == 206
        and hdr.get("X-Cache-Status") == "HIT"
        and hdr.get("X-Origin-Requests") == "0"
        and body == oracle2[4000:5000],
        f"cache={hdr.get('X-Cache-Status')}",
    )


async def amain(origin: str, cache: str) -> int:
    print("GSB 并发 API 示例")
    print(f"  origin = {origin}")
    print(f"  cache  = {cache}")
    checks = Checks()
    async with aiohttp.ClientSession() as session:
        async with session.get(f"{origin}/healthz") as r:
            ok = r.status == 200
        async with session.get(f"{cache}/healthz") as r:
            ok = ok and r.status == 200
        if not checks.check("origin/cache 健康", ok):
            return 1
        await part_parallel_windows(session, origin, cache, checks)
        await part_delete_vs_first_fetch(session, origin, cache, checks)
        await part_partial_race(session, origin, cache, checks)
        await part_delete_one_etag(session, origin, cache, checks)

    print("\n" + "=" * 64)
    print(f"并发示例结果: {checks.summary()}")
    if checks.ok:
        print("CONCURRENCY EXAMPLE OK")
        return 0
    print("CONCURRENCY EXAMPLE FAILED:")
    for name, ok, detail in checks.steps:
        if not ok:
            print(f"  - {name} :: {detail}")
    return 1


def main() -> None:
    parser = argparse.ArgumentParser(
        description="GSB cache concurrency runnable example"
    )
    parser.add_argument(
        "--origin", default=os.environ.get("ORIGIN_URL", "http://127.0.0.1:8081")
    )
    parser.add_argument(
        "--cache", default=os.environ.get("CACHE_URL", "http://127.0.0.1:8080")
    )
    args = parser.parse_args()
    raise SystemExit(
        asyncio.run(amain(args.origin.rstrip("/"), args.cache.rstrip("/")))
    )


if __name__ == "__main__":
    main()
