#!/usr/bin/env python3
"""Local / container self-test entry point.

Starts the origin and cache aiohttp apps in-process on ephemeral loopback
ports, runs pure interval-planner checks and the full end-to-end scenario
from ``app.scenario``.  Exits non-zero if any check fails.

Usage:
    python scripts/selftest.py [--verbose/--quiet]
"""

from __future__ import annotations

import asyncio
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from aiohttp import web  # noqa: E402

from app.cache_api import build_cache_app  # noqa: E402
from app.interval import (  # noqa: E402
    canonical_etag,
    missing_runs,
    parse_closed_range,
    plan_merged_fetch,
)
from app.origin_server import OriginState, build_origin_app, default_catalog  # noqa: E402
from app.scenario import run_scenario  # noqa: E402


def core_checks() -> list[tuple[str, bool, str]]:
    """Pure-logic checks that do not need networking."""
    results: list[tuple[str, bool, str]] = []

    def check(name: str, ok: bool, detail: str = "") -> None:
        results.append((name, bool(ok), detail))
        print(f"  [{'PASS' if ok else 'FAIL'}] {name}" + (f"  -- {detail}" if detail else ""))

    print("\n=== A. 区间解析与 ETag 规范化 ===", flush=True)
    check("解析标准闭区间", parse_closed_range("bytes=10-20") == (10, 20))
    check("拒绝开区间 bytes=10-", parse_closed_range("bytes=10-") is None)
    check("拒绝后缀 bytes=-20", parse_closed_range("bytes=-20") is None)
    check("拒绝多段区间", parse_closed_range("bytes=0-1,3-4") is None)
    check("拒绝逆序区间", parse_closed_range("bytes=20-10") is None)
    check("裸 ETag 补引号", canonical_etag("abc123") == '"abc123"')
    check("已引用 ETag 不变", canonical_etag('"abc123"') == '"abc123"')
    weak_rejected = False
    try:
        canonical_etag('W/"abc"')
    except ValueError:
        weak_rejected = True
    check("弱 ETag 被拒绝", weak_rejected)

    print("\n=== B. 缺失区间计算 ===", flush=True)
    runs = missing_runs([(0, 999), (2000, 2999)], 0, 3999)
    check("两段缓存 -> 两个缺失运行", runs == [(1000, 1999), (3000, 3999)],
          f"runs={runs}")
    check("请求完全被覆盖 -> 无缺失", missing_runs([(0, 99)], 10, 90) == [])
    check("空缓存 -> 整个请求缺失", missing_runs([], 5, 7) == [(5, 7)])
    check("缓存与请求边界对齐", missing_runs([(0, 4)], 0, 4) == [])

    print("\n=== C. 合并预算规划（含随机性质） ===", flush=True)
    plan = plan_merged_fetch([(0, 999), (2000, 2999)], budget=0)
    check("预算 0 不合并", plan.groups == ((0, 999), (2000, 2999))
          and plan.overfetch_bytes == 0)
    plan = plan_merged_fetch([(0, 999), (2000, 2999)], budget=1000)
    check("预算恰好等于缝隙 1000 -> 合并为整跨",
          plan.groups == ((0, 2999),) and plan.overfetch_bytes == 1000,
          f"groups={plan.groups} over={plan.overfetch_bytes}")
    plan = plan_merged_fetch([(0, 999), (2000, 2999)], budget=999)
    check("预算差 1B -> 不合并", plan.groups == ((0, 999), (2000, 2999))
          and plan.overfetch_bytes == 0)

    import random
    rng = random.Random(20261204)
    property_ok = True
    worst = 0
    for _ in range(2000):
        n = rng.randint(1, 8)
        runs = []
        cursor = rng.randint(0, 5)
        for _i in range(n):
            lo = cursor
            hi = lo + rng.randint(0, 200)
            runs.append((lo, hi))
            cursor = hi + rng.randint(1, 500)  # cached gaps
        budget = rng.randint(0, 1500)
        p = plan_merged_fetch(runs, budget)
        if p.overfetch_bytes > budget:
            property_ok = False
            break
        # Every group span must contain its constituent missing runs and the
        # sum of gap costs must equal overfetch.
        gap_sum = 0
        for g_lo, g_hi in p.groups:
            contained = [r for r in runs if g_lo <= r[0] and r[1] <= g_hi]
            if not contained:
                property_ok = False
            for a, b in zip(contained, contained[1:]):
                gap_sum += b[0] - a[1] - 1
        if gap_sum != p.overfetch_bytes:
            property_ok = False
            break
        worst = max(worst, p.overfetch_bytes)
    check("2000 组随机用例：overfetch 恒 <= budget 且计数正确",
          property_ok, f"worst_overfetch={worst}")

    return results


async def start_app(app: web.Application) -> tuple[web.AppRunner, web.TCPSite, int]:
    runner = web.AppRunner(app, access_log=None)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    sockets = getattr(site, "_server").sockets  # type: ignore[attr-defined]
    port = sockets[0].getsockname()[1]
    return runner, site, port


async def amain(verbose: bool) -> int:
    core = core_checks()

    print("\n=== D. 启动进程内 origin + cache（随机回环端口） ===", flush=True)
    catalog = default_catalog(clip_size=120_000)  # fast in-process fixture
    origin_state = OriginState(catalog)
    origin_app = build_origin_app(origin_state)
    origin_runner, _origin_site, origin_port = await start_app(origin_app)
    origin_url = f"http://127.0.0.1:{origin_port}"

    cache_app = build_cache_app(origin_url)
    cache_runner, _cache_site, cache_port = await start_app(cache_app)
    cache_url = f"http://127.0.0.1:{cache_port}"
    print(f"  origin={origin_url}  cache={cache_url}", flush=True)

    try:
        report = await run_scenario(origin_url, cache_url, verbose=verbose)
    finally:
        await cache_runner.cleanup()
        await origin_runner.cleanup()

    print("\n=== 自测汇总 ===", flush=True)
    core_failed = [n for n, ok, _d in core if not ok]
    print(f"  核心逻辑: {len(core) - len(core_failed)}/{len(core)} 通过")
    print(f"  端到端场景: {report.summary()}")
    if core_failed:
        print("  核心失败项: " + "; ".join(core_failed))
    if not report.ok:
        print("  端到端失败项:")
        for step in report.steps:
            if not step.ok:
                print(f"    - {step.name} :: {step.detail}")
    return 0 if not core_failed and report.ok else 1


def main() -> None:
    verbose = "--quiet" not in sys.argv
    raise SystemExit(asyncio.run(amain(verbose)))


if __name__ == "__main__":
    main()
