#!/usr/bin/env python3
"""Runnable API example for the GSB range-cache.

Runs the full guided scenario against a live origin + cache deployment
(defaults match ``docker compose`` port mappings).  It is both a usage
example (how a editing-station client sends a strong ETag + one closed
Range) and an executable acceptance demo — every step is asserted and the
process exits non-zero on the first failed expectation.

Examples:
    # after: docker compose up -d --build
    python examples/api_example.py

    # inside the compose demo service:
    python examples/api_example.py \
        --origin http://origin:8081 --cache http://cache:8080

    # against locally started servers:
    python examples/api_example.py \
        --origin http://127.0.0.1:8081 --cache http://127.0.0.1:8080
"""

from __future__ import annotations

import argparse
import asyncio
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.scenario import run_scenario  # noqa: E402


async def amain(origin: str, cache: str, quiet: bool) -> int:
    print("GSB 视频进度条 Range 缓存 API — 可运行示例")
    print(f"  origin = {origin}")
    print(f"  cache  = {cache}")
    print("  客户端约定: Range: bytes=<起>-<止>（单段闭区间）")
    print('              If-Match: "<strong-sha256-etag>"（钉住文件版本）')
    print("              strategy=segments|merge & merge_budget=<字节>")
    report = await run_scenario(origin, cache, verbose=not quiet)
    print("\n" + "=" * 64)
    print(f"示例结果: {report.summary()}")
    if report.ok:
        print("EXAMPLE OK: 部分命中 / 合并预算 / 失败原子性 / 换版中断与重试 "
              "全部验证通过。")
        return 0
    print("EXAMPLE FAILED:")
    for step in report.steps:
        if not step.ok:
            print(f"  - {step.name} :: {step.detail}")
    return 1


def main() -> None:
    parser = argparse.ArgumentParser(description="GSB cache API runnable example")
    parser.add_argument("--origin", default=os.environ.get(
        "ORIGIN_URL", "http://127.0.0.1:8081"))
    parser.add_argument("--cache", default=os.environ.get(
        "CACHE_URL", "http://127.0.0.1:8080"))
    parser.add_argument("--quiet", action="store_true")
    args = parser.parse_args()
    raise SystemExit(asyncio.run(amain(args.origin, args.cache, args.quiet)))


if __name__ == "__main__":
    main()
