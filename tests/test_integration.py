"""Integration tests: real aiohttp servers on ephemeral loopback ports.

These exercise the actual HTTP stack (not mocks): the origin server with its
control API and the cache API talking to it over real sockets.  The big
acceptance scenario from ``app.scenario`` is run here verbatim, plus focused
contract and concurrency checks.
"""

from __future__ import annotations

import asyncio
import contextlib
import os
import sys

import aiohttp
import pytest
from aiohttp import web

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.cache_api import build_cache_app  # noqa: E402
from app.origin_server import OriginState, build_origin_app, default_catalog  # noqa: E402
from app.scenario import run_scenario  # noqa: E402


@contextlib.asynccontextmanager
async def stack(clip_size: int = 60_000):
    catalog = default_catalog(clip_size=clip_size)
    origin_state = OriginState(catalog)
    origin_app = build_origin_app(origin_state)
    origin_runner = web.AppRunner(origin_app, access_log=None)
    await origin_runner.setup()
    origin_site = web.TCPSite(origin_runner, "127.0.0.1", 0)
    await origin_site.start()
    origin_port = origin_site._server.sockets[0].getsockname()[1]  # type: ignore[attr-defined]
    origin_url = f"http://127.0.0.1:{origin_port}"

    cache_app = build_cache_app(origin_url)
    cache_runner = web.AppRunner(cache_app, access_log=None)
    await cache_runner.setup()
    cache_site = web.TCPSite(cache_runner, "127.0.0.1", 0)
    await cache_site.start()
    cache_port = cache_site._server.sockets[0].getsockname()[1]  # type: ignore[attr-defined]
    cache_url = f"http://127.0.0.1:{cache_port}"

    try:
        yield origin_url, cache_url, origin_state
    finally:
        await cache_runner.cleanup()
        await origin_runner.cleanup()


def _run(coro):
    return asyncio.run(coro)


def test_full_acceptance_scenario_passes():
    async def main():
        async with stack(clip_size=120_000) as (origin_url, cache_url, _state):
            report = await run_scenario(origin_url, cache_url, verbose=False)
            if not report.ok:
                failures = [
                    f"{s.name} :: {s.detail}"
                    for s in report.steps
                    if not s.ok
                ]
                pytest.fail("Scenario failures:\n" + "\n".join(failures))
            return report

    report = _run(main())
    assert len(report.steps) >= 40


def test_health_and_admin_contract():
    async def main():
        async with stack() as (origin_url, cache_url, _state):
            async with aiohttp.ClientSession() as session:
                async with session.get(f"{cache_url}/healthz") as r:
                    assert r.status == 200
                    health = await r.json()
                assert health["service"] == "cache-api"

                async with session.get(f"{cache_url}/admin/stats") as r:
                    stats = await r.json()
                assert stats["stats"]["requests"] == 0
                assert isinstance(stats["cache_entries"], list)

                async with session.get(f"{origin_url}/healthz") as r:
                    assert r.status == 200

    _run(main())


def test_range_beyond_total_returns_416_from_cache():
    async def main():
        async with stack() as (origin_url, cache_url, _state):
            async with aiohttp.ClientSession() as session:
                async with session.get(
                    f"{origin_url}/files/clip.mp4/versions"
                ) as r:
                    versions = await r.json()
                e1 = versions["versions"][0]["etag"]
                size = versions["versions"][0]["size"]
                headers = {"Range": f"bytes=0-99", "If-Match": e1}
                async with session.get(
                    f"{cache_url}/cache/clip.mp4", headers=headers
                ) as r:
                    assert r.status == 206
                # Now a range starting inside but ending past the known total.
                bad = {
                    "Range": f"bytes={size - 10}-{size + 99}",
                    "If-Match": e1,
                }
                async with session.get(
                    f"{cache_url}/cache/clip.mp4", headers=bad
                ) as r:
                    assert r.status == 416
                    assert r.headers.get("Content-Range") == f"bytes */{size}"

    _run(main())


def test_concurrent_identical_requests_single_backfill():
    """Per-key lock serialises same-key requests: one origin backfill and
    all five clients receive identical bytes."""

    async def main():
        async with stack() as (origin_url, cache_url, state):
            async with aiohttp.ClientSession() as session:
                async with session.get(
                    f"{origin_url}/files/clip.mp4/versions"
                ) as r:
                    versions = await r.json()
                e1 = versions["versions"][0]["etag"]
                headers = {"Range": "bytes=1000-3999", "If-Match": e1}

                async def one():
                    async with session.get(
                        f"{cache_url}/cache/clip.mp4", headers=headers
                    ) as r:
                        body = await r.read()
                        return r.status, r.headers.get("X-Origin-Requests"), body

                results = await asyncio.gather(*(one() for _ in range(5)))
                assert all(status == 206 for status, _n, _b in results)
                bodies = {b for _s, _n, b in results}
                assert len(bodies) == 1
                # Exactly one segment reached the origin for the cold window;
                # the serialized waiters then hit the committed cache.
                total_origin_ranges = state.total_raw_requests
                assert total_origin_ranges == 1, total_origin_ranges
                async with session.get(f"{cache_url}/admin/stats") as r:
                    stats = await r.json()
                assert stats["stats"]["origin_requests_total"] == 1
                assert stats["stats"]["full_hits"] + stats["stats"]["misses"] == 5

    _run(main())


def test_evict_admin_endpoint():
    async def main():
        async with stack() as (origin_url, cache_url, _state):
            async with aiohttp.ClientSession() as session:
                async with session.get(
                    f"{origin_url}/files/clip.mp4/versions"
                ) as r:
                    e1 = (await r.json())["versions"][0]["etag"]
                headers = {"Range": "bytes=0-99", "If-Match": e1}
                async with session.get(
                    f"{cache_url}/cache/clip.mp4", headers=headers
                ) as r:
                    assert r.status == 206
                async with session.delete(
                    f"{cache_url}/admin/cache/clip.mp4"
                ) as r:
                    payload = await r.json()
                assert payload["removed_keys"] == 1
                async with session.get(f"{cache_url}/admin/cache") as r:
                    assert (await r.json())["entries"] == []

    _run(main())
