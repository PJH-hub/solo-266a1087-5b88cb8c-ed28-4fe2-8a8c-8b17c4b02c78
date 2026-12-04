"""Eviction vs. in-flight backfill: races, byte correctness, first origin fetch.

The bug being pinned here: ``DELETE /admin/cache/{file}`` used to just drop the
dict entry.  A request that had already planned/started its backfill would then
``commit_all`` into a *freshly created* entry and

* resurrect bytes the operator had just cleared, and
* read positions it believed were cached before the delete, but which now came
  from the new zero-filled buffer -> a 206 with embedded zero bytes.

The origin's ``/control/hold`` hook parks a real origin response inside
``GET /files/{file}/raw`` so the interleaving is deterministic, not timing
dependent.
"""

from __future__ import annotations

import asyncio
import contextlib
import os
import sys

import aiohttp
from aiohttp import web

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.cache_api import build_cache_app  # noqa: E402
from app.origin_server import OriginState, build_origin_app, default_catalog  # noqa: E402


@contextlib.asynccontextmanager
async def stack(clip_size: int = 60_000):
    state = OriginState(default_catalog(clip_size=clip_size))
    origin_runner = web.AppRunner(build_origin_app(state), access_log=None)
    await origin_runner.setup()
    origin_site = web.TCPSite(origin_runner, "127.0.0.1", 0)
    await origin_site.start()
    origin_port = origin_site._server.sockets[0].getsockname()[1]

    cache_runner = web.AppRunner(
        build_cache_app(f"http://127.0.0.1:{origin_port}"), access_log=None
    )
    await cache_runner.setup()
    cache_site = web.TCPSite(cache_runner, "127.0.0.1", 0)
    await cache_site.start()
    cache_port = cache_site._server.sockets[0].getsockname()[1]

    try:
        yield f"http://127.0.0.1:{origin_port}", f"http://127.0.0.1:{cache_port}", state
    finally:
        await cache_runner.cleanup()
        await origin_runner.cleanup()


def _run(coro):
    return asyncio.run(coro)


async def _versions(session, origin):
    async with session.get(f"{origin}/files/clip.mp4/versions") as r:
        return (await r.json())["versions"]


async def _oracle(session, origin):
    async with session.get(f"{origin}/files/clip.mp4/raw") as r:
        return await r.read()


async def _cache_get(session, cache, range_header, etag, **extra):
    headers = {"Range": range_header, "If-Match": etag, **extra}
    async with session.get(f"{cache}/cache/clip.mp4", headers=headers) as r:
        return r.status, r.headers, await r.read()


async def _cache_entries(session, cache):
    async with session.get(f"{cache}/admin/cache") as r:
        return (await r.json())["entries"]


async def _arm_hold(session, origin, *, times=1, skip=0, file="clip.mp4"):
    async with session.post(
        f"{origin}/control/hold",
        json={"times": times, "skip": skip, "file": file},
    ) as r:
        assert r.status == 200


async def _wait_held(state):
    """Wait until the origin has parked a live range response."""
    rule = state.hold
    assert rule is not None, "hold rule vanished before it fired"
    await asyncio.wait_for(rule.reached.wait(), timeout=10)
    assert not rule.release.is_set(), "hold released before DELETE ran"


async def _release(session, origin):
    async with session.post(f"{origin}/control/release") as r:
        payload = await r.json()
    assert payload["released"] is True


def test_delete_during_first_origin_fetch_never_resurrects_or_zero_fills():
    """Cold first fetch parked at origin; DELETE runs; release.

    The in-flight request must still return the exact Range bytes with actual
    origin counters, and must NOT commit into the just-cleared cache.
    """

    async def main():
        async with stack() as (origin, cache, state):
            async with aiohttp.ClientSession() as session:
                v1 = (await _versions(session, origin))[0]
                e1, size = v1["etag"], v1["size"]
                oracle = await _oracle(session, origin)

                await _arm_hold(session, origin)  # next range fetch is held
                get_task = asyncio.create_task(
                    _cache_get(session, cache, "bytes=0-3999", e1)
                )
                await _wait_held(state)

                async with session.delete(
                    f"{cache}/admin/cache/clip.mp4?etag={e1}"
                ) as r:
                    removed = (await r.json())["removed_keys"]
                # Nothing was cached yet, but the tombstone must still apply.
                assert removed == 0

                await _release(session, origin)

                status, hdr, body = await asyncio.wait_for(get_task, 10)

                # In-flight request still honours its contract.
                assert status == 206, (status, body[:200])
                assert hdr.get("ETag") == e1
                assert hdr.get("Content-Range") == f"bytes 0-3999/{size}"
                assert hdr.get("X-Origin-Requests") == "1"
                assert hdr.get("X-Origin-Bytes") == "4000"
                assert hdr.get("X-Cache-Status") == "MISS"
                assert hdr.get("X-Cache-Commit") == "skipped-evicted"
                assert body == oracle[0:4000]
                assert len(body) == 4000

                # Cleared cache stayed cleared: no write-back.
                assert await _cache_entries(session, cache) == []

                # The next fetch of the same Range is a cold origin miss.
                status, hdr, body = await _cache_get(
                    session, cache, "bytes=0-3999", e1
                )
                assert status == 206
                assert hdr.get("X-Cache-Status") == "MISS"
                assert hdr.get("X-Origin-Requests") == "1"
                assert hdr.get("X-Origin-Bytes") == "4000"
                assert hdr.get("X-Cache-Commit") == "committed"
                assert body == oracle[0:4000]

    _run(main())


def test_merge_budget_race_preserves_counters_and_budget():
    """Worst case: a merged backfill covers cached bytes, then the cache is
    cleared while it is parked at origin.

    The response must still have the real merged span (or spans) as the origin
    saw them, obey ``X-Merge-Overfetch-Bytes <= budget``, report the actual
    origin request/byte counts, and return the requested bytes exactly (no
    zero fill from re-fetched-then-evicted positions).
    """

    async def main():
        async with stack() as (origin, cache, state):
            async with aiohttp.ClientSession() as session:
                v1 = (await _versions(session, origin))[0]
                e1, size = v1["etag"], v1["size"]
                oracle = await _oracle(session, origin)

                # Cache [4000,4999] so a merge span must overfetch 1000B.
                status, _h, _b = await _cache_get(
                    session, cache, "bytes=4000-4999", e1
                )
                assert status == 206

                await _arm_hold(session, origin)
                get_task = asyncio.create_task(
                    _cache_get(
                        session,
                        cache,
                        "bytes=3000-6999",
                        e1,
                        **{
                            "X-Fetch-Strategy": "merge",
                            "X-Merge-Budget": "1000",
                        },
                    )
                )
                await _wait_held(state)

                # Evict the file (removes the pre-existing [4000,4999] chunk).
                async with session.delete(
                    f"{cache}/admin/cache/clip.mp4"
                ) as r:
                    removed = (await r.json())["removed_keys"]
                assert removed == 1
                await _release(session, origin)

                status, hdr, body = await asyncio.wait_for(get_task, 10)
                assert status == 206
                assert hdr.get("X-Fetch-Strategy") == "merge"
                overfetch = int(hdr.get("X-Merge-Overfetch-Bytes", "-1"))
                assert overfetch == 1000 and overfetch <= 1000
                assert hdr.get("X-Origin-Requests") == "1"
                assert hdr.get("X-Origin-Bytes") == "4000"  # 3000..6999 span
                assert hdr.get("X-Cache-Commit") == "skipped-evicted"
                assert hdr.get("Content-Range") == f"bytes 3000-6999/{size}"
                assert body == oracle[3000:7000]
                assert body[1000:2000] != b"\x00" * 1000  # was cached 4000..4999

                assert await _cache_entries(session, cache) == []

                # Source saw exactly one merged pull; next request is cold.
                async with session.get(f"{origin}/control/requests") as r:
                    log = (await r.json())["requests"]
                ranges = [
                    e["range"]
                    for e in log
                    if e["file"] == "clip.mp4" and e["status"] == 206
                ]
                assert ranges[-1] == "bytes=3000-6999", ranges[-3:]
                status, hdr, body = await _cache_get(
                    session, cache, "bytes=3000-6999", e1
                )
                assert status == 206
                assert hdr.get("X-Cache-Status") == "MISS"
                assert body == oracle[3000:7000]

    _run(main())


def test_parallel_first_fetches_then_delete_keeps_all_responses_correct():
    """A first fetch is parked at origin while a same-key request waits on the
    per-key lock; DELETE runs, then the parked fetch is released.

    The first (pre-delete) request must serve exact bytes yet not commit
    (``skipped-evicted``).  The waiter acquires the lock *after* the delete,
    so it legitimately becomes a fresh cold fetch and commits.  Both responses
    must contain exact Range bytes with real per-request origin counters.
    """

    async def main():
        async with stack() as (origin, cache, state):
            async with aiohttp.ClientSession() as session:
                v1 = (await _versions(session, origin))[0]
                e1, size = v1["etag"], v1["size"]
                oracle = await _oracle(session, origin)

                await _arm_hold(session, origin, times=1)
                t1 = asyncio.create_task(
                    _cache_get(session, cache, "bytes=0-3999", e1)
                )
                t2 = asyncio.create_task(
                    _cache_get(session, cache, "bytes=1000-4999", e1)
                )
                await _wait_held(state)

                async with session.delete(
                    f"{cache}/admin/cache/clip.mp4?etag={e1}"
                ) as r:
                    removed = (await r.json())["removed_keys"]
                assert removed == 0
                await _release(session, origin)

                r1 = await asyncio.wait_for(t1, 15)
                r2 = await asyncio.wait_for(t2, 15)

                status, hdr, body = r1
                assert status == 206, (status, body[:200])
                assert hdr.get("Content-Range") == f"bytes 0-3999/{size}"
                assert hdr.get("X-Origin-Requests") == "1"
                assert hdr.get("X-Origin-Bytes") == "4000"
                assert hdr.get("X-Cache-Commit") == "skipped-evicted"
                assert body == oracle[0:4000]

                status, hdr, body = r2
                assert status == 206, (status, body[:200])
                assert hdr.get("Content-Range") == f"bytes 1000-4999/{size}"
                assert hdr.get("X-Origin-Requests") == "1"
                assert hdr.get("X-Origin-Bytes") == "4000"
                # Its backfill began after the DELETE, so it sees a cold cache
                # and commits normally.
                assert hdr.get("X-Cache-Status") == "MISS"
                assert hdr.get("X-Cache-Commit") == "committed"
                assert body == oracle[1000:5000]
                # Equality with the oracle above already proves no zero fill.
                # The deleted chunk would have zero-filled [1000,3999] before
                # the fix; assert it is not an all-zero run.
                assert body[1000:4000] != b"\x00" * 3000

                entries = await _cache_entries(session, cache)
                assert [e for e in entries if e["etag"] == e1]

    _run(main())


def test_delete_whole_file_clears_inflight_first_fetch_of_another_etag():
    async def main():
        async with stack() as (origin, cache, state):
            async with aiohttp.ClientSession() as session:
                v1 = (await _versions(session, origin))[0]
                e1, size = v1["etag"], v1["size"]
                oracle1 = await _oracle(session, origin)

                await _arm_hold(session, origin)
                get_task = asyncio.create_task(
                    _cache_get(session, cache, "bytes=1000-4999", e1)
                )
                await _wait_held(state)

                # No etag query -> evict every version of the file.  e1 has no
                # entry yet, so only the tombstone can stop this request.
                async with session.delete(
                    f"{cache}/admin/cache/clip.mp4"
                ) as r:
                    removed = (await r.json())["removed_keys"]
                assert removed == 0
                await _release(session, origin)

                status, hdr, body = await asyncio.wait_for(get_task, 10)
                assert status == 206
                assert hdr.get("Content-Range") == f"bytes 1000-4999/{size}"
                assert hdr.get("X-Origin-Requests") == "1"
                assert hdr.get("X-Origin-Bytes") == "4000"
                assert hdr.get("X-Cache-Commit") == "skipped-evicted"
                assert body == oracle1[1000:5000]
                assert await _cache_entries(session, cache) == []

    _run(main())


def test_delete_during_partial_hit_patch_returns_mixed_range_correctly():
    """e1 [0,3999] cached; request [0,9999] is parked at origin for [4000,9999];
    DELETE the whole file; release.

    The 206 must contain the 4000 *cached-before-delete* bytes plus the 6000
    verified origin bytes - not zero fill - and must not write anything back.
    """

    async def main():
        async with stack() as (origin, cache, state):
            async with aiohttp.ClientSession() as session:
                v1 = (await _versions(session, origin))[0]
                e1, size = v1["etag"], v1["size"]
                oracle = await _oracle(session, origin)

                status, hdr, body = await _cache_get(
                    session, cache, "bytes=0-3999", e1
                )
                assert status == 206 and body == oracle[0:4000]

                await _arm_hold(session, origin)
                get_task = asyncio.create_task(
                    _cache_get(session, cache, "bytes=0-9999", e1)
                )
                await _wait_held(state)

                async with session.delete(
                    f"{cache}/admin/cache/clip.mp4"
                ) as r:
                    removed = (await r.json())["removed_keys"]
                assert removed == 1
                await _release(session, origin)

                status, hdr, body = await asyncio.wait_for(get_task, 10)
                assert status == 206
                assert hdr.get("Content-Range") == f"bytes 0-9999/{size}"
                assert hdr.get("X-Cache-Status") == "PARTIAL"
                assert hdr.get("X-Cached-Requested-Bytes") == "4000"
                assert hdr.get("X-Origin-Requests") == "1"
                assert hdr.get("X-Origin-Bytes") == "6000"
                assert hdr.get("X-Cache-Commit") == "skipped-evicted"
                assert body == oracle[0:10000]
                assert len(body) == 10000
                # Explicitly: no embedded zero bytes from the evicted buffer.
                assert body[4000:5000] != b"\x00" * 1000

                assert await _cache_entries(session, cache) == []

                # Cold again for the full window.
                status, hdr, body = await _cache_get(
                    session, cache, "bytes=0-9999", e1
                )
                assert status == 206
                assert hdr.get("X-Cache-Status") == "MISS"
                assert hdr.get("X-Origin-Requests") == "1"
                assert hdr.get("X-Origin-Bytes") == "10000"
                assert body == oracle[0:10000]

    _run(main())


def test_single_etag_evict_keeps_other_version_hitting():
    async def main():
        async with stack() as (origin, cache, state):
            async with aiohttp.ClientSession() as session:
                versions = await _versions(session, origin)
                v1, v2 = versions[0], versions[1]
                e1, e2 = v1["etag"], v2["etag"]

                oracle1 = await _oracle(session, origin)
                await session.post(
                    f"{origin}/control/version/clip.mp4", json={"version": "v2"}
                )
                oracle2 = await _oracle(session, origin)

                # Cache [4000,4999] under e2, then [0,3999] under e1.
                status, _h, body = await _cache_get(
                    session, cache, "bytes=4000-4999", e2
                )
                assert status == 206 and body == oracle2[4000:5000]
                await session.post(
                    f"{origin}/control/version/clip.mp4", json={"version": "v1"}
                )
                status, _h, body = await _cache_get(
                    session, cache, "bytes=0-3999", e1
                )
                assert status == 206 and body == oracle1[0:4000]

                # Park an e1 backfill for [4000,9999] at the origin.
                await _arm_hold(session, origin)
                get_task = asyncio.create_task(
                    _cache_get(session, cache, "bytes=0-9999", e1)
                )
                await _wait_held(state)

                # Evict *only* e1. e2 must remain untouched and hitting.
                async with session.delete(
                    f"{cache}/admin/cache/clip.mp4?etag={e1}"
                ) as r:
                    removed = (await r.json())["removed_keys"]
                assert removed == 1
                await _release(session, origin)

                status, hdr, body = await asyncio.wait_for(get_task, 10)
                assert status == 206
                assert hdr.get("X-Cache-Commit") == "skipped-evicted"
                assert hdr.get("X-Cache-Status") == "PARTIAL"
                assert body == oracle1[0:10000]

                entries = await _cache_entries(session, cache)
                assert all(entry["etag"] != e1 for entry in entries), entries
                assert [entry for entry in entries if entry["etag"] == e2]

                # Other version still hits in full, zero origin traffic.
                status, hdr, body = await _cache_get(
                    session, cache, "bytes=4000-4999", e2
                )
                assert status == 206
                assert hdr.get("X-Cache-Status") == "HIT"
                assert hdr.get("X-Origin-Requests") == "0"
                assert body == oracle2[4000:5000]

    _run(main())
