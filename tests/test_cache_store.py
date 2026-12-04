"""Unit tests for the sparse cache store's atomic commit semantics."""

import pytest

from app.cache_store import CacheEvictedError, CacheStore


def _seg(lo, hi, fill=b"x", total=100):
    data = (fill * ((hi - lo + 1) // len(fill) + 1))[: hi - lo + 1]
    return lo, hi, data, total


def test_commit_creates_sparse_extents_and_slice():
    store = CacheStore()
    entry = store.commit_all(
        "clip.mp4", '"e1"', [_seg(10, 19, b"A"), _seg(40, 49, b"B")]
    )
    assert entry.total_size == 100
    assert entry.extents == [(10, 19), (40, 49)]
    assert store.slice("clip.mp4", '"e1"', 10, 19) == b"A" * 10
    assert store.slice("clip.mp4", '"e1"', 40, 49) == b"B" * 10
    # Adjacent commit merges extents.
    store.commit_all("clip.mp4", '"e1"', [_seg(20, 39, b"C")])
    assert store.get("clip.mp4", '"e1"').extents == [(10, 49)]


def test_commit_all_validates_before_writing():
    store = CacheStore()
    store.commit_all("f", '"e"', [(0, 9, b"x" * 10, 100)])
    before = store.get("f", '"e"').extents
    assert before == [(0, 9)]
    # Second segment has a wrong body length -> whole commit rejected.
    good = (20, 29, b"c" * 10, 100)
    bad = (50, 59, b"short", 100)  # 5 bytes for a 10-byte interval
    with pytest.raises(ValueError):
        store.commit_all("f", '"e"', [good, bad])
    # Nothing from the failed batch was committed.
    entry = store.get("f", '"e"')
    assert entry.extents == [(0, 9)]
    assert store.slice("f", '"e"', 0, 9) == b"x" * 10
    # A valid follow-up commit still works (cache remains usable).
    store.commit_all("f", '"e"', [good])
    assert store.get("f", '"e"').extents == [(0, 9), (20, 29)]
    assert store.slice("f", '"e"', 20, 29) == b"c" * 10


def test_total_size_conflict_rejected():
    store = CacheStore()
    store.commit_all("f", '"e"', [_seg(0, 9, total=100)])
    with pytest.raises(ValueError):
        store.commit_all("f", '"e"', [_seg(10, 19, total=200)])
    assert store.get("f", '"e"').total_size == 100


def test_keys_are_file_and_etag_specific():
    store = CacheStore()
    store.commit_all("clip.mp4", '"e1"', [(0, 9, b"V" * 10, 100)])
    store.commit_all("clip.mp4", '"e2"', [(0, 9, b"W" * 10, 100)])
    store.commit_all("other.mp4", '"e1"', [(0, 9, b"O" * 10, 100)])
    assert store.slice("clip.mp4", '"e1"', 0, 9) == b"V" * 10
    assert store.slice("clip.mp4", '"e2"', 0, 9) == b"W" * 10
    assert store.slice("other.mp4", '"e1"', 0, 9) == b"O" * 10
    assert store.evict("clip.mp4", '"e1"') == 1
    assert store.get("clip.mp4", '"e1"') is None
    assert store.get("clip.mp4", '"e2"') is not None
    assert store.evict("clip.mp4") == 1
    remaining = store.entries_snapshot()
    assert [e["file"] for e in remaining] == ["other.mp4"]
    store.clear()
    assert store.entries_snapshot() == []


def test_evict_missing_returns_zero():
    assert CacheStore().evict("nope") == 0


def test_commit_rejected_after_evict_of_same_key():
    store = CacheStore()
    store.commit_all("f", '"e1"', [(0, 9, b"A" * 10, 100)])
    token = store.generation("f", '"e1"')
    store.evict("f", '"e1"')
    with pytest.raises(CacheEvictedError):
        store.commit_all("f", '"e1"', [(20, 29, b"B" * 10, 100)], token=token)
    assert store.get("f", '"e1"') is None


def test_evict_tombstone_applies_to_never_cached_key():
    store = CacheStore()
    token = store.generation("f", '"e1"')  # captured before first fetch
    store.evict("f", '"e1"')  # no entry exists yet; tombstone must still apply
    with pytest.raises(CacheEvictedError):
        store.commit_all("f", '"e1"', [(0, 9, b"A" * 10, 100)], token=token)
    assert store.get("f", '"e1"') is None


def test_file_wide_evict_blocks_every_etag_but_not_other_files():
    store = CacheStore()
    store.commit_all("f", '"e1"', [(0, 9, b"A" * 10, 100)])
    token1 = store.generation("f", '"e1"')
    token2 = store.generation("f", '"e2"')
    token_other = store.generation("g", '"e1"')
    store.evict("f")  # whole file, including keys with no entry
    with pytest.raises(CacheEvictedError):
        store.commit_all("f", '"e1"', [(20, 29, b"B" * 10, 100)], token=token1)
    with pytest.raises(CacheEvictedError):
        store.commit_all("f", '"e2"', [(0, 9, b"C" * 10, 100)], token=token2)
    # A different file's captured token is unaffected.
    store.commit_all("g", '"e1"', [(0, 9, b"D" * 10, 100)], token=token_other)
    assert store.get("g", '"e1"') is not None


def test_single_key_evict_does_not_block_other_etag_commit():
    store = CacheStore()
    store.commit_all("f", '"e1"', [(0, 9, b"A" * 10, 100)])
    token2 = store.generation("f", '"e2"')
    store.evict("f", '"e1"')
    # e2's in-flight backfill may still commit; only e1 was cleared.
    store.commit_all("f", '"e2"', [(0, 9, b"B" * 10, 100)], token=token2)
    assert store.get("f", '"e2"') is not None
    assert store.get("f", '"e1"') is None


def test_clear_tombstones_inflight_commits():
    store = CacheStore()
    token = store.generation("f", '"e1"')
    store.clear()
    with pytest.raises(CacheEvictedError):
        store.commit_all("f", '"e1"', [(0, 9, b"A" * 10, 100)], token=token)
    assert store.entries_snapshot() == []


def test_evict_keeps_lock_identity_for_inflight_request():
    store = CacheStore()
    lock = store.lock_for("f", '"e1"')
    store.evict("f", '"e1"')
    assert store.lock_for("f", '"e1"') is lock


def test_read_covered_snapshots_only_intersecting_extents():
    store = CacheStore()
    store.commit_all(
        "f", '"e1"', [_seg(10, 19, b"A"), _seg(40, 49, b"B")]
    )
    total, chunks = store.read_covered("f", '"e1"', 15, 45)
    assert total == 100
    assert [(a, b, data[:1]) for a, b, data in chunks] == [
        (15, 19, b"A"),
        (40, 45, b"B"),
    ]
    assert store.read_covered("f", '"missing"', 15, 45) == (None, [])
