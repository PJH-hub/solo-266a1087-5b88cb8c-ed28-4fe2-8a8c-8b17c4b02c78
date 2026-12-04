"""Unit tests for response assembly from cached snapshots + origin bytes."""

import pytest

from app.cache_api import _assemble_range


def test_cached_only_range():
    chunks = [(0, 9, b"A" * 10), (10, 29, b"B" * 20)]
    assert _assemble_range(0, 29, chunks, []) == b"A" * 10 + b"B" * 20
    # A cached range with an uncovered hole is a bug, not zero fill.
    with pytest.raises(ValueError):
        _assemble_range(0, 29, [(0, 9, b"A" * 10), (20, 29, b"B" * 10)], [])


def test_fetched_only_range():
    fetched = [(0, 9, b"Z" * 10, 100)]
    assert _assemble_range(0, 9, [], fetched) == b"Z" * 10


def test_cached_prefix_plus_fetched_suffix():
    chunks = [(0, 3999, b"A" * 4000)]
    fetched = [(4000, 9999, b"B" * 6000, 60_000)]
    body = _assemble_range(0, 9999, chunks, fetched)
    assert body == b"A" * 4000 + b"B" * 6000
    assert len(body) == 10_000


def test_merged_fetch_redundantly_covers_cached_gap():
    """A merge span [3000,6999] re-fetches the cached [4000,4999] gap.

    Overlapping pieces are wholly from the *same* pinned version, so either
    source yields identical bytes; the important property is that assembly
    fully covers the window with length 4000 and raises no gap error.
    """
    chunks = [(4000, 4999, b"C" * 1000)]
    fetched = [(3000, 6999, b"F" * 4000, 60_000)]
    body = _assemble_range(3000, 6999, chunks, fetched)
    assert len(body) == 4000
    assert body[0:1000] == b"F" * 1000
    assert body[1000:2000] in (b"C" * 1000, b"F" * 1000)
    assert body[2000:4000] == b"F" * 2000


def test_window_trims_both_sides():
    chunks = [(0, 999, b"A" * 1000)]
    fetched = [(1000, 1999, b"B" * 1000, 10_000)]
    assert _assemble_range(100, 1099, chunks, fetched) == b"A" * 900 + b"B" * 100


def test_gap_raises_instead_of_zero_filling():
    chunks = [(0, 399, b"A" * 400)]
    with pytest.raises(ValueError):
        _assemble_range(0, 800, chunks, [])
