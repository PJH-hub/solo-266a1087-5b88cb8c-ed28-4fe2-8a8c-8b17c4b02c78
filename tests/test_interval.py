"""Unit tests for the pure interval / ETag planning logic."""

import random

import pytest

from app.interval import (
    canonical_etag,
    merge_extents,
    missing_runs,
    parse_closed_range,
    parse_content_range,
    plan_merged_fetch,
)


@pytest.mark.parametrize(
    "header,expected",
    [
        ("bytes=0-0", (0, 0)),
        ("bytes=1000-2999", (1000, 2999)),
        ("BYTES=0-99", (0, 99)),
        (" bytes=0-99 ", (0, 99)),
        ("bytes = 0 - 99", (0, 99)),
        ("bytes=10-", None),
        ("bytes=-10", None),
        ("bytes=0-10,20-30", None),
        ("bytes=20-10", None),
        ("items=0-10", None),
        (None, None),
        ("", None),
    ],
)
def test_parse_closed_range(header, expected):
    assert parse_closed_range(header) == expected


@pytest.mark.parametrize(
    "header,expected",
    [
        ("bytes 0-1999/120000", (0, 1999, 120000)),
        ("bytes 100-200/*", (100, 200, None)),
        ("bytes 0-1/10", (0, 1, 10)),
        ("bytes=0-1/10", None),
        (None, None),
    ],
)
def test_parse_content_range(header, expected):
    assert parse_content_range(header) == expected


def test_canonical_etag_variants():
    assert canonical_etag('"abc"') == '"abc"'
    assert canonical_etag("abc") == '"abc"'
    assert canonical_etag('  "abc"  ') == '"abc"'
    assert canonical_etag(None) is None
    assert canonical_etag("   ") is None
    with pytest.raises(ValueError):
        canonical_etag('W/"abc"')


def test_missing_runs_basic():
    assert missing_runs([], 0, 9) == [(0, 9)]
    assert missing_runs([(0, 4)], 0, 9) == [(5, 9)]
    assert missing_runs([(0, 9)], 0, 9) == []
    assert missing_runs([(2, 4), (7, 9)], 0, 9) == [(0, 1), (5, 6)]
    # Extents outside / partially overlapping the request.
    assert missing_runs([(100, 200)], 0, 10) == [(0, 10)]
    # Second extent ends at 11, so byte 12 at the request tail is missing.
    assert missing_runs([(0, 5), (8, 11)], 3, 12) == [(6, 7), (12, 12)]
    # Extent (8,20) covers the tail byte 12 entirely -> only the gap is missing.
    assert missing_runs([(0, 5), (8, 20)], 3, 12) == [(6, 7)]


def test_merge_extents_merges_adjacent_and_overlapping():
    assert merge_extents([(10, 20), (0, 5), (5, 10)]) == [(0, 20)]
    assert merge_extents([(0, 1), (5, 6)]) == [(0, 1), (5, 6)]
    assert merge_extents([]) == []


def test_merge_plan_exact_budget_boundary():
    missing = [(0, 999), (2000, 2999)]
    assert plan_merged_fetch(missing, 0).groups == ((0, 999), (2000, 2999))
    assert plan_merged_fetch(missing, 999).groups == (
        (0, 999),
        (2000, 2999),
    )
    plan = plan_merged_fetch(missing, 1000)
    assert plan.groups == ((0, 2999),)
    assert plan.overfetch_bytes == 1000
    assert plan.origin_request_count == 1


def test_merge_plan_empty():
    plan = plan_merged_fetch([], 10)
    assert plan.groups == () and plan.overfetch_bytes == 0


def test_merge_plan_negative_budget_rejected():
    with pytest.raises(ValueError):
        plan_merged_fetch([(0, 1)], -1)


def test_merge_plan_budget_invariant_randomized():
    rng = random.Random(42)
    for _ in range(5000):
        n = rng.randint(1, 10)
        runs = []
        cursor = rng.randint(0, 10)
        for _ in range(n):
            lo = cursor
            hi = lo + rng.randint(0, 300)
            runs.append((lo, hi))
            cursor = hi + rng.randint(1, 800)
        budget = rng.randint(0, 2000)
        plan = plan_merged_fetch(runs, budget)
        # Hard contract: never overfetch more than the request budget.
        assert plan.overfetch_bytes <= budget
        # Groups are sorted, non-overlapping and cover every run (each run is
        # contained in exactly one group span).
        for run in runs:
            assert any(
                g_lo <= run[0] and run[1] <= g_hi for g_lo, g_hi in plan.groups
            )
        # Group spans are ordered and disjoint.
        for (a0, a1), (b0, b1) in zip(plan.groups, plan.groups[1:]):
            assert a1 < b0
