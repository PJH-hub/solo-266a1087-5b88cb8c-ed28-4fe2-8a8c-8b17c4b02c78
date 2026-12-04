"""Pure interval / ETag helpers for the sparse range cache.

All intervals are inclusive closed byte ranges ``[lo, hi]`` (the HTTP
``bytes=lo-hi`` form required by the task).  Keeping this module free of
aiohttp makes the planning logic trivially unit-testable.
"""

from __future__ import annotations

import re
from dataclasses import dataclass

#: A single closed interval only: ``bytes=123-456`` (optional whitespace).
CLOSED_RANGE_RE = re.compile(
    r"^bytes\s*=\s*(\d+)\s*-\s*(\d+)$", re.IGNORECASE
)

#: Strict ``Content-Range: bytes lo-hi/total`` (total may be ``*``).
CONTENT_RANGE_RE = re.compile(
    r"^bytes\s+(\d+)-(\d+)/(\d+|\*)$", re.IGNORECASE
)


def parse_closed_range(header: str | None) -> tuple[int, int] | None:
    """Parse one closed ``bytes=lo-hi`` Range header.

    Returns ``None`` for anything that is not exactly one closed interval
    (open-ended ``bytes=lo-``, suffix ``bytes=-hi``, multi-range lists and
    garbage are all rejected by the caller as a 400).
    """
    if not header:
        return None
    match = CLOSED_RANGE_RE.fullmatch(header.strip())
    if match is None:
        return None
    lo, hi = int(match.group(1)), int(match.group(2))
    if lo > hi:
        return None
    return lo, hi


def parse_content_range(header: str | None) -> tuple[int, int, int | None] | None:
    """Parse a ``Content-Range`` header into ``(lo, hi, total)``.

    ``total`` is ``None`` when the header uses ``*``.
    """
    if not header:
        return None
    match = CONTENT_RANGE_RE.fullmatch(header.strip())
    if match is None:
        return None
    lo, hi = int(match.group(1)), int(match.group(2))
    total_raw = match.group(3)
    total = None if total_raw == "*" else int(total_raw)
    return lo, hi, total


def canonical_etag(value: str | None) -> str | None:
    """Normalise a strong ETag to its canonical quoted form.

    Bare validators (``abc123``) are wrapped in quotes.  Weak validators
    (``W/"abc"``) are rejected: byte-identity caching requires a strong
    validator.
    """
    if value is None:
        return None
    text = value.strip()
    if not text:
        return None
    if text[:2].upper() == "W/":
        raise ValueError(f"weak ETag is not allowed for byte caching: {value!r}")
    if len(text) >= 2 and text[0] == '"' and text[-1] == '"':
        return text
    # Some clients send the validator without quotes (e.g. a hex hash).
    return f'"{text}"'


def interval_length(interval: tuple[int, int]) -> int:
    lo, hi = interval
    return hi - lo + 1


def intersect_extents(
    extents: list[tuple[int, int]], lo: int, hi: int
) -> list[tuple[int, int]]:
    """Return the parts of ``extents`` covered inside ``[lo, hi]``."""
    covered: list[tuple[int, int]] = []
    for a, b in extents:
        if b < lo:
            continue
        if a > hi:
            break
        covered.append((max(a, lo), min(b, hi)))
    return covered


def missing_runs(
    extents: list[tuple[int, int]], lo: int, hi: int
) -> list[tuple[int, int]]:
    """Maximal uncovered closed runs inside the requested ``[lo, hi]``.

    ``extents`` must be sorted and merged (see :func:`merge_extents`).
    """
    runs: list[tuple[int, int]] = []
    cursor = lo
    for a, b in extents:
        if b < cursor:
            continue
        if a > hi:
            break
        if a > cursor:
            runs.append((cursor, min(a - 1, hi)))
        cursor = max(cursor, b + 1)
        if cursor > hi:
            break
    if cursor <= hi:
        runs.append((cursor, hi))
    return runs


def merge_extents(extents: list[tuple[int, int]]) -> list[tuple[int, int]]:
    """Sort and merge overlapping / adjacent inclusive intervals."""
    if not extents:
        return []
    ordered = sorted((int(a), int(b)) for a, b in extents)
    merged: list[tuple[int, int]] = [ordered[0]]
    for a, b in ordered[1:]:
        last_a, last_b = merged[-1]
        if a <= last_b + 1:
            merged[-1] = (last_a, max(last_b, b))
        else:
            merged.append((a, b))
    return merged


@dataclass(frozen=True)
class MergePlan:
    """Result of :func:`plan_merged_fetch`."""

    groups: tuple[tuple[int, int], ...]
    overfetch_bytes: int
    budget: int

    @property
    def origin_request_count(self) -> int:
        return len(self.groups)


def plan_merged_fetch(
    missing: list[tuple[int, int]], budget: int
) -> MergePlan:
    """Coalesce missing runs into origin spans under an overfetch budget.

    A merged span that joins two missing runs also asks the origin for the
    already-cached bytes in the gap between them.  The greedy left-to-right
    merge only joins a neighbouring run when the *cumulative* number of such
    extra cached bytes stays within ``budget``.  The returned
    ``overfetch_bytes`` is therefore always ``<= budget`` (and exactly the
    number of cached bytes that the merged origin responses will re-receive).

    With ``budget=0`` no two runs separated by cached bytes are merged, so the
    plan is identical to one exact range per missing run.
    """
    if budget < 0:
        raise ValueError("merge budget must be non-negative")
    if not missing:
        return MergePlan(groups=(), overfetch_bytes=0, budget=budget)

    groups: list[tuple[int, int]] = []
    overfetch = 0
    group_lo, group_hi = missing[0]

    for next_lo, next_hi in missing[1:]:
        # Bytes strictly between the current group's last missing run and the
        # next missing run; because runs are maximal these bytes are cached.
        gap_bytes = next_lo - group_hi - 1
        if overfetch + gap_bytes <= budget:
            group_hi = next_hi
            overfetch += gap_bytes
        else:
            groups.append((group_lo, group_hi))
            group_lo, group_hi = next_lo, next_hi

    groups.append((group_lo, group_hi))
    return MergePlan(groups=tuple(groups), overfetch_bytes=overfetch, budget=budget)
