"""Sparse byte cache keyed by ``(file name, strong ETag)``.

Each :class:`CacheEntry` holds a contiguous backing ``bytearray`` once the
total object size is known (learned from a verified ``Content-Range``) plus
the sorted, merged inclusive extents that have been committed.

Commit is all-or-nothing from the caller's perspective: the cache API only
calls :meth:`CacheStore.commit` after *every* origin segment of a request has
passed strict verification, so a failed/aborted backfill never mutates an
entry.  Per-key asyncio locks serialise whole request operations so readers
never observe a half-committed patch.
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field

from .interval import interval_length, merge_extents


@dataclass
class CacheEntry:
    file: str
    etag: str
    total_size: int | None = None
    extents: list[tuple[int, int]] = field(default_factory=list)
    buffer: bytearray | None = None
    committed_segments: int = 0
    committed_bytes: int = 0

    @property
    def covered_bytes(self) -> int:
        return sum(interval_length(e) for e in self.extents)

    @property
    def complete(self) -> bool:
        return (
            self.total_size is not None
            and bool(self.extents)
            and self.extents == [(0, self.total_size - 1)]
        )

    def snapshot(self) -> dict:
        return {
            "file": self.file,
            "etag": self.etag,
            "total_size": self.total_size,
            "covered_bytes": self.covered_bytes,
            "complete": self.complete,
            "extents": [[lo, hi] for lo, hi in self.extents],
            "committed_segments": self.committed_segments,
            "committed_bytes": self.committed_bytes,
        }


class CacheStore:
    def __init__(self) -> None:
        self._entries: dict[tuple[str, str], CacheEntry] = {}
        self._locks: dict[tuple[str, str], asyncio.Lock] = {}

    def key(self, file: str, etag: str) -> tuple[str, str]:
        return file, etag

    def lock_for(self, file: str, etag: str) -> asyncio.Lock:
        key = self.key(file, etag)
        lock = self._locks.get(key)
        if lock is None:
            lock = asyncio.Lock()
            self._locks[key] = lock
        return lock

    def get(self, file: str, etag: str) -> CacheEntry | None:
        return self._entries.get(self.key(file, etag))

    def get_or_create(self, file: str, etag: str) -> CacheEntry:
        entry = self._entries.get(self.key(file, etag))
        if entry is None:
            entry = CacheEntry(file=file, etag=etag)
            self._entries[self.key(file, etag)] = entry
        return entry

    def commit_segment(
        self,
        file: str,
        etag: str,
        lo: int,
        hi: int,
        data: bytes,
        total_size: int,
    ) -> CacheEntry:
        """Commit one verified segment into the entry.

        The caller is responsible for committing a whole request's segments
        together (see :meth:`commit_all`); this low-level method is used by
        :meth:`commit_all` only.
        """
        expected_len = hi - lo + 1
        if len(data) != expected_len:
            raise ValueError(
                f"refusing to commit segment {lo}-{hi}: "
                f"body length {len(data)} != {expected_len}"
            )
        if total_size <= hi:
            raise ValueError(
                f"refusing to commit segment {lo}-{hi}: total {total_size} "
                "does not cover the interval"
            )

        entry = self.get_or_create(file, etag)
        if entry.total_size is None:
            entry.total_size = total_size
            entry.buffer = bytearray(total_size)
        elif entry.total_size != total_size:
            raise ValueError(
                f"total size changed for key {(file, etag)}: "
                f"{entry.total_size} -> {total_size}"
            )
        assert entry.buffer is not None
        entry.buffer[lo : hi + 1] = data
        entry.extents = merge_extents([*entry.extents, (lo, hi)])
        entry.committed_segments += 1
        entry.committed_bytes += len(data)
        return entry

    def commit_all(
        self,
        file: str,
        etag: str,
        segments: list[tuple[int, int, bytes, int]],
    ) -> CacheEntry:
        """Atomically commit a list of verified ``(lo, hi, data, total)``.

        Every segment is validated before any byte is written, so a bad
        segment raises and leaves the existing entry untouched.
        """
        # Validate everything first.
        for lo, hi, data, total in segments:
            if len(data) != hi - lo + 1:
                raise ValueError("segment length mismatch during commit")
            if total <= hi:
                raise ValueError("segment outside declared total")
        existing = self.get(file, etag)
        if existing is not None and existing.total_size is not None:
            for _lo, _hi, _data, total in segments:
                if total != existing.total_size:
                    raise ValueError("inconsistent Content-Range total")

        entry = self.get_or_create(file, etag)
        for lo, hi, data, total in segments:
            self.commit_segment(file, etag, lo, hi, data, total)
        return entry

    def slice(self, file: str, etag: str, lo: int, hi: int) -> bytes:
        entry = self.get(file, etag)
        if entry is None or entry.buffer is None:
            raise KeyError(f"cache miss for {(file, etag)}")
        return bytes(entry.buffer[lo : hi + 1])

    def evict(self, file: str, etag: str | None = None) -> int:
        """Evict one key or every ETag of a file. Returns removed count."""
        if etag is not None:
            removed = 1 if self._entries.pop(self.key(file, etag), None) else 0
            self._locks.pop(self.key(file, etag), None)
            return removed
        keys = [k for k in self._entries if k[0] == file]
        for key in keys:
            self._entries.pop(key, None)
            self._locks.pop(key, None)
        return len(keys)

    def clear(self) -> None:
        self._entries.clear()
        self._locks.clear()

    def entries_snapshot(self) -> list[dict]:
        return [entry.snapshot() for entry in self._entries.values()]
