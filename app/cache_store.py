"""Sparse byte cache keyed by ``(file name, strong ETag)``.

Each :class:`CacheEntry` holds a contiguous backing ``bytearray`` once the
total object size is known (learned from a verified ``Content-Range``) plus
the sorted, merged inclusive extents that have been committed.

Commit is all-or-nothing from the caller's perspective: the cache API only
calls :meth:`CacheStore.commit_all` after *every* origin segment of a request
has passed strict verification, so a failed/aborted backfill never mutates an
entry.  Per-key asyncio locks serialise whole request operations so readers
never observe a half-committed patch.

Eviction is *tombstoning*, not just deletion
--------------------------------------------

``DELETE /admin/cache/{file}`` may run while a backfill for the same key is
still fetching from the origin.  Deleting the dict entry alone is not enough:
a request that started before the delete would later re-create the entry and
resurrect the cleared bytes (and, worse, would read zero-filled positions for
the bytes it believed were cached).  Every request therefore captures a
:meth:`CacheStore.generation` token before it plans its backfill and passes it
to :meth:`CacheStore.commit_all`; eviction bumps the token even when no entry
exists yet (a first-origin fetch).  A stale token makes commit a no-op (the
caller raises :class:`CacheEvictedError`) while the in-flight request can still
serve its verified bytes from the entry snapshot it already holds.

Scope of a tombstone:

* ``evict(file, etag)`` bumps only that key's epoch - other versions of the
  same file keep committing and hitting normally;
* ``evict(file)`` bumps the file epoch, covering every ETag of the file,
  including first fetches for keys that never had an entry;
* ``clear()`` bumps a global epoch.

Locks are deliberately *not* removed on eviction: removing a lock that an
in-flight request still holds would let a new request create a second lock and
run concurrently with the old one.
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field

from .interval import interval_length, intersect_extents, merge_extents


class CacheEvictedError(Exception):
    """Raised when a backfill tries to commit after its scope was cleared."""

    def __init__(self, file: str, etag: str) -> None:
        super().__init__(
            f"cache key {(file, etag)} was evicted while its backfill was in "
            "flight; commit skipped"
        )
        self.file = file
        self.etag = etag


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
        # Eviction epochs.  A request captures the triple before planning and
        # the commit is rejected if any component changed meanwhile.
        self._file_epochs: dict[str, int] = {}
        self._key_epochs: dict[tuple[str, str], int] = {}
        self._global_epoch: int = 0

    def key(self, file: str, etag: str) -> tuple[str, str]:
        return file, etag

    def lock_for(self, file: str, etag: str) -> asyncio.Lock:
        key = self.key(file, etag)
        lock = self._locks.get(key)
        if lock is None:
            lock = asyncio.Lock()
            self._locks[key] = lock
        return lock

    # ------------------------------------------------------------------
    # Eviction generations
    # ------------------------------------------------------------------
    def generation(self, file: str, etag: str) -> tuple[int, int, int]:
        """Token describing the current eviction state of one key."""
        return (
            self._global_epoch,
            self._file_epochs.get(file, 0),
            self._key_epochs.get(self.key(file, etag), 0),
        )

    def is_current(self, file: str, etag: str, token: tuple[int, int, int]) -> bool:
        return self.generation(file, etag) == token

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
        *,
        token: tuple[int, int, int] | None = None,
    ) -> CacheEntry:
        """Atomically commit a list of verified ``(lo, hi, data, total)``.

        Every segment is validated before any byte is written, so a bad
        segment raises and leaves the existing entry untouched.

        ``token`` is the :meth:`generation` value captured before the backfill
        started.  If the key (or its file, or the whole cache) was evicted
        while the request was fetching from origin, the commit is refused with
        :class:`CacheEvictedError` and *nothing* is written - the cleared
        cache stays cleared and the next request is a cold miss.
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

        if token is not None and not self.is_current(file, etag, token):
            raise CacheEvictedError(file, etag)

        entry = self.get_or_create(file, etag)
        for lo, hi, data, total in segments:
            self.commit_segment(file, etag, lo, hi, data, total)
        return entry

    def slice(self, file: str, etag: str, lo: int, hi: int) -> bytes:
        entry = self.get(file, etag)
        if entry is None or entry.buffer is None:
            raise KeyError(f"cache miss for {(file, etag)}")
        return bytes(entry.buffer[lo : hi + 1])

    def read_covered(
        self, file: str, etag: str, lo: int, hi: int
    ) -> tuple[int | None, list[tuple[int, int, bytes]]]:
        """Snapshot the cached ``(total_size, chunks overlapping [lo, hi])``.

        Returns ``(None, [])`` when no entry (or no buffer) exists.  Callers
        use this to build a response *before* going to origin, so a concurrent
        eviction cannot turn already-planned cached bytes into zero fill.
        """
        entry = self.get(file, etag)
        if entry is None or entry.buffer is None:
            return None, []
        chunks = [
            (a, b, bytes(entry.buffer[a : b + 1]))
            for a, b in intersect_extents(entry.extents, lo, hi)
        ]
        return entry.total_size, chunks

    def evict(self, file: str, etag: str | None = None) -> int:
        """Evict one key or every ETag of a file. Returns removed count.

        Tombstones are always written, even when no entry exists yet, so a
        first-ever fetch that is already in flight cannot materialise the
        cache after the delete returns.
        """
        if etag is not None:
            key = self.key(file, etag)
            self._key_epochs[key] = self._key_epochs.get(key, 0) + 1
            removed = 1 if self._entries.pop(key, None) else 0
            # Keep the lock: an in-flight request may still hold it, and a
            # fresh lock object would break mutual exclusion with that request.
            return removed
        self._file_epochs[file] = self._file_epochs.get(file, 0) + 1
        keys = [k for k in self._entries if k[0] == file]
        for key in keys:
            self._entries.pop(key, None)
        return len(keys)

    def clear(self) -> None:
        self._global_epoch += 1
        self._entries.clear()
        # Locks are kept for the same reason as in :meth:`evict`.

    def entries_snapshot(self) -> list[dict]:
        return [entry.snapshot() for entry in self._entries.values()]
