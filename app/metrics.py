"""Process-wide counters for the cache API."""

from __future__ import annotations

import time
from dataclasses import dataclass, field


@dataclass
class Metrics:
    started_at: float = field(default_factory=time.time)
    #: Cache GET requests (protocol-valid ones).
    requests: int = 0
    #: Requests answered entirely from cached bytes (zero origin calls).
    full_hits: int = 0
    #: Requests where part of the interval was already cached.
    partial_hits: int = 0
    #: Requests with no cached byte inside the requested interval.
    misses: int = 0
    #: Requests that failed during backfill / verification.
    backfill_errors: int = 0
    #: Actual HTTP requests sent to the origin by this cache process.
    origin_requests: int = 0
    #: Total response body bytes received from the origin.
    origin_bytes: int = 0
    #: Bytes of client response bodies served by the cache.
    client_bytes_served: int = 0
    #: Bytes that would have been fetched without the sparse cache
    #: (requested interval bytes), used for savings reporting.
    client_requested_bytes: int = 0

    def record_success(
        self,
        status: str,
        origin_requests: int,
        origin_bytes: int,
        client_bytes: int,
        requested_bytes: int,
    ) -> None:
        self.requests += 1
        self.client_bytes_served += client_bytes
        self.client_requested_bytes += requested_bytes
        self.origin_requests += origin_requests
        self.origin_bytes += origin_bytes
        if status == "HIT":
            self.full_hits += 1
        elif status == "PARTIAL":
            self.partial_hits += 1
        else:
            self.misses += 1

    def record_error(self, origin_requests: int, origin_bytes: int) -> None:
        self.requests += 1
        self.backfill_errors += 1
        self.origin_requests += origin_requests
        self.origin_bytes += origin_bytes

    def reset(self) -> None:
        self.started_at = time.time()
        for name in (
            "requests",
            "full_hits",
            "partial_hits",
            "misses",
            "backfill_errors",
            "origin_requests",
            "origin_bytes",
            "client_bytes_served",
            "client_requested_bytes",
        ):
            setattr(self, name, 0)

    def snapshot(self) -> dict:
        savings = 0
        if self.client_requested_bytes:
            savings = round(
                100.0
                * (self.client_requested_bytes - self.origin_bytes)
                / self.client_requested_bytes,
                2,
            )
        return {
            "uptime_seconds": round(time.time() - self.started_at, 1),
            "requests": self.requests,
            "full_hits": self.full_hits,
            "partial_hits": self.partial_hits,
            "misses": self.misses,
            "backfill_errors": self.backfill_errors,
            "origin_requests_total": self.origin_requests,
            "origin_bytes_total": self.origin_bytes,
            "client_bytes_served": self.client_bytes_served,
            "client_requested_bytes": self.client_requested_bytes,
            "origin_traffic_saved_percent": max(savings, 0.0),
        }
