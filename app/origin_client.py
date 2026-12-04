"""Strict origin segment client.

Every backfill segment is a single closed-interval ``Range`` request that
**must** come back as ``206 Partial Content``.  The response is then checked
against three independent expectations:

1. ``ETag`` equals the strong ETag the client pinned on the cache request
   (this is what detects a same-named file version swap between segments);
2. ``Content-Range`` exactly echoes the requested ``lo-hi`` and a consistent
   total size;
3. the actually received body length equals ``hi - lo + 1``.

Any mismatch raises :class:`SegmentVerificationError`; the cache API treats
that as a whole-request failure and commits nothing.
"""

from __future__ import annotations

from dataclasses import dataclass

import aiohttp

from .interval import canonical_etag, parse_content_range


class OriginFetchError(Exception):
    """Base class for origin communication / verification failures."""

    def __init__(self, reason: str, detail: dict | None = None) -> None:
        super().__init__(reason)
        self.reason = reason
        self.detail = detail or {}


class OriginNetworkError(OriginFetchError):
    pass


class SegmentVerificationError(OriginFetchError):
    pass


@dataclass(frozen=True)
class SegmentResult:
    file: str
    lo: int
    hi: int
    total_size: int
    etag: str
    data: bytes
    status: int = 206

    @property
    def received_bytes(self) -> int:
        return len(self.data)


class OriginClient:
    def __init__(
        self,
        base_url: str,
        *,
        timeout_seconds: float = 30.0,
        session: aiohttp.ClientSession | None = None,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self._timeout = aiohttp.ClientTimeout(total=timeout_seconds)
        self._session = session
        self._owns_session = session is None

    @property
    def session(self) -> aiohttp.ClientSession:
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession(timeout=self._timeout)
            self._owns_session = True
        return self._session

    async def aclose(self) -> None:
        if self._owns_session and self._session is not None and not self._session.closed:
            await self._session.close()
        self._session = None

    async def fetch_segment(
        self,
        file: str,
        lo: int,
        hi: int,
        expected_etag: str,
        expected_total: int | None = None,
    ) -> SegmentResult:
        """Fetch and verify one closed range.

        Raises :class:`OriginFetchError` with a machine-readable ``reason`` on
        any transport failure or verification mismatch.
        """
        if lo > hi:
            raise SegmentVerificationError(
                "invalid_range", {"lo": lo, "hi": hi}
            )
        url = f"{self.base_url}/files/{file}/raw"
        headers = {"Range": f"bytes={lo}-{hi}"}
        expected_len = hi - lo + 1

        try:
            async with self.session.get(url, headers=headers) as response:
                status = response.status
                # Keep the CIMultiDict proxy: aiohttp's client parser may
                # normalise header casing (e.g. ``ETag`` -> ``Etag``), and
                # case-insensitive ``.get`` is what makes verification robust.
                response_headers = response.headers
                data = await response.read()
        except aiohttp.ClientError as exc:  # connection reset, timeout, ...
            raise OriginNetworkError(
                "origin_network_error",
                {"error": type(exc).__name__, "message": str(exc)},
            ) from exc

        received = len(data)
        detail_base = {
            "file": file,
            "range": f"bytes={lo}-{hi}",
            "requested_length": expected_len,
            "received_bytes": received,
            "origin_status": status,
        }

        # 1) Every segment backfill must be HTTP 206.
        if status != 206:
            raise SegmentVerificationError(
                f"unexpected_status_{status}",
                {
                    **detail_base,
                    "expected_status": 206,
                    "response_body_preview": data[:200].decode(
                        "utf-8", errors="replace"
                    ),
                },
            )

        # 2) Content-Range must exactly match the requested closed interval.
        content_range = response_headers.get("Content-Range")
        parsed_cr = parse_content_range(content_range)
        if parsed_cr is None:
            raise SegmentVerificationError(
                "content_range_missing_or_malformed",
                {**detail_base, "content_range": content_range},
            )
        cr_lo, cr_hi, cr_total = parsed_cr
        if cr_lo != lo or cr_hi != hi:
            raise SegmentVerificationError(
                "content_range_mismatch",
                {
                    **detail_base,
                    "expected_content_range": f"bytes {lo}-{hi}",
                    "actual_content_range": content_range,
                },
            )
        if cr_total is None:
            raise SegmentVerificationError(
                "content_range_total_unknown",
                {**detail_base, "content_range": content_range},
            )
        if cr_total <= hi:
            raise SegmentVerificationError(
                "content_range_total_invalid",
                {**detail_base, "content_range": content_range},
            )
        if expected_total is not None and cr_total != expected_total:
            raise SegmentVerificationError(
                "content_range_total_mismatch",
                {
                    **detail_base,
                    "expected_total": expected_total,
                    "actual_total": cr_total,
                },
            )

        # 3) Strong ETag must identify exactly the pinned version.
        raw_etag = response_headers.get("ETag")
        try:
            actual_etag = canonical_etag(raw_etag)
            wanted_etag = canonical_etag(expected_etag)
        except ValueError as exc:
            raise SegmentVerificationError(
                "etag_weak_or_malformed",
                {**detail_base, "actual_etag": raw_etag, "error": str(exc)},
            ) from exc
        if actual_etag is None:
            raise SegmentVerificationError(
                "etag_missing", {**detail_base}
            )
        if actual_etag != wanted_etag:
            raise SegmentVerificationError(
                "etag_mismatch",
                {
                    **detail_base,
                    "expected_etag": wanted_etag,
                    "actual_etag": actual_etag,
                },
            )

        # 4) Actually received body length must equal the interval length.
        if received != expected_len:
            raise SegmentVerificationError(
                "body_length_mismatch",
                {**detail_base},
            )

        return SegmentResult(
            file=file,
            lo=lo,
            hi=hi,
            total_size=cr_total,
            etag=actual_etag,
            data=data,
            status=status,
        )
