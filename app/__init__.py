"""GSB video-edge caching API.

Aiohttp-based edge cache for a video editing workstation that repeatedly
issues single-segment closed-interval Range requests.  The cache is keyed by
``(file name, strong ETag)`` and backfills missing byte ranges from a local
HTTP origin that can swap same-named file versions or inject failures.
"""

__version__ = "1.0.0"
