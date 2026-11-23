"""Keep private media request URLs out of HTTP client diagnostics."""
from __future__ import annotations

import logging
from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar

_PRIVATE_MEDIA_REQUEST: ContextVar[bool] = ContextVar("qqbot_private_media_request", default=False)
_HTTP_LOGGERS = (
    "httpx", "httpcore.connection", "httpcore.http11", "httpcore.http2", "httpcore.proxy",
    "httpcore.socks", "hpack.hpack", "hpack.table",
)


class _PrivateMediaFilter(logging.Filter):
    """Suppress HTTP records only within an active private media request."""

    def filter(self, record: logging.LogRecord) -> bool:
        """Keep other requests' records eligible for normal logging."""
        return not _PRIVATE_MEDIA_REQUEST.get()


@contextmanager
def private_media_diagnostics() -> Iterator[None]:
    """Isolate request logging without changing shared clients or logger levels."""
    loggers = tuple(logging.getLogger(name) for name in _HTTP_LOGGERS)
    # Each scope owns its filter, so concurrent requests cannot remove each other's filters.
    request_filter = _PrivateMediaFilter()
    for logger in loggers:
        logger.addFilter(request_filter)
    token = _PRIVATE_MEDIA_REQUEST.set(True)
    try:
        yield
    finally:
        _PRIVATE_MEDIA_REQUEST.reset(token)
        for logger in loggers:
            logger.removeFilter(request_filter)
