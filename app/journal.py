"""What the Logs page shows, written through Python's own logging.

``journal()`` can be called from anywhere, threads included: it never waits and
never fails, and the console gets the same line. Errors logged the usual way
(``logger.error``) reach the page on their own, see :class:`JournalHandler`.
"""
from __future__ import annotations

import logging
import threading
import time
from collections.abc import Hashable
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from app.services.log_service import LogService

#: Areas of the Logs page.
AREAS = ("cache", "cart", "monitor", "settings", "integrations", "players", "system")

#: ``extra`` of an error that stays in the console: the journal tells it better elsewhere.
CONSOLE_ONLY = {"journal": False}

_LEVELS = {"info": logging.INFO, "warning": logging.WARNING, "error": logging.ERROR}
# The same error comes back in the page after this long, not at every new try.
_ERROR_QUIET_SECONDS = 3600
_MAX_REMEMBERED = 2000

# Area of the errors, by the logger they come from. The rest goes to "system".
_AREA_OF_LOGGER = {
    "app.services.cache_service": "cache",
    "app.services.epg_service": "cache",
    "app.services.cart_service": "cart",
    "app.services.monitor_service": "monitor",
    "app.routes.monitor_api": "monitor",
    "app.services.category_service": "settings",
    "app.services.config_service": "settings",
    "app.services.jellyfin_service": "integrations",
    "app.services.notification_service": "integrations",
    "app.services.tmdb_service": "integrations",
    "app.services.telegram_bot_service": "integrations",
    "app.services.webhook_service": "integrations",
    "app.services.stream_service": "players",
    "app.routes.player_api": "players",
    "app.routes.xtream_merged": "players",
    "app.routes.xtream_source": "players",
}

_logger = logging.getLogger(__name__)
_logger.setLevel(logging.INFO)


class _Repeats:
    """Remembers what was written lately."""

    def __init__(self) -> None:
        self._seen: dict[Hashable, float] = {}
        self._lock = threading.Lock()

    def is_repeat(self, key: Hashable, seconds: float, *, extend: bool) -> bool:
        """Whether *key* came less than *seconds* ago. With *extend*, each repeat counts anew."""
        now = time.monotonic()
        with self._lock:
            repeat = self._seen.get(key, 0) > now
            if extend or not repeat:
                self._seen.pop(key, None)
                self._seen[key] = now + seconds
                if len(self._seen) > _MAX_REMEMBERED:
                    del self._seen[next(iter(self._seen))]
            return repeat


_repeats = _Repeats()


def journal(
    area: str,
    message: str,
    details: dict | None = None,
    level: str = "info",
    quiet: tuple[Hashable, float] | None = None,
) -> None:
    """Write one line in the Logs page.

    ``quiet=(key, seconds)`` is for what comes in bursts: nothing is written
    until *key* has not been seen for that long.
    """
    if quiet is not None and _repeats.is_repeat(quiet[0], quiet[1], extend=True):
        return
    _logger.log(_LEVELS[level], message, extra={"journal": area, "details": details})


class JournalHandler(logging.Handler):
    """Saves the lines of ``journal()``, and every error that nothing else reports."""

    def __init__(self, log_service: LogService):
        super().__init__(logging.INFO)
        self._log_service = log_service
        self._errors = _Repeats()

    def emit(self, record: logging.LogRecord) -> None:
        try:
            area = getattr(record, "journal", None)
            details = getattr(record, "details", None)
            message = record.getMessage()
            if area is None:
                if record.levelno < logging.ERROR:
                    return
                area = self._area_of(record.name)
                if record.exc_info and record.exc_info[1] is not None:
                    problem = record.exc_info[1]
                    details = {"error": f"{type(problem).__name__}: {problem}"}
                if self._errors.is_repeat((area, message), _ERROR_QUIET_SECONDS, extend=False):
                    return
            if area:
                self._log_service.write_later(area, self._level_of(record), message, details, record.created)
        except Exception:
            self.handleError(record)

    @staticmethod
    def _area_of(name: str) -> str:
        if name.partition(".")[0] == "telegram":
            return "integrations"
        return _AREA_OF_LOGGER.get(name, "system")

    @staticmethod
    def _level_of(record: logging.LogRecord) -> str:
        if record.levelno >= logging.ERROR:
            return "error"
        return "warning" if record.levelno >= logging.WARNING else "info"
