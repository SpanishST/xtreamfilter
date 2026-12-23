"""Keep accounts out of the logs.

Providers want the username and password in the address of every request, and
Telegram its token. Such an address ends up in log lines, tracebacks and error
messages, which people share when they ask for help.
"""
from __future__ import annotations

import logging
import re

_HIDDEN = "***"
_RULES = (
    # player_api.php?username=…&password=…
    (re.compile(r"\b((?:username|password|api_?key|token|secret)=)[^&\s\"'<>()\\]+", re.IGNORECASE), rf"\1{_HIDDEN}"),
    # http://host/movie/<username>/<password>/123.mkv, with or without the kind
    (
        re.compile(r"(https?://[^/\s]+(?:/(?:live|movie|series|timeshift))?/)[^/\s?]+/[^/\s?]+/(?=\d)", re.IGNORECASE),
        rf"\1{_HIDDEN}/{_HIDDEN}/",
    ),
    # The same in a line that only gives the path of a request
    (
        re.compile(r"(/(?:live|movie|series|timeshift)/)[^/\s?]+/[^/\s?]+/(?=\d)", re.IGNORECASE),
        rf"\1{_HIDDEN}/{_HIDDEN}/",
    ),
    # {"password": "…"}, or the same printed by Python
    (re.compile(r"""((["'])(?:username|password)\2\s*:\s*)(["']).*?\3""", re.IGNORECASE), rf"\1\3{_HIDDEN}\3"),
    # http://<username>:<password>@host
    (re.compile(r"(https?://)[^/\s:@]+:[^/\s@]+@", re.IGNORECASE), rf"\1{_HIDDEN}@"),
    # https://api.telegram.org/bot<token>/sendMessage
    (re.compile(r"(/bot)\d+(?::|%3A)[\w-]+", re.IGNORECASE), rf"\1{_HIDDEN}"),
)


def hide_secrets(text: str) -> str:
    """The text without the accounts and tokens found in its addresses."""
    for pattern, replacement in _RULES:
        text = pattern.sub(replacement, text)
    return text


class _SecretFreeFormatter(logging.Formatter):
    """Another formatter's output, tracebacks included, without its secrets."""

    def __init__(self, inner: logging.Formatter | None):
        super().__init__()
        self._inner = inner or logging.Formatter()

    def format(self, record: logging.LogRecord) -> str:
        return hide_secrets(self._inner.format(record))


def hide_secrets_in_logs() -> None:
    """Cover every log handler set up so far. Can be called again."""
    loggers = [logging.getLogger(), *(logging.getLogger(name) for name in list(logging.root.manager.loggerDict))]
    for handler in {handler for logger in loggers for handler in logger.handlers}:
        if not isinstance(handler.formatter, _SecretFreeFormatter):
            handler.setFormatter(_SecretFreeFormatter(handler.formatter))
