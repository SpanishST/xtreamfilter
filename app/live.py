"""Tells the open pages what just changed, so that they never have to ask again and again.

``announce()`` can be called from anywhere, threads included: it never waits and
never fails. Each open page has its :class:`Listener`, which only remembers *what*
changed: a slow page gets one message for many changes, and nothing piles up.
"""
from __future__ import annotations

import asyncio
import contextlib
from collections.abc import Iterator

#: What a page can be told about.
TOPICS = ("cart", "monitor", "logs", "cache", "refresh", "maintenance", "telegram", "categories")


class Listener:
    """The changes that one open page has not been told yet."""

    def __init__(self) -> None:
        self._loop = asyncio.get_running_loop()
        self._topics: set[str] = set()
        self._changed = asyncio.Event()

    def notify(self, topic: str) -> None:
        # RuntimeError: the loop of that page is closed, nobody listens any more.
        with contextlib.suppress(RuntimeError):
            self._loop.call_soon_threadsafe(self._add, topic)

    def _add(self, topic: str) -> None:
        self._topics.add(topic)
        self._changed.set()

    async def changes(self, wait: float) -> set[str]:
        """What changed since the last call, after *wait* seconds at most."""
        with contextlib.suppress(TimeoutError):
            async with asyncio.timeout(wait):
                await self._changed.wait()
        self._changed.clear()
        topics, self._topics = self._topics, set()
        return topics


_listeners: set[Listener] = set()


@contextlib.contextmanager
def listening() -> Iterator[Listener]:
    """Hear every ``announce()`` made inside the block."""
    listener = Listener()
    _listeners.add(listener)
    try:
        yield listener
    finally:
        _listeners.discard(listener)


def announce(topic: str) -> None:
    """Tell every open page that *topic* changed."""
    for listener in tuple(_listeners):
        listener.notify(topic)
