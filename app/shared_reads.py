"""Slow reads of the catalogue, asked for by the pages.

They have their own threads: however many are waiting, the other pages answer.
Those who ask the same thing at the same time share one read, and a read that
nobody waits for any more is not started.
"""
from __future__ import annotations

import asyncio
import copy
from collections.abc import Callable, Hashable
from concurrent.futures import Future, ThreadPoolExecutor
from typing import Any

from fastapi import HTTPException, Request

# More at once would not end sooner: they share the disk and the interpreter.
_AT_ONCE = 2
# How often to look whether the browser is still there.
_LOOK_SECONDS = 0.5


class _Read:
    def __init__(self, work: Future):
        self.work = work
        self.done = asyncio.wrap_future(work)
        self.asked = 0
        self.waiting = 0


class SharedReads:
    def __init__(self) -> None:
        self._threads = ThreadPoolExecutor(_AT_ONCE, thread_name_prefix="catalogue")
        self._reads: dict[Hashable, _Read] = {}

    async def run(self, request: Request, version: Hashable, read: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
        """The answer of ``read(*args, **kwargs)``. A read of another *version* of the catalogue is not shared."""
        key = (version, read.__name__, repr(args), repr(sorted(kwargs.items())))
        current = self._reads.get(key)
        if current is None:
            current = self._reads[key] = _Read(self._threads.submit(read, *args, **kwargs))
            current.done.add_done_callback(lambda _: self._forget(key, current))
        current.asked += 1
        current.waiting += 1
        try:
            while not (await asyncio.wait([current.done], timeout=_LOOK_SECONDS))[0]:
                if await request.is_disconnected():
                    raise HTTPException(499, "Nobody is waiting for the answer")
            answer = current.done.result()
            # Each request completes its own answer.
            return copy.deepcopy(answer) if current.asked > 1 else answer
        finally:
            current.waiting -= 1
            # One that has started goes on: the answer is kept for the next visit.
            if not current.waiting and current.work.cancel():
                self._forget(key, current)

    def _forget(self, key: Hashable, read: _Read) -> None:
        if self._reads.get(key) is read:
            del self._reads[key]
