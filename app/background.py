"""Runs the heavy work in a process of its own, so that the pages always answer.

Python runs one thread at a time: reading a list of 100,000 titles in a thread
still freezes every page. Another process shares nothing but the processor, and
it lets the web server go first. Its memory also goes back to the system.

The jobs themselves are in :mod:`app.background_jobs`.
"""
from __future__ import annotations

import asyncio
import contextlib
import glob
import json
import logging
import os
import pickle
import shutil
import subprocess
import sys
import tempfile
from collections.abc import Callable, Iterable, Iterator
from itertools import batched
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)

_FOLDER_PREFIX = "work-"
# Small enough for the other threads to get their turn between two reads.
_BATCH = 500
# Time to finish a write to the database, once asked to stop.
_STOP_SECONDS = 3
# One message of the process, such as the new titles of every category.
_LONGEST_MESSAGE = 64 * 1024 * 1024


class BackgroundError(Exception):
    """A job failed, or its process died."""


class SavedList:
    """A long list kept in a file, and read a few entries at a time."""

    def __init__(self, path: str, count: int):
        self.path = path
        self._count = count

    @classmethod
    def write(cls, path: str, items: Iterable) -> SavedList:
        count = 0
        with open(path, "wb") as file:
            for batch in batched(items, _BATCH):
                pickle.dump(batch, file, pickle.HIGHEST_PROTOCOL)
                count += len(batch)
        return cls(path, count)

    def __len__(self) -> int:
        return self._count

    def __iter__(self) -> Iterator:
        with open(self.path, "rb") as file, contextlib.suppress(EOFError):
            while True:
                yield from pickle.load(file)


class BackgroundWorker:
    """A process that does one job after the other. It starts with the first one.

    ``folder`` holds the files that both sides exchange. ``close()`` stops the
    process, even in the middle of a job, and deletes that folder.
    """

    def __init__(self, data_dir: str):
        self._data_dir = data_dir
        self._process: asyncio.subprocess.Process | None = None
        self._one_job = asyncio.Lock()
        self._folder: str | None = None

    async def __aenter__(self) -> BackgroundWorker:
        return self

    async def __aexit__(self, *_exc) -> None:
        await self.close()

    def new_file(self) -> str:
        """Path of a file that does not exist yet."""
        if self._folder is None:
            self._folder = tempfile.mkdtemp(prefix=_FOLDER_PREFIX, dir=self._data_dir)
        return os.path.join(self._folder, f"{len(os.listdir(self._folder))}-{os.urandom(4).hex()}")

    async def call(self, job: str, on_progress: Callable[..., None] | None = None, **arguments) -> Any:
        """Do one job of ``app.background_jobs``. What it takes and returns goes through JSON."""
        async with self._one_job:
            if self._process is None:
                self._process = await self._start()
            try:
                return await self._exchange(self._process, {"job": job, "arguments": arguments}, on_progress)
            except (asyncio.CancelledError, ConnectionError):
                await self._stop()  # Its next answer would be the one of this job.
                raise

    async def _start(self) -> asyncio.subprocess.Process:
        root = str(Path(__file__).resolve().parent.parent)
        paths = [root, *filter(None, [os.environ.get("PYTHONPATH")])]
        return await asyncio.create_subprocess_exec(
            sys.executable, "-m", "app.background_jobs", self._data_dir,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            env={**os.environ, "PYTHONPATH": os.pathsep.join(paths)},
            limit=_LONGEST_MESSAGE,
        )

    async def _exchange(self, process, request: dict, on_progress) -> Any:
        process.stdin.write(json.dumps(request).encode() + b"\n")
        await process.stdin.drain()
        while line := await process.stdout.readline():
            kind, content = json.loads(line)
            if kind == "result":
                return content
            if kind == "error":
                raise BackgroundError(content)
            if kind == "progress" and on_progress is not None:
                on_progress(*content)
            elif kind == "log":
                _log_again(content)
        code = await process.wait()
        self._process = None
        hint = ", probably for lack of memory" if code == -9 else ""
        raise BackgroundError(f"The background process stopped (code {code}{hint})")

    async def _stop(self) -> None:
        process, self._process = self._process, None
        if process is None:
            return
        # communicate() closes its input, which asks it to stop, and reads what is left.
        ending = asyncio.ensure_future(process.communicate())
        try:
            await asyncio.wait([ending], timeout=_STOP_SECONDS)
        finally:
            if not ending.done():
                with contextlib.suppress(ProcessLookupError):
                    process.kill()
        await ending

    async def close(self) -> None:
        await self._stop()
        folder, self._folder = self._folder, None
        if folder is not None:
            await asyncio.to_thread(shutil.rmtree, folder, ignore_errors=True)


def _log_again(content: dict) -> None:
    """Write a line of the process here, where the journal hears it."""
    logging.getLogger(content["name"]).log(content["level"], "%s", content["message"], extra=content["extra"])


async def in_background(data_dir: str, job: str, **arguments) -> Any:
    """Do a single job in a process of its own."""
    async with BackgroundWorker(data_dir) as worker:
        return await worker.call(job, **arguments)


def delete_old_folders(data_dir: str) -> None:
    """Delete what a server that was killed left behind. Call it before any job."""
    for folder in glob.glob(os.path.join(glob.escape(data_dir), f"{_FOLDER_PREFIX}*")):
        shutil.rmtree(folder, ignore_errors=True)
