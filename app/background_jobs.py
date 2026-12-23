"""The heavy jobs, and the process that runs them. See :mod:`app.background`.

Each line read is a job, each line written is ``[kind, content]``: any number of
"progress" and "log", then one "result" or "error". The end of the input means stop.
"""
from __future__ import annotations

import contextlib
import json
import logging
import os
import pickle
import queue
import sys
import threading
from collections.abc import Callable

from app.background import SavedList
from app.database import db_connect
from app.services.cache_service import STREAM_TYPES, CacheService, clean_items
from app.services.category_service import CategoryService
from app.services.config_service import ConfigService
from app.services.epg_service import EpgService

Send = Callable[[str, object], None]

# Below the web server, but not last: a write that never gets its turn would
# keep the database locked.
_NICENESS = 10


def _config(data_dir: str, config: dict | None = None) -> ConfigService:
    service = ConfigService(data_dir)
    if config is not None:
        service._config = config
    return service


def read_list(_data_dir: str, _send: Send, path: str, key: str) -> dict:
    """Check the answer of a provider in *path*.

    Returns the ``count`` of its usable entries and two files: ``full``, and
    ``slim`` with what stays in memory. Or the ``error`` that makes it unusable.
    """
    with open(path, "rb") as file:
        content = file.read()
    os.remove(path)
    try:
        items = json.loads(content)
    except ValueError as exc:
        return {"error": {"type": "parse_error", "message": str(exc)}}
    del content
    if not isinstance(items, list):
        return {"error": {"type": "invalid_payload", "message": f"Expected a list, got {type(items).__name__}"}}
    items = clean_items(items, key)
    full = slim = SavedList.write(f"{path}.full", items)
    if key in STREAM_TYPES:
        slim = SavedList.write(f"{path}.slim", (CacheService._slim_stream(item, STREAM_TYPES[key]) for item in items))
    return {"count": len(items), "full": full.path, "slim": slim.path}


def save_catalogue(data_dir: str, send: Send, sources: dict[str, dict], last_refresh: str | None) -> None:
    """Save the lists written by :func:`read_list`."""
    cache = CacheService(_config(data_dir))
    cache._api_cache["last_refresh"] = last_refresh
    catalogue = {
        source_id: {
            **source["categories"],
            **{key: SavedList(path, count) for key, (path, count) in source["lists"].items()},
            "_preserved_steps": set(source["preserved"]),
            "last_refresh": source["last_refresh"],
        }
        for source_id, source in sources.items()
    }
    cache._save_cache_to_disk_sync(catalogue, lambda source_id, share: send("progress", [source_id, share]))


def refresh_categories(data_dir: str, _send: Send, config: dict) -> list:
    """Fill the automatic categories. Returns what is new in those that tell it."""
    service = _config(data_dir, config)
    return CategoryService(service, CacheService(service), None)._refresh_pattern_categories_internal()


def merge_guide(
    data_dir: str, send: Send, config: dict, sources: list[dict], guides: list[str | None], last_refresh: str
) -> tuple | None:
    """Merge the TV guides in the files *guides*, one for each source."""
    service = _config(data_dir, config)
    cache = CacheService(service)
    conn = db_connect(cache.db_path)
    try:
        for source in sources:
            cache.load_live_channels(conn, source.get("id", "unknown"))
    finally:
        conn.close()
    return EpgService(service, None, cache)._merge_and_save(
        sources, guides, last_refresh, lambda share: send("progress", [share])
    )


def prepare_browse(data_dir: str, send: Send, config: dict, views: list[list], path: str) -> None:
    """Read what Browse shows first, and leave it in *path* for the web server."""
    prepared = CacheService(_config(data_dir, config)).compute_views(
        views, lambda kind, share: send("progress", [kind, share])
    )
    with open(path, "wb") as file:
        pickle.dump(prepared, file, pickle.HIGHEST_PROTOCOL)


JOBS = {job.__name__: job for job in (read_list, save_catalogue, refresh_categories, merge_guide, prepare_browse)}
# They write nothing to the database.
_CAN_BE_CUT = {read_list.__name__, prepare_browse.__name__}


class _Stopped(BaseException):
    """The web server does not want the rest, or is gone."""


class _Requests:
    """Reads the requests in a thread, to hear the end of them in the middle of a job."""

    def __init__(self) -> None:
        self._waiting: queue.SimpleQueue[bytes | None] = queue.SimpleQueue()
        self.ended = False
        #: Whether the current job can be cut anywhere: it writes nothing to the database.
        self.can_be_cut = True
        threading.Thread(target=self._read, daemon=True).start()

    def _read(self) -> None:
        for line in sys.stdin.buffer:
            self._waiting.put(line)
        self.ended = True
        self._waiting.put(None)
        if self.can_be_cut:
            os._exit(0)

    def __iter__(self):
        return iter(self._waiting.get, None)


class _SendLogs(logging.Handler):
    """Hands every line over to the web server, whose journal and console show it."""

    def __init__(self, send: Send):
        super().__init__(logging.INFO)
        self._send = send

    def emit(self, record: logging.LogRecord) -> None:
        extra = {name: getattr(record, name) for name in ("journal", "details") if hasattr(record, name)}
        content = {"name": record.name, "level": record.levelno, "message": self.format(record), "extra": extra}
        self._send("log", content)


def _go_last() -> None:
    # Not on Windows: there, a lower priority gets nothing at all on a busy computer.
    if hasattr(os, "nice"):
        os.nice(_NICENESS)
    # When memory runs out, this process goes and the web server stays.
    with contextlib.suppress(OSError), open("/proc/self/oom_score_adj", "w") as file:
        file.write("500")


def main(data_dir: str) -> None:
    _go_last()
    answers = sys.stdout.buffer
    sys.stdout = sys.stderr  # A stray print() must not be taken for an answer.

    requests = _Requests()

    def send(kind: str, content: object) -> None:
        if requests.ended:
            raise _Stopped
        answers.write(json.dumps([kind, content], default=str).encode() + b"\n")
        answers.flush()

    logging.basicConfig(level=logging.INFO, format="%(message)s", handlers=[_SendLogs(send)], force=True)
    for line in requests:
        request = json.loads(line)
        requests.can_be_cut = request["job"] in _CAN_BE_CUT
        try:
            result = JOBS[request["job"]](data_dir, send, **request["arguments"])
        except Exception as exc:
            logging.getLogger(__name__).info("Job %s failed", request["job"], exc_info=True)
            send("error", f"{type(exc).__name__}: {exc}")
        else:
            send("result", result)


if __name__ == "__main__":
    with contextlib.suppress(_Stopped, BrokenPipeError, KeyboardInterrupt):
        main(sys.argv[1])
