"""Cache service — in-memory API cache with disk persistence and stream-source mapping."""

from __future__ import annotations

import asyncio
import contextlib
import copy
import hashlib
import json
import logging
import os
import sqlite3
import threading
import time
from array import array
from collections import OrderedDict
from collections.abc import Awaitable, Callable
from datetime import datetime, timezone
from itertools import batched, product
from typing import TYPE_CHECKING, Any

import httpx

from app.background import BackgroundWorker, SavedList
from app.browse_views import PREPARE_DELAY, forget_views, load_views, save_views, views_are_old
from app.database import (
    DB_NAME,
    _row_to_dict,
    adb_connect,
    backfill_streams_denormalized_sql,
    db_connect,
    db_write,
)
from app.journal import CONSOLE_ONLY, journal
from app.live import announce
from app.search import anywhere_close, closeness
from app.services.filter_service import has_rules, register_filter_functions, source_rules_predicate
from app.services.http_client import save_body
from app.services.provider_gate import maybe_background_fetch
from app.shared_reads import SharedReads
from app.title_keys import SAVE_KEYS_SQL, TITLE_KEY, fill_title_keys, first_keys, title_key_changes, tmdb_number

if TYPE_CHECKING:
    from app.services.cart_service import CartService
    from app.services.config_service import ConfigService
    from app.services.epg_service import EpgService
    from app.services.http_client import HttpClientService
    from app.services.log_service import LogService
    from app.services.notification_service import NotificationService
    from app.services.provider_gate import ProviderGate
    from app.services.webhook_service import WebhookService

logger = logging.getLogger(__name__)


REFRESH_STEP_DEFINITIONS: list[tuple[str, str, str]] = [
    ("live_categories", "Live categories", "get_live_categories"),
    ("vod_categories", "VOD categories", "get_vod_categories"),
    ("series_categories", "Series categories", "get_series_categories"),
    ("live_streams", "Live streams", "get_live_streams"),
    ("vod_streams", "VOD streams", "get_vod_streams"),
    ("series", "Series", "get_series"),
]
REFRESH_SOURCE_KEYS = tuple(step[0] for step in REFRESH_STEP_DEFINITIONS)

# Share of each list in the progress of a refresh: the groups take no time next to the titles.
_STEP_WEIGHTS = {"live_streams": 3, "vod_streams": 6, "series": 3}
# The percentage once everything is fetched, then saved, then ready for Browse.
_FETCHED_PERCENT = 60
_SAVED_PERCENT = 85
_PREPARED_PERCENT = 95
# What the catalogue takes of the bar when the TV guide comes after it, and
# what the downloads take of the rest.
_SHARE_BEFORE_GUIDE = 0.75
_GUIDE_DOWNLOAD_SHARE = 0.7
# While a list arrives or is saved, the pages are told this often at most.
_PROGRESS_PACE_SECONDS = 0.5
_KIND_NAMES = {"live": "channels", "vod": "movies", "series": "series", "category": "categories"}
# What prepare_browse() fills. In the second ones, the category comes last in the key.
_REMEMBERED = (
    "_group_counts_cache", "_rule_total_cache", "_kept_counts_cache", "_title_lists", "_title_counts", "_category_counts",
)
_BY_CATEGORY = ("_group_counts_cache", "_title_lists", "_category_counts")
_MOST_PREPARED_CATEGORIES = 20
# From this size, a category is found from the titles: it takes no reading of the table.
_LARGE_CATEGORY = 3_000
# Titles kept in memory for all the views together, at 8 bytes each.
_MOST_LISTED_TITLES = 3_000_000
_MOST_RECENT_VIEWS = 6

# (key in the in-memory cache, content type, id field)
_STREAM_LISTS = (
    ("live_streams", "live", "stream_id"),
    ("vod_streams", "vod", "stream_id"),
    ("series", "series", "series_id"),
)
STREAM_TYPES = {key: content_type for key, content_type, _ in _STREAM_LISTS}
_CATEGORY_LISTS = (("live_categories", "live"), ("vod_categories", "vod"), ("series_categories", "series"))

# Kept out of the saved JSON: "num" lives in stream_order, the others are ours.
_UNSAVED_FIELDS = frozenset(("num", "_source_id", "_source_name"))

_STREAM_COLUMNS = (
    "name", "category_id", "added", "data", "group_name", "rating", "icon", "tmdb_id", "container_ext",
)

# The catalogue is written in short transactions, so that a click in the UI
# never waits long for its own write. SQLite retries a locked database every
# 100 ms at most: a longer break always lets one of those tries through.
_WRITE_TARGET_SECONDS = 0.1
_WRITE_BREAK_SECONDS = 0.12


def clean_items(items: list, cache_key: str) -> list[dict]:
    """Entries of a provider's list that can be used, each with a name.

    Providers do send ``null`` or a number as a name, which breaks sorting,
    filters and playlists further on.
    """
    field, unnamed = ("category_name", "Unknown") if cache_key.endswith("_categories") else ("name", "Untitled")
    cleaned = []
    for item in items:
        if not isinstance(item, dict):
            continue
        name = item.get(field)
        if not isinstance(name, str) or not name.strip():
            item[field] = unnamed if name is None or isinstance(name, str) else str(name)
        cleaned.append(item)
    return cleaned


def _stream_values(stream: dict, content_type: str, group_names: dict[str, str]) -> tuple:
    """Values of one title, in the order of ``_STREAM_COLUMNS``."""
    try:
        added = int(stream.get("added") or stream.get("last_modified") or 0)
    except (ValueError, TypeError):
        added = 0
    try:
        rating = float(stream.get("rating") or 0)
    except (ValueError, TypeError):
        rating = 0.0
    category_id = str(stream.get("category_id", ""))
    tmdb_id = stream.get("tmdb_id") or stream.get("tmdb")
    return (
        stream.get("name", ""),
        category_id,
        added,
        json.dumps({k: v for k, v in stream.items() if k not in _UNSAVED_FIELDS}, ensure_ascii=False),
        group_names.get(category_id, "Unknown"),
        rating,
        stream.get("stream_icon") or stream.get("cover") or "",
        str(tmdb_id) if tmdb_id else None,
        str(stream.get("container_extension") or "mp4") if content_type == "vod" else "",
    )

# Whether a movie, or an episode of a series, was downloaded. One lookup per
# type: with an OR or an IN, SQLite reads every download again for each title.
_ON_DISK = """CASE s.content_type
    WHEN 'vod' THEN EXISTS (
        SELECT 1 FROM download_history dh
        WHERE dh.source_id = s.source_id AND dh.content_type = 'vod' AND dh.stream_id = s.stream_id)
    WHEN 'series' THEN EXISTS (
        SELECT 1 FROM download_history dh
        WHERE dh.source_id = s.source_id AND dh.content_type = 'series' AND dh.series_id = s.stream_id)
    ELSE 0 END"""
# The index with all that sorting and filtering titles takes.
_BY_TITLE = "INDEXED BY idx_streams_title"
# A version in a JSON list of "source:series".
_IN_LIST = "(s.source_id || ':' || s.stream_id) IN (SELECT value FROM json_each(?))"


class CacheService:
    """Manages the in-memory API cache, disk persistence, and stream-source mapping."""

    provider_gate: ProviderGate | None = None

    def __init__(
        self,
        config_service: "ConfigService",
        http_client: "HttpClientService | None" = None,
        notification_service: "NotificationService | None" = None,
        webhook_service: WebhookService | None = None,
    ):
        self.config_service = config_service
        self.http_client = http_client
        self.notification_service = notification_service
        self.webhook_service = webhook_service
        self.cart_service: "CartService | None" = None
        #: Its guide is the last part of a refresh, when it is due.
        self.epg_service: "EpgService | None" = None
        self._guide_task: asyncio.Task | None = None
        self._catalogue_share = 1.0
        self._after_refresh_started = False
        self.log_service: "LogService | None" = None  # set after init via attribute binding
        self.data_dir = config_service.data_dir
        self.db_path = os.path.join(self.data_dir, DB_NAME)

        self._api_cache: dict[str, Any] = {
            "sources": {},
            "last_refresh": None,
            "refresh_in_progress": False,
            "refresh_progress": self._default_refresh_progress(),
        }
        self._cache_lock = asyncio.Lock()
        self._refresh_lock = asyncio.Lock()
        self._refresh_task: asyncio.Task | None = None
        self._refresh_cancel_requested = False
        self._refresh_cancel_reason = ""
        #: A refresh asked for while another one ran, as (callback,).
        self._waiting_refresh: tuple | None = None
        self._maintenance_active = False

        # Browse group metadata cache: (content_type, source) -> aggregates.
        # Only changes when catalog data changes, so it is invalidated
        # explicitly on refresh save, clear, prune, and maintenance cleanup.
        self._group_counts_cache: dict[tuple[str, str], dict[str, Any]] = {}
        self._group_counts_lock = threading.Lock()
        self._group_counts_generation = 0
        # Pushed-down source-rule predicates make COUNT expensive; cache the
        # resulting totals keyed by predicate hash under the same generation.
        self._rule_total_cache: dict[tuple, int] = {}
        self._kept_counts_cache: dict[tuple, tuple[dict[str, int], dict[str, int]]] = {}
        self._title_counts: dict[str, dict[str, int]] | None = None
        self._category_counts: dict[tuple[str, str], int] = {}
        #: Grows when a series gets more or fewer episodes.
        self._episode_totals_version = 0
        self._denormalized_checked = False
        # The titles of a view, in order, as one row number each: a page is a part of it.
        self._title_lists: OrderedDict[tuple, array] = OrderedDict()
        #: The latest views, prepared again when the catalogue changes.
        self._recent_views: OrderedDict[tuple, list] = OrderedDict()
        #: Grows when the titles change, and not when the categories do.
        self._titles_generation = 0
        self._preparing: asyncio.Task | None = None
        self._prepare_lock = asyncio.Lock()
        #: Every slow read that a page asks for goes through here.
        self.reads = SharedReads()
        #: Started after every successful refresh, whoever asked for it.
        self.after_refresh: Callable[[], Awaitable[None]] | None = None
        self.after_refresh_tasks: set[asyncio.Task] = set()

        self._stream_source_map: dict[str, dict[str, str]] = {
            "live": {},
            "vod": {},
            "series": {},
        }
        self._stream_map_lock = asyncio.Lock()

        # Fast lookup index: (content_type, source_id, stream_id) → stream dict
        self._stream_index: dict[tuple[str, str, str], dict] = {}

        # Async progress save throttling
        self._progress_save_lock = asyncio.Lock()
        self._db_write_lock = asyncio.Lock()
        self._last_progress_save = 0.0
        self._progress_save_interval = 2.0  # seconds
        self._last_progress_shown = 0.0
        self._pending_progress_saves: list[asyncio.Task] = []

    async def _log_activity(self, level: str, message: str, details: dict | None = None) -> None:
        log_service = self.log_service
        if log_service is not None:
            await log_service.log("cache", level, message, details)

    async def _emit_webhook(self, event_name: str, data: dict) -> None:
        if self.webhook_service is None:
            return
        try:
            await self.webhook_service.publish_event(event_name, data)
        except Exception:
            logger.exception("Could not publish webhook event %s", event_name)

    @staticmethod
    def _empty_source_cache() -> dict[str, Any]:
        return {
            "live_categories": [],
            "vod_categories": [],
            "series_categories": [],
            "live_streams": [],
            "vod_streams": [],
            "series": [],
            "last_refresh": None,
        }

    @staticmethod
    def _default_refresh_summary(total_sources: int = 0) -> dict[str, Any]:
        return {
            "total_sources": total_sources,
            "successful_sources": 0,
            "partial_sources": 0,
            "failed_sources": 0,
            "pending_sources": 0,
            "running_sources": 0,
            "processed_steps": 0,
            "successful_steps": 0,
            "failed_steps": 0,
            "preserved_steps": 0,
            "total_steps": total_sources * len(REFRESH_STEP_DEFINITIONS),
            "live_categories": 0,
            "vod_categories": 0,
            "series_categories": 0,
            "live_streams": 0,
            "vod_streams": 0,
            "series": 0,
        }

    def _default_refresh_progress(self) -> dict[str, Any]:
        return {
            "in_progress": False,
            "status": "idle",
            "current_source": 0,
            "total_sources": 0,
            "current_source_name": "",
            "current_step": "",
            "percent": 0,
            "phase": "sources",
            "started_at": None,
            "heartbeat_at": None,
            "finished_at": None,
            "last_error": "",
            "source_results": [],
            "summary": self._default_refresh_summary(),
        }

    def _normalise_refresh_progress(self, progress_data: dict | None = None) -> dict[str, Any]:
        progress = self._default_refresh_progress()
        if not progress_data:
            return progress

        progress["in_progress"] = bool(progress_data.get("in_progress", progress["in_progress"]))
        progress["current_source"] = int(progress_data.get("current_source", progress["current_source"]) or 0)
        progress["total_sources"] = int(progress_data.get("total_sources", progress["total_sources"]) or 0)
        progress["current_source_name"] = str(
            progress_data.get("current_source_name", progress["current_source_name"]) or ""
        )
        progress["current_step"] = str(progress_data.get("current_step", progress["current_step"]) or "")
        progress["percent"] = int(progress_data.get("percent", progress["percent"]) or 0)
        progress["phase"] = str(progress_data.get("phase", progress["phase"]) or "sources")
        progress["started_at"] = progress_data.get("started_at")
        progress["heartbeat_at"] = progress_data.get("heartbeat_at")
        progress["finished_at"] = progress_data.get("finished_at")
        progress["last_error"] = str(progress_data.get("last_error", progress["last_error"]) or "")

        status = progress_data.get("status")
        if not status:
            status = "running" if progress["in_progress"] else "idle"
        progress["status"] = str(status)

        source_results = progress_data.get("source_results", progress["source_results"])
        if isinstance(source_results, str):
            try:
                source_results = json.loads(source_results)
            except (TypeError, json.JSONDecodeError):
                source_results = []
        if not isinstance(source_results, list):
            source_results = []
        progress["source_results"] = copy.deepcopy(source_results)

        if progress["total_sources"] == 0 and source_results:
            progress["total_sources"] = len(source_results)

        summary = progress_data.get("summary", {})
        if isinstance(summary, str):
            try:
                summary = json.loads(summary)
            except (TypeError, json.JSONDecodeError):
                summary = {}
        if not isinstance(summary, dict):
            summary = {}
        default_summary = self._default_refresh_summary(progress["total_sources"])
        for key in default_summary:
            if key in summary:
                default_summary[key] = copy.deepcopy(summary[key])
        progress["summary"] = default_summary
        return progress

    @staticmethod
    def _expected_sizes(source_results: list[dict]) -> dict[tuple[str, str], int]:
        """Size of each list in the last refresh, by source and step: the best guess for the next one."""
        return {
            (result.get("source_id", ""), step.get("key", "")): int(
                (step.get("received") if step.get("status") == "success" else step.get("expected")) or 0
            )
            for result in source_results
            for step in result.get("steps", [])
        }

    def _fetch_percent(self, source_results: list[dict]) -> int:
        """How far the lists are, with the part already received of those that are arriving."""
        done = total = 0.0
        for result in source_results:
            for step in result.get("steps", []):
                weight = _STEP_WEIGHTS.get(step["key"], 1)
                total += weight
                if step["status"] in ("success", "failed"):
                    done += weight
                elif step["status"] == "running" and step["expected"]:
                    done += weight * min(0.95, step["received"] / step["expected"])
        return int(done / max(total, 1) * _FETCHED_PERCENT * self._catalogue_share)

    def _build_source_result(
        self,
        source_id: str,
        source_name: str,
        last_refresh: str | None,
        expected: dict[tuple[str, str], int] | None = None,
    ) -> dict[str, Any]:
        return {
            "source_id": source_id,
            "source_name": source_name,
            "status": "pending",
            "last_refresh": last_refresh,
            "counts": {key: 0 for key in REFRESH_SOURCE_KEYS},
            "errors": [],
            "steps": [
                {
                    "key": key,
                    "label": label,
                    "status": "pending",
                    "count": 0,
                    # In bytes. Nothing is expected the first time.
                    "received": 0,
                    "expected": (expected or {}).get((source_id, key), 0),
                    "duration_ms": None,
                    "preserved_existing": False,
                    "error": None,
                }
                for key, label, _ in REFRESH_STEP_DEFINITIONS
            ],
        }

    @staticmethod
    def _build_source_counts(source_cache: dict[str, Any]) -> dict[str, int]:
        return {key: len(source_cache.get(key, [])) for key in REFRESH_SOURCE_KEYS}

    def _build_refresh_summary(self, source_results: list[dict], total_sources: int) -> dict[str, Any]:
        summary = self._default_refresh_summary(total_sources)
        for source_result in source_results:
            source_status = source_result.get("status", "pending")
            if source_status == "success":
                summary["successful_sources"] += 1
            elif source_status == "partial":
                summary["partial_sources"] += 1
            elif source_status == "failed":
                summary["failed_sources"] += 1
            elif source_status == "running":
                summary["running_sources"] += 1
            else:
                summary["pending_sources"] += 1

            for key, value in source_result.get("counts", {}).items():
                if key in summary:
                    summary[key] += int(value or 0)

            for step in source_result.get("steps", []):
                step_status = step.get("status", "pending")
                if step_status in {"success", "failed"}:
                    summary["processed_steps"] += 1
                if step_status == "success":
                    summary["successful_steps"] += 1
                elif step_status == "failed":
                    summary["failed_steps"] += 1
                    if step.get("preserved_existing"):
                        summary["preserved_steps"] += 1
        return summary

    @staticmethod
    def _derive_source_status(source_result: dict[str, Any]) -> str:
        statuses = {step.get("status", "pending") for step in source_result.get("steps", [])}
        if "running" in statuses:
            return "running"
        has_success = "success" in statuses
        has_failure = "failed" in statuses
        if has_success and has_failure:
            return "partial"
        if has_success:
            return "success"
        if has_failure:
            return "failed"
        return "pending"

    @staticmethod
    def _format_step_error(source_name: str, step_label: str, error: dict[str, Any]) -> str:
        status_code = error.get("status_code")
        if status_code:
            return f"{source_name}: {step_label} failed with HTTP {status_code}"
        message = error.get("message") or error.get("type") or "Unknown error"
        return f"{source_name}: {step_label} failed - {message}"

    # ------------------------------------------------------------------
    # Progress helpers  (SQLite replaces refresh_progress.json)
    # ------------------------------------------------------------------

    def save_refresh_progress(self, progress_data: dict) -> None:
        use_async = self.config_service.config.get("database", {}).get("use_async", True)
        progress_data = self._normalise_refresh_progress(progress_data)
        self._api_cache["refresh_progress"] = progress_data
        self._announce_progress(progress_data)
        if use_async:
            try:
                loop = asyncio.get_running_loop()
            except RuntimeError:
                self._save_refresh_progress_sync(progress_data)
                return
            # Only written: by the time it runs, the pages may have been told something newer.
            task = loop.create_task(self._persist_progress(progress_data))
            self._pending_progress_saves.append(task)
            task.add_done_callback(
                lambda t: self._pending_progress_saves.remove(t) if t in self._pending_progress_saves else None
            )
        else:
            self._save_refresh_progress_sync(progress_data)

    def _show_progress(self, progress: dict) -> None:
        """Tell the pages about a small step forward, without saving it. Skipped when the last one is recent."""
        now = time.monotonic()
        if now - self._last_progress_shown < _PROGRESS_PACE_SECONDS:
            return
        self._last_progress_shown = now
        self._api_cache["refresh_progress"] = self._normalise_refresh_progress(progress)
        announce("refresh")

    @staticmethod
    def _announce_progress(progress_data: dict) -> None:
        announce("refresh")
        if not progress_data["in_progress"]:
            announce("cache")  # the run is over: the numbers of titles may have changed

    async def _flush_pending_progress_saves(self) -> None:
        # A save can enqueue another task while the current batch is draining.
        # Keep draining until no task remains so terminal states cannot race a
        # late intermediate update.
        while True:
            pending = [task for task in self._pending_progress_saves if not task.done()]
            if not pending:
                self._pending_progress_saves[:] = [task for task in self._pending_progress_saves if not task.done()]
                return
            await asyncio.gather(*pending, return_exceptions=True)

    def _save_refresh_progress_sync(self, progress_data: dict) -> None:
        progress_data = self._normalise_refresh_progress(progress_data)
        conn = db_connect(self.db_path)
        try:
            conn.execute(
                """INSERT OR REPLACE INTO refresh_progress
                   (id, in_progress, current_source, total_sources,
                    current_source_name, current_step, percent, started_at,
                   heartbeat_at, status, phase, source_results, summary, finished_at, last_error)
                   VALUES (1,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (
                    int(progress_data.get("in_progress", False)),
                    progress_data.get("current_source", 0),
                    progress_data.get("total_sources", 0),
                    progress_data.get("current_source_name", ""),
                    progress_data.get("current_step", ""),
                    progress_data.get("percent", 0),
                    progress_data.get("started_at"),
                    progress_data.get("heartbeat_at"),
                    progress_data.get("status", "idle"),
                    progress_data.get("phase", "sources"),
                    json.dumps(progress_data.get("source_results", []), ensure_ascii=False),
                    json.dumps(progress_data.get("summary", {}), ensure_ascii=False),
                    progress_data.get("finished_at"),
                    progress_data.get("last_error", ""),
                ),
            )
            conn.commit()
            self._api_cache["refresh_progress"] = progress_data
        except Exception as e:
            logger.warning(f"Failed to save progress: {e}")
        finally:
            conn.close()

    def load_refresh_progress(self) -> dict:
        cached = self._api_cache.get("refresh_progress")
        if cached:
            return cached
        conn = db_connect(self.db_path)
        try:
            row = conn.execute(
                "SELECT in_progress, current_source, total_sources, "
                "current_source_name, current_step, percent, started_at, "
                "heartbeat_at, status, phase, source_results, summary, finished_at, last_error "
                "FROM refresh_progress WHERE id = 1"
            ).fetchone()
            if row:
                progress = self._normalise_refresh_progress(
                    {
                        "in_progress": bool(row["in_progress"]),
                        "current_source": row["current_source"],
                        "total_sources": row["total_sources"],
                        "current_source_name": row["current_source_name"],
                        "current_step": row["current_step"],
                        "percent": row["percent"],
                        "started_at": row["started_at"],
                    "heartbeat_at": row["heartbeat_at"],
                    "status": row["status"],
                    "phase": row["phase"],
                    "source_results": row["source_results"],
                        "summary": row["summary"],
                        "finished_at": row["finished_at"],
                        "last_error": row["last_error"],
                    }
                )
                self._api_cache["refresh_progress"] = progress
                return progress
        except Exception:
            pass
        finally:
            conn.close()
        return self._default_refresh_progress()

    # ------------------------------------------------------------------
    # Database maintenance coordination
    # ------------------------------------------------------------------

    def is_maintenance_active(self) -> bool:
        return self._maintenance_active

    def try_begin_maintenance(self) -> bool:
        """Claim the cache lifecycle for a database maintenance operation."""
        refresh_active = (
            self._refresh_lock.locked()
            or (self._refresh_task is not None and not self._refresh_task.done())
            or bool(self._api_cache.get("refresh_in_progress"))
        )
        if self._maintenance_active or refresh_active:
            return False
        self._maintenance_active = True
        self.stop_preparing()
        forget_views(self.data_dir)
        return True

    def end_maintenance(self) -> None:
        self._maintenance_active = False
        forget_views(self.data_dir)
        # The cleanup removes titles, and may number the others again.
        self.invalidate_group_counts_cache()
        self.prepare_browse_soon()
        self._start_waiting_refresh()

    async def prune_sources_to_ids(self, source_ids: set[str]) -> None:
        """Remove cache entries and persisted catalog rows for unknown sources."""
        source_ids = {str(source_id) for source_id in source_ids}
        async with self._cache_lock:
            sources = self._api_cache.get("sources", {})
            self._api_cache["sources"] = {
                source_id: source_cache
                for source_id, source_cache in sources.items()
                if source_id in source_ids
            }

        self.stop_preparing()
        async with self._db_write_lock:
            forget_views(self.data_dir)
            await asyncio.to_thread(self._delete_other_sources_in_db, source_ids)

        self.invalidate_group_counts_cache()
        self.prepare_browse_soon(delay=PREPARE_DELAY)
        await self.rebuild_stream_source_map()
        await asyncio.to_thread(self._rebuild_stream_index)
        announce("cache")

    def clear_refresh_progress(self, status: str = "cancelled", last_error: str = "") -> None:
        progress = self.load_refresh_progress()
        progress["in_progress"] = False
        progress["status"] = status
        progress["phase"] = "cancelled" if status == "cancelled" else "complete"
        progress["current_step"] = "Cancelled" if status == "cancelled" else ""
        progress["current_source_name"] = ""
        progress["percent"] = 0 if status == "cancelled" else progress.get("percent", 0)
        progress["finished_at"] = datetime.now(timezone.utc).isoformat()
        progress["last_error"] = last_error or progress.get("last_error", "")
        progress["summary"] = self._build_refresh_summary(
            progress.get("source_results", []),
            progress.get("total_sources", 0),
        )
        self.save_refresh_progress(progress)

    async def _write_refresh_progress_async(self, progress_data: dict) -> None:
        """Persist progress with bounded retries for transient SQLite locks."""
        for attempt in range(4):
            try:
                await db_write(
                    self.db_path,
                    """INSERT OR REPLACE INTO refresh_progress
                       (id, in_progress, current_source, total_sources,
                        current_source_name, current_step, percent, started_at,
                        heartbeat_at, status, phase, source_results, summary, finished_at, last_error)
                       VALUES (1,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                    (
                        int(progress_data.get("in_progress", False)),
                        progress_data.get("current_source", 0),
                        progress_data.get("total_sources", 0),
                        progress_data.get("current_source_name", ""),
                        progress_data.get("current_step", ""),
                        progress_data.get("percent", 0),
                        progress_data.get("started_at"),
                        progress_data.get("heartbeat_at"),
                        progress_data.get("status", "idle"),
                        progress_data.get("phase", "sources"),
                        json.dumps(progress_data.get("source_results", []), ensure_ascii=False),
                        json.dumps(progress_data.get("summary", {}), ensure_ascii=False),
                        progress_data.get("finished_at"),
                        progress_data.get("last_error", ""),
                    ),
                )
                return
            except sqlite3.OperationalError as exc:
                if "locked" not in str(exc).lower() or attempt == 3:
                    raise
                await asyncio.sleep(0.1 * (2**attempt))

    async def save_refresh_progress_async(self, progress_data: dict, force: bool = False) -> None:
        progress_data = self._normalise_refresh_progress(progress_data)
        # Always update in-memory state so the UI sees the latest progress
        self._api_cache["refresh_progress"] = progress_data
        self._announce_progress(progress_data)
        await self._persist_progress(progress_data, force)

    async def _persist_progress(self, progress_data: dict, force: bool = False) -> None:
        async with self._progress_save_lock:
            now = time.time()
            if not force and now - self._last_progress_save < self._progress_save_interval:
                return
            self._last_progress_save = now
            try:
                await self._write_refresh_progress_async(progress_data)
            except Exception as e:
                logger.warning(f"Failed to save progress async: {e}")

    async def load_refresh_progress_async(self) -> dict:
        try:
            conn = await adb_connect(self.db_path)
            try:
                async with conn.execute(
                    "SELECT in_progress, current_source, total_sources, "
                    "current_source_name, current_step, percent, started_at, "
                    "heartbeat_at, status, phase, source_results, summary, finished_at, last_error "
                    "FROM refresh_progress WHERE id = 1"
                ) as cursor:
                    row = await cursor.fetchone()
                    if row:
                        d = _row_to_dict(row)
                        return self._normalise_refresh_progress(
                            {
                                "in_progress": bool(d["in_progress"]),
                                "current_source": d["current_source"],
                                "total_sources": d["total_sources"],
                                "current_source_name": d["current_source_name"],
                                "current_step": d["current_step"],
                                "percent": d["percent"],
                                "started_at": d["started_at"],
                                "heartbeat_at": d.get("heartbeat_at"),
                                "status": d["status"],
                                "phase": d.get("phase", "sources"),
                                "source_results": d["source_results"],
                                "summary": d["summary"],
                                "finished_at": d["finished_at"],
                                "last_error": d["last_error"],
                            }
                        )
            finally:
                await conn.close()
        except Exception:
            pass
        return self._default_refresh_progress()

    # ------------------------------------------------------------------
    # Disk persistence  (SQLite replaces api_cache.json)
    # ------------------------------------------------------------------

    def load_cache_from_disk(self) -> None:
        conn = db_connect(self.db_path)
        try:
            meta_row = conn.execute("SELECT last_refresh FROM cache_meta WHERE id = 1").fetchone()
            if meta_row:
                self._api_cache["last_refresh"] = meta_row["last_refresh"]

            sources: dict[str, dict] = {}
            category_keys = {ct: key for key, ct in _CATEGORY_LISTS}
            for row in conn.execute(
                "SELECT source_id, content_type, data FROM source_categories ORDER BY source_id, content_type, rowid"
            ):
                key = category_keys.get(row["content_type"])
                if key:
                    try:
                        category = json.loads(row["data"])
                    except (json.JSONDecodeError, TypeError):
                        continue
                    sources.setdefault(row["source_id"], self._empty_source_cache())[key] += clean_items([category], key)

            stream_keys = {ct: key for key, ct, _ in _STREAM_LISTS}
            for source_id, content_type in conn.execute(
                "SELECT DISTINCT source_id, content_type FROM streams"
            ).fetchall():
                key = stream_keys.get(content_type)
                if key:
                    sources.setdefault(source_id, self._empty_source_cache())[key] = self._load_streams(
                        conn, source_id, content_type
                    )

            for row in conn.execute("SELECT source_id, last_refresh FROM source_last_refresh"):
                if row["source_id"] in sources:
                    sources[row["source_id"]]["last_refresh"] = row["last_refresh"]

            if sources:
                self._api_cache["sources"] = sources
                self._api_cache["refresh_in_progress"] = False
                self._inject_source_info()
                self._rebuild_stream_source_map_sync()
                self._rebuild_stream_index()
                logger.info(f"Loaded cache from DB. Last refresh: {self._api_cache.get('last_refresh', 'Never')}")
            else:
                logger.info("DB cache is empty — will refresh on first request")
        except Exception as e:
            logger.error(f"Failed to load cache from DB: {e}")
        finally:
            conn.close()

    def load_live_channels(self, conn, source_id: str) -> None:
        """Load only the channels of one source, and their groups."""
        groups = conn.execute(
            "SELECT data FROM source_categories WHERE source_id=? AND content_type='live' ORDER BY rowid", (source_id,)
        )
        self._api_cache["sources"][source_id] = {
            **self._empty_source_cache(),
            "live_categories": clean_items([json.loads(row["data"]) for row in groups], "live_categories"),
            "live_streams": self._load_streams(conn, source_id, "live"),
        }

    def _load_streams(self, conn, source_id: str, content_type: str) -> list[dict]:
        """Slim titles of one catalogue, in the provider's order."""
        order = self._load_stream_order(conn, source_id, content_type)
        nums = order.get("nums") or [None] * len(order["ids"])
        position = {stream_id: at for at, stream_id in enumerate(order["ids"])}
        last = len(position)
        found: list[tuple[int, dict]] = []
        for row in conn.execute(
            "SELECT stream_id, data FROM streams WHERE source_id=? AND content_type=? ORDER BY rowid",
            (source_id, content_type),
        ):
            try:
                full = json.loads(row["data"])
            except (json.JSONDecodeError, TypeError):
                continue
            at = position.get(row["stream_id"], last)
            if at < last and nums[at] is not None:
                full["num"] = nums[at]
            found.append((at, self._slim_stream(full, content_type)))
        found.sort(key=lambda entry: entry[0])
        return [stream for _, stream in found]

    @staticmethod
    def _load_stream_order(conn, source_id: str, content_type: str) -> dict:
        row = conn.execute(
            "SELECT data FROM stream_order WHERE source_id=? AND content_type=?", (source_id, content_type)
        ).fetchone()
        return json.loads(row["data"]) if row else {"ids": [], "nums": None}

    async def load_cache_from_disk_async(self) -> None:
        await asyncio.to_thread(self.load_cache_from_disk)

        refresh_progress = await self.load_refresh_progress_async()
        if refresh_progress.get("in_progress"):
            if not refresh_progress.get("finished_at"):
                refresh_progress["finished_at"] = datetime.now(timezone.utc).isoformat()
            refresh_progress["in_progress"] = False
            refresh_progress["status"] = "failed"
            self.save_refresh_progress(refresh_progress)
        self._api_cache["refresh_progress"] = refresh_progress

    # -- Saving: only what changed, in short transactions ----------------

    def _catalogue_snapshot(self) -> dict[str, dict]:
        """The lists to save."""
        return {
            source_id: {**source_cache, "_preserved_steps": set(source_cache.get("_preserved_steps", ()))}
            for source_id, source_cache in self._api_cache.get("sources", {}).items()
        }

    def _write_in_batches(
        self,
        conn,
        statement: str,
        prefix: tuple,
        rowids: list,
        advance: Callable[[int], None] | None = None,
    ) -> None:
        """Run *statement* over *rowids* (or rows), given as a JSON list in its last parameter."""
        size, at = 500, 0
        while at < len(rowids):
            started = time.perf_counter()
            conn.execute("BEGIN IMMEDIATE")
            conn.execute(statement, (*prefix, json.dumps(rowids[at : at + size])))
            conn.commit()
            if advance is not None:
                advance(min(size, len(rowids) - at))
            at += size
            elapsed = time.perf_counter() - started
            if elapsed > _WRITE_TARGET_SECONDS:
                size = max(100, size // 2)
            elif elapsed < _WRITE_TARGET_SECONDS / 2:
                size = min(10_000, size * 2)
            if at < len(rowids):
                # On a busy computer a write lasts, and so does what waits for it.
                time.sleep(min(1.0, max(_WRITE_BREAK_SECONDS, elapsed / 2)))

    def _delete_streams(self, conn, rowids: list[int]) -> None:
        self._write_in_batches(
            conn, "DELETE FROM streams WHERE rowid IN (SELECT value FROM json_each(?))", (), rowids
        )

    def _save_categories(self, conn, source_id: str, content_type: str, categories: list[dict]) -> None:
        rows = {}
        for category in categories:
            category_id = str(category.get("category_id", ""))
            rows.setdefault(
                category_id,
                (category_id, category.get("category_name", ""), json.dumps(category, ensure_ascii=False)),
            )
        key = (source_id, content_type)
        saved = conn.execute(
            "SELECT category_id, category_name, data FROM source_categories "
            "WHERE source_id=? AND content_type=? ORDER BY rowid",
            key,
        ).fetchall()
        if [tuple(row) for row in saved] == list(rows.values()):
            return
        conn.execute("BEGIN IMMEDIATE")
        conn.execute("DELETE FROM source_categories WHERE source_id=? AND content_type=?", key)
        conn.executemany(
            "INSERT INTO source_categories (source_id, content_type, category_id, category_name, data) "
            "VALUES (?,?,?,?,?)",
            [(*key, *row) for row in rows.values()],
        )
        conn.commit()

    def _save_streams(
        self,
        conn,
        source_id: str,
        content_type: str,
        streams: list[dict] | SavedList,
        id_field: str,
        group_names: dict[str, str],
        advance: Callable[[int], None],
    ) -> int:
        """Bring one saved catalogue in line with *streams*. Returns how many titles changed.

        ``advance(n)`` is called along the way, for twice as many titles in all:
        each one is compared, then written if it changed.
        """
        key = (source_id, content_type)
        columns = ", ".join(_STREAM_COLUMNS)
        # The new list goes to a temporary table: comparing it there takes
        # neither the write lock nor a second copy of the catalogue in memory.
        conn.execute("DELETE FROM temp.incoming")
        conn.commit()
        marks = ",".join("?" * (len(_STREAM_COLUMNS) + 1))
        ids: dict[str, object] = {}
        for batch in batched(streams, 2000):
            rows = []
            for stream in batch:
                stream_id = str(stream.get(id_field, ""))
                if stream_id and stream_id not in ids:
                    ids[stream_id] = stream.get("num")
                    rows.append((stream_id, *_stream_values(stream, content_type, group_names)))
            conn.executemany(f"INSERT INTO temp.incoming (stream_id, {columns}) VALUES ({marks})", rows)
            conn.commit()
            advance(len(batch))

        differs = " OR ".join(f"s.{column} IS NOT i.{column}" for column in _STREAM_COLUMNS)
        changed = [
            row[0]
            for row in conn.execute(
                "SELECT i.rowid FROM temp.incoming i LEFT JOIN main.streams s "
                "ON s.source_id=? AND s.content_type=? AND s.stream_id=i.stream_id "
                f"WHERE s.stream_id IS NULL OR {differs} ORDER BY i.rowid",
                key,
            )
        ]
        advance(len(streams) - len(changed))
        if content_type != "live":
            for start in range(0, len(changed), 2000):
                rows = conn.execute(
                    "SELECT rowid, name, tmdb_id FROM temp.incoming WHERE rowid IN (SELECT value FROM json_each(?))",
                    (json.dumps(changed[start : start + 2000]),),
                ).fetchall()
                conn.executemany(
                    "UPDATE temp.incoming SET name_key = ?, title_key = ? WHERE rowid = ?",
                    [(*first_keys(row["name"], row["tmdb_id"]), row["rowid"]) for row in rows],
                )
                conn.commit()
        gone = [
            row[0]
            for row in conn.execute(
                "SELECT s.rowid FROM main.streams s WHERE s.source_id=? AND s.content_type=? "
                "AND NOT EXISTS (SELECT 1 FROM temp.incoming i WHERE i.stream_id=s.stream_id)",
                key,
            )
        ]
        self._write_in_batches(
            conn,
            f"INSERT INTO main.streams (source_id, content_type, stream_id, {columns}, name_key, title_key) "
            f"SELECT ?, ?, stream_id, {columns}, name_key, title_key FROM temp.incoming "
            "WHERE rowid IN (SELECT value FROM json_each(?)) "
            "ON CONFLICT (source_id, content_type, stream_id) DO UPDATE SET "
            + ", ".join(f"{column}=excluded.{column}" for column in _STREAM_COLUMNS)
            # A title found among the other versions keeps its key until its name or number changes.
            + "".join(
                f", {column} = CASE WHEN excluded.name IS streams.name AND excluded.tmdb_id IS streams.tmdb_id "
                f"AND streams.name_key IS NOT NULL THEN streams.{column} ELSE excluded.{column} END"
                for column in ("name_key", "title_key")
            ),
            key,
            changed,
            advance,
        )
        self._delete_streams(conn, gone)

        nums = list(ids.values())
        order = {"ids": list(ids), "nums": nums if any(num is not None for num in nums) else None}
        if order != self._load_stream_order(conn, *key):
            conn.execute(
                "INSERT OR REPLACE INTO main.stream_order (source_id, content_type, data) VALUES (?,?,?)",
                (*key, json.dumps(order)),
            )
            conn.commit()
        return len(changed) + len(gone)

    def _delete_other_sources(self, conn, source_ids) -> int:
        """Delete what belongs to no source of *source_ids*. Returns how many titles went."""
        known = json.dumps(list(source_ids))
        for table in ("stream_order", "source_categories", "source_last_refresh", "series_episode_totals"):
            conn.execute(f"DELETE FROM {table} WHERE source_id NOT IN (SELECT value FROM json_each(?))", (known,))
        conn.commit()
        rowids = [
            row[0]
            for row in conn.execute(
                "SELECT rowid FROM streams WHERE source_id NOT IN (SELECT value FROM json_each(?))", (known,)
            )
        ]
        self._delete_streams(conn, rowids)
        return len(rowids)

    def _delete_other_sources_in_db(self, source_ids: set[str]) -> None:
        conn = db_connect(self.db_path)
        try:
            self._delete_other_sources(conn, source_ids)
        finally:
            conn.close()

    def _save_cache_to_disk_sync(
        self,
        snapshot: dict[str, dict] | None = None,
        on_progress: Callable[[str, float], None] | None = None,
    ) -> None:
        """Save the catalogue: slow, so it runs in a process of its own. See app.background_jobs."""
        last_refresh = self._api_cache.get("last_refresh")
        snapshot = self._catalogue_snapshot() if snapshot is None else snapshot
        started = time.perf_counter()
        changed = 0
        to_do = 2 * sum(
            len(source_cache.get(list_key, ()))
            for source_cache in snapshot.values()
            for list_key, _, _ in _STREAM_LISTS
            if list_key not in source_cache["_preserved_steps"]
        )
        done = 0
        saving = ""

        def advance(titles: int) -> None:
            nonlocal done
            done += titles
            if on_progress is not None:
                on_progress(saving, done / max(to_do, 1))

        conn = db_connect(self.db_path)
        try:
            # Same column types as streams, or a name sent as a number would never compare equal.
            conn.execute(
                "CREATE TEMP TABLE incoming (stream_id TEXT NOT NULL UNIQUE, name TEXT, category_id TEXT, "
                "added INTEGER, data TEXT, group_name TEXT, rating REAL, icon TEXT, tmdb_id TEXT, container_ext TEXT, "
                "name_key TEXT, title_key TEXT)"
            )
            changed += self._delete_other_sources(conn, snapshot)

            for source_id, source_cache in snapshot.items():
                saving = source_id
                preserved = source_cache["_preserved_steps"]
                group_names: dict[str, dict[str, str]] = {}
                for list_key, content_type in _CATEGORY_LISTS:
                    categories = source_cache.get(list_key, [])
                    names = group_names.setdefault(content_type, {})
                    for category in categories:
                        names.setdefault(str(category.get("category_id", "")), category.get("category_name", ""))
                    if list_key in source_cache and list_key not in preserved:
                        self._save_categories(conn, source_id, content_type, categories)

                for list_key, content_type, id_field in _STREAM_LISTS:
                    # A preserved list only holds slim titles: saving it would lose data.
                    if list_key in source_cache and list_key not in preserved:
                        changed += self._save_streams(
                            conn, source_id, content_type, source_cache[list_key], id_field,
                            group_names[content_type], advance,
                        )

                if source_cache.get("last_refresh"):
                    conn.execute(
                        "INSERT OR REPLACE INTO source_last_refresh (source_id, last_refresh) VALUES (?,?)",
                        (source_id, source_cache["last_refresh"]),
                    )
                    conn.commit()

            # Last: a title is recognised among the versions of every source.
            self._write_in_batches(conn, SAVE_KEYS_SQL, (), title_key_changes(conn))

            if last_refresh:
                conn.execute(
                    "INSERT OR REPLACE INTO cache_meta (id, last_refresh) VALUES (1, ?)", (last_refresh,)
                )
                conn.commit()
            logger.info(
                f"Catalogue saved: {changed} title(s) changed, in {time.perf_counter() - started:.1f} s"
            )
        finally:
            conn.close()
            self.invalidate_group_counts_cache()

    async def save_cache_to_disk_async(
        self,
        worker: BackgroundWorker,
        full_lists: dict[str, dict[str, SavedList]],
        on_progress: Callable[[str, float], None] | None = None,
    ) -> None:
        """Save the catalogue in the background. ``on_progress(source id, share done)`` is called along the way.

        Browse still shows what it remembers: prepare_browse() comes next.
        Memory only has the slim titles: the whole ones are in *full_lists*, by source.
        A save that is cancelled leaves valid titles. The next refresh completes it.
        """
        sources = {}
        for source_id, source_cache in self._api_cache.get("sources", {}).items():
            preserved = source_cache.get("_preserved_steps", [])
            sources[source_id] = {
                "lists": {key: (full.path, len(full)) for key, full in full_lists.get(source_id, {}).items()},
                "preserved": preserved,
                # The titles are saved with the name of their group.
                "categories": {key: source_cache.get(key, []) for key, _ in _CATEGORY_LISTS if key in preserved},
                "last_refresh": source_cache.get("last_refresh"),
            }
        self.stop_preparing()
        async with self._db_write_lock:
            views_are_old(self.data_dir)
            try:
                await worker.call(
                    "save_catalogue", on_progress, sources=sources, last_refresh=self._api_cache.get("last_refresh")
                )
            except BaseException:
                self.invalidate_group_counts_cache()
                raise

    # ------------------------------------------------------------------
    # Source-info injection & stream index
    # ------------------------------------------------------------------

    def _inject_source_info(self) -> None:
        """Stamp _source_id and _source_name onto every stream dict in‑place.

        This runs once at load/refresh time so that read‑time accessors
        never need to copy dicts.
        """
        source_names = self.config_service.source_names()

        STREAM_KEYS = ("live_streams", "vod_streams", "series")
        sources = self._api_cache.get("sources", {})
        for src_id, src_cache in sources.items():
            src_name = source_names.get(src_id, "Unknown")
            for key in STREAM_KEYS:
                for item in src_cache.get(key, []):
                    item["_source_id"] = src_id
                    item["_source_name"] = src_name

    @staticmethod
    def _slim_stream(stream: dict, content_type: str) -> dict:
        """Extract only the fields needed for routing, M3U, monitoring, and display."""
        slim: dict = {}
        # ID fields
        if content_type == "series":
            slim["series_id"] = stream.get("series_id", "")
        else:
            slim["stream_id"] = stream.get("stream_id", "")
        # Common fields
        slim["name"] = str(stream.get("name") or "Untitled")
        if stream.get("num") is not None:
            slim["num"] = stream["num"]
        slim["category_id"] = stream.get("category_id", "")
        slim["added"] = stream.get("added") or stream.get("last_modified") or 0
        # Icon/cover
        slim["stream_icon"] = stream.get("stream_icon") or ""
        slim["cover"] = stream.get("cover") or ""
        # Type-specific fields
        if content_type == "live":
            slim["epg_channel_id"] = stream.get("epg_channel_id", "")
        elif content_type == "vod":
            slim["container_extension"] = stream.get("container_extension") or "mp4"
            slim["tmdb_id"] = stream.get("tmdb_id", "")
            slim["tmdb"] = stream.get("tmdb", "")
            slim["rating"] = stream.get("rating", 0)
        elif content_type == "series":
            slim["tmdb_id"] = stream.get("tmdb_id", "")
            slim["tmdb"] = stream.get("tmdb", "")
            slim["imdb_id"] = stream.get("imdb_id", "")
            slim["imdb"] = stream.get("imdb", "")
        return slim

    def get_streams_full_data_batch(self, content_type: str, source_id: str, stream_ids: list[str]) -> dict[str, dict]:
        """Fetch multiple full stream JSON blobs from SQLite in one query.

        Returns a dict mapping stream_id -> full stream dict.
        """
        if not stream_ids:
            return {}
        conn = db_connect(self.db_path)
        try:
            rows = conn.execute(
                "SELECT stream_id, data FROM streams "
                "WHERE source_id=? AND content_type=? AND stream_id IN (SELECT value FROM json_each(?))",
                (source_id, content_type, json.dumps(stream_ids)),
            )
            result: dict[str, dict] = {}
            for row in rows:
                try:
                    full = json.loads(row["data"])
                except (json.JSONDecodeError, TypeError):
                    continue
                slim = self._stream_index.get((content_type, source_id, row["stream_id"]))
                if slim is not None and slim.get("num") is not None:
                    full["num"] = slim["num"]
                full["name"] = str(full.get("name") or "Untitled")
                result[row["stream_id"]] = full
            return result
        finally:
            conn.close()

    def _rebuild_stream_index(self) -> None:
        """Build a (content_type, source_id, stream_id) → dict lookup index."""
        idx: dict[tuple[str, str, str], dict] = {}
        TYPE_MAP = {
            "live_streams": ("live", "stream_id"),
            "vod_streams": ("vod", "stream_id"),
            "series": ("series", "series_id"),
        }
        sources = self._api_cache.get("sources", {})
        for src_id, src_cache in sources.items():
            for list_key, (ct, id_field) in TYPE_MAP.items():
                for item in src_cache.get(list_key, []):
                    sid = str(item.get(id_field, ""))
                    if sid:
                        idx[(ct, src_id, sid)] = item
        self._stream_index = idx
        logger.debug(f"Built stream index with {len(idx)} entries")

    def stream(self, content_type: str, source_id: str, stream_id: str) -> dict | None:
        """One channel, movie or series of the catalogue."""
        return self._stream_index.get((content_type, source_id, stream_id))

    def get_streams_by_ids(self, content_type: str, id_set: set[tuple[str, str]]) -> list[dict]:
        """Return stream dicts for a set of (stream_id, source_id) pairs.

        Uses the pre-built ``_stream_index`` for O(1) lookups per item,
        avoiding full iteration of all streams.
        """
        result: list[dict] = []
        for stream_id, source_id in id_set:
            item = self._stream_index.get((content_type, source_id, stream_id))
            if item is not None:
                result.append(item)
        return result

    def get_categories_raw(self, category_key: str) -> list:
        """Return the raw (un-copied) category list for all sources."""
        result: list = []
        for src_cache in self._api_cache.get("sources", {}).values():
            result.extend(src_cache.get(category_key, []))
        return result

    # ------------------------------------------------------------------
    # SQLite-backed browse
    # ------------------------------------------------------------------

    def _ensure_denormalized(self, conn) -> None:
        """Heal rows written before group_name/rating denormalization.

        Every save fills these columns, so one look per run is enough: it has
        to scan the whole table.
        """
        if self._denormalized_checked:
            return
        missing = conn.execute(
            "SELECT EXISTS(SELECT 1 FROM streams WHERE group_name IS NULL)"
        ).fetchone()[0]
        if missing:
            conn.execute(backfill_streams_denormalized_sql())
        fill_title_keys(conn)
        conn.commit()
        self._denormalized_checked = True

    def browse_channels_db(
        self,
        content_type: str,
        source: str = "",
        search: str = "",
        group: str = "",
        page: int = 1,
        per_page: int = 100,
    ) -> dict:
        """Return a bounded page of lightweight channel names and groups."""
        conn = db_connect(self.db_path)
        try:
            self._ensure_denormalized(conn)
            conditions = ["s.content_type = ?"]
            params: list = [content_type]
            if source:
                conditions.append("s.source_id = ?")
                params.append(source)
            if search:
                conditions.append("lower(s.name) LIKE lower(?)")
                params.append(f"%{search}%")
            if group:
                conditions.append("s.group_name = ?")
                params.append(group)
            where_clause = " AND ".join(conditions)

            total = conn.execute(
                f"SELECT COUNT(*) AS cnt FROM streams s WHERE {where_clause}",
                params,
            ).fetchone()["cnt"]
            offset = max(0, page - 1) * per_page
            rows = conn.execute(
                f"""
                SELECT s.name, s.group_name AS group_name
                FROM streams s
                WHERE {where_clause}
                ORDER BY lower(s.name), s.source_id, s.stream_id
                LIMIT ? OFFSET ?
                """,
                params + [per_page, offset],
            ).fetchall()
            items = [
                {"name": row["name"] or "", "group": row["group_name"] or "Unknown"}
                for row in rows
            ]
            return {
                "items": items,
                "total": total,
                "page": page,
                "per_page": per_page,
                "total_pages": (total + per_page - 1) // per_page if total else 0,
            }
        finally:
            conn.close()

    def invalidate_group_counts_cache(self, titles_changed: bool = True, category_id: str | None = None) -> None:
        """Forget what Browse remembers: everything, or only what depends on the categories, or on one of them."""
        with self._group_counts_lock:
            self._group_counts_generation += 1
            if titles_changed:
                self._titles_generation += 1
                self._group_counts_cache.clear()
                self._rule_total_cache.clear()
                self._kept_counts_cache.clear()
                self._title_lists.clear()
                self._category_counts.clear()
                self._title_counts = None
                return
            for remembered in (getattr(self, name) for name in _BY_CATEGORY):
                for key in [key for key in remembered if key[-1] and category_id in (None, key[-1])]:
                    del remembered[key]

    # ------------------------------------------------------------------
    # Browse, prepared in advance
    # ------------------------------------------------------------------

    @property
    def browse_version(self) -> int:
        """Changes with everything that Browse shows, except the downloads."""
        return self._group_counts_generation

    def _rules_of(self, kinds: list[str]) -> list | None:
        sources = self.config_service.config.get("sources", [])
        rules = source_rules_predicate({source.get("id"): source for source in sources}, kinds)
        return list(rules) if rules else None

    @staticmethod
    def _first_page(rules: list | None) -> dict:
        scope = {"extra_where_sql": rules[0], "extra_where_params": rules[1]} if rules else {}
        return {"sort_by": "added", "per_page": 1, "facets": False, **scope}

    def _usual_views(self, recent: list[list]) -> list[list]:
        """What Browse shows first for each type, then *recent*. See compute_views()."""
        sources = self.config_service.config.get("sources", [])
        views: list[list] = [["title_counts", [], {}]]
        current = [None]  # the rules in use, or none
        for kind in ("vod", "series", "live"):
            rules = self._rules_of([kind])
            if kind == "live":
                # Their page is asked for without any order.
                views.append(["browse_streams_db", [[kind]], {**self._first_page(rules), "sort_by": ""}])
            else:
                views.append(["browse_titles_db", [[kind]], self._first_page(rules)])
            kept = rules if has_rules(sources, [kind]) else None
            views.append(["browse_group_counts_db", [kind, "", True, kept], {}])
            current.append(rules and rules[1])
        return views + [view for view in recent if view[2].get("extra_where_params") in current]

    def _category_views(self, conn) -> dict[str, list]:
        """What Browse shows first of each category, in their order."""
        views = {}
        for row in conn.execute("SELECT id, mode, content_types FROM custom_categories ORDER BY sort_order, id"):
            with contextlib.suppress(ValueError, TypeError):
                kinds = json.loads(row["content_types"])
                scope = {"category_id": row["id"], "category_mode": row["mode"]}
                views[row["id"]] = ["browse_titles_db", [kinds], {**self._first_page(self._rules_of(kinds)), **scope}]
        return views

    def _views_stamps(self, conn) -> dict[str, str]:
        """What the usual views are made from: the titles and the rules under "", then each category."""

        def stamp(*made_from: Any) -> str:
            return hashlib.sha256(json.dumps(made_from).encode()).hexdigest()

        def rows(sql: str, *params: str) -> list[list]:
            return [list(row) for row in conn.execute(sql, params)]

        sources = sorted(str(source.get("id")) for source in self.config_service.config.get("sources", []))
        saved = rows("SELECT last_refresh FROM cache_meta WHERE id = 1")
        stamps = {"": stamp(self._usual_views([]), sources, saved)}
        for category_id, view in self._category_views(conn).items():
            stamps[category_id] = stamp(
                view,
                rows("SELECT last_refresh FROM custom_categories WHERE id = ?", category_id),
                rows(
                    "SELECT stream_id, source_id, content_type FROM category_manual_items WHERE category_id = ? "
                    "ORDER BY stream_id, source_id, content_type",
                    category_id,
                ),
            )
        return stamps

    def _read_saved_views(self, conn) -> tuple[dict[str, str], dict[str, str], dict[str, Any]] | None:
        """The stamps of now, those of the saved views, and these views without the categories that have changed."""
        saved = load_views(self.data_dir, "_title_lists")
        if saved is None:
            return None
        now, (before, views) = self._views_stamps(conn), saved
        same = {key for key, stamp in now.items() if before.get(key) == stamp}
        for name in _BY_CATEGORY:
            views[name] = {
                key: value for key, value in views[name].items() if not key[-1] or ("" in same and key[-1] in same)
            }
        return now, before, views

    def compute_views(self, recent: list[list], on_progress: Callable[[str, float], None] | None = None) -> None:
        """Compute the usual views and *recent*, and save them. For the background process.

        What is already saved and has not changed is kept as it is.
        ``on_progress(type of titles, share done)`` is called before each one.
        """
        conn = db_connect(self.db_path)
        try:
            stamps = self._views_stamps(conn)
            try:
                saved = self._read_saved_views(conn)
                if saved is not None and saved[1].get("") == stamps[""]:
                    self._remember_views(saved[2])
            except Exception as exc:
                logger.warning(f"The saved views of Browse cannot be used: {exc}")
            views = self._usual_views(recent)
            kinds = ["live", "vod", "series"]
            rules = self._rules_of(kinds) if has_rules(self.config_service.config.get("sources", []), kinds) else None
            views.append(["category_title_counts", [rules], {}])
            views += list(self._category_views(conn).values())[:_MOST_PREPARED_CATEGORIES]
        finally:
            conn.close()
        for number, (read, args, kwargs) in enumerate(views):
            if on_progress is not None:
                if read == "category_title_counts" or "category_id" in kwargs:
                    kind = "category"
                else:
                    kind = "".join(args[:1] if read == "browse_group_counts_db" else args[0] if args else [])
                on_progress(kind, number / len(views))
            getattr(self, read)(*args, **kwargs)
        save_views(self.data_dir, stamps, {name: getattr(self, name) for name in _REMEMBERED})

    async def prepare_browse(
        self,
        worker: BackgroundWorker,
        replace: bool = False,
        on_progress: Callable[[str, float], None] | None = None,
    ) -> None:
        """Compute the usual views in the background, so that nobody waits for them.

        With *replace*, the catalogue has just changed: what was remembered
        serves until the new views are there. *on_progress* is that of compute_views().
        """
        saved = None
        titles = categories = -1
        try:
            async with self._prepare_lock:
                with self._group_counts_lock:
                    titles, categories = self._titles_generation, self._group_counts_generation
                    # A status depends on the downloads, which change all the time.
                    recent = [view for view in self._recent_views.values() if view[2]["download_status"] == "all"]
                await worker.call("prepare_browse", on_progress, config=self.config_service.config, recent=recent)
                saved = await asyncio.to_thread(load_views, self.data_dir, "_title_lists")
        except Exception as exc:
            # The catalogue is fine: the first visit will compute them.
            logger.warning(f"Browse could not be prepared: {exc}")
        finally:
            same_titles = titles == self._titles_generation
            # Changed meanwhile, a category is prepared again: see prepare_browse_soon().
            same_categories = categories == self._group_counts_generation
            if replace:
                self.invalidate_group_counts_cache()
            if saved is not None and same_titles:
                self._remember_views(saved[1], same_categories)

    def _remember_views(self, views: dict[str, Any], categories: bool = True) -> None:
        with self._group_counts_lock:
            self._title_counts = views["_title_counts"]
            for name in _REMEMBERED:
                if name == "_title_counts":
                    continue
                in_categories = name in _BY_CATEGORY  # the category comes last in the key
                getattr(self, name).update(
                    {key: value for key, value in views[name].items() if categories or not (in_categories and key[-1])}
                )

    async def load_browse_views(self) -> None:
        """Take back what was prepared before the restart. Only what has changed since is computed again."""

        def read() -> bool:
            conn = db_connect(self.db_path)
            try:
                saved = self._read_saved_views(conn)
            finally:
                conn.close()
            if saved is None:
                return False
            now, before, views = saved
            self._remember_views(views)
            return all(before.get(key) == stamp for key, stamp in now.items())

        if not self._api_cache.get("sources"):
            return
        complete = False
        try:
            complete = await asyncio.to_thread(read)
        except Exception as exc:
            logger.warning(f"The saved views of Browse cannot be used: {exc}")
        if not complete:
            self.prepare_browse_soon(replace=True)

    def prepare_browse_soon(self, replace: bool = False, delay: float = 0) -> None:
        """Prepare Browse without waiting for it. Asked for again meanwhile, it starts over.

        With *delay*, in seconds, changes that follow each other are prepared once.
        """
        # The end of a maintenance prepares everything.
        if not self._api_cache.get("sources") or self._maintenance_active:
            return

        async def prepare() -> None:
            await asyncio.sleep(delay)
            # Not in the middle of a save, or the views would mix two catalogues.
            async with self._db_write_lock, BackgroundWorker(self.data_dir) as worker:
                await self.prepare_browse(worker, replace)

        self.stop_preparing()
        self._preparing = asyncio.create_task(prepare())

    def stop_preparing(self) -> asyncio.Task | None:
        """Returns what is left to wait for before its process is gone."""
        if self._preparing is not None:
            self._preparing.cancel()
        return self._preparing

    # ------------------------------------------------------------------
    # What is downloaded
    # ------------------------------------------------------------------

    def save_episode_total(self, source_id: str, series_id: str, total: int) -> None:
        """Remember how many episodes a source has of a series."""
        key = (str(source_id), str(series_id))
        try:
            conn = db_connect(self.db_path)
            try:
                known = conn.execute(
                    "SELECT total FROM series_episode_totals WHERE source_id = ? AND series_id = ?", key
                ).fetchone()
                if known and known["total"] == total:
                    return
                conn.execute(
                    "INSERT OR REPLACE INTO series_episode_totals (source_id, series_id, total) VALUES (?, ?, ?)",
                    (*key, total),
                )
                conn.commit()
            finally:
                conn.close()
        except sqlite3.Error as exc:
            logger.warning("The number of episodes of series %s was not saved: %s", series_id, exc)
            return
        with self._group_counts_lock:
            self._episode_totals_version += 1

    def episode_totals(self, keys: list[tuple[str, str]]) -> dict[tuple[str, str], int]:
        """Number of episodes by (source, series), for the series already opened once."""
        if not keys:
            return {}
        conn = db_connect(self.db_path)
        try:
            return {
                (row["source_id"], row["series_id"]): row["total"]
                for row in conn.execute(
                    "SELECT t.* FROM json_each(?) k JOIN series_episode_totals t "
                    "ON t.source_id = json_extract(k.value, '$[0]') AND t.series_id = json_extract(k.value, '$[1]')",
                    (json.dumps(keys),),
                )
            }
        finally:
            conn.close()

    def _complete_series(self, conn, source: str = "") -> list[str]:
        """Every version, as "source:series", of the series whose episodes are all downloaded.

        The episodes of all the versions add up, as on the card of the series.
        """
        only, extra = ("AND s.source_id = ?", [source]) if source else ("", [])
        episodes: dict[str, set[tuple[str, str]]] = {}
        for row in conn.execute(
            f"""SELECT DISTINCT {TITLE_KEY} AS title, h.season, h.episode_num
                FROM download_history h JOIN streams s
                  ON s.source_id = h.source_id AND s.content_type = 'series' AND s.stream_id = h.series_id
                WHERE h.content_type = 'series' {only}""",
            extra,
        ):
            episodes.setdefault(row["title"], set()).add((str(row["season"]), str(row["episode_num"])))
        versions: dict[str, list[str]] = {}
        totals: dict[str, int] = {}
        titles = json.dumps(list(episodes))
        for row in conn.execute(
            f"""SELECT {TITLE_KEY} AS title, s.source_id || ':' || s.stream_id AS version, t.total
                FROM streams s LEFT JOIN series_episode_totals t
                  ON t.source_id = s.source_id AND t.series_id = s.stream_id
                WHERE s.content_type = 'series' {only}
                  AND (s.title_key IN (SELECT value FROM json_each(?))
                       OR (s.title_key IS NULL AND {TITLE_KEY} IN (SELECT value FROM json_each(?))))""",
            [*extra, titles, titles],
        ):
            versions.setdefault(row["title"], []).append(row["version"])
            totals[row["title"]] = max(totals.get(row["title"], 0), row["total"] or 0)
        return [
            version
            for title, found in versions.items()
            if 0 < totals[title] <= len(episodes[title])
            for version in found
        ]

    def _download_condition(self, conn, download_status: str, source: str = "") -> tuple[str, list]:
        """SQL that keeps the versions with this status.

        A series is "downloaded" once it has all its episodes, "partial" before
        that, also when nobody knows how many it has.
        """
        if download_status == "not_downloaded":
            return f"(s.content_type IN ('vod', 'series') AND NOT {_ON_DISK})", []
        complete = [json.dumps(self._complete_series(conn, source))]
        if download_status == "partial":
            return f"(s.content_type = 'series' AND {_ON_DISK} AND NOT {_IN_LIST})", complete
        return f"((s.content_type = 'vod' AND {_ON_DISK}) OR (s.content_type = 'series' AND {_IN_LIST}))", complete

    def _download_status_key(self, conn, download_status: str) -> str:
        """The status as part of a cache key: every new download makes the counts old."""
        if download_status == "all":
            return download_status
        last, count = conn.execute("SELECT MAX(id), COUNT(*) FROM download_history").fetchone()
        return f"{download_status}:{last or 0}:{count}:{self._episode_totals_version}"

    def title_counts(self) -> dict[str, dict[str, int]]:
        """Titles of each type by source, and under "" those of all sources, as Browse counts them."""
        with self._group_counts_lock:
            counts, generation = self._title_counts, self._group_counts_generation
        if counts is not None:
            return counts
        counts = {}
        conn = db_connect(self.db_path)
        try:
            self._ensure_denormalized(conn)
            for source, grouping in (("''", ""), ("s.source_id", ", s.source_id")):
                for row in conn.execute(
                    f"SELECT {source} AS source, s.content_type, COUNT(DISTINCT {TITLE_KEY}) AS cnt "
                    f"FROM streams s {_BY_TITLE} GROUP BY s.content_type{grouping}"
                ):
                    counts.setdefault(row["source"], {})[row["content_type"]] = row["cnt"]
        finally:
            conn.close()
        with self._group_counts_lock:
            if self._group_counts_generation == generation:
                self._title_counts = counts
        return counts

    def _query_group_counts(
        self,
        conn,
        content_types: list[str],
        source: str = "",
        news_days: int = 0,
        max_added_days: int = 0,
        tmdb_search_id: str | None = None,
        category_id: str = "",
        category_mode: str = "manual",
        download_status: str = "all",
        rules: tuple[str, list] | None = None,
    ) -> tuple[dict[str, int], dict[str, str], dict[str, int]]:
        """Versions per group, sources, and titles per group for the given scope."""
        self._ensure_denormalized(conn)
        current_time = int(time.time())
        news_cutoff = current_time - (news_days * 86400) if news_days > 0 else 0
        added_cutoff = current_time - (max_added_days * 86400) if max_added_days > 0 else 0

        if category_id:
            category_table = (
                "category_cached_items" if category_mode == "automatic" else "category_manual_items"
            )
            from_clause = (
                f"{category_table} ci JOIN streams s "
                "ON s.source_id = ci.source_id "
                "AND s.content_type = ci.content_type "
                "AND s.stream_id = ci.stream_id"
            )
            conditions: list[str] = ["ci.category_id = ?"]
            params: list = [category_id]
        else:
            from_clause = "streams s" if news_days > 0 or max_added_days > 0 else f"streams s {_BY_TITLE}"
            if len(content_types) == 1:
                conditions = ["s.content_type = ?"]
                params = [content_types[0]]
            else:
                placeholders = ",".join("?" * len(content_types))
                conditions = [f"s.content_type IN ({placeholders})"]
                params = list(content_types)
        if source:
            conditions.append("s.source_id = ?")
            params.append(source)
        if news_days > 0:
            conditions.append("s.added >= ?")
            params.append(news_cutoff)
        if max_added_days > 0:
            conditions.append("s.added >= ?")
            params.append(added_cutoff)
        if tmdb_search_id is not None:
            conditions.append("s.title_key = ?")
            params.append(tmdb_number(tmdb_search_id) or "")
        if download_status != "all":
            sql, extra = self._download_condition(conn, download_status, source)
            conditions.append(sql)
            params.extend(extra)

        if rules is not None:
            register_filter_functions(conn)
            conditions.append(rules[0])
            params.extend(rules[1])

        where_clause = " AND ".join(conditions)
        rows = conn.execute(
            f"""
            SELECT COALESCE(NULLIF(s.group_name, ''), 'Unknown') as grp, COUNT(*) as cnt,
                   s.source_id
            FROM {from_clause}
            WHERE {where_clause}
            GROUP BY grp, s.source_id
            """,
            params,
        ).fetchall()

        # A title can be in the same group on several sources: count it once.
        title_counts = {
            row["grp"]: row["cnt"]
            for row in conn.execute(
                f"""
                SELECT COALESCE(NULLIF(s.group_name, ''), 'Unknown') as grp, COUNT(DISTINCT {TITLE_KEY}) as cnt
                FROM {from_clause}
                WHERE {where_clause}
                GROUP BY grp
                """,
                params,
            )
        } if content_types != ["live"] else None

        source_names = self.config_service.source_names()
        group_counts: dict[str, int] = {}
        source_set: dict[str, str] = {}
        for row in rows:
            grp = row["grp"]
            group_counts[grp] = group_counts.get(grp, 0) + row["cnt"]
            src_id = row["source_id"]
            if src_id:
                source_set[src_id] = source_names.get(src_id, "Unknown")
        return group_counts, source_set, group_counts if title_counts is None else title_counts

    def _scope_count(
        self,
        conn,
        content_types: list[str],
        source: str = "",
        group: str = "",
        category_id: str = "",
        category_mode: str = "manual",
        download_status: str = "all",
    ) -> int:
        """Count rows for a baseline scope without touching wide columns."""
        params: list = []
        if category_id:
            category_table = (
                "category_cached_items" if category_mode == "automatic" else "category_manual_items"
            )
            sql = (
                f"SELECT COUNT(*) AS cnt FROM {category_table} ci "
                "JOIN streams s ON s.source_id = ci.source_id "
                "AND s.content_type = ci.content_type AND s.stream_id = ci.stream_id "
                "WHERE ci.category_id = ?"
            )
            params.append(category_id)
        else:
            if len(content_types) == 1:
                sql = "SELECT COUNT(*) AS cnt FROM streams s WHERE s.content_type = ?"
                params.append(content_types[0])
            else:
                placeholders = ",".join("?" * len(content_types))
                sql = f"SELECT COUNT(*) AS cnt FROM streams s WHERE s.content_type IN ({placeholders})"
                params.extend(content_types)
        if source:
            sql += " AND s.source_id = ?"
            params.append(source)
        if group:
            sql += " AND s.group_name = ?"
            params.append(group)
        if download_status != "all":
            condition, extra = self._download_condition(conn, download_status, source)
            sql += f" AND {condition}"
            params.extend(extra)
        return conn.execute(sql, params).fetchone()["cnt"]

    def _get_scope_metadata(
        self,
        content_types: list[str],
        source: str = "",
        group: str = "",
        category_id: str = "",
        category_mode: str = "manual",
        download_status: str = "all",
    ) -> tuple[int, dict[str, int], dict[str, str], dict[str, int]]:
        """Return baseline totals/facets via the metadata cache.

        The generation counter guards against writing aggregates that were
        computed before a concurrent invalidation (e.g. a refresh finishing).
        Group filters are part of the key: totals must respect them, while
        facets intentionally keep their unfiltered-by-group semantics.
        """
        types_key = tuple(sorted(content_types))
        category_key = f"{category_mode}:{category_id}" if category_id else ""
        # Keep category_key as the final component for existing cache tooling.
        conn = db_connect(self.db_path)
        try:
            key = (types_key, source, group, self._download_status_key(conn, download_status), category_key)
            with self._group_counts_lock:
                entry = self._group_counts_cache.get(key)
                generation = self._group_counts_generation
            if entry is not None:
                return entry["total"], entry["group_counts"], entry["source_set"], entry["title_counts"]
            total = self._scope_count(
                conn, content_types,
                source=source, group=group,
                category_id=category_id, category_mode=category_mode,
                download_status=download_status,
            )
            group_counts, source_set, title_counts = self._query_group_counts(
                conn, content_types,
                source=source, category_id=category_id, category_mode=category_mode,
                download_status=download_status,
            )
        finally:
            conn.close()

        with self._group_counts_lock:
            if self._group_counts_generation == generation:
                self._group_counts_cache[key] = {
                    "total": total,
                    "group_counts": group_counts,
                    "source_set": source_set,
                    "title_counts": title_counts,
                }
        return total, group_counts, source_set, title_counts

    def browse_group_counts_db(
        self, content_type: str, source: str = "", titles: bool = False, rules: tuple[str, list] | None = None
    ) -> list[dict]:
        """Count what each group holds: versions, or titles with all their versions.

        With *rules* (see source_rules_predicate), only what they keep.
        """
        if rules is None:
            _total, group_counts, _source_set, title_counts = self._get_scope_metadata([content_type], source=source)
        else:
            group_counts, title_counts = self._kept_group_counts(content_type, source, rules)
        counts = title_counts if titles else group_counts
        return [{"name": name, "count": count} for name, count in sorted(counts.items())]

    def _kept_group_counts(
        self, content_type: str, source: str, rules: tuple[str, list]
    ) -> tuple[dict[str, int], dict[str, int]]:
        key = (content_type, source, rules[0], json.dumps(rules[1]))
        with self._group_counts_lock:
            counts = self._kept_counts_cache.get(key)
            generation = self._group_counts_generation
        if counts is None:
            conn = db_connect(self.db_path)
            try:
                group_counts, _sources, title_counts = self._query_group_counts(
                    conn, [content_type], source=source, rules=rules
                )
            finally:
                conn.close()
            counts = (group_counts, title_counts)
            with self._group_counts_lock:
                if self._group_counts_generation == generation:
                    if len(self._kept_counts_cache) >= 32:
                        # Every change of a rule makes a new entry.
                        self._kept_counts_cache.clear()
                    self._kept_counts_cache[key] = counts
        return counts

    def _browse_item_from_row(self, row, source_names: dict[str, str]) -> dict:
        """Shape a full (non-slim) streams row into the browse item contract."""
        src_id = row["source_id"]
        rating_val = float(row["rating"]) if row["rating"] else 0.0

        item_data = {
            "name": row["name"] or "Untitled",
            "group": row["group_name"] or "Unknown",
            "icon": row["icon"] or "",
            "id": str(row["stream_id"]),
            "source_id": src_id,
            "source_name": source_names.get(src_id, "Unknown"),
            "added": row["added"] or 0,
            "rating": rating_val,
            "content_type": row["content_type"],
        }
        if row["content_type"] in ("vod", "series"):
            item_data["tmdb_id"] = row["tmdb_id"] if row["tmdb_id"] else None
        if row["content_type"] == "vod":
            item_data["container_extension"] = row["container_ext"] or "mp4"
        return item_data

    @staticmethod
    def _scope_sql(
        content_types: list[str],
        search_mode: str = "",
        search: str = "",
        group: str = "",
        source: str = "",
        news_days: int = 0,
        min_rating: float = 0,
        max_added_days: int = 0,
        tmdb_search_id: str | None = None,
        category_id: str = "",
        category_mode: str = "manual",
        extra_where_sql: str = "",
        extra_where_params: list | None = None,
        download: tuple[str, list] | None = None,
        start_from: str = "",
        by_title: bool = False,
    ) -> tuple[str, str, list]:
        """The (FROM, WHERE, params) of what Browse is asked to show.

        Category scopes are driven by the membership table joined to
        streams by primary key, so their cost scales with category
        size rather than catalog size. search_mode selects the
        two-phase strategy: 'fts' matches stream names via the FTS5
        index (see app.search), 'group' falls back to a group-name LIKE scan, ''
        applies no search predicate. ``download`` comes from
        _download_condition(). ``start_from`` is for a few titles that are
        already known: "title" or "row", whatever the caller looks them up by.
        """
        category_table = "category_cached_items" if category_mode == "automatic" else "category_manual_items"
        params: list = []
        if category_id:
            tables = f"{category_table} ci JOIN streams s"
            if start_from:
                # SQLite follows the order of a CROSS JOIN.
                tables = f"streams s {_BY_TITLE if start_from == 'title' else ''} CROSS JOIN {category_table} ci"
            from_clause = (
                f"{tables} ON s.source_id = ci.source_id "
                "AND s.content_type = ci.content_type "
                "AND s.stream_id = ci.stream_id"
            )
            conditions: list[str] = ["ci.category_id = ?"]
            params.append(category_id)
        else:
            # Left alone, SQLite may read every title from the table itself.
            whole = not start_from and not (search_mode or news_days > 0 or max_added_days > 0)
            from_clause = f"streams s {_BY_TITLE}" if by_title and whole or start_from == "title" else "streams s"
            if len(content_types) == 1:
                conditions = ["s.content_type = ?"]
                params.append(content_types[0])
            else:
                placeholders = ",".join("?" * len(content_types))
                conditions = [f"s.content_type IN ({placeholders})"]
                params.extend(content_types)

        if source:
            conditions.append("s.source_id = ?")
            params.append(source)
        if news_days > 0:
            conditions.append("s.added >= ?")
            params.append(int(time.time()) - news_days * 86400)
        if max_added_days > 0:
            conditions.append("s.added >= ?")
            params.append(int(time.time()) - max_added_days * 86400)
        if tmdb_search_id is not None:
            # Also finds the versions whose provider sends no number.
            conditions.append("s.title_key = ?")
            params.append(tmdb_number(tmdb_search_id) or "")
        elif search:
            if search_mode == "fts":
                conditions.append(
                    "s.rowid IN (SELECT rowid FROM streams_fts WHERE streams_fts MATCH ?)"
                )
                params.append(anywhere_close(search))
            elif search_mode == "group":
                conditions.append("lower(s.group_name) LIKE lower(?)")
                params.append(f"%{search}%")
        if group:
            conditions.append("s.group_name = ?")
            params.append(group)
        if min_rating > 0:
            conditions.append("s.rating >= ?")
            params.append(min_rating)
        if download:
            conditions.append(download[0])
            params.extend(download[1])
        if extra_where_sql:
            conditions.append(f"({extra_where_sql})")
            params.extend(extra_where_params or [])
        return from_clause, " AND ".join(conditions), params

    def browse_titles_db(
        self,
        content_types: list[str],
        page: int = 1,
        per_page: int = 50,
        sort_by: str = "",
        sort_order: str = "desc",
        download_status: str = "all",
        facets: bool = True,
        **scope: Any,
    ) -> dict:
        """One page of titles, each with all its versions that match.

        Pages and total count titles. ``scope`` takes the filters of _scope_sql().
        A movie is downloaded as soon as one of its versions is. For a series, see
        _download_condition().
        Without *facets*, the groups and the sources of the view are not looked for.
        """
        if not content_types:
            return {"items": [], "total": 0, "group_counts": {}, "source_set": {}}
        descending = sort_order == "desc"
        direction = "DESC" if descending else "ASC"
        # The shortest name is the one shown: see _title_from_versions().
        shown_name = "lower(substr(MIN(printf('%05d', length(s.name)) || s.name), 6))"
        if sort_by in ("added", "rating"):
            order = f"MAX(s.{sort_by}) {direction}"
        elif sort_by == "name":
            order = f"{shown_name} {direction}"
        elif scope.get("news_days", 0) > 0:
            order = "MAX(s.added) DESC"
        else:
            order = f"MIN(lower(s.group_name)), {shown_name}"
        if download_status != "all":
            content_types = [kind for kind in content_types if kind != "live"]
        category = scope.get("category_id", "")

        conn = db_connect(self.db_path)
        try:
            self._ensure_denormalized(conn)
            register_filter_functions(conn)

            asked = {name: value for name, value in scope.items() if value and (category or name != "category_mode")}
            recent = asked.get("news_days") or asked.get("max_added_days")
            key = (
                tuple(content_types), order, self._download_status_key(conn, download_status),
                json.dumps(asked, sort_keys=True), int(time.time() // 3600) if recent else 0, category,
            )
            searching = bool(scope.get("search")) and scope.get("tmdb_search_id") is None
            with self._group_counts_lock:
                generation = self._group_counts_generation
                rows = self._title_lists.get(key)
                if rows is not None:
                    self._title_lists.move_to_end(key)
                if not (recent or searching or category or scope.get("tmdb_search_id")):
                    view = {"sort_by": sort_by, "sort_order": sort_order, "download_status": download_status}
                    self._recent_views[key[0], order, download_status, key[3]] = [
                        "browse_titles_db", [content_types], {**view, "per_page": 1, "facets": False, **asked}
                    ]
                    self._recent_views.move_to_end((key[0], order, download_status, key[3]))
                    if len(self._recent_views) > _MOST_RECENT_VIEWS:
                        self._recent_views.popitem(last=False)
            if rows is None:
                rows = self._list_titles(conn, content_types, order, download_status, searching, scope)
                self._remember_titles(key, rows, generation)
            total = len(rows)
            shown = rows[(page - 1) * per_page : page * per_page] if per_page > 0 else rows
            found_rows = {
                row["version"]: row
                for row in conn.execute(
                    "SELECT rowid AS version, content_type, title_key FROM streams "
                    "WHERE rowid IN (SELECT value FROM json_each(?))",
                    (json.dumps(shown.tolist()),),
                )
            }
            keys = [found_rows[row] for row in shown if row in found_rows]
            versions: dict[tuple[str, str | int], list] = {
                (row["content_type"], row["title_key"] or row["version"]): [] for row in keys
            }
            if keys:
                source_names = self.config_service.source_names()
                # A category does not say its types, and the index starts with them.
                kinds = ", ".join(f"'{kind}'" for kind in sorted({row["content_type"] for row in keys}))
                # A channel has no title key: it is found by its own row.
                wanted = (
                    ("title", "s.title_key", [row["title_key"] for row in keys if row["title_key"]]),
                    ("row", "s.rowid", [row["version"] for row in keys if not row["title_key"]]),
                )
                for search_mode, (start_from, column, values) in product(
                    ("fts", "group") if searching else ("",), wanted
                ):
                    if search_mode == "group" and start_from == "title" and any(versions.values()):
                        break  # the names had the words
                    if not values:
                        continue
                    from_clause, where, params = self._scope_sql(
                        content_types, search_mode, start_from=start_from, **scope
                    )
                    for row in conn.execute(
                        f"""
                        SELECT s.rowid AS version, s.title_key, s.source_id, s.content_type, s.stream_id, s.name,
                               s.added, s.rating, s.icon, s.tmdb_id, s.container_ext,
                               COALESCE(NULLIF(s.group_name, ''), 'Unknown') AS group_name
                        FROM {from_clause}
                        WHERE {where} AND s.content_type IN ({kinds}) AND {column} IN (SELECT value FROM json_each(?))
                        ORDER BY s.stream_id
                        """,
                        [*params, json.dumps(values)],
                    ):
                        # The same number can be a movie on this page and a series on another.
                        found = versions.get((row["content_type"], row["title_key"] or row["version"]))
                        if found is not None:
                            found.append(self._browse_item_from_row(row, source_names))

            # The first version is the one proposed: the newest, then the first source.
            sources = self.config_service.config.get("sources", [])
            rank = {source.get("id"): at for at, source in enumerate(sources)}
            for found in versions.values():
                found.sort(key=lambda item: (-item["added"], rank.get(item["source_id"], len(rank))))

            source_set, group_counts = {}, {}
            if facets:
                narrowed = any(scope.get(name) for name in ("news_days", "max_added_days", "tmdb_search_id"))
                within = {
                    "source": scope.get("source", ""),
                    "category_id": scope.get("category_id", ""),
                    "category_mode": scope.get("category_mode", "manual"),
                    "download_status": download_status,
                }
                if narrowed:
                    _, source_set, group_counts = self._query_group_counts(
                        conn, content_types, news_days=scope.get("news_days", 0),
                        max_added_days=scope.get("max_added_days", 0),
                        tmdb_search_id=scope.get("tmdb_search_id"), **within,
                    )
                else:
                    _, _, source_set, group_counts = self._get_scope_metadata(
                        content_types, group=scope.get("group", ""), **within
                    )
            return {
                "items": [self._title_from_versions(found) for found in versions.values() if found],
                "total": total,
                "group_counts": group_counts,
                "source_set": source_set,
            }
        finally:
            conn.close()

    def _list_titles(
        self, conn, content_types: list[str], order: str, download_status: str, searching: bool, scope: dict
    ) -> array:
        """Every title of a view, in order, as the row number of one of its versions."""
        having, having_params = "", []
        if download_status != "all":
            some = f"MAX({_ON_DISK})"
            if download_status == "not_downloaded":
                having = f"HAVING s.content_type != 'live' AND {some} = 0"
            else:
                having_params = [json.dumps(self._complete_series(conn, scope.get("source", "")))]
                if download_status == "partial":
                    having = f"HAVING s.content_type = 'series' AND {some} = 1 AND MAX({_IN_LIST}) = 0"
                else:
                    having = f"""HAVING s.content_type != 'live'
                        AND CASE s.content_type WHEN 'series' THEN MAX({_IN_LIST}) ELSE {some} END = 1"""
        category, mode = scope.get("category_id", ""), scope.get("category_mode", "manual")
        large = bool(category) and not searching and self._is_large_category(conn, category, mode)
        rows = array("q")
        # Groups are only searched when no title has the words in its name.
        for search_mode in ("fts", "group") if searching else ("",):
            from_clause, where, params = self._scope_sql(
                content_types, search_mode, by_title=True, start_from="title" if large else "", **scope
            )
            first, first_params = "", []
            if search_mode == "fts":
                sql, first_params = closeness(scope["search"])
                first = f"MIN({sql}), "
            rows.extend(
                row[0]
                for row in conn.execute(
                    f"SELECT MAX(s.rowid) FROM {from_clause} WHERE {where} "
                    f"GROUP BY s.content_type, {TITLE_KEY} {having} ORDER BY {first}{order}, s.content_type, {TITLE_KEY}",
                    params + having_params + first_params,
                )
            )
            if rows:
                break
        return rows

    @staticmethod
    def _is_large_category(conn, category_id: str, mode: str) -> bool:
        table = "category_cached_items" if mode == "automatic" else "category_manual_items"
        found = conn.execute(
            f"SELECT COUNT(*) FROM (SELECT 1 FROM {table} WHERE category_id = ? LIMIT ?)", (category_id, _LARGE_CATEGORY)
        ).fetchone()[0]
        return found == _LARGE_CATEGORY

    def category_title_counts(self, rules: tuple[str, list] | list | None = None) -> dict[str, int]:
        """Titles of each category as Browse shows them: all the versions of a movie count once.

        With *rules* (see source_rules_predicate), only what they keep.
        """
        rules_key = json.dumps(rules)
        with self._group_counts_lock:
            known, generation = dict(self._category_counts), self._group_counts_generation
        counts = {}
        conn = db_connect(self.db_path)
        try:
            self._ensure_denormalized(conn)
            register_filter_functions(conn)
            for category_id, mode in conn.execute("SELECT id, mode FROM custom_categories").fetchall():
                key = (rules_key, category_id)
                if key not in known:
                    from_clause, where, params = self._scope_sql(
                        [], category_id=category_id, category_mode=mode,
                        start_from="title" if self._is_large_category(conn, category_id, mode) else "",
                        extra_where_sql=rules[0] if rules else "", extra_where_params=rules[1] if rules else None,
                    )
                    known[key] = conn.execute(
                        f"SELECT COUNT(DISTINCT s.content_type || {TITLE_KEY}) FROM {from_clause} WHERE {where}", params
                    ).fetchone()[0]
                counts[category_id] = known[key]
        finally:
            conn.close()
        with self._group_counts_lock:
            if self._group_counts_generation == generation:
                self._category_counts.update({(rules_key, category_id): count for category_id, count in counts.items()})
        return counts

    def _remember_titles(self, key: tuple, rows: array, generation: int) -> None:
        with self._group_counts_lock:
            if self._group_counts_generation != generation:
                return
            self._title_lists[key] = rows
            size = sum(map(len, self._title_lists.values()))
            while size > _MOST_LISTED_TITLES and len(self._title_lists) > 1:
                size -= len(self._title_lists.popitem(last=False)[1])

    @staticmethod
    def _title_from_versions(versions: list[dict]) -> dict:
        """What Browse shows of a title, from its versions."""
        return {
            "name": min((item["name"] for item in versions), key=lambda name: (len(name), name)),
            "icon": next((item["icon"] for item in versions if item["icon"]), ""),
            "items": versions,
            "count": len(versions),
            "rating": max(item["rating"] for item in versions),
            "added": max(item["added"] for item in versions),
            "tmdb_id": next((number for item in versions if (number := tmdb_number(item.get("tmdb_id")))), None),
        }

    def browse_streams_db(
        self,
        content_type: str | list[str],
        search: str = "",
        group: str = "",
        source: str = "",
        news_days: int = 0,
        min_rating: float = 0,
        max_added_days: int = 0,
        sort_by: str = "",
        sort_order: str = "desc",
        page: int = 1,
        per_page: int = 50,
        tmdb_search_id: str | None = None,
        category_id: str = "",
        category_mode: str = "manual",
        extra_where_sql: str = "",
        extra_where_params: list | None = None,
        download_status: str = "all",
        facets: bool = True,
    ) -> dict:
        """Query streams directly from SQLite with filters, sort and pagination.

        Returns a dict with: {items, total, page, per_page, total_pages,
        group_counts, source_counts} where items are lightweight dicts
        containing only the fields needed by the browse UI.

        extra_where_sql/params inject caller-built predicates (e.g. source
        filter rules) into count and page queries; facets intentionally stay
        rule-agnostic.
        """
        search = search.strip()
        content_types = [content_type] if isinstance(content_type, str) else list(content_type)
        if not content_types:
            return {
                "items": [],
                "total": 0,
                "page": page,
                "per_page": per_page,
                "total_pages": 0,
                "group_counts": {},
                "source_set": {},
            }

        conn = db_connect(self.db_path)
        try:
            self._ensure_denormalized(conn)
            if extra_where_sql:
                register_filter_functions(conn)
            # Sorting — group_name/rating are denormalized columns so the
            # default and rating orders walk indexes instead of temp B-trees.
            # rating is never NULL after the backfill, so a bare column
            # reference keeps the (content_type, rating, ...) index usable.
            order_map = {
                "added": "s.added",
                "name": "lower(s.name)",
                "rating": "s.rating",
            }
            order_col = order_map.get(sort_by, "")
            if order_col:
                direction = "DESC" if sort_order == "desc" else "ASC"
                order_clause = f"{order_col} {direction}, s.source_id {direction}, s.stream_id {direction}"
            elif news_days > 0:
                order_clause = "s.added DESC, s.source_id ASC, s.stream_id ASC"
            else:
                order_clause = "lower(s.group_name), lower(s.name), s.source_id, s.stream_id"

            if per_page > 0:
                offset = (page - 1) * per_page
                limit_clause = "LIMIT ? OFFSET ?"
                limit_params: list = [per_page, offset]
            else:
                limit_clause = ""
                limit_params = []

            download = (
                self._download_condition(conn, download_status, source) if download_status != "all" else None
            )

            def build_scope_queries(search_mode: str):
                """Build count/page SQL for this scope."""
                from_clause, where_clause, params = self._scope_sql(
                    content_types, search_mode, search=search, group=group, source=source,
                    news_days=news_days, min_rating=min_rating, max_added_days=max_added_days,
                    tmdb_search_id=tmdb_search_id, category_id=category_id, category_mode=category_mode,
                    extra_where_sql=extra_where_sql, extra_where_params=extra_where_params,
                    download=download,
                )
                first, first_params = "", []
                if search_mode == "fts":
                    sql, first_params = closeness(search)
                    first = f"{sql}, "
                count_sql = f"SELECT COUNT(*) as cnt FROM {from_clause} WHERE {where_clause}"
                data_sql = f"""
                    SELECT s.source_id, s.content_type, s.stream_id, s.name,
                           s.category_id, s.added, s.rating, s.icon, s.tmdb_id,
                           s.container_ext,
                           COALESCE(NULLIF(s.group_name, ''), 'Unknown') as group_name
                    FROM {from_clause}
                    WHERE {where_clause}
                    ORDER BY {first}{order_clause}
                    {limit_clause}
                """
                return count_sql, data_sql, params, first_params

            # Baseline scopes (no narrowing filters, no injected predicates)
            # serve total + facets from the metadata cache; anything else
            # computes fresh.
            cacheable_scope = (
                not search
                and news_days <= 0
                and max_added_days <= 0
                and tmdb_search_id is None
                and min_rating <= 0
                and not extra_where_sql
            )
            if cacheable_scope:
                total, group_counts, source_set, _ = self._get_scope_metadata(
                    content_types,
                    source=source,
                    group=group,
                    category_id=category_id,
                    category_mode=category_mode,
                    download_status=download_status,
                )
                _, data_sql, qparams, _ = build_scope_queries("")
                rows = conn.execute(data_sql, qparams + limit_params).fetchall()
            else:
                initial_mode = "fts" if (search and tmdb_search_id is None) else ""
                count_sql, data_sql, qparams, first_params = build_scope_queries(initial_mode)
                rule_key = None
                if extra_where_sql and initial_mode == "" and not category_id:
                    rule_key = (
                        tuple(sorted(content_types)),
                        source,
                        group,
                        self._download_status_key(conn, download_status),
                        hashlib.md5(
                            (extra_where_sql + "\x00" + repr(sorted(map(str, extra_where_params or [])))).encode()
                        ).hexdigest(),
                    )
                    with self._group_counts_lock:
                        cached_rule_total = self._rule_total_cache.get(rule_key)
                        generation_at_read = self._group_counts_generation
                else:
                    cached_rule_total = None
                    generation_at_read = None
                if cached_rule_total is not None and generation_at_read == self._group_counts_generation:
                    total = cached_rule_total
                    _, data_sql, qparams, first_params = build_scope_queries("")
                else:
                    total = conn.execute(count_sql, qparams).fetchone()["cnt"]
                    # Two-phase search: group-name matches only surface when no
                    # stream name matched the FTS query.
                    if initial_mode == "fts" and total == 0:
                        count_sql, data_sql, qparams, first_params = build_scope_queries("group")
                        total = conn.execute(count_sql, qparams).fetchone()["cnt"]
                    if rule_key is not None:
                        with self._group_counts_lock:
                            if self._group_counts_generation == generation_at_read:
                                self._rule_total_cache[rule_key] = total
                rows = conn.execute(data_sql, qparams + first_params + limit_params).fetchall()
                # Facets never include source-rule predicates by design, so
                # baseline scopes can reuse the shared metadata cache even
                # when the item queries carry pushed-down rules.
                facet_cacheable = (
                    not search
                    and news_days <= 0
                    and max_added_days <= 0
                    and tmdb_search_id is None
                    and min_rating <= 0
                )
                if not facets:
                    group_counts, source_set = {}, {}
                elif facet_cacheable:
                    _fc_total, group_counts, source_set, _ = self._get_scope_metadata(
                        content_types,
                        source=source,
                        group=group,
                        category_id=category_id,
                        category_mode=category_mode,
                        download_status=download_status,
                    )
                else:
                    group_counts, source_set, _ = self._query_group_counts(
                        conn,
                        content_types,
                        source=source,
                        news_days=news_days,
                        max_added_days=max_added_days,
                        tmdb_search_id=tmdb_search_id,
                        category_id=category_id,
                        category_mode=category_mode,
                        download_status=download_status,
                    )

            # Resolve source names from in-memory config
            source_names = self.config_service.source_names()

            items = []
            for row in rows:
                items.append(self._browse_item_from_row(row, source_names))

            total_pages = (total + per_page - 1) // per_page if total > 0 and per_page > 0 else 0

            return {
                "items": items,
                "total": total,
                "page": page,
                "per_page": per_page,
                "total_pages": total_pages,
                "group_counts": group_counts,
                "source_set": source_set,
            }
        finally:
            conn.close()

    # ------------------------------------------------------------------
    # Stream source map
    # ------------------------------------------------------------------

    def _rebuild_stream_source_map_sync(self) -> None:
        sources = self._api_cache.get("sources", {})
        new_map: dict[str, dict[str, str]] = {"live": {}, "vod": {}, "series": {}}
        for source_id, source_cache in sources.items():
            for stream in source_cache.get("live_streams", []):
                sid = str(stream.get("stream_id", ""))
                if sid:
                    new_map["live"][sid] = source_id
            for stream in source_cache.get("vod_streams", []):
                sid = str(stream.get("stream_id", ""))
                if sid:
                    new_map["vod"][sid] = source_id
            for series in source_cache.get("series", []):
                sid = str(series.get("series_id", ""))
                if sid:
                    new_map["series"][sid] = source_id
        self._stream_source_map = new_map
        logger.info(
            f"Rebuilt stream-source map: {len(new_map['live'])} live, "
            f"{len(new_map['vod'])} vod, {len(new_map['series'])} series"
        )

    async def rebuild_stream_source_map(self) -> None:
        async with self._cache_lock:
            sources = self._api_cache.get("sources", {})

        def _build() -> dict[str, dict[str, str]]:
            new_map: dict[str, dict[str, str]] = {"live": {}, "vod": {}, "series": {}}
            for source_id, source_cache in sources.items():
                for stream in source_cache.get("live_streams", []):
                    sid = str(stream.get("stream_id", ""))
                    if sid:
                        new_map["live"][sid] = source_id
                for stream in source_cache.get("vod_streams", []):
                    sid = str(stream.get("stream_id", ""))
                    if sid:
                        new_map["vod"][sid] = source_id
                for series in source_cache.get("series", []):
                    sid = str(series.get("series_id", ""))
                    if sid:
                        new_map["series"][sid] = source_id
            return new_map

        new_map = await asyncio.to_thread(_build)
        async with self._stream_map_lock:
            self._stream_source_map = new_map
        logger.info(
            f"Rebuilt stream-source map: {len(new_map['live'])} live, "
            f"{len(new_map['vod'])} vod, {len(new_map['series'])} series"
        )

    # ------------------------------------------------------------------
    # Cache validity
    # ------------------------------------------------------------------

    def get_cache_age(self) -> float:
        """Return the age of the cache in seconds, or infinity if unknown."""
        last_refresh = self._api_cache.get("last_refresh")
        if not last_refresh:
            return float("inf")
        try:
            last_time = datetime.fromisoformat(last_refresh)
            return (datetime.now(timezone.utc) - last_time).total_seconds()
        except (ValueError, TypeError):
            return float("inf")

    def is_cache_valid(self) -> bool:
        age = self.get_cache_age()
        if age == float("inf"):
            return False
        return age < self.config_service.get_cache_ttl()

    # ------------------------------------------------------------------
    # Data accessors
    # ------------------------------------------------------------------

    def get_cached(self, key: str, source_id: str | None = None) -> list:
        sources = self._api_cache.get("sources", {})
        if source_id is not None:
            return sources.get(source_id, {}).get(key, [])
        result: list = []
        for src_cache in sources.values():
            result.extend(src_cache.get(key, []))
        return result

    def get_cached_with_source_info(self, key: str, category_key: str) -> tuple[list, list]:
        """Return (streams, categories) with _source_id/_source_name on each stream.

        Since source info is now injected at load/refresh time, this simply
        concatenates the original lists — no per-item dict copy.
        """
        sources = self._api_cache.get("sources", {})
        result: list = []
        all_categories: list = []
        for src_cache in sources.values():
            result.extend(src_cache.get(key, []))
            all_categories.extend(src_cache.get(category_key, []))
        return result, all_categories

    def get_source_for_stream(self, stream_id: str, stream_type: str = "live") -> str | None:
        return self._stream_source_map.get(stream_type, {}).get(str(stream_id))

    # ------------------------------------------------------------------
    # Upstream fetching
    # ------------------------------------------------------------------

    async def fetch_from_upstream(
        self,
        worker: BackgroundWorker,
        host: str,
        username: str,
        password: str,
        action: str,
        retries: int = 2,
        on_received: Callable[[int], None] | None = None,
    ) -> dict[str, Any]:
        """Ask a source for one list. ``on_received(bytes so far)`` is called while it arrives.

        The answer goes straight to a file, which *worker* reads: a list of
        100,000 titles would freeze every page. The result has the ``full``
        list and the ``slim`` one.
        """
        url = f"{host}/player_api.php"
        params = {"username": username, "password": password, "action": action}
        last_error: dict[str, Any] | None = None
        for attempt in range(retries + 1):
            start_time = time.time()
            try:
                http_client = self.http_client
                if http_client is None:
                    raise RuntimeError("HTTP client is not configured")
                client = await http_client.get_client()
                async with maybe_background_fetch(self.provider_gate):
                    async with client.stream("GET", url, params=params) as response:
                        path = worker.new_file()
                        await save_body(response, path, on_received)
                elapsed_ms = int((time.time() - start_time) * 1000)
                if response.status_code == 200:
                    key = next(key for key, _, name in REFRESH_STEP_DEFINITIONS if name == action)
                    read = await worker.call("read_list", path=path, key=key)
                    if read.get("error"):
                        last_error = {
                            **read["error"],
                            "status_code": 200,
                            "attempt": attempt + 1,
                            "duration_ms": elapsed_ms,
                        }
                        logger.error(
                            f"Unusable answer for {action}: {last_error['message']} "
                            f"(attempt {attempt + 1}/{retries + 1})",
                            extra=CONSOLE_ONLY,
                        )
                        if attempt < retries:
                            await asyncio.sleep(2**attempt)
                        continue

                    logger.debug(f"Fetched {action}: {read['count']} items in {elapsed_ms / 1000:.1f}s")
                    return {
                        "ok": True,
                        "action": action,
                        "full": SavedList(read["full"], read["count"]),
                        "slim": SavedList(read["slim"], read["count"]),
                        "status_code": 200,
                        "duration_ms": elapsed_ms,
                        "attempts": attempt + 1,
                        "error": None,
                    }
                else:
                    last_error = {
                        "type": "http_error",
                        "message": f"HTTP {response.status_code} while fetching {action}",
                        "status_code": response.status_code,
                        "attempt": attempt + 1,
                        "duration_ms": elapsed_ms,
                    }
                    logger.warning(
                        f"Fetch {action} failed with status {response.status_code} in {elapsed_ms / 1000:.1f}s"
                    )
            except httpx.TimeoutException:
                last_error = {
                    "type": "timeout",
                    "message": "Request timed out",
                    "attempt": attempt + 1,
                    "duration_ms": int((time.time() - start_time) * 1000),
                }
                logger.error(f"Timeout fetching {action} (attempt {attempt + 1}/{retries + 1})", extra=CONSOLE_ONLY)
            except httpx.RemoteProtocolError as e:
                last_error = {
                    "type": "protocol_error",
                    "message": str(e),
                    "attempt": attempt + 1,
                    "duration_ms": int((time.time() - start_time) * 1000),
                }
                logger.error(
                    f"Protocol error fetching {action}: {e} (attempt {attempt + 1}/{retries + 1})", extra=CONSOLE_ONLY
                )
            except httpx.ReadError as e:
                last_error = {
                    "type": "read_error",
                    "message": str(e),
                    "attempt": attempt + 1,
                    "duration_ms": int((time.time() - start_time) * 1000),
                }
                logger.error(
                    f"Read error fetching {action}: {e} (attempt {attempt + 1}/{retries + 1})", extra=CONSOLE_ONLY
                )
            except httpx.ConnectError as e:
                last_error = {
                    "type": "connection_error",
                    "message": str(e),
                    "attempt": attempt + 1,
                    "duration_ms": int((time.time() - start_time) * 1000),
                }
                logger.error(f"Connection error fetching {action}: {e}", extra=CONSOLE_ONLY)
                break
            except Exception as e:
                last_error = {
                    "type": "unexpected_error",
                    "message": str(e),
                    "attempt": attempt + 1,
                    "duration_ms": int((time.time() - start_time) * 1000),
                }
                logger.error(f"Error fetching {action}: {e}", extra=CONSOLE_ONLY)
                break
            if attempt < retries:
                await asyncio.sleep(2**attempt)
        return {
            "ok": False,
            "action": action,
            "status_code": (last_error or {}).get("status_code"),
            "duration_ms": (last_error or {}).get("duration_ms"),
            "attempts": retries + 1,
            "error": last_error
            or {
                "type": "unknown_error",
                "message": f"Unknown error while fetching {action}",
            },
        }

    # ------------------------------------------------------------------
    # Full cache refresh
    # ------------------------------------------------------------------

    async def _refresh_source_async(
        self,
        source: dict,
        source_idx: int,
        source_result: dict,
        existing_sources_ref: dict[str, dict],
        total_sources: int,
        progress: dict,
        worker: BackgroundWorker,
        full_lists: dict[str, dict[str, SavedList]],
    ) -> tuple[str, dict, bool]:
        """Fetch the six lists of a source. The whole titles go to *full_lists*, the slim ones are returned."""
        source_id = source.get("id", "default")
        source_name = source.get("name", source_id)
        host = source.get("host", "").rstrip("/")
        username = source.get("username", "")
        password = source.get("password", "")

        source_result["status"] = "running"

        progress["current_source"] = source_idx + 1
        progress["current_source_name"] = source_name
        progress["current_step"] = f"{source_name}: Initializing"
        progress["summary"] = self._build_refresh_summary(progress["source_results"], total_sources)
        self.save_refresh_progress(progress)

        logger.info(f"Refreshing source: {source_name}")

        # Start with an empty cache — no deep copy of existing data.
        # On success we store fresh data; on failure we shallow-copy only
        # the specific step's list from the existing cache (selective rollback).
        source_cache: dict[str, Any] = {}
        existing_source = existing_sources_ref.get(source_id, {})
        source_updated = False

        for step_idx, (cache_key, label, action) in enumerate(REFRESH_STEP_DEFINITIONS):
            step_result = source_result["steps"][step_idx]
            step_result["status"] = "running"
            step_result["error"] = None
            step_result["duration_ms"] = None
            step_result["preserved_existing"] = False

            def received(size: int, step: dict = step_result) -> None:
                step["received"] = size
                progress["percent"] = max(progress["percent"], self._fetch_percent(progress["source_results"]))
                self._show_progress(progress)

            progress["current_step"] = f"{source_name}: {label}"
            progress["summary"] = self._build_refresh_summary(progress["source_results"], total_sources)
            progress["percent"] = max(progress["percent"], self._fetch_percent(progress["source_results"]))
            self.save_refresh_progress(progress)
            logger.info(
                f"[{source_name}] Step {step_idx + 1}/{len(REFRESH_STEP_DEFINITIONS)}: {label} "
                f"(progress: {progress['percent']}%)"
            )

            fetch_result = await self.fetch_from_upstream(
                worker, host, username, password, action, on_received=received
            )
            step_result["duration_ms"] = fetch_result.get("duration_ms")
            if fetch_result.get("ok"):
                full = fetch_result["full"]
                if not full and existing_source.get(cache_key):
                    # Seen when a provider is in trouble: it answers "200 OK"
                    # with an empty list. Taking it would wipe the catalogue.
                    fetch_result = {
                        "ok": False,
                        "error": {
                            "type": "empty_response",
                            "message": "The provider sent an empty list",
                        },
                    }
            if fetch_result.get("ok"):
                full_lists.setdefault(source_id, {})[cache_key] = full
                source_cache[cache_key] = await asyncio.to_thread(list, fetch_result["slim"])
                step_result["status"] = "success"
                step_result["count"] = len(full)
                source_updated = True
            else:
                # Selective rollback: shallow-copy only this step's existing list
                source_cache[cache_key] = list(existing_source.get(cache_key, []))
                source_cache.setdefault("_preserved_steps", []).append(cache_key)
                error = dict(fetch_result.get("error") or {})
                step_result["status"] = "failed"
                step_result["error"] = error
                step_result["preserved_existing"] = bool(source_cache[cache_key])
                step_result["count"] = len(source_cache.get(cache_key, []))
                source_result["errors"].append(
                    {
                        "key": cache_key,
                        "label": label,
                        "preserved_existing": step_result["preserved_existing"],
                        **error,
                    }
                )
                progress["last_error"] = self._format_step_error(source_name, label, error)

            source_result["counts"] = self._build_source_counts(source_cache)
            source_result["status"] = self._derive_source_status(source_result)
            progress["summary"] = self._build_refresh_summary(progress["source_results"], total_sources)
            progress["percent"] = max(progress["percent"], self._fetch_percent(progress["source_results"]))
            self.save_refresh_progress(progress)

        if source_updated:
            source_cache["last_refresh"] = datetime.now(timezone.utc).isoformat()
        elif existing_source.get("last_refresh"):
            source_cache["last_refresh"] = existing_source["last_refresh"]

        source_result["counts"] = self._build_source_counts(source_cache)
        source_result["last_refresh"] = source_cache.get("last_refresh")
        source_result["status"] = self._derive_source_status(source_result)

        return source_id, source_cache, source_updated

    def _refresh_task_done(self, task: asyncio.Task) -> None:
        if self._refresh_task is task:
            self._refresh_task = None
        try:
            task.result()
        except asyncio.CancelledError:
            self._waiting_refresh = None
            logger.info("Cache refresh task cancelled")
        except Exception:
            logger.exception("Unhandled exception in cache refresh task")
        self._start_waiting_refresh()

    def _start_waiting_refresh(self) -> None:
        if self._waiting_refresh is not None:
            (callback,), self._waiting_refresh = self._waiting_refresh, None
            self.start_refresh(callback)

    def refresh_after_change(self, on_cache_refreshed=None) -> bool:
        """Refresh now, or as soon as the current work ends: it started with the old accounts.

        Returns whether the refresh started now.
        """
        if self.start_refresh(on_cache_refreshed):
            return True
        self._waiting_refresh = (on_cache_refreshed,)
        return False

    def start_refresh(self, on_cache_refreshed=None) -> bool:
        """Start one background refresh task, returning whether it was started."""
        if self._maintenance_active:
            return False
        if self._refresh_lock.locked():
            return False
        if self._refresh_task is not None and not self._refresh_task.done():
            return False
        self._refresh_cancel_requested = False
        self._refresh_cancel_reason = ""
        self._refresh_task = asyncio.create_task(self.refresh_cache(on_cache_refreshed=on_cache_refreshed))
        self._refresh_task.add_done_callback(self._refresh_task_done)
        return True

    async def wait_for_refresh(self) -> bool:
        """Wait for the currently owned refresh without treating its cancellation as shutdown."""
        task = self._refresh_task
        if task is None:
            return False
        try:
            return await task
        except asyncio.CancelledError:
            # A user cancellation cancels the child refresh task. A shutdown
            # cancellation cancels this caller too and must still propagate.
            current_task = asyncio.current_task()
            if current_task is not None and current_task.cancelling():
                raise
            return False

    async def _persist_cancelled_progress(self, reason: str = "Cancelled by user") -> None:
        progress = self._normalise_refresh_progress(self._api_cache.get("refresh_progress"))
        progress["in_progress"] = False
        progress["status"] = "cancelled"
        progress["phase"] = "cancelled"
        progress["current_step"] = "Cancelled"
        progress["current_source_name"] = ""
        progress["percent"] = 0
        progress["finished_at"] = datetime.now(timezone.utc).isoformat()
        progress["last_error"] = reason
        progress["summary"] = self._build_refresh_summary(
            progress.get("source_results", []),
            progress.get("total_sources", 0),
        )
        async with self._cache_lock:
            self._api_cache["refresh_in_progress"] = False
        await self._flush_pending_progress_saves()
        await self.save_refresh_progress_async(progress, force=True)

    async def cancel_refresh(self, reason: str = "Cancelled by user") -> bool:
        """Cancel the active refresh and wait until no refresh work remains."""
        task = self._refresh_task
        if task is not None and not task.done() and self._guide_task is not None:
            self._guide_task.cancel()
            await asyncio.wait([task])
            journal("cache", "TV guide refresh stopped", {"reason": reason}, "warning")
            return True
        if task is not None and not task.done():
            self._refresh_cancel_requested = True
            self._refresh_cancel_reason = reason
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
            try:
                await self._persist_cancelled_progress(reason)
            finally:
                self._refresh_cancel_requested = False
                self._refresh_cancel_reason = ""
            journal("cache", "Cache refresh cancelled", {"reason": reason}, "warning")
            return True

        progress = self.load_refresh_progress()
        if progress.get("in_progress") or self._api_cache.get("refresh_in_progress"):
            await self._persist_cancelled_progress(reason)
        return False

    async def refresh_cache(self, on_cache_refreshed=None) -> bool:
        """Run one cache refresh, never overlapping another refresh."""
        if self._maintenance_active:
            logger.info("Database maintenance is running, skipping cache refresh")
            return False
        if self._refresh_lock.locked():
            logger.info("Refresh already running, skipping")
            return False
        async with self._refresh_lock:
            refreshed = await self._refresh_cache_locked(on_cache_refreshed)
        if refreshed and not self._after_refresh_started:
            self._start_after_refresh()
        self._after_refresh_started = False
        return refreshed

    def _start_after_refresh(self) -> None:
        if self.after_refresh is None:
            return
        self._after_refresh_started = True
        # Not awaited: it may have to wait for downloads.
        task = asyncio.create_task(self.after_refresh())
        self.after_refresh_tasks.add(task)
        task.add_done_callback(self.after_refresh_tasks.discard)

    async def _refresh_guide(self, progress: dict) -> None:
        """Bring the TV guide up to date, as the last part of a refresh. The catalogue is already in use."""
        guides = {result["source_id"]: result["guide"] for result in progress["source_results"]}
        start = _PREPARED_PERCENT * self._catalogue_share

        def tell(what: str, source_id: str, value: float) -> None:
            if what == "merged":
                share = _GUIDE_DOWNLOAD_SHARE + (1 - _GUIDE_DOWNLOAD_SHARE) * value
            else:
                guide = guides.get(source_id, {})
                if what == "received":
                    guide.update(status="running", received=int(value))
                else:
                    guide["status"] = "success" if value else "failed"
                share = _GUIDE_DOWNLOAD_SHARE * sum(
                    1 if guide["status"] in ("success", "failed")
                    else min(0.95, guide["received"] / guide["expected"]) if guide["expected"]
                    else 0
                    for guide in guides.values()
                ) / max(len(guides), 1)
            progress["percent"] = max(progress["percent"], int(start + share * (99 - start)))
            self._show_progress(progress)

        progress["phase"] = "guide"
        progress["current_source_name"] = ""
        progress["current_step"] = "Updating the TV guide"
        progress["percent"] = max(progress["percent"], int(start))
        self.save_refresh_progress(progress)
        announce("cache")  # the new titles are there
        # A task of its own: stopping it leaves the refresh as it is, complete.
        self._guide_task = asyncio.create_task(self.epg_service.refresh_epg_cache(tell))
        try:
            await asyncio.wait([self._guide_task])
        finally:
            self._guide_task.cancel()
            await asyncio.wait([self._guide_task])
            self._guide_task = None

    async def _refresh_cache_locked(self, on_cache_refreshed=None) -> bool:
        """Refresh all cached data from all configured sources.

        *on_cache_refreshed* is an optional async callback invoked after a
        successful data fetch (used to refresh pattern categories, etc.).
        """
        existing_progress = await asyncio.to_thread(self.load_refresh_progress)
        if existing_progress.get("in_progress"):
            # Use heartbeat_at (updated periodically) for the staleness guard,
            # not started_at (immutable, used for UI elapsed-time display).
            last_activity = existing_progress.get("heartbeat_at") or existing_progress.get("started_at")
            if last_activity:
                try:
                    last_activity_time = datetime.fromisoformat(last_activity)
                    if (datetime.now(timezone.utc) - last_activity_time).total_seconds() < 600:
                        logger.info("Refresh already in progress, skipping")
                        return False
                except (ValueError, TypeError):
                    pass

        # If a download is currently transferring in the cart, delay the refresh
        # until it completes so we don't compete with it for upstream
        # bandwidth / rate limits. Only an active transfer counts — gaps between
        # queued items let the refresh slip in (per-fetch gating then handles
        # downloads that start mid-refresh). We keep `in_progress=True` so
        # concurrent refresh triggers coalesce into a single waiter.
        if self.cart_service is not None and self.cart_service.is_download_transferring():
            logger.info("Cache refresh delayed: download in progress in cart")
            await self._log_activity("warning", "Cache refresh delayed — download in progress")
            wait_started_at = datetime.now(timezone.utc).isoformat()
            async with self._cache_lock:
                self._api_cache["refresh_in_progress"] = True
            self.save_refresh_progress(
                {
                    "in_progress": True,
                    "status": "waiting",
                    "phase": "waiting",
                    "current_source": 0,
                    "total_sources": 0,
                    "current_source_name": "",
                    "current_step": "Waiting for active download to finish",
                    "percent": 0,
                    "started_at": wait_started_at,
                    "heartbeat_at": wait_started_at,
                    "finished_at": None,
                    "last_error": "",
                    "source_results": [],
                    "summary": self._default_refresh_summary(),
                }
            )

            max_wait_seconds = 24 * 3600  # safety cap
            poll_interval = 30
            heartbeat_interval = 300  # refresh started_at every 5min so the
            # 600s staleness guard at the top keeps
            # coalescing concurrent refresh triggers
            waited = 0
            last_heartbeat = 0
            try:
                while self.cart_service.is_download_transferring():
                    if waited >= max_wait_seconds:
                        logger.warning(
                            "Cache refresh waited %ss for downloads to finish; aborting",
                            waited,
                        )
                        await self._log_activity(
                            "error", f"Cache refresh aborted — waited {waited}s for downloads to finish"
                        )
                        await self._emit_webhook(
                            "cache.refresh.failed",
                            {"status": "failed", "error": "Cache refresh aborted: download still in progress", "waited_seconds": waited},
                        )
                        async with self._cache_lock:
                            self._api_cache["refresh_in_progress"] = False
                        self.save_refresh_progress(
                            {
                                "in_progress": False,
                                "status": "failed",
                                "phase": "complete",
                                "current_source": 0,
                                "total_sources": 0,
                                "current_source_name": "",
                                "current_step": "Aborted: download still active after wait",
                                "percent": 0,
                                "started_at": wait_started_at,
                                "finished_at": datetime.now(timezone.utc).isoformat(),
                                "last_error": "Cache refresh aborted: download still in progress",
                                "source_results": [],
                                "summary": self._default_refresh_summary(),
                            }
                        )
                        return False
                    await asyncio.sleep(poll_interval)
                    waited += poll_interval
                    if waited - last_heartbeat >= heartbeat_interval:
                        last_heartbeat = waited
                        self.save_refresh_progress(
                            {
                                "in_progress": True,
                                "status": "waiting",
                                "phase": "waiting",
                                "current_source": 0,
                                "total_sources": 0,
                                "current_source_name": "",
                                "current_step": (f"Waiting for active download to finish ({waited // 60} min)"),
                                "percent": 0,
                                "started_at": wait_started_at,
                                "heartbeat_at": datetime.now(timezone.utc).isoformat(),
                                "finished_at": None,
                                "last_error": "",
                                "source_results": [],
                                "summary": self._default_refresh_summary(),
                            }
                        )
            except asyncio.CancelledError:
                await self._persist_cancelled_progress("Cancelled while waiting for downloads")
                await self._emit_webhook(
                    "cache.refresh.cancelled",
                    {"status": "cancelled", "started_at": wait_started_at, "error": "Cancelled while waiting for downloads"},
                )
                raise

            logger.info("Download finished after %ss, resuming cache refresh", waited)

        config = self.config_service.config
        sources = config.get("sources", [])
        uses_source_list = bool(sources)

        # Backward compat
        if not sources and config.get("xtream", {}).get("host"):
            sources = [
                {
                    "id": "default",
                    "name": "Default",
                    "host": config["xtream"]["host"],
                    "username": config["xtream"]["username"],
                    "password": config["xtream"]["password"],
                    "enabled": True,
                    "prefix": "",
                    "filters": config.get("filters", {}),
                }
            ]

        enabled_sources = [
            s for s in sources if s.get("enabled", True) and s.get("host") and s.get("username") and s.get("password")
        ]

        if not enabled_sources:
            logger.info("Cannot refresh - no valid sources configured")
            await self._log_activity("warning", "Cache refresh skipped — no valid sources configured")
            await self._emit_webhook(
                "cache.refresh.failed",
                {"status": "failed", "error": "No valid sources configured", "total_sources": 0},
            )
            async with self._cache_lock:
                self._api_cache["refresh_in_progress"] = False
            self.save_refresh_progress(
                {
                    "in_progress": False,
                    "status": "failed",
                    "phase": "complete",
                    "current_source": 0,
                    "total_sources": 0,
                    "current_source_name": "",
                    "current_step": "No valid sources configured",
                    "percent": 0,
                    "started_at": datetime.now(timezone.utc).isoformat(),
                    "finished_at": datetime.now(timezone.utc).isoformat(),
                    "last_error": "No valid sources configured",
                    "source_results": [],
                    "summary": self._default_refresh_summary(),
                }
            )
            return False

        total_sources = len(enabled_sources)

        async with self._cache_lock:
            raw_sources = self._api_cache.get("sources", {})
            self._api_cache["refresh_in_progress"] = True
        # Lightweight snapshot: just record which sources exist and their
        # last_refresh timestamps.  The full stream data is NOT copied here;
        # _refresh_source_async reads from raw_sources directly and only
        # shallow-copies individual step lists on failure (selective rollback).
        existing_source_ids = set(raw_sources.keys())
        existing_last_refresh: dict[str, str | None] = {
            sid: src.get("last_refresh") for sid, src in raw_sources.items()
        }

        expected = self._expected_sizes(existing_progress.get("source_results", []))
        source_results = [
            self._build_source_result(
                source.get("id", "default"),
                source.get("name", source.get("id", "default")),
                existing_last_refresh.get(source.get("id", "default")),
                expected,
            )
            for source in enabled_sources
        ]
        guide_is_due = self.epg_service is not None and self.epg_service.is_refresh_due()
        self._catalogue_share = _SHARE_BEFORE_GUIDE if guide_is_due else 1.0
        self._after_refresh_started = False
        for result in source_results:
            before = next((r for r in existing_progress["source_results"] if r.get("source_id") == result["source_id"]), {})
            guide = before.get("guide") or {}
            result["guide"] = {
                "status": "pending" if guide_is_due else "skipped",
                "received": 0,
                "expected": (guide.get("received") if guide.get("status") == "success" else guide.get("expected")) or 0,
            }
        progress = self._normalise_refresh_progress(
            {
                "in_progress": True,
                "status": "running",
                "phase": "sources",
                "current_source": 0,
                "total_sources": total_sources,
                "current_source_name": "",
                "current_step": "Initializing...",
                "percent": 0,
                "started_at": datetime.now(timezone.utc).isoformat(),
                "finished_at": None,
                "last_error": "",
                "source_results": source_results,
                "summary": self._build_refresh_summary(source_results, total_sources),
            }
        )
        self.save_refresh_progress(progress)

        logger.info(f"Starting full refresh at {datetime.now(timezone.utc).isoformat()} for {total_sources} source(s)")
        await self._log_activity("info", f"Cache refresh started ({total_sources} source(s))")
        await self._emit_webhook(
            "cache.refresh.started",
            {"total_sources": total_sources, "started_at": progress.get("started_at")},
        )

        new_sources_cache: dict[str, dict] = {}
        any_source_updated = False
        persistence_failed = False
        final_status = "failed"
        worker = BackgroundWorker(self.data_dir)
        full_lists: dict[str, dict[str, SavedList]] = {}

        try:
            tasks = [
                self._refresh_source_async(
                    source,
                    source_idx,
                    progress["source_results"][source_idx],
                    raw_sources,
                    total_sources,
                    progress,
                    worker,
                    full_lists,
                )
                for source_idx, source in enumerate(enabled_sources)
            ]
            results = await asyncio.gather(*tasks)
            if self._refresh_cancel_requested:
                raise asyncio.CancelledError

            for source_id, source_cache, source_updated in results:
                if source_updated:
                    any_source_updated = True
                if source_updated or source_id in existing_source_ids:
                    new_sources_cache[source_id] = source_cache

            summary = self._build_refresh_summary(progress["source_results"], total_sources)
            failed_sources = summary.get("failed_sources", 0)
            partial_sources = summary.get("partial_sources", 0)

            if new_sources_cache or existing_source_ids:
                names = {source.get("id", "default"): source.get("name", "") for source in enabled_sources}

                def saved(source_id: str, share: float) -> None:
                    progress["current_source_name"] = names.get(source_id, "")
                    progress["percent"] = int(
                        (_FETCHED_PERCENT + share * (_SAVED_PERCENT - _FETCHED_PERCENT)) * self._catalogue_share
                    )
                    self._show_progress(progress)

                def prepared(kind: str, share: float) -> None:
                    started = progress["phase"] == "browse"
                    progress["phase"] = "browse"
                    progress["current_source_name"] = _KIND_NAMES.get(kind, "")
                    progress["current_step"] = "Preparing Browse"
                    progress["percent"] = int(
                        (_SAVED_PERCENT + share * (_PREPARED_PERCENT - _SAVED_PERCENT)) * self._catalogue_share
                    )
                    if started:
                        self._show_progress(progress)
                    else:
                        self.save_refresh_progress(progress)

                progress["phase"] = "saving"
                progress["current_source_name"] = ""
                progress["current_step"] = "Saving the catalogue"
                progress["percent"] = int(_FETCHED_PERCENT * self._catalogue_share)
                self.save_refresh_progress(progress)
                async with self._cache_lock:
                    if uses_source_list:
                        # A source may have been deleted while its lists were loading.
                        configured = {source.get("id", "default") for source in self.config_service.config["sources"]}
                        new_sources_cache = {
                            source_id: source_cache
                            for source_id, source_cache in new_sources_cache.items()
                            if source_id in configured
                        }
                    self._api_cache["sources"] = new_sources_cache
                    # Always update last_refresh so the UI shows the most recent
                    # attempt time. The last_refresh_outcome field distinguishes
                    # success from failure.
                    self._api_cache["last_refresh"] = datetime.now(timezone.utc).isoformat()
                    self._api_cache["refresh_in_progress"] = False
                await asyncio.to_thread(self._inject_source_info)
                await self.rebuild_stream_source_map()
                await asyncio.to_thread(self._rebuild_stream_index)
                try:
                    await self.save_cache_to_disk_async(worker, full_lists, saved)
                except Exception:
                    persistence_failed = True
                    raise

                try:
                    if self._refresh_cancel_requested:
                        raise asyncio.CancelledError
                    if on_cache_refreshed and any_source_updated:
                        progress["in_progress"] = True
                        progress["phase"] = "categories"
                        progress["current_source"] = total_sources
                        progress["current_source_name"] = "Browse categories"
                        progress["current_step"] = "Refreshing configured browse categories..."
                        progress["percent"] = int(_SAVED_PERCENT * self._catalogue_share)
                        progress["summary"] = summary
                        await self.save_refresh_progress_async(progress, force=True)
                        await on_cache_refreshed()
                except BaseException:
                    self.invalidate_group_counts_cache()
                    raise
                # After the categories, to have them too.
                self.stop_preparing()
                await self.prepare_browse(worker, replace=True, on_progress=prepared)

                if failed_sources or partial_sources:
                    final_status = "partial" if any_source_updated or partial_sources else "failed"
                else:
                    final_status = "success" if any_source_updated else "failed"

                logger.info(
                    f"Refresh complete with status={final_status}. Total: {summary['live_streams']} live, "
                    f"{summary['vod_streams']} vod, {summary['series']} series"
                )
                level = "info" if final_status == "success" else "warning"
                msg = f"Cache refresh completed ({final_status}): {summary['live_streams']} live, {summary['vod_streams']} vod, {summary['series']} series"
                details = {"status": final_status, **summary}
                # Add per-source error details if any
                failed_steps = []
                for sr in progress.get("source_results", []):
                    for err in sr.get("errors", []):
                        failed_steps.append(
                            f"{sr.get('source_name', sr.get('source_id', '?'))}: {err.get('label', '?')}"
                        )
                if failed_steps:
                    details["failed_steps"] = failed_steps
                await self._log_activity(level, msg, details)
                if guide_is_due:
                    if final_status != "failed":
                        self._start_after_refresh()
                    await self._refresh_guide(progress)
            else:
                logger.warning("Refresh completed but no data was fetched from any source")
                await self._log_activity("error", "Cache refresh failed — no data fetched from any source")
                async with self._cache_lock:
                    self._api_cache["refresh_in_progress"] = False
                    self._api_cache["last_refresh"] = datetime.now(timezone.utc).isoformat()
                final_status = "failed"
        except Exception as exc:
            logger.error(f"Cache refresh failed unexpectedly: {exc}", extra=CONSOLE_ONLY)
            await self._log_activity("error", f"Cache refresh failed unexpectedly: {exc}")
            progress["last_error"] = progress.get("last_error") or str(exc)
            final_status = "failed" if persistence_failed else ("partial" if any_source_updated else "failed")
            async with self._cache_lock:
                self._api_cache["refresh_in_progress"] = False
        finally:
            await worker.close()
            current_task = asyncio.current_task()
            cancelled = self._refresh_cancel_requested or (current_task is not None and current_task.cancelling())
            async with self._cache_lock:
                self._api_cache["refresh_in_progress"] = False
            await self._flush_pending_progress_saves()
            finished_at = datetime.now(timezone.utc).isoformat()
            progress["in_progress"] = False
            if cancelled:
                progress["status"] = "cancelled"
                progress["phase"] = "cancelled"
                progress["current_step"] = "Cancelled"
                progress["percent"] = 0
                progress["last_error"] = (
                    self._refresh_cancel_reason or progress.get("last_error") or "Cancelled by user"
                )
            else:
                progress["status"] = final_status
                progress["phase"] = "complete"
                progress["current_step"] = {
                    "success": "Complete",
                    "partial": "Complete with warnings",
                    "failed": "Refresh failed",
                }.get(final_status, "Complete")
                progress["percent"] = 100 if total_sources else 0
            progress["current_source"] = total_sources
            progress["current_source_name"] = ""
            progress["finished_at"] = finished_at
            progress["summary"] = self._build_refresh_summary(progress["source_results"], total_sources)
            if not cancelled and final_status == "failed" and not progress.get("last_error"):
                progress["last_error"] = "Refresh failed for every source"
            await self.save_refresh_progress_async(progress, force=True)
            event_name = (
                "cache.refresh.cancelled" if cancelled
                else "cache.refresh.failed" if final_status == "failed"
                else "cache.refresh.completed"
            )
            await self._emit_webhook(
                event_name,
                {
                    "status": "cancelled" if cancelled else final_status,
                    "started_at": progress.get("started_at"),
                    "finished_at": finished_at,
                    "total_sources": total_sources,
                    "summary": progress.get("summary", {}),
                    "error": progress.get("last_error") or None,
                },
            )
            if not cancelled and final_status in {"partial", "failed"} and self.notification_service:
                try:
                    await self.notification_service.send_cache_refresh_failure_notification(progress)
                except Exception as exc:
                    logger.error(f"Failed to dispatch cache refresh notification: {exc}")
        return not cancelled and final_status in {"success", "partial"}

    # ------------------------------------------------------------------
    # Clear
    # ------------------------------------------------------------------

    async def clear_cache(self) -> None:
        if self._maintenance_active:
            raise RuntimeError("Database maintenance is in progress")
        await self.cancel_refresh("Cache cleared while refresh was active")
        async with self._cache_lock:
            self._api_cache = {"sources": {}, "last_refresh": None, "refresh_in_progress": False}
        async with self._stream_map_lock:
            self._stream_source_map = {"live": {}, "vod": {}, "series": {}}
        self._stream_index = {}
        self._source_names = {}
        self.stop_preparing()
        self.invalidate_group_counts_cache()
        async with self._db_write_lock:
            forget_views(self.data_dir)
            await asyncio.to_thread(self._clear_catalogue_in_db)
        self.invalidate_group_counts_cache()  # what was asked for meanwhile
        announce("cache")
        journal("cache", "Catalogue cleared", level="warning")

    def _clear_catalogue_in_db(self) -> None:
        conn = db_connect(self.db_path)
        try:
            for table in ("stream_order", "source_categories", "source_last_refresh", "cache_meta"):
                conn.execute(f"DELETE FROM {table}")
            conn.commit()
            self._delete_streams(conn, [row[0] for row in conn.execute("SELECT rowid FROM streams")], None)
        except Exception as e:
            logger.error(f"Failed to clear cache in DB: {e}")
        finally:
            conn.close()
