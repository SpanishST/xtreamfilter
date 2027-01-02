"""Cart service — download queue management and background download worker."""
from __future__ import annotations

import asyncio
import contextlib
import errno
import hashlib
import json
import logging
import os
import re
import shutil
import subprocess
import time
import unicodedata
import uuid
from collections import Counter, deque
from collections.abc import Callable
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Optional
from xml.dom import minidom
from xml.etree.ElementTree import Element, SubElement, tostring

import httpx

from app.clock import now_iso
from app.database import DB_NAME, db_connect
from app.journal import CONSOLE_ONLY, journal
from app.live import announce
from app.models.xtream import PLAYER_PROFILES
from app.services.config_service import resolve_download_destination
from app.services.monitor_service import _normalize_imdb_id, _normalize_tmdb_id
from app.services.title_details_service import str_val
from app.services.xtream_service import compact_episode_info

if TYPE_CHECKING:
    from app.services.config_service import ConfigService
    from app.services.http_client import HttpClientService
    from app.services.jellyfin_service import JellyfinService
    from app.services.monitor_service import MonitorService
    from app.services.notification_service import NotificationService
    from app.services.provider_gate import ProviderGate
    from app.services.xtream_service import XtreamService
    from app.services.webhook_service import WebhookService

logger = logging.getLogger(__name__)

DAY_NAMES = ("monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday")


#: Seconds to wait before each new try after the connection was lost.
NETWORK_RETRY_DELAYS = (10, 30, 120, 300)


class _DownloadCancelled(Exception):
    """The user cancelled the current download."""


def sanitize_filename(name: str | None) -> str:
    name = unicodedata.normalize("NFC", str(name or ""))
    name = re.sub(r'[<>:"/\\|?*]', "", name)
    name = re.sub(r"\s+", " ", name).strip()
    name = name.strip(".")
    return name or "untitled"


def get_player_headers(profile_key: str = "tivimate") -> dict:
    profile = PLAYER_PROFILES.get(profile_key, PLAYER_PROFILES["tivimate"])
    return dict(profile["headers"])


def _partial_file_hash(path: str, sample_size: int = 1024 * 1024) -> str:
    """Hash the first and last *sample_size* bytes of a file for quick integrity checks."""
    h = hashlib.sha256()
    try:
        size = os.path.getsize(path)
        with open(path, "rb") as f:
            h.update(f.read(sample_size))
            if size > sample_size:
                f.seek(max(0, size - sample_size))
                h.update(f.read(sample_size))
    except OSError:
        return ""
    return h.hexdigest()


#: A copy is written to the disk every so many bytes. Otherwise the memory of the computer takes gigabytes at once:
#: the progress would end long before the copy.
_COPY_SYNC_BYTES = 32 * 1024 * 1024
#: The speed of a copy is that of its last seconds.
_COPY_SPEED_SECONDS = 10


def _write_to_disk(fd: int) -> None:
    try:
        getattr(os, "fdatasync", os.fsync)(fd)
    except OSError as exc:
        # Some network and FUSE folders cannot. Anything else means lost data.
        if exc.errno not in (errno.EINVAL, errno.ENOSYS, errno.ENOTSUP):
            raise


def copy_file(source: str, target: str, report: Callable[[int], None]) -> None:
    """Copy a file with its dates, telling ``report`` how many bytes are on the disk. It can raise to stop the copy."""
    done = 0
    with open(source, "rb") as src, open(target, "wb") as dst:
        report(0)
        while chunk := src.read(1024 * 1024):
            dst.write(chunk)
            done += len(chunk)
            if done % _COPY_SYNC_BYTES < len(chunk):
                dst.flush()
                _write_to_disk(dst.fileno())
                report(done)
        dst.flush()
        _write_to_disk(dst.fileno())
    report(done)
    try:
        shutil.copystat(source, target)
    except OSError as exc:
        logger.debug("Could not copy the dates and rights of %s: %s", source, exc)


def release_file_cache(path: str) -> None:
    """Best-effort release of clean Linux page-cache pages for *path*.

    This is advisory and intentionally ignored on filesystems that do not
    support it, such as some CIFS/NFS configurations. It only affects this
    file; it does not use the global ``drop_caches`` mechanism.
    """
    if not path or not hasattr(os, "posix_fadvise"):
        return
    try:
        try:
            fd = os.open(path, os.O_RDWR)
        except OSError:
            fd = os.open(path, os.O_RDONLY)
        try:
            # A cross-filesystem copy may still have dirty destination pages.
            # Flush them before asking the kernel to discard clean cache pages.
            try:
                os.fsync(fd)
            except OSError:
                pass
            os.posix_fadvise(fd, 0, 0, os.POSIX_FADV_DONTNEED)
        finally:
            os.close(fd)
    except (AttributeError, OSError) as exc:
        logger.debug("Could not release file cache for %s: %s", path, exc)


# ------------------------------------------------------------------
# NFO generation helpers (Jellyfin / Kodi compatible)
# ------------------------------------------------------------------

def _xml_prettify(elem: Element) -> str:
    """Return a pretty-printed XML string with Jellyfin-compatible declaration."""
    rough = tostring(elem, encoding="unicode")
    parsed = minidom.parseString(rough)
    pretty = parsed.toprettyxml(indent="  ", encoding=None)
    # Replace default declaration with Jellyfin/Kodi-compatible one
    pretty = pretty.replace(
        '<?xml version="1.0" ?>',
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>',
    )
    return pretty


def _add_text(parent: Element, tag: str, text) -> None:
    """Add a text sub-element if the text is non-empty."""
    t = str_val(text)
    if t:
        el = SubElement(parent, tag)
        el.text = t.strip()


def _add_uniqueid(parent: Element, provider: str, value: str, default: bool = False) -> None:
    """Add a <uniqueid type="provider"> tag (Kodi/Jellyfin standard)."""
    el = SubElement(parent, "uniqueid")
    el.set("type", provider)
    if default:
        el.set("default", "true")
    el.text = str(value).strip()


def _add_ratings(parent: Element, value: float, name: str = "default", max_val: int = 10) -> None:
    """Add a <ratings> block with proper Jellyfin/Kodi structure."""
    ratings_el = SubElement(parent, "ratings")
    rating_el = SubElement(ratings_el, "rating")
    rating_el.set("name", name)
    rating_el.set("max", str(max_val))
    rating_el.set("default", "true")
    val_el = SubElement(rating_el, "value")
    val_el.text = f"{value:.1f}"


def _add_thumb(parent: Element, url: str, aspect: str = "poster") -> None:
    """Add a <thumb aspect="..."> tag for Jellyfin/Kodi image references."""
    el = SubElement(parent, "thumb")
    el.set("aspect", aspect)
    el.text = url


def _extract_year(info: dict) -> str:
    """Try to extract a 4-digit year from various Xtream info fields."""
    for key in ("releasedate", "releaseDate", "release_date", "year"):
        val = str(info.get(key, "")).strip()
        if val:
            m = re.search(r"(\d{4})", val)
            if m:
                return m.group(1)
    return ""


def generate_movie_nfo(info: dict, name: str = "") -> str:
    """Generate a Jellyfin-compatible movie NFO from Xtream VOD info.

    See https://jellyfin.org/docs/general/server/metadata/nfo/
    Matches the format Jellyfin's own "Nfo saver" produces.
    """
    root = Element("movie")

    # Plot first (matches Jellyfin's own output order)
    _add_text(root, "plot", info.get("plot") or info.get("description"))
    _add_text(root, "lockdata", "false")
    _add_text(root, "dateadded", datetime.now().strftime("%Y-%m-%d %H:%M:%S"))

    title = info.get("name") or info.get("title") or info.get("o_name") or name
    _add_text(root, "title", title)
    _add_text(root, "originaltitle", info.get("o_name"))

    # Director
    director_str = str_val(info.get("director"))
    for director in re.split(r"[,/]", director_str):
        director = director.strip()
        if director:
            _add_text(root, "director", director)

    # Rating — Jellyfin's own saver uses bare <rating> tag
    rating_val = info.get("rating") or info.get("rating_5based")
    if rating_val:
        try:
            r = float(rating_val)
            if r > 0:
                if info.get("rating_5based") and not info.get("rating") and r <= 5:
                    r = r * 2
                _add_text(root, "rating", f"{r:.3f}")
        except (ValueError, TypeError):
            pass

    year = _extract_year(info)
    _add_text(root, "year", year)
    _add_text(root, "mpaa", info.get("mpaa") or info.get("certification"))

    # Provider IDs — both flat tags and <uniqueid> for max compatibility
    tmdb_id = info.get("tmdb_id") or info.get("tmdb")
    imdb_id = info.get("imdb_id") or info.get("imdb")
    if imdb_id:
        _add_text(root, "imdbid", str(imdb_id))
    if tmdb_id:
        _add_text(root, "tmdbid", str(tmdb_id))

    # Premiered + releasedate (Jellyfin uses both)
    release_date = ""
    for key in ("releasedate", "releaseDate", "release_date"):
        rd = str(info.get(key, "")).strip()
        if rd:
            release_date = rd
            break
    if release_date:
        _add_text(root, "premiered", release_date)
        _add_text(root, "releasedate", release_date)

    _add_text(root, "runtime", info.get("duration") or info.get("runtime"))
    _add_text(root, "tagline", info.get("tagline"))
    _add_text(root, "country", info.get("country"))

    # Genres
    genre_str = str_val(info.get("genre") or info.get("category_name"))
    for genre in re.split(r"[,/]", genre_str):
        genre = genre.strip()
        if genre:
            _add_text(root, "genre", genre)

    _add_text(root, "studio", info.get("studio"))

    # Cast
    cast_str = str_val(info.get("cast") or info.get("actors"))
    for idx, actor_name in enumerate(re.split(r",", cast_str)):
        actor_name = actor_name.strip()
        if actor_name:
            actor_el = SubElement(root, "actor")
            name_el = SubElement(actor_el, "name")
            name_el.text = actor_name
            type_el = SubElement(actor_el, "type")
            type_el.text = "Actor"
            sort_el = SubElement(actor_el, "sortorder")
            sort_el.text = str(idx)

    # IMDb ID as <id> tag (Jellyfin's own saver includes this)
    if imdb_id:
        _add_text(root, "id", str(imdb_id))

    # uniqueid tags for Kodi compatibility
    if imdb_id:
        _add_uniqueid(root, "imdb", str(imdb_id), default=True)
    if tmdb_id:
        _add_uniqueid(root, "tmdb", str(tmdb_id), default=not imdb_id)

    # Poster / fanart — use <thumb> tags (Jellyfin/Kodi URL format)
    cover = str_val(info.get("cover_big") or info.get("cover") or info.get("movie_image") or info.get("stream_icon"))
    if cover:
        _add_thumb(root, cover, aspect="poster")
    backdrop = str_val(info.get("backdrop_path") or info.get("backdrop"))
    if backdrop:
        fanart_el = SubElement(root, "fanart")
        thumb_el = SubElement(fanart_el, "thumb")
        thumb_el.text = backdrop

    return _xml_prettify(root)


def generate_tvshow_nfo(info: dict, name: str = "") -> str:
    """Generate a Jellyfin-compatible tvshow.nfo from Xtream series info."""
    root = Element("tvshow")

    _add_text(root, "plot", info.get("plot") or info.get("description"))
    _add_text(root, "lockdata", "false")
    _add_text(root, "dateadded", datetime.now().strftime("%Y-%m-%d %H:%M:%S"))

    title = info.get("name") or info.get("title") or name
    _add_text(root, "title", title)
    _add_text(root, "originaltitle", info.get("o_name"))

    # Rating
    rating_val = info.get("rating") or info.get("rating_5based")
    if rating_val:
        try:
            r = float(rating_val)
            if r > 0:
                if info.get("rating_5based") and not info.get("rating") and r <= 5:
                    r = r * 2
                _add_text(root, "rating", f"{r:.3f}")
        except (ValueError, TypeError):
            pass

    year = _extract_year(info)
    _add_text(root, "year", year)
    _add_text(root, "mpaa", info.get("mpaa") or info.get("certification"))

    # Provider IDs
    tmdb_id = info.get("tmdb_id") or info.get("tmdb")
    imdb_id = info.get("imdb_id") or info.get("imdb")
    if imdb_id:
        _add_text(root, "imdbid", str(imdb_id))
    if tmdb_id:
        _add_text(root, "tmdbid", str(tmdb_id))

    # Premiered + releasedate
    release_date = ""
    for key in ("releasedate", "releaseDate", "release_date"):
        rd = str(info.get(key, "")).strip()
        if rd:
            release_date = rd
            break
    if release_date:
        _add_text(root, "premiered", release_date)
        _add_text(root, "releasedate", release_date)

    _add_text(root, "runtime", info.get("duration") or info.get("runtime"))

    genre_str = str_val(info.get("genre") or info.get("category_name"))
    for genre in re.split(r"[,/]", genre_str):
        genre = genre.strip()
        if genre:
            _add_text(root, "genre", genre)

    _add_text(root, "studio", info.get("studio"))

    cast_str = str_val(info.get("cast") or info.get("actors"))
    for idx, actor_name in enumerate(re.split(r",", cast_str)):
        actor_name = actor_name.strip()
        if actor_name:
            actor_el = SubElement(root, "actor")
            name_el = SubElement(actor_el, "name")
            name_el.text = actor_name
            type_el = SubElement(actor_el, "type")
            type_el.text = "Actor"
            sort_el = SubElement(actor_el, "sortorder")
            sort_el.text = str(idx)

    # <id> tag
    if imdb_id:
        _add_text(root, "id", str(imdb_id))

    # uniqueid tags
    if imdb_id:
        _add_uniqueid(root, "imdb", str(imdb_id), default=True)
    if tmdb_id:
        _add_uniqueid(root, "tmdb", str(tmdb_id), default=not imdb_id)

    # Poster / fanart
    cover = str_val(info.get("cover") or info.get("cover_big") or info.get("stream_icon"))
    if cover:
        _add_thumb(root, cover, aspect="poster")
    backdrop = str_val(info.get("backdrop_path") or info.get("backdrop"))
    if backdrop:
        fanart_el = SubElement(root, "fanart")
        thumb_el = SubElement(fanart_el, "thumb")
        thumb_el.text = backdrop

    return _xml_prettify(root)


def generate_episode_nfo(item: dict, ep_info: dict | None = None) -> str:
    """Generate a Jellyfin-compatible episodedetails NFO."""
    root = Element("episodedetails")

    _add_text(root, "lockdata", "false")
    _add_text(root, "dateadded", datetime.now().strftime("%Y-%m-%d %H:%M:%S"))
    _add_text(root, "title", item.get("episode_title") or item.get("name", ""))
    _add_text(root, "season", str(item.get("season", 1)))
    _add_text(root, "episode", str(item.get("episode_num", 1)))
    _add_text(root, "showtitle", item.get("series_name", ""))

    if ep_info:
        _add_text(root, "plot", ep_info.get("plot") or ep_info.get("description"))
        aired = ep_info.get("air_date") or ep_info.get("releasedate")
        _add_text(root, "aired", aired)
        rating_val = ep_info.get("rating")
        if rating_val:
            try:
                r = float(rating_val)
                if r > 0:
                    _add_text(root, "rating", f"{r:.3f}")
            except (ValueError, TypeError):
                pass
        _add_text(root, "runtime", ep_info.get("duration") or ep_info.get("runtime"))

        # Episode thumbnail
        thumb_url = ep_info.get("movie_image") or ep_info.get("cover_big") or ep_info.get("cover")
        if thumb_url:
            _add_thumb(root, thumb_url, aspect="thumb")

    # Provider IDs at the episode level
    tmdb_id = (ep_info or {}).get("tmdb_id") or item.get("tmdb_id")
    if tmdb_id:
        _add_uniqueid(root, "tmdb", str(tmdb_id), default=True)

    return _xml_prettify(root)


def safe_makedirs(path: str) -> None:
    """Like os.makedirs(path, exist_ok=True) but tolerates ELOOP from CIFS mounts.

    On CIFS/SMB shares the kernel driver can return ELOOP (errno 40) for
    perfectly valid directories — in particular for directories that already
    exist or whose names confuse the CIFS DFS resolver.  The standard
    os.makedirs call fails in that case even though the target is reachable.

    Work-around: when ELOOP is raised, create each path component one at a
    time with os.mkdir, silently ignoring FileExistsError for components that
    are already present.  Nothing is ever removed.
    """
    try:
        os.makedirs(path, exist_ok=True)
    except OSError as exc:
        if exc.errno != errno.ELOOP:
            raise
        logger.debug(
            f"[safe_makedirs] ELOOP on os.makedirs (CIFS quirk), "
            f"falling back to component-wise mkdir for: {path}"
        )
        # Build the path component by component, tolerating already-existing dirs.
        parts = os.path.normpath(path).split(os.sep)
        current = os.sep
        for part in parts:
            if not part:
                continue
            current = os.path.join(current, part)
            try:
                os.mkdir(current)
            except FileExistsError:
                pass  # directory already exists — that's fine
            except OSError as mkdir_exc:
                if mkdir_exc.errno == errno.EEXIST:
                    pass  # race-condition variant of FileExistsError
                else:
                    raise


async def download_poster(url: str, dest_path: str) -> bool:
    """Download a poster image to the given path. Returns True on success."""
    if not url or not url.startswith("http"):
        return False
    try:
        async with httpx.AsyncClient(timeout=httpx.Timeout(30.0), follow_redirects=True) as client:
            resp = await client.get(url, headers={"User-Agent": "Mozilla/5.0"})
            if resp.status_code == 200 and len(resp.content) > 100:
                safe_makedirs(os.path.dirname(dest_path))
                with open(dest_path, "wb") as f:
                    f.write(resp.content)
                return True
    except Exception as e:
        logger.debug(f"Failed to download poster {url}: {e}")
    return False


class CartService:
    """Download cart with FIFO queue and background worker."""

    provider_gate: ProviderGate | None = None

    def __init__(
        self,
        config_service: "ConfigService",
        http_client: "HttpClientService",
        notification_service: "NotificationService",
        xtream_service: "XtreamService",
        jellyfin_service: "JellyfinService | None" = None,
        webhook_service: WebhookService | None = None,
    ):
        self.config_service = config_service
        self.http_client = http_client
        self.notification_service = notification_service
        self.xtream_service = xtream_service
        self.jellyfin_service = jellyfin_service
        self.webhook_service = webhook_service
        self.db_path = os.path.join(config_service.data_dir, DB_NAME)
        # Late-bound by main.py after MonitorService is constructed
        self.monitor_service: MonitorService | None = None

        self._download_cart: list[dict] = []
        self._download_task: Optional[asyncio.Task] = None
        self._download_cancel_event: Optional[asyncio.Event] = None
        self._download_current_item: Optional[dict] = None
        self._download_progress: dict = {
            "bytes_downloaded": 0,
            "total_bytes": 0,
            "speed": 0,
            "eta_speed": 0,
            "paused": False,
            "pause_remaining": 0,
        }
        #: Copies into the library that are running, by id of item. A file that is only renamed is never there.
        self._moves: dict[str, dict] = {}
        #: Files downloaded since the start, and the last ones.
        self.downloads_recorded = 0
        self.last_downloads: deque[dict] = deque(maxlen=10)
        # A paused queue stays paused across a restart, until the user resumes it.
        self._queue_paused = bool(config_service.config.get("options", {}).get("download_queue_paused", False))
        self._download_resume_event = asyncio.Event()
        if not self._queue_paused:
            self._download_resume_event.set()
        self._closing = False
        self._force_started: bool = False
        self._webhook_queue_item_ids: set[str] = set()
        self.log_service = None  # set after init via attribute binding
        self._cart_mutation_lock = asyncio.Lock()

    async def _emit_webhook(self, event_name: str, data: dict) -> None:
        if self.webhook_service is None:
            return
        try:
            await self.webhook_service.publish_event(event_name, data)
        except Exception:
            logger.exception("Could not publish webhook event %s", event_name)

    @staticmethod
    def _webhook_item(item: dict, *, include_error: bool = False) -> dict:
        result = {
            "item_id": item.get("id"),
            "name": str(item.get("name") or "")[:300],
            "content_type": item.get("content_type", "vod"),
            "source_id": item.get("source_id", ""),
        }
        for key in ("series_name", "season", "episode_num", "file_size"):
            if item.get(key) is not None:
                result[key] = item[key]
        if include_error and item.get("error"):
            result["error"] = str(item["error"])[:500]
        return result

    # ------------------------------------------------------------------
    # Properties
    # ------------------------------------------------------------------

    @property
    def cart(self) -> list[dict]:
        return self._download_cart

    @property
    def download_task(self) -> Optional[asyncio.Task]:
        return self._download_task

    @download_task.setter
    def download_task(self, value):
        self._download_task = value

    @property
    def current_item(self) -> Optional[dict]:
        return self._download_current_item

    @property
    def progress(self) -> dict:
        return self._download_progress

    @property
    def queue_paused(self) -> bool:
        return self._queue_paused

    def pause_downloads(self) -> bool:
        """Pause the queue without cancelling the active item."""
        already_paused = self._queue_paused
        self._queue_paused = True
        self._download_resume_event.clear()
        if not already_paused:
            self._remember_queue_paused()
            announce("cart")
        return not already_paused

    def resume_downloads(self) -> bool:
        """Resume a paused queue and wake a worker waiting at a checkpoint."""
        was_paused = self._queue_paused
        self._queue_paused = False
        self._download_resume_event.set()
        if was_paused:
            self._remember_queue_paused()
            announce("cart")
        self.start_if_allowed()
        return was_paused

    def _remember_queue_paused(self) -> None:
        self.config_service.config.setdefault("options", {})["download_queue_paused"] = self._queue_paused
        try:
            self.config_service.save()
        except OSError as exc:
            logger.warning("Could not save the paused state of the queue: %s", exc)

    async def _wait_for_queue_resume(self) -> bool:
        """Wait for resume while still allowing cancellation to be observed."""
        while self._queue_paused:
            if self._download_cancel_event and self._download_cancel_event.is_set():
                return False
            try:
                await asyncio.wait_for(self._download_resume_event.wait(), timeout=0.5)
            except TimeoutError:
                pass
        return not (self._download_cancel_event and self._download_cancel_event.is_set())

    @contextlib.asynccontextmanager
    async def _stopped_by_cancel(self):
        """Interrupt the block when the user cancels, even while it waits for the provider."""
        cancel_event = self._download_cancel_event

        async def watch() -> None:
            await cancel_event.wait()
            scope.reschedule(asyncio.get_running_loop().time())

        try:
            async with asyncio.timeout(None) as scope:
                watcher = asyncio.create_task(watch())
                try:
                    yield
                finally:
                    watcher.cancel()
        except TimeoutError:
            if cancel_event.is_set():
                raise _DownloadCancelled from None
            raise

    @staticmethod
    def _discard_transient_item_metadata(item: dict | None, include_episode_info: bool = True) -> None:
        """Remove API payloads that are not part of the persisted cart model."""
        if not item:
            return
        item.pop("_vod_info", None)
        item.pop("_series_info", None)
        if include_episode_info:
            item.pop("episode_info", None)

    def _download_task_done(self, task: asyncio.Task) -> None:
        """Release worker-owned references when a worker exits or is cancelled."""
        if self._download_task is not task:
            return
        self._download_task = None
        self._discard_transient_item_metadata(self._download_current_item)
        self._download_current_item = None
        self._download_cancel_event = None
        if self.provider_gate is not None:
            self.provider_gate.end_transfer()
        try:
            task.result()
        except asyncio.CancelledError:
            logger.info("Download worker task cancelled")
        except Exception:
            logger.exception("Unhandled exception in download worker task")
        else:
            # Items added while the worker was sending its end-of-queue messages.
            self.start_if_allowed()
        announce("cart")

    def is_download_active(self) -> bool:
        """Return True if a download worker is running or an item is mid-download.

        Used by other services (e.g. cache refresh) to avoid competing with
        an in-progress download for bandwidth / upstream rate limits.
        """
        if self._download_task is not None and not self._download_task.done():
            return True
        return any(item.get("status") == "downloading" for item in self._download_cart)

    def is_download_transferring(self) -> bool:
        """Return True only while an item is actively transferring bytes.

        Unlike :meth:`is_download_active` this turns False between queued
        items (and while the worker is idle/aborted), so background refresh
        work can slip into those gaps instead of waiting for the whole queue.
        """
        if self.provider_gate is not None:
            return self.provider_gate.is_transferring()
        return any(item.get("status") == "downloading" for item in self._download_cart)

    # ------------------------------------------------------------------
    # Download schedule
    # ------------------------------------------------------------------

    def is_in_download_window(self) -> bool:
        """Check if the current time falls within the configured download window.

        Returns True if the schedule is disabled (always allowed). A window
        that ends before it starts runs into the next morning and belongs to
        the day it starts on: Friday 23:00 → 06:00 is open from Friday 23:00
        to Saturday 06:00. A window that starts and ends at the same time
        never opens.
        """
        schedule = self.config_service.get_download_schedule()
        if not schedule.get("enabled", False):
            return True

        now = datetime.now()
        minutes = now.hour * 60 + now.minute
        today = self._window_minutes(schedule, now.weekday())
        if today is not None:
            start, end = today
            if start <= minutes and (minutes < end or end < start):
                return True
        yesterday = self._window_minutes(schedule, now.weekday() - 1)
        return yesterday is not None and yesterday[1] < yesterday[0] and minutes < yesterday[1]

    def next_opening(self) -> dict | None:
        """When the download window opens next, on the server's clock.

        None when downloads can start now, or when no day ever opens.
        """
        schedule = self.config_service.get_download_schedule()
        if self.is_in_download_window():
            return None
        now = datetime.now()
        for days in range(8):
            window = self._window_minutes(schedule, now.weekday() + days)
            if window is None or (days == 0 and window[0] <= now.hour * 60 + now.minute):
                continue
            start = window[0]
            return {
                "in_days": days,
                "day": DAY_NAMES[(now.weekday() + days) % 7],
                "time": f"{start // 60:02d}:{start % 60:02d}",
            }
        return None

    @staticmethod
    def utc_offset() -> int:
        """How far the server's clock is ahead of UTC, in minutes."""
        offset = datetime.now().astimezone().utcoffset()
        return int(offset.total_seconds() // 60) if offset else 0

    @staticmethod
    def _window_minutes(schedule: dict, weekday: int) -> tuple[int, int] | None:
        """Start and end of a day's window in minutes, or None when it never opens."""
        day = schedule.get(DAY_NAMES[weekday % 7], {})
        if not day.get("enabled", False):
            return None
        try:
            start, end = (
                int(hours) * 60 + int(minutes)
                for hours, minutes in (str(day.get(edge, "00:00")).split(":") for edge in ("start", "end"))
            )
        except ValueError:
            return None
        return None if start == end else (start, end)

    # ------------------------------------------------------------------
    # Persistence
    # ------------------------------------------------------------------

    def load_cart(self) -> list:
        conn = db_connect(self.db_path)
        try:
            rows = conn.execute(
                "SELECT id, stream_id, source_id, content_type, name, series_name, "
                "series_id, season, episode_num, episode_title, icon, grp, container_extension, "
                "added_at, queue_order, status, progress, error, file_path, file_size, temp_path, "
                "monitor_canonical, expected_size, retried_once, destination "
                "FROM cart_items ORDER BY COALESCE(queue_order, 2147483647), added_at, id"
            ).fetchall()
            logger.info(f"load_cart: loaded {len(rows)} items from DB")
            self._download_cart = [
                {
                    "id": r["id"],
                    "stream_id": r["stream_id"],
                    "source_id": r["source_id"],
                    "content_type": r["content_type"],
                    "name": r["name"],
                    "series_name": r["series_name"],
                    "series_id": r["series_id"],
                    "season": r["season"],
                    "episode_num": r["episode_num"],
                    "episode_title": r["episode_title"],
                    "icon": r["icon"],
                    "group": r["grp"],
                    "container_extension": r["container_extension"],
                    "added_at": r["added_at"],
                    "queue_order": r["queue_order"],
                    "status": r["status"],
                    "progress": r["progress"],
                    "error": r["error"],
                    "file_path": r["file_path"],
                    "file_size": r["file_size"],
                    "temp_path": r["temp_path"],
                    "monitor_canonical": r["monitor_canonical"],
                    "expected_size": r["expected_size"],
                    "retried_once": bool(r["retried_once"]),
                    # NULL is a legacy row with no captured destination;
                    # an empty string is an intentional library-root choice.
                    "destination": r["destination"],
                }
                for r in rows
            ]
            logger.info(f"load_cart: _download_cart now has {len(self._download_cart)} items, statuses: {[(i['name'], i['status']) for i in self._download_cart]}")
            return self._download_cart
        except Exception as e:
            logger.error(f"Error loading cart from DB: {e}")
            self._download_cart = []
            return self._download_cart
        finally:
            conn.close()

    def save_cart(self, items: list | None = None) -> None:
        """Save the cart, and tell the open pages that it changed."""
        self._write_cart(items)
        announce("cart")

    def _write_cart(self, items: list | None = None) -> None:
        if items is not None:
            self._download_cart = items
        conn = db_connect(self.db_path)
        try:
            # Full sync: delete removed items, upsert the rest
            current_ids = [i["id"] for i in self._download_cart if i.get("id")]
            if current_ids:
                placeholders = ",".join("?" * len(current_ids))
                conn.execute(
                    f"DELETE FROM cart_items WHERE id NOT IN ({placeholders})",
                    current_ids,
                )
            else:
                conn.execute("DELETE FROM cart_items")

            for queue_order, item in enumerate(self._download_cart):
                item["queue_order"] = queue_order

            rows = [
                (
                    i["id"],
                    i.get("stream_id", ""),
                    i.get("source_id", ""),
                    i.get("content_type", ""),
                    i.get("name"),
                    i.get("series_name"),
                    i.get("series_id"),
                    i.get("season"),
                    i.get("episode_num"),
                    i.get("episode_title"),
                    i.get("icon"),
                    i.get("group"),
                    i.get("container_extension"),
                    i.get("added_at"),
                    i.get("status", "queued"),
                    float(i.get("progress", 0)),
                    i.get("error"),
                    i.get("file_path"),
                    i.get("file_size"),
                    i.get("temp_path"),
                    i.get("monitor_canonical"),
                    i.get("expected_size"),
                    int(bool(i.get("retried_once", False))),
                    i.get("destination", ""),
                    queue_order,
                )
                for queue_order, i in enumerate(self._download_cart)
                if i.get("id")
            ]
            if rows:
                conn.executemany(
                    "INSERT OR REPLACE INTO cart_items "
                    "(id, stream_id, source_id, content_type, name, series_name, "
                    "series_id, season, episode_num, episode_title, icon, grp, "
                    "container_extension, added_at, status, progress, "
                    "error, file_path, file_size, temp_path, monitor_canonical, "
                    "expected_size, retried_once, destination, queue_order) "
                    "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    rows,
                )
            conn.commit()
        except Exception as e:
            logger.error(f"Error saving cart to DB: {e}")
        finally:
            conn.close()

    def record_download_history(self, item: dict) -> None:
        """Persist a completed file independently from the download queue."""
        file_path = item.get("file_path")
        if not file_path:
            return
        conn = db_connect(self.db_path)
        try:
            conn.execute(
                """INSERT OR IGNORE INTO download_history
                   (cart_item_id, stream_id, source_id, content_type, name,
                    series_name, series_id, season, episode_num, episode_title,
                    icon, grp, container_extension, file_path, file_size,
                    completed_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (
                    item.get("id", ""),
                    item.get("stream_id", ""),
                    item.get("source_id", ""),
                    item.get("content_type", ""),
                    item.get("name"),
                    item.get("series_name"),
                    item.get("series_id"),
                    item.get("season"),
                    item.get("episode_num"),
                    item.get("episode_title"),
                    item.get("icon"),
                    item.get("group"),
                    item.get("container_extension"),
                    file_path,
                    item.get("file_size") or 0,
                    datetime.now(UTC).isoformat(),
                ),
            )
            conn.commit()
            self.downloads_recorded += 1
            self.last_downloads.append(
                {key: item.get(key) for key in ("content_type", "source_id", "stream_id", "series_id")}
            )
        except Exception as exc:
            logger.error("Error recording download history for %s: %s", item.get("id"), exc)
        finally:
            conn.close()

    def get_download_history_for_browse(self, keys: list[tuple[str, str, str]]) -> list[dict]:
        """Return history rows matching the displayed movie/series keys.

        A series browse key is its parent series ID, while a history row's
        stream_id is the individual episode ID. The series_id column bridges
        those two representations.
        """
        if not keys:
            return []
        conn = db_connect(self.db_path)
        try:
            matches: list[dict] = []
            for start in range(0, len(keys), 300):
                chunk = keys[start : start + 300]
                values_sql = ",".join("(?, ?, ?)" for _ in chunk)
                params: list[str] = []
                for source_id, content_type, stream_id in chunk:
                    params.extend([stream_id, source_id, content_type])
                rows = conn.execute(
                    f"""WITH browse_keys(stream_id, source_id, content_type) AS
                           (VALUES {values_sql})
                        SELECT k.stream_id AS browse_stream_id,
                               k.source_id AS browse_source_id,
                               k.content_type AS browse_content_type,
                               h.season, h.episode_num
                        FROM download_history h
                        JOIN browse_keys k
                          ON k.source_id = h.source_id
                         AND k.content_type = h.content_type
                         AND ((h.content_type = 'vod' AND h.stream_id = k.stream_id)
                              OR (h.content_type = 'series' AND h.series_id = k.stream_id))""",
                    params,
                ).fetchall()
                matches.extend(
                    {
                        "source_id": row["browse_source_id"],
                        "content_type": row["browse_content_type"],
                        "stream_id": row["browse_stream_id"],
                        "season": row["season"],
                        "episode_num": row["episode_num"],
                    }
                    for row in rows
                )
            return matches
        finally:
            conn.close()

    def get_download_history(
        self,
        content_type: str = "",
        source_id: str = "",
        search: str = "",
        limit: int = 50,
        offset: int = 0,
    ) -> dict:
        """Return paginated completed download events for the history page."""
        conditions = ["1 = 1"]
        params: list = []
        if content_type in ("vod", "series"):
            conditions.append("content_type = ?")
            params.append(content_type)
        if source_id:
            conditions.append("source_id = ?")
            params.append(source_id)
        if search:
            conditions.append(
                "(lower(COALESCE(name, '')) LIKE lower(?) OR "
                "lower(COALESCE(series_name, '')) LIKE lower(?) OR "
                "lower(COALESCE(episode_title, '')) LIKE lower(?))"
            )
            search_pattern = f"%{search}%"
            params.extend([search_pattern, search_pattern, search_pattern])
        where_clause = " AND ".join(conditions)
        limit = max(1, min(limit, 200))
        offset = max(0, offset)

        conn = db_connect(self.db_path)
        try:
            total = conn.execute(
                f"SELECT COUNT(*) AS cnt FROM download_history WHERE {where_clause}",
                params,
            ).fetchone()["cnt"]
            rows = conn.execute(
                f"""SELECT id, cart_item_id, stream_id, source_id, content_type,
                           name, series_name, series_id, season, episode_num,
                           episode_title, icon, grp, container_extension,
                           file_path, file_size, completed_at
                    FROM download_history
                    WHERE {where_clause}
                    ORDER BY completed_at DESC, id DESC
                    LIMIT ? OFFSET ?""",
                params + [limit, offset],
            ).fetchall()
            return {
                "items": [dict(row) for row in rows],
                "total": total,
                "offset": offset,
                "limit": limit,
                "has_more": offset + len(rows) < total,
            }
        finally:
            conn.close()

    def get_downloaded_series_episodes(self) -> list[dict]:
        """Return every distinct downloaded episode, for per-series progress."""
        conn = db_connect(self.db_path)
        try:
            rows = conn.execute(
                """SELECT DISTINCT source_id, series_id, series_name, season, episode_num
                   FROM download_history
                   WHERE content_type = 'series'"""
            ).fetchall()
            return [dict(row) for row in rows]
        finally:
            conn.close()

    def get_finished_item_ids(self, item_ids: list[str]) -> set[str]:
        """Those of *item_ids* whose file reached its destination."""
        conn = db_connect(self.db_path)
        try:
            return {
                row[0]
                for row in conn.execute(
                    "SELECT cart_item_id FROM download_history WHERE cart_item_id IN (SELECT value FROM json_each(?))",
                    (json.dumps(item_ids),),
                )
            }
        finally:
            conn.close()

    def get_download_history_for_keys(
        self, keys: list[tuple[str, str, str]], limit: int = 3
    ) -> list[dict]:
        """Return the newest history events matching browse card keys."""
        if not keys:
            return []
        limit = max(1, min(limit, 3))
        conn = db_connect(self.db_path)
        try:
            matches: list[dict] = []
            for start in range(0, len(keys), 300):
                chunk = keys[start : start + 300]
                values_sql = ",".join("(?, ?, ?)" for _ in chunk)
                params: list[str | int] = []
                for source_id, content_type, stream_id in chunk:
                    params.extend([stream_id, source_id, content_type])
                rows = conn.execute(
                    f"""WITH browse_keys(stream_id, source_id, content_type) AS
                           (VALUES {values_sql})
                        SELECT h.id, h.cart_item_id, h.stream_id, h.source_id,
                               h.content_type, h.name, h.series_name, h.series_id,
                               h.season, h.episode_num, h.episode_title, h.icon,
                               h.grp, h.container_extension, h.file_path,
                               h.file_size, h.completed_at
                        FROM download_history h
                        JOIN browse_keys k
                          ON k.source_id = h.source_id
                         AND k.content_type = h.content_type
                         AND ((h.content_type = 'vod' AND h.stream_id = k.stream_id)
                              OR (h.content_type = 'series' AND h.series_id = k.stream_id))
                        ORDER BY h.completed_at DESC, h.id DESC
                        LIMIT ?""",
                    params + [limit],
                ).fetchall()
                matches.extend(dict(row) for row in rows)
            matches.sort(key=lambda row: (row.get("completed_at") or "", row.get("id", 0)), reverse=True)
            return matches[:limit]
        finally:
            conn.close()

    # ------------------------------------------------------------------
    # Path helpers
    # ------------------------------------------------------------------

    async def _enrich_item_name_from_metadata(self, item: dict) -> None:
        """Fetch metadata from the Xtream API and update the item's name/series_name
        with the proper title (and year) when available.

        This is called *before* building the download path so that filenames and
        directories use the canonical metadata name instead of the raw catalogue
        entry which often contains prefixes, tags or provider-specific labels.
        """
        source_id = item.get("source_id", "")
        content_type = item.get("content_type", "vod")

        try:
            if content_type == "vod":
                stream_id = item.get("stream_id", "")
                info = await self.xtream_service.fetch_vod_info(source_id, stream_id)
                if info:
                    meta_title = str_val(
                        info.get("name") or info.get("title") or info.get("o_name")
                    ).strip()
                    if meta_title:
                        year = _extract_year(info)
                        if year and year not in meta_title:
                            meta_title = f"{meta_title} ({year})"
                        item["name"] = meta_title
                        # Store info for later NFO generation to avoid a second API call
                        item["_vod_info"] = info
                        logger.info(f"[META] Enriched movie name: '{meta_title}'")

            elif content_type == "series":
                series_id = item.get("series_id", "")
                if series_id:
                    # If the monitor already stamped a canonical name, use it
                    # directly and skip the API lookup for series_name entirely.
                    locked_canon = item.get("monitor_canonical")
                    if locked_canon:
                        old_name = item.get("series_name")
                        item["series_name"] = locked_canon
                        logger.info(
                            f"[META] Using monitor-locked canonical name: '{locked_canon}' "
                            f"(source_id={source_id}, series_id={series_id})"
                        )
                        if old_name and old_name != locked_canon:
                            logger.warning(
                                f"[META] series_name changed by monitor lock: "
                                f"'{old_name}' -> '{locked_canon}'"
                            )
                        # Still fetch series info for NFO generation, but don't
                        # let it touch series_name.
                        try:
                            info = await self.xtream_service.fetch_series_info(source_id, series_id)
                            if info:
                                item["_series_info"] = info
                        except Exception:
                            pass
                        return

                    # Check if this series is monitored by source_id + series_ref
                    # before fetching API metadata.  This avoids an extra API call
                    # and ensures the user-set name is reused for manual downloads.
                    if self.monitor_service is not None:
                        source_canon = self.monitor_service.resolve_canonical_name_by_source(source_id, series_id)
                        if source_canon:
                            item["series_name"] = source_canon
                            logger.info(f"[META] Using source-matched canonical name: '{source_canon}'")
                            try:
                                info = await self.xtream_service.fetch_series_info(source_id, series_id)
                                if info:
                                    item["_series_info"] = info
                            except Exception:
                                pass
                            return

                    info = await self.xtream_service.fetch_series_info(source_id, series_id)
                    if info:
                        # Always store series info for NFO generation.
                        item["_series_info"] = info
                        # If this series is being monitored, prefer the user-set
                        # canonical_name (looked up via TMDB/IMDB id) so all
                        # episodes from all sources land in the same directory.
                        meta_tmdb = _normalize_tmdb_id(info.get("tmdb_id") or info.get("tmdb"))
                        meta_imdb = _normalize_imdb_id(info.get("imdb_id") or info.get("imdb"))
                        monitor_canon = None
                        if self.monitor_service is not None:
                            monitor_canon = self.monitor_service.resolve_canonical_name(meta_tmdb, meta_imdb)
                        if monitor_canon:
                            item["series_name"] = monitor_canon
                            logger.info(f"[META] Using monitored canonical name: '{monitor_canon}'")
                        else:
                            # Check if current series_name is a monitored canonical
                            # name (e.g. set by the user via the UI). If so, don't
                            # overwrite it with the API metadata title.
                            _cur_sname = item.get("series_name", "")
                            _is_monitored_name = (
                                self.monitor_service is not None
                                and _cur_sname
                                and self.monitor_service.resolve_canonical_name_by_series_name(_cur_sname)
                            )
                            if not _is_monitored_name:
                                # Fall back to metadata title (strips provider prefixes)
                                meta_title = str_val(
                                    info.get("name") or info.get("title")
                                ).strip()
                                if _cur_sname and _cur_sname != meta_title:
                                    logger.info(
                                        f"[META] Preferring user-defined series name: "
                                        f"'{_cur_sname}' instead of '{meta_title}'"
                                    )
                                    return
                                if meta_title:
                                    year = _extract_year(info)
                                    if year and year not in meta_title:
                                        meta_title = f"{meta_title} ({year})"
                                    item["series_name"] = meta_title
                                    logger.info(f"[META] Enriched series name: '{meta_title}'")
        except Exception as e:
            logger.debug(f"Could not enrich item name from metadata: {e}")

    def resolve_download_filepath(self, item: dict) -> str:
        """Where to save *item* without replacing the file of another title.

        A file already saved for the same stream is replaced. Any other file
        is kept, and this one is named "… - Version 2".
        """
        wanted = self.build_download_filepath(item)
        root, ext = os.path.splitext(wanted)
        path, version = wanted, 1
        while os.path.exists(path) and not self._is_own_file(item, path):
            version += 1
            path = f"{root} - Version {version}{ext}"
        return path

    @staticmethod
    def _series_copies(conn, source_id: str, series_id: str) -> set[tuple[str, str]]:
        """This series on every source, as (source, series)."""
        return {(source_id, str(series_id))} | {
            (row[0], str(row[1]))
            for row in conn.execute(
                "SELECT source_id, stream_id FROM streams WHERE content_type = 'series' AND title_key = "
                "(SELECT title_key FROM streams WHERE source_id = ? AND content_type = 'series' AND stream_id = ?)",
                (source_id, str(series_id)),
            )
        }

    def downloaded_episodes(self, source_id: str, series_id: str) -> set[tuple[str, str]]:
        """(season, episode) of what was downloaded of a series, whichever source it came from."""
        conn = db_connect(self.db_path)
        try:
            copies = sorted(self._series_copies(conn, source_id, series_id))
        finally:
            conn.close()
        rows = self.get_download_history_for_browse([(source, "series", series) for source, series in copies])
        return {(str(row["season"]), str(row["episode_num"])) for row in rows}

    def series_folder(self, source_id: str, series_id: str) -> str | None:
        """Folder name this series already has, whichever source its episodes came from.

        The name given to its monitoring, otherwise the last one that was
        chosen in the cart or used by a download. None for a new series.
        """
        if not source_id or not series_id:
            return None
        used: list[tuple[str, str]] = []
        conn = db_connect(self.db_path)
        try:
            copies = self._series_copies(conn, source_id, series_id)
            for copy in copies:
                used += (
                    (row[0], row[1])
                    for row in conn.execute(
                        "SELECT completed_at, series_name FROM download_history WHERE source_id = ? "
                        "AND content_type = 'series' AND series_id = ? AND COALESCE(series_name, '') != '' "
                        "ORDER BY completed_at DESC LIMIT 1",
                        copy,
                    )
                )
        finally:
            conn.close()
        if self.monitor_service is not None:
            for copy in sorted(copies, key=lambda item: item[0] != source_id):
                name = self.monitor_service.resolve_canonical_name_by_source(*copy)
                if name:
                    return name
        used += (
            (item.get("added_at") or "", item["monitor_canonical"])
            for item in list(self._download_cart)
            if item.get("monitor_canonical") and (item.get("source_id"), str(item.get("series_id") or "")) in copies
        )
        return max(used)[1] if used else None

    def _is_own_file(self, item: dict, path: str) -> bool:
        """True when the last download saved at *path* was this same stream."""
        conn = db_connect(self.db_path)
        try:
            row = conn.execute(
                "SELECT content_type, source_id, stream_id FROM download_history "
                "WHERE file_path = ? ORDER BY completed_at DESC, id DESC LIMIT 1",
                (path,),
            ).fetchone()
        except Exception as exc:
            logger.warning("Could not look up the owner of %s: %s", path, exc)
            return False
        finally:
            conn.close()
        return row is not None and self._cart_item_key(dict(row)) == self._cart_item_key(item)

    def build_download_filepath(self, item: dict, ext_override: str | None = None) -> str:
        base_path = self.config_service.get_download_path()
        content_type = item.get("content_type", "vod")
        configured_destination = self.config_service.get_download_destination(content_type)
        try:
            _, destination_root = resolve_download_destination(
                base_path,
                configured_destination if item.get("destination") is None else item.get("destination"),
            )
        except ValueError:
            logger.warning("Invalid cart destination; falling back to the configured default")
            _, destination_root = resolve_download_destination(base_path, configured_destination)
        ext = ext_override or item.get("container_extension", "mp4")
        name = sanitize_filename(item.get("name"))
        if content_type == "vod":
            return os.path.join(destination_root, name, f"{name}.{ext}")
        elif content_type == "series":
            series_name = sanitize_filename(item.get("series_name") or name)
            season = item.get("season", "1")
            episode = item.get("episode_num", 1)
            ep_title = item.get("episode_title", "")
            season_str = f"S{int(season):02d}"
            episode_str = f"E{int(episode):02d}"
            if ep_title and ep_title != name:
                ep_title_clean = sanitize_filename(ep_title)
                filename = f"{series_name} {season_str}{episode_str} - {ep_title_clean}.{ext}"
            else:
                filename = f"{series_name} {season_str}{episode_str}.{ext}"
            full_path = os.path.join(destination_root, series_name, season_str, filename)
            logger.debug(
                f"[PATH] Series folder='{series_name}' "
                f"(monitor_canonical={item.get('monitor_canonical')!r}), "
                f"path={full_path}"
            )
            return full_path
        else:
            return os.path.join(base_path, f"{name}.{ext}")

    def build_upstream_url(self, item: dict) -> str | None:
        source = self.config_service.get_source_by_id(item.get("source_id", ""))
        if not source:
            return None
        host = source["host"].rstrip("/")
        username = source["username"]
        password = source["password"]
        stream_id = item.get("stream_id", "")
        ext = item.get("container_extension", "mp4")
        ct = item.get("content_type", "vod")
        if ct == "vod":
            return f"{host}/movie/{username}/{password}/{stream_id}.{ext}"
        elif ct == "series":
            return f"{host}/series/{username}/{password}/{stream_id}.{ext}"
        return None

    # ------------------------------------------------------------------
    # Cart CRUD (used by routes)
    # ------------------------------------------------------------------

    @staticmethod
    def _cart_item_key(item: dict) -> tuple:
        """Return the source-local identity used for active cart de-duplication."""
        return (
            item.get("content_type", ""),
            str(item.get("source_id", "")),
            str(item.get("stream_id", "")),
        )

    def _is_active_duplicate(self, candidate: dict) -> bool:
        candidate_key = self._cart_item_key(candidate)
        for item in self._download_cart:
            if item.get("status") not in ("queued", "downloading"):
                continue
            if self._cart_item_key(item) == candidate_key:
                return True
            if (
                candidate.get("content_type") == "series"
                and item.get("content_type") == "series"
                and item.get("source_id") == candidate.get("source_id")
                and item.get("series_id") == candidate.get("series_id")
                and str(item.get("season")) == str(candidate.get("season"))
                and item.get("episode_num") == candidate.get("episode_num")
            ):
                return True
        return False

    async def add_to_cart(self, data: dict) -> dict:
        """Add one cart request through the serialized mutation path."""
        async with self._cart_mutation_lock:
            return await self._add_to_cart(data)

    def _resolve_item_destination(self, content_type: str, requested: str | None = None) -> str:
        """Validate and capture a cart item's relative destination."""
        destination = (
            self.config_service.get_download_destination(content_type)
            if requested is None
            else requested
        )
        normalized, _ = resolve_download_destination(
            self.config_service.get_download_path(),
            destination,
        )
        return normalized

    async def _add_to_cart(self, data: dict, save: bool = True) -> dict:
        """Build cart items from one request, optionally deferring persistence."""
        content_type = data.get("content_type", "vod")
        add_mode = data.get("add_mode", "episode")
        added_items: list[dict] = []
        skipped_count = 0
        missing_ids: list[str] = []

        try:
            destination = self._resolve_item_destination(content_type, data.get("destination"))
        except (TypeError, ValueError) as exc:
            return {"error": str(exc)}

        # Resolve monitor canonical name for series items so the folder name
        # is always the monitor title, even for manual additions.
        series_monitor_canon: str | None = None
        if content_type == "series" and self.monitor_service is not None:
            series_monitor_canon = data.get("monitor_canonical") or None
            if not series_monitor_canon:
                source_id = data.get("source_id", "")
                series_id = data.get("series_id", data.get("stream_id", ""))
                if source_id and series_id:
                    series_monitor_canon = self.monitor_service.resolve_canonical_name_by_source(source_id, series_id)
            if not series_monitor_canon and data.get("series_name"):
                series_monitor_canon = self.monitor_service.resolve_canonical_name_by_series_name(data["series_name"])
        if content_type == "series" and not series_monitor_canon:
            series_monitor_canon = await asyncio.to_thread(
                self.series_folder, data.get("source_id", ""), data.get("series_id", data.get("stream_id", ""))
            )

        if content_type == "series" and add_mode in ("series", "season", "episodes"):
            series_id = data.get("series_id", data.get("stream_id", ""))
            source_id = data.get("source_id", "")
            series_name = data.get("series_name", data.get("name", ""))
            season_filter = data.get("season_num") if add_mode == "season" else None
            season_filters = {str(value) for value in season_filter} if isinstance(season_filter, list) else None
            episode_ids = {str(value) for value in data.get("episode_ids", [])}
            episodes = await self.xtream_service.fetch_series_episodes(source_id, series_id)
            if not episodes:
                return {"error": "Could not fetch series episodes"}

            for ep in episodes:
                if season_filters is not None and str(ep["season"]) not in season_filters:
                    continue
                if season_filters is None and season_filter and str(ep["season"]) != str(season_filter):
                    continue
                if add_mode == "episodes" and str(ep.get("stream_id", "")) not in episode_ids:
                    continue
                candidate = {
                    "content_type": "series",
                    "source_id": source_id,
                    "stream_id": ep["stream_id"],
                    "series_id": series_id,
                    "season": ep["season"],
                    "episode_num": ep.get("episode_num", 0),
                }
                if self._is_active_duplicate(candidate):
                    skipped_count += 1
                    continue
                item = self._build_cart_item(
                    source_id=source_id,
                    stream_id=ep["stream_id"],
                    content_type="series",
                    name=ep.get("title", "") or f"Episode {ep['episode_num']}",
                    series_name=series_name or ep.get("series_name", ""),
                    series_id=series_id,
                    season=ep["season"],
                    episode_num=ep.get("episode_num", 0),
                    episode_title=ep.get("title", ""),
                    episode_info=ep.get("info"),
                    icon=data.get("icon", ""),
                    group=data.get("group", ""),
                    container_extension=ep.get("container_extension", "mp4"),
                    monitor_canonical=series_monitor_canon,
                    destination=destination,
                )
                self._download_cart.append(item)
                added_items.append(item)

            if add_mode == "episodes":
                resolved_ids = {str(ep.get("stream_id", "")) for ep in episodes}
                missing_ids = sorted(episode_ids - resolved_ids)
        else:
            source_id = data.get("source_id", "")
            stream_id = data.get("stream_id", "")
            candidate = {"content_type": content_type, "source_id": source_id, "stream_id": stream_id}
            if self._is_active_duplicate(candidate):
                return {"error": "Item already in cart"}
            item = self._build_cart_item(
                source_id=source_id,
                stream_id=stream_id,
                content_type=content_type,
                name=data.get("name", ""),
                series_name=data.get("series_name"),
                series_id=data.get("series_id"),
                season=data.get("season"),
                episode_num=data.get("episode_num"),
                episode_title=data.get("episode_title"),
                episode_info=data.get("episode_info"),
                icon=data.get("icon", ""),
                group=data.get("group", ""),
                container_extension=data.get("container_extension", "mp4"),
                monitor_canonical=series_monitor_canon,
                destination=destination,
            )
            self._download_cart.append(item)
            added_items.append(item)

        if save:
            self.save_cart()
            self.start_if_allowed()
            if getattr(self, "log_service", None) and added_items:
                names = [i.get("name", "Unknown") for i in added_items[:5]]
                label = ", ".join(names)
                if len(added_items) > 5:
                    label += f" +{len(added_items) - 5} more"
                await self.log_service.log("cart", "info", f"Added {len(added_items)} item(s) to cart: {label}")
        if save and added_items:
            await self._emit_webhook(
                "cart.item.added",
                {
                    "count": len(added_items),
                    "items": [self._webhook_item(item) for item in added_items[:25]],
                    "truncated_items": max(0, len(added_items) - 25),
                },
            )
        result: dict = {"added": len(added_items), "skipped": skipped_count, "items": added_items}
        if missing_ids:
            result["error"] = "Some selected episodes are no longer available"
            result["missing_episode_ids"] = missing_ids
        return result

    async def add_to_cart_batch(self, selections: list[dict]) -> dict:
        """Add mixed movie/series selections with one persistence operation."""
        async with self._cart_mutation_lock:
            added_items: list[dict] = []
            skipped: list[dict] = []
            errors: list[dict] = []

            for index, selection in enumerate(selections):
                content_type = selection.get("content_type")
                if content_type not in ("vod", "series"):
                    errors.append({"index": index, "reason": "Unsupported content type"})
                    continue

                data = dict(selection)
                if content_type == "series":
                    scope = selection.get("scope") or {"mode": "all"}
                    mode = scope.get("mode", "all")
                    if mode == "all":
                        data["add_mode"] = "series"
                    elif mode == "seasons":
                        seasons = scope.get("seasons") or []
                        if not seasons:
                            errors.append({"index": index, "reason": "No seasons selected"})
                            continue
                        data["add_mode"] = "season"
                        data["season_num"] = seasons
                    elif mode == "episodes":
                        episode_ids = scope.get("episode_ids") or []
                        if not episode_ids:
                            errors.append({"index": index, "reason": "No episodes selected"})
                            continue
                        data["add_mode"] = "episodes"
                        data["episode_ids"] = episode_ids
                    else:
                        errors.append({"index": index, "reason": "Unsupported series scope"})
                        continue

                result = await self._add_to_cart(data, save=False)
                added_items.extend(result.get("items", []))
                if result.get("skipped"):
                    skipped.append({
                        "index": index,
                        "name": selection.get("name") or selection.get("series_name", ""),
                        "count": result["skipped"],
                        "reason": "already_queued",
                    })
                if result.get("error") == "Item already in cart":
                    skipped.append({
                        "index": index,
                        "name": selection.get("name") or selection.get("series_name", ""),
                        "count": 1,
                        "reason": "already_queued",
                    })
                elif result.get("error"):
                    errors.append({
                        "index": index,
                        "name": selection.get("name") or selection.get("series_name", ""),
                        "reason": result["error"],
                        "missing_episode_ids": result.get("missing_episode_ids", []),
                    })

            if added_items:
                self.save_cart()
                self.start_if_allowed()
                if getattr(self, "log_service", None):
                    await self.log_service.log("cart", "info", f"Added {len(added_items)} item(s) to cart in batch")
                await self._emit_webhook(
                    "cart.item.added",
                    {
                        "count": len(added_items),
                        "items": [self._webhook_item(item) for item in added_items[:25]],
                        "truncated_items": max(0, len(added_items) - 25),
                    },
                )
            return {"added": len(added_items), "skipped": skipped, "errors": errors, "items": added_items}

    async def update_item_destination(self, item_id: str, requested: str | None) -> dict:
        """Update a non-active cart item's destination and persist it."""
        async with self._cart_mutation_lock:
            for item in self._download_cart:
                if item.get("id") != item_id:
                    continue
                if item.get("status") == "downloading":
                    return {"error": "Cannot change the destination of an active download"}
                try:
                    item["destination"] = self._resolve_item_destination(
                        item.get("content_type", "vod"),
                        requested,
                    )
                except (TypeError, ValueError) as exc:
                    return {"error": str(exc)}
                if item.get("status") != "completed":
                    item["file_path"] = None
                self.save_cart()
                return {"item": item}
            return {"error": "Item not found"}

    async def reorder_queued_items(self, item_ids: list[str]) -> dict:
        """Reorder queued items while leaving active and finished rows in place."""
        async with self._cart_mutation_lock:
            queued_items = [item for item in self._download_cart if item.get("status") == "queued"]
            queued_ids = [str(item.get("id", "")) for item in queued_items]
            requested_ids = [str(item_id) for item_id in item_ids]

            if len(requested_ids) != len(set(requested_ids)):
                return {"error": "Queued item order contains duplicates"}
            if set(requested_ids) != set(queued_ids) or len(requested_ids) != len(queued_ids):
                return {"error": "Queued item order is out of date; reload the cart"}

            items_by_id = {str(item["id"]): item for item in queued_items}
            reordered_queued = [items_by_id[item_id] for item_id in requested_ids]
            queued_index = 0
            reordered_cart = []
            for item in self._download_cart:
                if item.get("status") == "queued":
                    reordered_cart.append(reordered_queued[queued_index])
                    queued_index += 1
                else:
                    reordered_cart.append(item)

            self._download_cart[:] = reordered_cart
            self.save_cart()
            return {"status": "ok", "item_ids": requested_ids}

    @staticmethod
    def _build_cart_item(**kwargs) -> dict:
        return {
            "id": str(uuid.uuid4()),
            "stream_id": kwargs.get("stream_id", ""),
            "source_id": kwargs.get("source_id", ""),
            "content_type": kwargs.get("content_type", "vod"),
            "name": kwargs.get("name", ""),
            "series_name": kwargs.get("series_name"),
            "series_id": kwargs.get("series_id"),
            "season": kwargs.get("season"),
            "episode_num": kwargs.get("episode_num"),
            "episode_title": kwargs.get("episode_title"),
            "episode_info": compact_episode_info(kwargs.get("episode_info")),
            "icon": kwargs.get("icon", ""),
            "group": kwargs.get("group", ""),
            "container_extension": kwargs.get("container_extension", "mp4"),
            "added_at": now_iso(),
            "status": "queued",
            "progress": 0,
            "error": None,
            "file_path": None,
            "file_size": None,
            "monitor_canonical": kwargs.get("monitor_canonical"),
            "expected_size": kwargs.get("expected_size"),
            "retried_once": kwargs.get("retried_once", False),
            "destination": kwargs.get("destination", ""),
        }

    def cancel_download(self) -> bool:
        """Cancel the current item. The queue goes on with the next one."""
        current = self._download_current_item
        if self._download_cancel_event and current and current.get("status") in ("queued", "downloading"):
            self._download_cancel_event.set()
            return True
        return False

    def requeue_item(self, item: dict) -> None:
        """Put a failed or cancelled item back in the queue. The caller saves."""
        # temp_path is kept: the next try removes what the last one left there.
        item["status"] = "queued"
        item["progress"] = 0
        item["error"] = None
        item["file_path"] = None
        item["file_size"] = None
        item["retried_once"] = False

    async def retry_item(self, item: dict) -> str:
        """Try a failed item again: "queued", "moved", or "failed" when the move fails again.

        A file already downloaded in full is only moved, never downloaded again.
        """
        temp_path = item.get("temp_path")
        downloaded = bool(temp_path) and os.path.exists(temp_path) and os.path.getsize(temp_path) > 0
        if item.get("status") == "move_failed" and downloaded:
            return "moved" if await self.move_item(item) else "failed"
        self.requeue_item(item)
        self.save_cart()
        self.start_if_allowed()
        return "queued"

    async def move_item(self, item: dict) -> bool:
        """Move into place a file whose move had failed."""
        temp_path = item["temp_path"]
        file_path = self.resolve_download_filepath(item)
        item["status"] = "downloading"
        announce("cart")
        if await self._move_temp_to_destination(item, temp_path, file_path):
            await self._emit_webhook("download.item.completed", self._webhook_item(item))
            await self._finalize_completed_download(item)
            return True
        await self._emit_webhook("download.item.failed", self._webhook_item(item, include_error=True))
        return False

    async def retry_all(self) -> dict[str, int]:
        """Try again everything that failed or was cancelled."""
        counts = {"queued": 0, "moved": 0, "failed": 0}
        items = [i for i in self._download_cart if i.get("status") in ("failed", "cancelled", "move_failed")]
        # The moves can be long: the downloads do not wait for them.
        for item in sorted(items, key=lambda i: i["status"] == "move_failed"):
            still_there = any(i is item for i in self._download_cart)
            if still_there and item.get("status") in ("failed", "cancelled", "move_failed"):
                counts[await self.retry_item(item)] += 1
        return counts

    def remove_item(self, item_id: str) -> dict | None:
        """Remove one item, stopping its download first if it is the current one."""
        item = next((i for i in self._download_cart if i.get("id") == item_id), None)
        if item is None:
            return None
        if item is self._download_current_item:
            self.cancel_download()
        self._download_cart[:] = [i for i in self._download_cart if i is not item]
        self.save_cart()
        return item

    def requeue_interrupted(self) -> int:
        """Queue again the items that a stop of the application cut short."""
        interrupted = [i for i in self._download_cart if i.get("status") == "downloading"]
        for item in interrupted:
            item["status"] = "queued"
            item["progress"] = 0
            item["error"] = None
        if interrupted:
            self.save_cart()
            names = {"items": [item.get("name", "Unknown") for item in interrupted]}
            journal("cart", f"{len(interrupted)} interrupted download(s) put back in the queue", names, "warning")
        return len(interrupted)

    async def shutdown(self) -> None:
        """Stop the worker and leave the cart ready for the next start."""
        self._closing = True
        task = self._download_task
        if task is not None and not task.done():
            task.cancel()
            await asyncio.wait([task])
        self.requeue_interrupted()

    def get_status(self) -> dict:
        """The queue and the running download, as the pages and the Telegram bot show them."""
        states = Counter(item.get("status") for item in self._download_cart)
        current = None
        if self._download_current_item:
            item, progress = self._download_current_item, self._download_progress
            current = {
                "id": item.get("id", ""),
                "name": item.get("name", ""),
                "series_name": item.get("series_name"),
                "season": item.get("season"),
                "episode_num": item.get("episode_num"),
                "progress": item.get("progress", 0),
                "bytes_downloaded": progress.get("bytes_downloaded", 0),
                "total_bytes": progress.get("total_bytes", 0),
                "speed": progress.get("speed", 0),
                "eta_speed": progress.get("eta_speed", 0),
                "paused": progress.get("paused", False),
                "pause_remaining": progress.get("pause_remaining", 0),
            }
        schedule_enabled = self.config_service.get_download_schedule().get("enabled", False)
        return {
            "is_running": self._download_task is not None and not self._download_task.done(),
            "queued": states["queued"],
            "downloading": states["downloading"],
            "completed": states["completed"],
            "failed": states["failed"] + states["cancelled"] + states["move_failed"],
            "total": len(self._download_cart),
            "current": current,
            # One at most for the queue, and those that the user asked to try again.
            "moves": list(self._moves.values()),
            "queue_paused": self._queue_paused,
            "schedule_enabled": schedule_enabled,
            "in_download_window": self.is_in_download_window() if schedule_enabled else True,
            # The schedule follows the server's clock, which may not be the browser's.
            "next_opening": self.next_opening(),
            "utc_offset": self.utc_offset(),
            # Lets a page that shows titles notice what was just downloaded.
            "downloads": {"count": self.downloads_recorded, "last": list(self.last_downloads)},
        }

    # ------------------------------------------------------------------
    # Download worker
    # ------------------------------------------------------------------

    def _try_start_worker(self) -> bool:
        """Start the download worker if not already running. Returns True if started.

        No ``await`` between the done-check and create_task — safe to call from
        any asyncio code path without a lock (cooperative scheduler guarantees
        nothing runs between two non-awaited statements in the same frame).
        """
        if self._download_task is not None and not self._download_task.done():
            logger.debug("_try_start_worker: task already running, returning False")
            return False
        if self._queue_paused:
            logger.debug("_try_start_worker: queue is paused, returning False")
            return False
        self._download_task = asyncio.create_task(self.download_worker())
        self._download_task.add_done_callback(self._download_task_done)
        announce("cart")
        logger.info(f"_try_start_worker: created new download_worker task, task={self._download_task}")
        return True

    def start_if_allowed(self) -> bool:
        """Start the queue now, unless it is empty, paused or outside its hours."""
        if self._closing or not any(i.get("status") == "queued" for i in self._download_cart):
            return False
        if self._download_task is not None and not self._download_task.done():
            return False
        if not self.is_in_download_window():
            return False
        self._force_started = False
        return self._try_start_worker()

    async def download_worker(self) -> None:
        """Background worker that processes the download queue sequentially."""
        logger.info("download_worker: starting")
        self._download_cancel_event = asyncio.Event()
        initial_queue = [item for item in self._download_cart if item.get("status") == "queued"]
        self._webhook_queue_item_ids = {str(item.get("id", "")) for item in initial_queue}
        if initial_queue:
            await self._emit_webhook(
                "download.queue.started",
                {
                    "queued_count": len(initial_queue),
                    "items": [self._webhook_item(item) for item in initial_queue[:25]],
                    "truncated_items": max(0, len(initial_queue) - 25),
                },
            )

        while True:
            if self.provider_gate is not None:
                # Release the previous item's claim so background refresh work
                # can use the upstream between items.
                self.provider_gate.end_transfer()
            # A cancellation only ever concerns the item it was asked for.
            self._download_cancel_event.clear()
            if self._queue_paused and not await self._wait_for_queue_resume():
                break
            queued = [item for item in self._download_cart if item.get("status") == "queued"]
            if not queued:
                logger.info("Download queue empty, worker stopping")
                break

            # Check download schedule (skip if force-started by user)
            if not self._force_started and not self.is_in_download_window():
                journal("cart", f"Download hours are over: {len(queued)} item(s) wait for the next ones")
                break

            item = queued[0]
            self._webhook_queue_item_ids.add(str(item.get("id", "")))
            self._download_current_item = item
            self._download_progress = {
                "bytes_downloaded": 0,
                "total_bytes": 0,
                "speed": 0,
                "eta_speed": 0,
                "paused": False,
                "pause_remaining": 0,
            }
            if self.provider_gate is not None:
                # Handshake: wait for in-flight background fetches to finish so
                # the stream never starts mid-fetch on a single-connection
                # provider, then hold the claim for this item.
                try:
                    async with self._stopped_by_cancel():
                        await self.provider_gate.begin_transfer()
                except _DownloadCancelled:
                    await self._settle_cancelled(item, item.get("temp_path"))
                    continue
            if item.get("status") != "queued" or not any(i is item for i in self._download_cart):
                continue  # removed while waiting for the provider
            try:
                await self._download_item(item)
            except Exception as exc:
                # Never leave an item stuck in "downloading".
                logger.exception("Could not download '%s'", item.get("name"))
                item["status"] = "failed"
                item["error"] = str(exc) or type(exc).__name__
                self._discard_transient_item_metadata(item)
                self.save_cart()

        self._download_current_item = None
        self._download_progress = {"bytes_downloaded": 0, "total_bytes": 0, "speed": 0, "paused": False, "pause_remaining": 0}
        self._force_started = False
        # Only send queue-complete notification if queue is actually empty
        remaining_queued = [i for i in self._download_cart if i.get("status") == "queued"]
        if not remaining_queued:
            await self._handle_download_queue_complete()

    @staticmethod
    def _remove_file(path: str | None) -> None:
        try:
            if path and os.path.exists(path):
                os.remove(path)
        except OSError as exc:
            logger.warning("Could not remove %s: %s", path, exc)

    async def _settle_cancelled(self, item: dict, temp_path: str | None) -> None:
        """Record that the user cancelled *item* and drop its partial file."""
        item["status"] = "cancelled"
        item["error"] = "Cancelled by user"
        self._discard_transient_item_metadata(item)
        self._remove_file(temp_path)
        self.save_cart()
        await self._emit_webhook("download.item.cancelled", self._webhook_item(item, include_error=True))
        if getattr(self, "log_service", None):
            await self.log_service.log("cart", "warning", f"Download cancelled: {item.get('name', 'Unknown')}")

    async def _download_item(self, item: dict) -> None:
        """Download one item and put it in place. Returns once its outcome is settled."""
        item["status"] = "downloading"
        item["progress"] = 0
        self.save_cart()
        await self._emit_webhook(
            "download.item.started",
            {**self._webhook_item(item), "attempt": int(item.get("retried_once", False)) + 1},
        )

        upstream_url = self.build_upstream_url(item)
        if not upstream_url:
            item["status"] = "failed"
            item["error"] = "Could not build upstream URL (source not found)"
            self.save_cart()
            if getattr(self, 'log_service', None):
                await getattr(self, 'log_service', None).log("cart", "error", f"Download failed: {item.get('name', 'Unknown')} — source not found")
            await self._emit_webhook("download.item.failed", self._webhook_item(item, include_error=True))
            return

        # Enrich item name from upstream metadata (title, year) before
        # building the file path so directories/filenames are canonical.
        _pre_enrich_name = item.get("series_name")
        await self._enrich_item_name_from_metadata(item)
        _post_enrich_name = item.get("series_name")

        file_path = self.resolve_download_filepath(item)
        item["file_path"] = file_path

        if getattr(self, 'log_service', None):
            _src = self.config_service.get_source_by_id(item.get("source_id", ""))
            _src_name = _src.get("name", item.get("source_id", "")) if _src else item.get("source_id", "")
            _log_details: dict = {
                "source": _src_name,
                "source_id": item.get("source_id", ""),
                "path": file_path,
            }
            if item.get("content_type") == "series":
                _log_details["series_name"] = _post_enrich_name
                _log_details["monitor_canonical"] = item.get("monitor_canonical")
                _log_details["name_changed_by_enrichment"] = _pre_enrich_name != _post_enrich_name
                await getattr(self, 'log_service', None).log(
                    "cart", "info",
                    f"Download started: '{_post_enrich_name}' S{item.get('season', '?')}E{item.get('episode_num', '?')} — {_src_name}",
                    _log_details,
                )
            else:
                await getattr(self, 'log_service', None).log(
                    "cart", "info",
                    f"Download started: {item.get('name', 'Unknown')} — {_src_name}",
                    _log_details,
                )

        if item.get("content_type") == "series":
            logger.info(
                f"[DOWNLOAD] series_name: '{_post_enrich_name}' "
                f"(monitor_canonical={item.get('monitor_canonical')!r}), "
                f"changed={'yes' if _pre_enrich_name != _post_enrich_name else 'no'}, "
                f"path={file_path}"
            )
        temp_dir = self.config_service.get_download_temp_path()
        temp_filename = f"{item['id']}_{os.path.basename(file_path)}"
        temp_path = os.path.join(temp_dir, temp_filename)
        previous_temp = item.get("temp_path")
        if previous_temp != temp_path and os.path.basename(previous_temp or "").startswith(f"{item['id']}_"):
            self._remove_file(previous_temp)
        item["temp_path"] = temp_path

        if self._download_cancel_event.is_set():
            await self._settle_cancelled(item, temp_path)
            return

        try:
            safe_makedirs(os.path.dirname(file_path))
            safe_makedirs(temp_dir)
            # The file is written in append mode: start each try from an empty
            # one, or what an earlier try left there ends up in the video.
            with open(temp_path, "wb"):
                pass
            throttle = self.config_service.get_download_throttle_settings()
            bw_limit = throttle["bandwidth_limit"] * 1024
            pause_interval = throttle["pause_interval"]
            pause_duration = throttle["pause_duration"]
            player_profile = throttle["player_profile"]
            burst_reconnect = throttle["burst_reconnect"]
            chunk_size = min(64 * 1024, bw_limit) if bw_limit > 0 else 512 * 1024
            player_headers = get_player_headers(player_profile)
            player_headers["Connection"] = "close"

            timeout = httpx.Timeout(connect=30.0, read=120.0, write=30.0, pool=30.0)
            max_retries = 5
            retry_base_delay = 30
            RETRYABLE_CODES = {429, 458, 500, 502, 503, 504, 551}

            downloaded = 0
            total = 0
            start_time = time.time()
            last_save = time.time()
            speed_window_duration = 3.0
            speed_samples: list[tuple[float, int]] = []
            eta_speed_window_duration = 20.0
            eta_speed_samples: list[tuple[float, int]] = []
            window_start = time.time()
            window_bytes = 0
            last_pause_time = time.time()
            segment_start_time = time.time()
            reconnect_count = 0
            download_failed = False
            download_complete = False
            can_resume = True

            connection_error: httpx.TransportError | None = None
            furthest = 0  # most bytes received before a lost connection
            attempt = 0
            while attempt < max_retries and not download_complete and not download_failed:
                attempt += 1
                if attempt > 1:
                    delay = NETWORK_RETRY_DELAYS[attempt - 2] if connection_error else retry_base_delay * attempt
                    self._download_progress["paused"] = True
                    self._download_progress["pause_remaining"] = delay
                    reason = "Connection lost. " if connection_error else ""
                    item["error"] = f"{reason}Retrying in {delay}s ({attempt}/{max_retries})"
                    self.save_cart()
                    if getattr(self, 'log_service', None):
                        await getattr(self, 'log_service', None).log("cart", "warning",
                            f"Retry {attempt}/{max_retries}: {item.get('name', 'Unknown')}",
                            {"attempt": attempt, "max_retries": max_retries, "delay_seconds": delay,
                             "downloaded": downloaded, "expected": total})
                    if self.provider_gate is not None:
                        # Backoff sleeps with no stream open — let background
                        # refresh work use the upstream meanwhile.
                        self.provider_gate.end_transfer()
                    remaining = delay
                    while remaining > 0:
                        if self._download_cancel_event.is_set():
                            raise _DownloadCancelled
                        await asyncio.sleep(min(1.0, remaining))
                        remaining -= 1
                        self._download_progress["pause_remaining"] = round(remaining, 1)
                    self._download_progress["paused"] = False
                    self._download_progress["pause_remaining"] = 0
                    item["error"] = None
                    if self.provider_gate is not None:
                        async with self._stopped_by_cancel():
                            await self.provider_gate.begin_transfer()

                try:
                    async with self._stopped_by_cancel():
                        while not download_complete and not download_failed:
                            request_headers = dict(player_headers)
                            if downloaded > 0:
                                request_headers["Range"] = f"bytes={downloaded}-"
                            async with httpx.AsyncClient(headers=request_headers, timeout=timeout, follow_redirects=True) as client:
                                async with client.stream("GET", upstream_url) as response:
                                    if response.status_code in RETRYABLE_CODES and attempt < max_retries:
                                        break
                                    if response.status_code >= 400:
                                        if not item.get("retried_once") and response.status_code not in RETRYABLE_CODES:
                                            # Auto-retry once for non-retryable HTTP errors
                                            item["retried_once"] = True
                                            item["status"] = "queued"
                                            item["error"] = f"Retrying: HTTP {response.status_code}"
                                            self._discard_transient_item_metadata(item, include_episode_info=False)
                                            self.save_cart()
                                            if getattr(self, 'log_service', None):
                                                await getattr(self, 'log_service', None).log("cart", "warning",
                                                    f"Auto-retry (HTTP {response.status_code}): {item.get('name', 'Unknown')}",
                                                    {"http_status": response.status_code})
                                            download_failed = True
                                            break
                                        else:
                                            item["status"] = "failed"
                                            item["error"] = f"HTTP {response.status_code}"
                                            self._discard_transient_item_metadata(item)
                                            self.save_cart()
                                            if getattr(self, 'log_service', None):
                                                await getattr(self, 'log_service', None).log("cart", "error",
                                                    f"Download failed: {item.get('name', 'Unknown')} — HTTP {response.status_code}",
                                                    {"http_status": response.status_code})
                                            await self.notification_service.send_download_file_notification(item)
                                            await self._emit_webhook("download.item.failed", self._webhook_item(item, include_error=True))
                                            try:
                                                if os.path.exists(temp_path):
                                                    os.remove(temp_path)
                                            except OSError:
                                                pass
                                            download_failed = True
                                            break
                                    item["error"] = None

                                    # When resuming (downloaded > 0), verify the server
                                    # actually honoured the Range request.  A 200 OK means
                                    # the server is re-sending the entire file; appending
                                    # that onto the existing partial temp file would produce
                                    # a corrupted (doubled) file.  Reset and start fresh.
                                    if downloaded > 0 and response.status_code == 200:
                                        logger.warning(
                                            "[DOWNLOAD] Server returned 200 for Range request "
                                            "(expected 206). Truncating temp file and restarting "
                                            "download for '%s'.", item.get("name"),
                                        )
                                        try:
                                            with open(temp_path, "wb"):
                                                pass  # truncate
                                        except OSError:
                                            pass
                                        downloaded = 0
                                        total = 0
                                        can_resume = False
                                    elif downloaded > 0 and response.status_code == 206:
                                        range_start = re.match(
                                            r"bytes\s+(\d+)-", response.headers.get("content-range", "")
                                        )
                                        if range_start and int(range_start.group(1)) != downloaded:
                                            logger.warning(
                                                "[DOWNLOAD] Server resumed '%s' at byte %s instead of %d; starting again.",
                                                item.get("name"), range_start.group(1), downloaded,
                                            )
                                            with open(temp_path, "wb"):
                                                pass
                                            downloaded = 0
                                            total = 0
                                            can_resume = False
                                            continue

                                    if total == 0:
                                        content_range = response.headers.get("content-range", "")
                                        if content_range and "/" in content_range:
                                            try:
                                                total = int(content_range.split("/")[-1])
                                            except (ValueError, IndexError):
                                                pass
                                        if not total:
                                            total = int(response.headers.get("content-length", 0))
                                        self._download_progress["total_bytes"] = total
                                        if total > 0:
                                            item["expected_size"] = total

                                    segment_start_time = time.time()
                                    should_reconnect = False
                                    pause_requested = False
                                    cancelled = False
                                    with open(temp_path, "ab") as f:
                                        async for chunk in response.aiter_bytes(chunk_size=chunk_size):
                                            if self._download_cancel_event.is_set():
                                                cancelled = True
                                                break
                                            if self._queue_paused:
                                                pause_requested = True
                                                break
                                            f.write(chunk)
                                            downloaded += len(chunk)
                                            window_bytes += len(chunk)
                                            now_speed = time.time()
                                            speed_samples.append((now_speed, downloaded))
                                            cutoff = now_speed - speed_window_duration
                                            while speed_samples and speed_samples[0][0] < cutoff:
                                                speed_samples.pop(0)
                                            if len(speed_samples) >= 2:
                                                dt = speed_samples[-1][0] - speed_samples[0][0]
                                                db = speed_samples[-1][1] - speed_samples[0][1]
                                                speed = db / dt if dt > 0 else 0
                                            else:
                                                elapsed = now_speed - start_time
                                                speed = downloaded / elapsed if elapsed > 0 else 0
                                            # ETA speed — longer window for stable remaining-time estimate
                                            eta_speed_samples.append((now_speed, downloaded))
                                            eta_cutoff = now_speed - eta_speed_window_duration
                                            while eta_speed_samples and eta_speed_samples[0][0] < eta_cutoff:
                                                eta_speed_samples.pop(0)
                                            if len(eta_speed_samples) >= 2:
                                                eta_dt = eta_speed_samples[-1][0] - eta_speed_samples[0][0]
                                                eta_db = eta_speed_samples[-1][1] - eta_speed_samples[0][1]
                                                eta_speed = eta_db / eta_dt if eta_dt > 0 else speed
                                            else:
                                                eta_speed = speed
                                            self._download_progress["bytes_downloaded"] = downloaded
                                            self._download_progress["speed"] = speed
                                            self._download_progress["eta_speed"] = eta_speed
                                            item["progress"] = round((downloaded / total) * 100, 1) if total > 0 else 0
                                            if time.time() - last_save > 5:
                                                # Only the progress moved: the pages follow it in the status.
                                                self._write_cart()
                                                last_save = time.time()
                                            if bw_limit > 0:
                                                now = time.time()
                                                window_elapsed = now - window_start
                                                if window_bytes >= bw_limit:
                                                    sleep_time = max(0, 1.0 - window_elapsed)
                                                    if sleep_time > 0:
                                                        await asyncio.sleep(sleep_time)
                                                    window_start = time.time()
                                                    window_bytes = 0
                                                elif window_elapsed >= 1.0:
                                                    window_start = now
                                                    window_bytes = 0
                                            if pause_interval > 0 and pause_duration > 0:
                                                now = time.time()
                                                if now - last_pause_time >= pause_interval:
                                                    self._download_progress["paused"] = True
                                                    self._download_progress["pause_remaining"] = pause_duration
                                                    remaining = pause_duration
                                                    while remaining > 0:
                                                        if self._download_cancel_event.is_set():
                                                            break
                                                        await asyncio.sleep(min(1.0, remaining))
                                                        remaining -= 1
                                                        self._download_progress["pause_remaining"] = round(remaining, 1)
                                                    self._download_progress["paused"] = False
                                                    self._download_progress["pause_remaining"] = 0
                                                    last_pause_time = time.time()
                                                    window_start = time.time()
                                                    window_bytes = 0
                                            if can_resume and burst_reconnect > 0 and (time.time() - segment_start_time) >= burst_reconnect:
                                                if total == 0 or downloaded < total:
                                                    should_reconnect = True
                                                    break
                                    if cancelled:
                                        raise _DownloadCancelled
                                    if pause_requested:
                                        self._download_progress["speed"] = 0
                                        self._download_progress["eta_speed"] = 0
                                        self.save_cart()
                                        if self.provider_gate is not None:
                                            # Queue is user-paused: no bytes flow, let
                                            # background refresh work use the upstream.
                                            self.provider_gate.end_transfer()
                                        if not await self._wait_for_queue_resume():
                                            raise _DownloadCancelled
                                        if self.provider_gate is not None:
                                            await self.provider_gate.begin_transfer()
                                        continue
                                    if should_reconnect:
                                        reconnect_count += 1
                                        speed_samples.clear()
                                        continue
                                    download_complete = True
                except httpx.UnsupportedProtocol:
                    raise
                except httpx.TransportError as exc:
                    if total and downloaded == total:
                        download_complete = True  # everything had arrived
                        continue
                    if downloaded > furthest:
                        # It is getting somewhere: allow the full number of tries again.
                        furthest = downloaded
                        attempt = 1
                    elif attempt == max_retries:
                        item["retried_once"] = True  # enough tries: do not start all over
                        raise ConnectionError(
                            f"The connection to the provider was lost {max_retries} times ({str(exc) or type(exc).__name__})"
                        ) from exc
                    connection_error = exc
                    logger.warning(
                        "[DOWNLOAD] Connection lost for '%s' at %d bytes: %s",
                        item.get("name"), downloaded, str(exc) or type(exc).__name__,
                    )
                else:
                    connection_error = None

            if item.get("status") == "downloading" and not download_failed:
                # Verify download integrity — exact byte match, of what was
                # received and of what is really in the file.
                if downloaded == total and os.path.exists(temp_path):
                    downloaded = os.path.getsize(temp_path)
                if total > 0 and downloaded != total:
                    logger.warning("[DOWNLOAD] Size mismatch: '%s' downloaded=%d expected=%d", item.get("name"), downloaded, total)
                    if not item.get("retried_once"):
                        # Auto-retry once
                        item["retried_once"] = True
                        item["status"] = "queued"
                        item["error"] = f"Retrying: incomplete {downloaded:,}/{total:,} bytes"
                        item["expected_size"] = total
                        self._discard_transient_item_metadata(item, include_episode_info=False)
                        self.save_cart()
                        if getattr(self, 'log_service', None):
                            await getattr(self, 'log_service', None).log("cart", "warning",
                                f"Auto-retry (incomplete): {item.get('name', 'Unknown')} — {downloaded:,}/{total:,} bytes",
                                {"downloaded": downloaded, "expected": total, "path": file_path})
                        try:
                            if os.path.exists(temp_path):
                                os.remove(temp_path)
                        except OSError:
                            pass
                        return
                    else:
                        # Already retried — mark as failed
                        item["status"] = "failed"
                        item["error"] = (
                            f"Incomplete: {downloaded:,}/{total:,} bytes "
                            f"({round(downloaded / total * 100, 1)}%)"
                        )
                        item["expected_size"] = total
                        self._discard_transient_item_metadata(item)
                        self.save_cart()
                        if getattr(self, 'log_service', None):
                            await getattr(self, 'log_service', None).log("cart", "error",
                                f"Download failed (incomplete after retry): {item.get('name', 'Unknown')} — {downloaded:,}/{total:,} bytes",
                                {"downloaded": downloaded, "expected": total, "path": file_path,
                                 "pct": round(downloaded / total * 100, 1)})
                        await self.notification_service.send_download_file_notification(item)
                        await self._emit_webhook("download.item.failed", self._webhook_item(item, include_error=True))
                        try:
                            if os.path.exists(temp_path):
                                os.remove(temp_path)
                        except OSError:
                            pass
                        return

                # When the server didn't provide Content-Length (total == 0),
                # the byte-count check above is skipped entirely.  As a
                # fallback, compare the counter against the actual file size
                # on disk to catch append-mode corruption from bad resumes.
                if total == 0 and downloaded > 0 and os.path.exists(temp_path):
                    disk_size = os.path.getsize(temp_path)
                    if disk_size != downloaded:
                        logger.warning(
                            "[DOWNLOAD] Disk size mismatch for '%s': "
                            "downloaded counter=%d, file on disk=%d",
                            item.get("name"), downloaded, disk_size,
                        )
                        if not item.get("retried_once"):
                            item["retried_once"] = True
                            item["status"] = "queued"
                            item["error"] = f"Retrying: size mismatch (counter={downloaded:,}, disk={disk_size:,})"
                            self._discard_transient_item_metadata(item, include_episode_info=False)
                            self.save_cart()
                            if getattr(self, 'log_service', None):
                                await getattr(self, 'log_service', None).log("cart", "warning",
                                    f"Auto-retry (disk mismatch): {item.get('name', 'Unknown')} — counter={downloaded:,} disk={disk_size:,}",
                                    {"downloaded": downloaded, "disk_size": disk_size, "path": file_path})
                            try:
                                os.remove(temp_path)
                            except OSError:
                                pass
                            return
                        else:
                            item["status"] = "failed"
                            item["error"] = f"Size mismatch after retry (counter={downloaded:,}, disk={disk_size:,})"
                            self._discard_transient_item_metadata(item)
                            self.save_cart()
                            if getattr(self, 'log_service', None):
                                await getattr(self, 'log_service', None).log("cart", "error",
                                    f"Download failed (disk mismatch after retry): {item.get('name', 'Unknown')}",
                                    {"downloaded": downloaded, "disk_size": disk_size, "path": file_path})
                            await self.notification_service.send_download_file_notification(item)
                            await self._emit_webhook("download.item.failed", self._webhook_item(item, include_error=True))
                            try:
                                os.remove(temp_path)
                            except OSError:
                                pass
                            return

                # Flush OS page cache to disk before moving, so the move
                # operation reads fully-written data (critical on CIFS/NFS).
                # In a thread: gigabytes may still be waiting.
                try:
                    with open(temp_path, "rb") as _f:
                        await asyncio.to_thread(os.fsync, _f.fileno())
                except OSError as fsync_err:
                    logger.warning("[DOWNLOAD] fsync failed for '%s': %s", item.get("name"), fsync_err)

                # Another title may have taken the name since the download began.
                file_path = item["file_path"] = self.resolve_download_filepath(item)
                move_ok = await self._move_temp_to_destination(item, temp_path, file_path)
                if not move_ok:
                    self._discard_transient_item_metadata(item)
                    self.save_cart()
                    await self._emit_webhook("download.item.failed", self._webhook_item(item, include_error=True))
                    if getattr(self, 'log_service', None):
                        await getattr(self, 'log_service', None).log("cart", "error", f"File move failed: {item.get('name', 'Unknown')}", {"error": item.get("error", "")})
                    return
                # Log move success
                if getattr(self, 'log_service', None):
                    _fs = item.get("file_size", 0)
                    _es = item.get("expected_size")
                    _move_details: dict = {"path": file_path, "file_size": _fs}
                    if _es:
                        _move_details["expected_size"] = _es
                        _move_details["size_match"] = _fs == _es
                    await getattr(self, 'log_service', None).log("cart", "info",
                        f"File moved: {item.get('name', 'Unknown')} -> {file_path} ({_fs / 1024 / 1024:.1f} MB)",
                        _move_details)
                await self._emit_webhook("download.item.completed", self._webhook_item(item))
                await self._finalize_completed_download(item)
                if getattr(self, 'log_service', None):
                    _fp = item.get("file_path", "")
                    _log_done: dict = {"path": _fp, "file_size": item.get("file_size"), "expected_size": item.get("expected_size")}
                    if item.get("content_type") == "series":
                        _sname = item.get("series_name", "")
                        _log_done["series_name"] = _sname
                        await getattr(self, 'log_service', None).log(
                            "cart", "info",
                            f"Download completed: '{_sname}' S{item.get('season', '?')}E{item.get('episode_num', '?')} -> {_fp}",
                            _log_done,
                        )
                    else:
                        await getattr(self, 'log_service', None).log(
                            "cart", "info",
                            f"Download completed: {item.get('name', 'Unknown')} -> {_fp}",
                            _log_done,
                        )

            if pause_interval > 0 and pause_duration > 0:
                if self.provider_gate is not None:
                    # Inter-item throttle sleep: stream is done, release the
                    # claim so background refresh can use the upstream.
                    self.provider_gate.end_transfer()
                self._download_progress["paused"] = True
                self._download_progress["pause_remaining"] = pause_duration
                remaining = pause_duration
                while remaining > 0:
                    if self._download_cancel_event.is_set():
                        break
                    await asyncio.sleep(min(1.0, remaining))
                    remaining -= 1
                    self._download_progress["pause_remaining"] = round(remaining, 1)
                self._download_progress["paused"] = False
                self._download_progress["pause_remaining"] = 0

        except _DownloadCancelled:
            await self._settle_cancelled(item, temp_path)

        except Exception as e:
            reason = str(e) or type(e).__name__
            logger.error(f"Download error for {item.get('name')}: {reason}", extra=CONSOLE_ONLY)
            if item.get("status") == "completed":
                return  # the file is in place, only what follows it went wrong
            if not item.get("retried_once"):
                # Auto-retry once
                item["retried_once"] = True
                item["status"] = "queued"
                item["error"] = f"Retrying: {reason[:100]}"
                self._discard_transient_item_metadata(item, include_episode_info=False)
                self.save_cart()
                if getattr(self, 'log_service', None):
                    await getattr(self, 'log_service', None).log("cart", "warning",
                        f"Auto-retry (error): {item.get('name', 'Unknown')} — {reason[:100]}",
                        {"error": reason})
                try:
                    if os.path.exists(temp_path):
                        os.remove(temp_path)
                except OSError:
                    pass
                return
            else:
                # Already retried — mark as failed permanently
                item["status"] = "failed"
                item["error"] = reason
                self._discard_transient_item_metadata(item)
                self.save_cart()
                if getattr(self, 'log_service', None):
                    await getattr(self, 'log_service', None).log("cart", "error",
                        f"Download failed after retry: {item.get('name', 'Unknown')}",
                        {"error": reason})
                await self.notification_service.send_download_file_notification(item)
                await self._emit_webhook("download.item.failed", self._webhook_item(item, include_error=True))
                try:
                    if os.path.exists(temp_path):
                        os.remove(temp_path)
                except OSError:
                    pass

    async def _move_temp_to_destination(self, item: dict, temp_path: str, file_path: str) -> bool:
        """Move the completed temp file to its final destination.

        The filesystem work (which may stream gigabytes across a CIFS mount
        and block for minutes) runs in a worker thread so the asyncio event
        loop — and the rest of the HTTP API — stays responsive.

        Raises _DownloadCancelled when the user cancels during the copy.
        """
        try:
            return await asyncio.to_thread(
                self._move_temp_to_destination_sync, item, temp_path, file_path
            )
        except _DownloadCancelled:
            self._remove_file(f"{file_path}.part")
            raise
        finally:
            self._moves.pop(item.get("id", ""), None)

    def _copy_reporter(self, item: dict, total: int) -> Callable[[int], None]:
        """What a copy calls as it goes: it tells the pages, and stops when the user cancels."""
        # Cancelling concerns the item of the queue, not a move that was tried again.
        cancel_event = self._download_cancel_event if item is self._download_current_item else None
        samples: deque[tuple[float, int]] = deque()

        def report(done: int) -> None:
            if cancel_event is not None and cancel_event.is_set():
                raise _DownloadCancelled
            now = time.monotonic()
            samples.append((now, done))
            while len(samples) > 2 and now - samples[0][0] > _COPY_SPEED_SECONDS:
                samples.popleft()
            elapsed = now - samples[0][0]
            self._moves[item.get("id", "")] = {
                "id": item.get("id", ""),
                "bytes_done": done,
                "total_bytes": total,
                "speed": (done - samples[0][1]) / elapsed if elapsed > 0 else 0,
            }
            if not done:
                announce("cart")

        return report

    def _move_temp_to_destination_sync(self, item: dict, temp_path: str, file_path: str) -> bool:
        item_name = item.get("name", "unknown")
        if not os.path.exists(temp_path):
            item["status"] = "move_failed"
            item["error"] = f"Temp file disappeared: {temp_path}"
            item["temp_path"] = temp_path
            self.save_cart()
            return False
        temp_size = os.path.getsize(temp_path)
        if temp_size == 0:
            item["status"] = "move_failed"
            item["error"] = f"Temp file is empty (0 bytes): {temp_path}"
            item["temp_path"] = temp_path
            self.save_cart()
            return False
        dest_dir = os.path.dirname(file_path)
        try:
            safe_makedirs(dest_dir)
        except Exception as e:
            logger.exception(
                "[MOVE] safe_makedirs failed for '%s' (dest_dir=%s)", item_name, dest_dir, extra=CONSOLE_ONLY
            )
            item["status"] = "move_failed"
            item["error"] = f"Cannot create destination directory: {e}"
            item["temp_path"] = temp_path
            self.save_cart()
            return False

        logger.info(
            "[MOVE] Starting move for '%s' (%s -> %s, %.1f MB)",
            item_name, temp_path, file_path, temp_size / 1024 / 1024,
        )

        # Arrive under a partial name: a file with its final name is always whole,
        # and the one it replaces stays until then.
        part_path = f"{file_path}.part"
        moved = False
        move_error: Exception | None = None
        copy_error: Exception | None = None
        try:
            try:
                os.rename(temp_path, part_path)
            except OSError:  # another disk
                copy_file(temp_path, part_path, self._copy_reporter(item, temp_size))
            moved = True
        except _DownloadCancelled:
            raise
        except Exception as exc:
            move_error = exc
            logger.warning(
                "[MOVE] Move failed for '%s' (%s -> %s): %r",
                item_name, temp_path, file_path, exc,
            )
            # All the bytes may have arrived before the error (common on CIFS).
            # If the destination is already there with the right size, accept
            # it rather than copying everything a second time.
            try:
                if os.path.exists(part_path) and os.path.getsize(part_path) == temp_size:
                    logger.info(
                        "[MOVE] Destination already complete for '%s' despite move error; "
                        "accepting and removing temp", item_name,
                    )
                    moved = True
            except OSError as size_exc:
                logger.warning(
                    "[MOVE] Could not stat destination after move error for '%s': %r",
                    item_name, size_exc,
                )

            if not moved:
                try:
                    copy_file(temp_path, part_path, self._copy_reporter(item, temp_size))
                    # Verify data integrity after copy — partial hash of first+last 1 MB
                    src_hash = _partial_file_hash(temp_path)
                    dst_hash = _partial_file_hash(part_path)
                    if src_hash and dst_hash and src_hash != dst_hash:
                        logger.error(
                            "[MOVE] Data integrity check failed after copy for '%s': "
                            "src_hash=%s dst_hash=%s", item_name, src_hash[:16], dst_hash[:16], extra=CONSOLE_ONLY,
                        )
                        try:
                            os.remove(part_path)
                        except OSError:
                            pass
                        copy_error = Exception("Partial hash mismatch after copy")
                    else:
                        moved = True
                except _DownloadCancelled:
                    raise
                except Exception as cexc:
                    copy_error = cexc
                    logger.exception(
                        "[MOVE] Second copy failed for '%s' (%s -> %s)",
                        item_name, temp_path, file_path, extra=CONSOLE_ONLY,
                    )
        if not moved:
            detail = f"move={move_error!r}"
            if copy_error is not None:
                detail += f"; copy={copy_error!r}"
            item["status"] = "move_failed"
            item["error"] = (
                "Download OK but failed to move file to destination. "
                f"Temp file preserved. ({detail})"
            )
            item["temp_path"] = temp_path
            self.save_cart()
            return False
        if not os.path.exists(part_path):
            logger.error(
                "[MOVE] Destination file missing after move for '%s' (expected %s)",
                item_name, file_path, extra=CONSOLE_ONLY,
            )
            item["status"] = "move_failed"
            item["error"] = "Destination file missing after move operation"
            item["temp_path"] = temp_path
            self.save_cart()
            return False
        # CIFS/SMB clients sometimes serve stale metadata immediately after a
        # write; retry the size check a few times before declaring mismatch
        # (which is destructive — it deletes the destination).
        dest_size = os.path.getsize(part_path)
        if dest_size != temp_size:
            for retry in range(5):
                time.sleep(1.0)
                dest_size = os.path.getsize(part_path)
                if dest_size == temp_size:
                    logger.info(
                        "[MOVE] Size match for '%s' after %d retry(ies)",
                        item_name, retry + 1,
                    )
                    break
        if dest_size != temp_size:
            logger.error(
                "[MOVE] Size mismatch for '%s' (temp=%d, dest=%d) — removing dest, preserving temp",
                item_name, temp_size, dest_size, extra=CONSOLE_ONLY,
            )
            try:
                os.remove(part_path)
            except OSError:
                pass
            item["status"] = "move_failed"
            item["error"] = f"Size mismatch after move (temp={temp_size}, dest={dest_size}). Temp file preserved."
            item["temp_path"] = temp_path
            self.save_cart()
            return False
        try:
            os.replace(part_path, file_path)
        except OSError as exc:
            logger.exception("[MOVE] Could not rename '%s' to '%s'", part_path, file_path, extra=CONSOLE_ONLY)
            if not os.path.exists(temp_path):
                try:
                    shutil.move(part_path, temp_path)
                except OSError:
                    temp_path = part_path
            item["status"] = "move_failed"
            item["error"] = f"Download OK but the file could not be named: {exc}. The file is kept."
            item["temp_path"] = temp_path
            self.save_cart()
            return False
        if os.path.exists(temp_path):
            try:
                os.remove(temp_path)
            except OSError:
                pass
        item["status"] = "completed"
        item["progress"] = 100
        item["file_size"] = dest_size
        item["file_path"] = file_path
        item.pop("temp_path", None)
        self.record_download_history(item)
        self.save_cart()
        logger.info(f"[MOVE] ✅ Completed: '{item_name}' -> {file_path} ({dest_size / 1024 / 1024:.1f} MB)")
        return True

    async def _trigger_jellyfin_refresh(self, trigger: str) -> None:
        if self.jellyfin_service is None:
            return
        try:
            result = await self.jellyfin_service.trigger_library_refresh(trigger)
        except Exception as exc:
            logger.error(f"Jellyfin refresh failed after {trigger} trigger: {exc}", extra=CONSOLE_ONLY)
            result = {"message": str(exc) or type(exc).__name__}
        if not result.get("ok", False) and not result.get("skipped", False):
            reason = {"reason": result.get("message", "Unknown error"), "after": trigger}
            journal("integrations", "Jellyfin library scan could not be started", reason, "error")

    async def _finalize_completed_download(self, item: dict) -> None:
        file_path = item.get("file_path")
        try:
            if file_path:
                # Write Jellyfin-compatible metadata before requesting a library scan.
                await self._write_metadata(item, file_path)
                await self._embed_container_metadata(item, file_path)
                # Metadata embedding can read/rewrite the video, so release the
                # file pages only after all video processing has completed.
                await asyncio.to_thread(release_file_cache, file_path)
            await self.notification_service.send_download_file_notification(item)
            await self._trigger_jellyfin_refresh("file")
        finally:
            # These payloads are useful while processing the item, but are not
            # part of the persisted cart model and must not survive completion.
            self._discard_transient_item_metadata(item)

    async def _handle_download_queue_complete(self) -> None:
        queue_items = [
            item for item in self._download_cart if str(item.get("id", "")) in self._webhook_queue_item_ids
        ]
        statuses = [item.get("status") for item in queue_items]
        await self._emit_webhook(
            "download.queue.completed",
            {
                "total": len(statuses),
                "completed": statuses.count("completed"),
                "failed": sum(status in ("failed", "move_failed") for status in statuses),
                "cancelled": statuses.count("cancelled"),
            },
        )
        self._webhook_queue_item_ids.clear()
        if statuses:
            counts = {status: statuses.count(status) for status in ("completed", "failed", "move_failed", "cancelled")}
            problem = counts["failed"] or counts["move_failed"]
            journal(
                "cart",
                f"Download queue finished: {counts['completed']} of {len(statuses)} item(s) downloaded",
                counts,
                "warning" if problem else "info",
            )
        await self.notification_service.send_download_queue_complete_notification(self._download_cart)
        await self._trigger_jellyfin_refresh("queue")
        if self.config_service.config.get("options", {}).get("download_clear_on_queue_complete", False):
            self._download_cart[:] = [i for i in self._download_cart if i.get("status") in ("queued", "downloading")]
            self.save_cart()

    # ------------------------------------------------------------------
    # Metadata / NFO writing (Jellyfin-compatible)
    # ------------------------------------------------------------------

    async def _write_metadata(self, item: dict, file_path: str) -> None:
        """Fetch metadata from the Xtream API and write NFO + poster next to the video file.

        For **movies**: writes ``movie.nfo`` and ``poster.jpg`` in the movie folder.
        For **series episodes**: writes ``<Episode>.nfo`` next to the episode, plus
        ``tvshow.nfo`` and ``poster.jpg`` in the series root folder (only if they don't exist yet).
        """
        content_type = item.get("content_type", "vod")
        source_id = item.get("source_id", "")

        nfo_path = os.path.splitext(file_path)[0] + ".nfo"

        try:
            if content_type == "vod":
                await self._write_movie_metadata(item, file_path, nfo_path, source_id)
            elif content_type == "series":
                await self._write_episode_metadata(item, file_path, nfo_path, source_id)
        except Exception as e:
            logger.warning(f"Failed to write metadata for '{item.get('name')}': {e}")

    async def _write_movie_metadata(
        self, item: dict, file_path: str, nfo_path: str, source_id: str
    ) -> None:
        """Fetch VOD info and write movie NFO + poster."""
        stream_id = item.get("stream_id", "")
        # Reuse info cached during name enrichment if available
        info = item.pop("_vod_info", None)
        if not info:
            info = await self.xtream_service.fetch_vod_info(source_id, stream_id)
        if not info:
            logger.debug(f"No VOD info available for stream {stream_id}, skipping NFO")
            return

        # Write movie NFO
        nfo_content = generate_movie_nfo(info, name=item.get("name", ""))
        with open(nfo_path, "w", encoding="utf-8") as f:
            f.write(nfo_content)
        logger.info(f"[META] Wrote movie NFO: {nfo_path}")

        # Download poster into the movie folder.
        # Jellyfin expects: <MovieFolder>/poster.jpg  (or <moviefilename>-poster.jpg)
        cover_url = (
            info.get("cover_big")
            or info.get("cover")
            or info.get("movie_image")
            or info.get("stream_icon")
        )
        if cover_url:
            poster_ext = ".jpg"
            if ".png" in cover_url.lower():
                poster_ext = ".png"
            movie_dir = os.path.dirname(file_path)
            poster_path = os.path.join(movie_dir, "poster" + poster_ext)
            if not os.path.exists(poster_path):
                ok = await download_poster(cover_url, poster_path)
                if ok:
                    logger.info(f"[META] Downloaded poster: {poster_path}")

    async def _write_episode_metadata(
        self, item: dict, file_path: str, nfo_path: str, source_id: str
    ) -> None:
        """Write episode NFO + series-level tvshow.nfo and poster."""
        # Episode-level NFO (uses info already in the cart item)
        ep_info = item.get("episode_info") or {}
        nfo_content = generate_episode_nfo(item, ep_info=ep_info)
        with open(nfo_path, "w", encoding="utf-8") as f:
            f.write(nfo_content)
        logger.info(f"[META] Wrote episode NFO: {nfo_path}")

        # Series-level metadata belongs beside the season directories, so it
        # follows a custom cart destination automatically.
        series_root = os.path.dirname(os.path.dirname(file_path))
        tvshow_nfo_path = os.path.join(series_root, "tvshow.nfo")

        if not os.path.exists(tvshow_nfo_path):
            # Reuse info cached during name enrichment if available
            series_id = item.get("series_id", "")
            series_info = item.pop("_series_info", None)
            if not series_info and series_id:
                series_info = await self.xtream_service.fetch_series_info(source_id, series_id)
            if series_info:
                safe_makedirs(series_root)
                series_name = sanitize_filename(item.get("series_name", item.get("name", "")))
                tvshow_content = generate_tvshow_nfo(series_info, name=series_name)
                with open(tvshow_nfo_path, "w", encoding="utf-8") as f:
                    f.write(tvshow_content)
                logger.info(f"[META] Wrote tvshow NFO: {tvshow_nfo_path}")

                # Download series poster
                cover_url = (
                    series_info.get("cover")
                    or series_info.get("cover_big")
                    or series_info.get("stream_icon")
                )
                if cover_url:
                    poster_ext = ".jpg"
                    if ".png" in cover_url.lower():
                        poster_ext = ".png"
                    poster_path = os.path.join(series_root, "poster" + poster_ext)
                    if not os.path.exists(poster_path):
                        ok = await download_poster(cover_url, poster_path)
                        if ok:
                            logger.info(f"[META] Downloaded series poster: {poster_path}")

    # ------------------------------------------------------------------
    # Container metadata embedding (MKV / MP4)
    # ------------------------------------------------------------------

    async def _embed_container_metadata(self, item: dict, file_path: str) -> None:
        """Embed metadata tags directly into the video container file.

        - **MKV**: uses ``mkvpropedit`` (in-place, no remux needed).
        - **MP4/other**: uses ``ffmpeg -c copy`` (fast remux, no re-encoding).
        """
        content_type = item.get("content_type", "vod")
        source_id = item.get("source_id", "")

        try:
            # Gather metadata from the Xtream API (reuse cached info when possible)
            meta = await self._gather_embed_metadata(item, content_type, source_id)
            if not meta.get("title"):
                logger.debug(f"No title for container embed, skipping: {file_path}")
                return

            ext = os.path.splitext(file_path)[1].lower()
            if ext == ".mkv":
                await self._embed_mkv_metadata(file_path, meta)
            else:
                await self._embed_ffmpeg_metadata(file_path, meta)
        except Exception as e:
            logger.warning(f"Failed to embed container metadata for '{item.get('name')}': {e}")

    async def _gather_embed_metadata(
        self, item: dict, content_type: str, source_id: str
    ) -> dict:
        """Build a flat metadata dict from Xtream info for container embedding."""
        meta: dict[str, str] = {}

        if content_type == "vod":
            stream_id = item.get("stream_id", "")
            info = await self.xtream_service.fetch_vod_info(source_id, stream_id)
            if info:
                meta["title"] = info.get("name") or info.get("title") or item.get("name", "")
                meta["date"] = str(info.get("releasedate") or info.get("releaseDate") or info.get("release_date") or "")
                year = _extract_year(info)
                if year:
                    meta["year"] = year
                meta["description"] = info.get("plot") or info.get("description") or ""
                meta["genre"] = info.get("genre") or info.get("category_name") or ""
                meta["artist"] = info.get("director") or ""
            else:
                meta["title"] = item.get("name", "")

        elif content_type == "series":
            series_name = item.get("series_name", item.get("name", ""))
            ep_title = item.get("episode_title", "")
            season = item.get("season", 1)
            episode = item.get("episode_num", 1)
            meta["title"] = ep_title or f"S{int(season):02d}E{int(episode):02d}"
            meta["show"] = series_name
            meta["season_number"] = str(season)
            meta["episode_sort"] = str(episode)
            ep_info = item.get("episode_info") or {}
            meta["description"] = ep_info.get("plot") or ep_info.get("description") or ""
            meta["date"] = ep_info.get("air_date") or ep_info.get("releasedate") or ""
        else:
            meta["title"] = item.get("name", "")

        # Strip empty values
        return {k: v for k, v in meta.items() if v}

    async def _embed_mkv_metadata(self, file_path: str, meta: dict) -> None:
        """Embed metadata into an MKV file using mkvpropedit (in-place, no remux)."""
        cmd = ["mkvpropedit", file_path]

        # Segment-level title
        if meta.get("title"):
            cmd += ["--edit", "info", "--set", f"title={meta['title']}"]

        # Date (MKV uses "date" tag at segment level)
        if meta.get("date"):
            cmd += ["--edit", "info", "--set", f"date={meta['date']}"]

        # Tags via XML for richer metadata (genre, description, etc.)
        tags_xml = self._build_mkv_tags_xml(meta)
        if tags_xml:
            import tempfile
            tags_file = tempfile.NamedTemporaryFile(
                mode="w", suffix=".xml", delete=False, encoding="utf-8"
            )
            try:
                tags_file.write(tags_xml)
                tags_file.close()
                cmd += ["--tags", f"global:{tags_file.name}"]

                result = await asyncio.to_thread(
                    subprocess.run, cmd,
                    capture_output=True, text=True, timeout=60,
                )
                if result.returncode == 0:
                    logger.info(f"[META] Embedded MKV metadata: {file_path}")
                else:
                    logger.warning(f"mkvpropedit failed ({result.returncode}): {result.stderr.strip()}")
            finally:
                try:
                    os.unlink(tags_file.name)
                except OSError:
                    pass
        else:
            # No tags XML needed, just set the title/date
            result = await asyncio.to_thread(
                subprocess.run, cmd,
                capture_output=True, text=True, timeout=60,
            )
            if result.returncode == 0:
                logger.info(f"[META] Embedded MKV metadata: {file_path}")
            else:
                logger.warning(f"mkvpropedit failed ({result.returncode}): {result.stderr.strip()}")

    @staticmethod
    def _build_mkv_tags_xml(meta: dict) -> str:
        """Build an MKV tags XML string for mkvpropedit --tags."""
        tag_map = {
            "TITLE": meta.get("title", ""),
            "DATE_RELEASED": meta.get("date", ""),
            "GENRE": meta.get("genre", ""),
            "DESCRIPTION": meta.get("description", ""),
            "DIRECTOR": meta.get("artist", ""),
            "SHOW": meta.get("show", ""),
            "SEASON_NUMBER": meta.get("season_number", ""),
            "EPISODE_SORT": meta.get("episode_sort", ""),
        }
        # Filter out empty tags
        tag_map = {k: v for k, v in tag_map.items() if v}
        if not tag_map:
            return ""

        lines = ['<?xml version="1.0" encoding="UTF-8"?>', "<!DOCTYPE Tags SYSTEM \"matroskatags.dtd\">", "<Tags>", "  <Tag>", "    <Targets/>"]
        for name, value in tag_map.items():
            # Escape XML special characters
            value = value.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
            lines.append("    <Simple>")
            lines.append(f"      <Name>{name}</Name>")
            lines.append(f"      <String>{value}</String>")
            lines.append("    </Simple>")
        lines += ["  </Tag>", "</Tags>"]
        return "\n".join(lines)

    async def _embed_ffmpeg_metadata(self, file_path: str, meta: dict) -> None:
        """Embed metadata into MP4/other containers using ffmpeg (fast copy-remux)."""
        tmp_path = file_path + ".meta_tmp" + os.path.splitext(file_path)[1]
        # Without -map, ffmpeg keeps a single audio and subtitle track. Data
        # streams are left out: most containers refuse them.
        cmd = ["ffmpeg", "-y", "-i", file_path, "-map", "0", "-map", "-0:d?", "-c", "copy"]

        # Map metadata keys to ffmpeg metadata tags
        ffmpeg_map = {
            "title": meta.get("title", ""),
            "date": meta.get("date", ""),
            "year": meta.get("year", ""),
            "description": meta.get("description", ""),
            "synopsis": meta.get("description", ""),
            "genre": meta.get("genre", ""),
            "artist": meta.get("artist", ""),
            "show": meta.get("show", ""),
            "season_number": meta.get("season_number", ""),
            "episode_sort": meta.get("episode_sort", ""),
        }
        has_meta = False
        for key, value in ffmpeg_map.items():
            if value:
                cmd += ["-metadata", f"{key}={value}"]
                has_meta = True

        if not has_meta:
            return

        cmd.append(tmp_path)

        try:
            result = await asyncio.to_thread(
                subprocess.run, cmd,
                capture_output=True, text=True, timeout=120,
            )
            if result.returncode != 0 or not os.path.exists(tmp_path):
                logger.warning(f"ffmpeg metadata embed failed ({result.returncode}): {result.stderr.strip()[-200:]}")
                return
            tmp_size = os.path.getsize(tmp_path)
            orig_size = os.path.getsize(file_path)
            # Sanity check: a copy-remux only changes container overhead, so the
            # output should be nearly the same size (>99% of the original).
            if tmp_size > orig_size * 0.99:
                os.replace(tmp_path, file_path)
                logger.info(f"[META] Embedded container metadata (ffmpeg): {file_path}")
            else:
                logger.warning(f"[META] Remuxed file too small ({tmp_size} vs {orig_size}), skipped")
        finally:
            # Also after a timeout, which leaves a half-written copy.
            self._remove_file(tmp_path)
