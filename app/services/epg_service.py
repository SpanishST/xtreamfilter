"""EPG service — XMLTV cache with per-source filtering and disk persistence."""
from __future__ import annotations

import asyncio
import contextlib
import logging
import os
import shutil
from collections.abc import Callable, Iterator
from datetime import datetime
from typing import TYPE_CHECKING

import httpx
from lxml import etree

from app.background import BackgroundWorker
from app.clock import now_iso
from app.database import DB_NAME, db_connect
from app.journal import CONSOLE_ONLY, journal
from app.services.filter_service import UNKNOWN_GROUP, build_category_map, compile_filter_rules
from app.services.http_client import network_problem, save_body
from app.services.provider_gate import maybe_background_fetch

if TYPE_CHECKING:
    from app.services.cache_service import CacheService
    from app.services.config_service import ConfigService
    from app.services.provider_gate import ProviderGate

logger = logging.getLogger(__name__)

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
    "Accept": "*/*",
    "Accept-Encoding": "gzip, deflate",
    "Connection": "keep-alive",
}


# A piece of the guide sent to a player.
_PIECE = 64 * 1024


def _elements(path: str, on_read: Callable[[int], None] | None = None) -> Iterator[etree._Element]:
    """The channels and programmes of a guide, one at a time.

    A guide of 100 MB takes ten times that in memory: each element is forgotten
    as soon as the next one is asked for. ``on_read(bytes so far)`` is called now and then.
    """
    try:
        with open(path, "rb") as file:
            elements = etree.iterparse(file, tag=("channel", "programme"), recover=True)
            for number, (_, element) in enumerate(elements, 1):
                yield element
                element.clear()
                parent = element.getparent()
                while parent is not None and element.getprevious() is not None:
                    del parent[0]
                if on_read is not None and number % 5000 == 0:
                    on_read(file.tell())
    except (etree.XMLSyntaxError, OSError):
        return  # What came before is good.


def _start_of_guide(name: str) -> bytes:
    root = etree.tostring(etree.Element("tv", attrib={"generator-info-name": name}))
    return b"<?xml version='1.0' encoding='UTF-8'?>\n" + root.removesuffix(b"/>") + b">\n"


def _to_xml(element: etree._Element) -> bytes:
    return etree.tostring(element, encoding="UTF-8", with_tail=False) + b"\n"


class EpgService:
    """Manages the merged EPG / XMLTV cache."""

    provider_gate: ProviderGate | None = None

    def __init__(
        self,
        config_service: "ConfigService",
        http_client: "HttpClientService | None" = None,
        cache_service: "CacheService | None" = None,
    ):
        self.config_service = config_service
        self.http_client = http_client
        self.cache_service = cache_service
        self.epg_cache_file = os.path.join(config_service.data_dir, "epg_cache.xml")
        self.db_path = os.path.join(config_service.data_dir, DB_NAME)

        self._epg_cache: dict = {
            "data": None,
            "last_refresh": None,
            "refresh_in_progress": False,
        }
        self._epg_cache_lock = asyncio.Lock()

    # ------------------------------------------------------------------
    # Validity
    # ------------------------------------------------------------------

    def is_epg_cache_valid(self) -> bool:
        last_refresh = self._epg_cache.get("last_refresh")
        if not last_refresh or self._epg_cache.get("data") is None:
            return False
        try:
            last_time = datetime.fromisoformat(last_refresh)
            age = (datetime.now(last_time.tzinfo) - last_time).total_seconds()
            return age < self.config_service.get_epg_cache_ttl()
        except (ValueError, TypeError):
            return False

    def is_refresh_due(self) -> bool:
        return not self.is_epg_cache_valid() and not self._epg_cache.get("refresh_in_progress")

    # ------------------------------------------------------------------
    # Disk persistence
    # ------------------------------------------------------------------

    def load_epg_cache_from_disk(self) -> None:
        if os.path.exists(self.epg_cache_file):
            try:
                self._epg_cache["data"] = True  # sentinel — bytes live on disk only
                conn = db_connect(self.db_path)
                try:
                    row = conn.execute(
                        "SELECT last_refresh FROM epg_meta WHERE id = 1"
                    ).fetchone()
                    if row:
                        self._epg_cache["last_refresh"] = row["last_refresh"]
                finally:
                    conn.close()
                logger.info(
                    f"Loaded EPG cache from disk. Last refresh: {self._epg_cache.get('last_refresh', 'Unknown')}"
                )
            except Exception as e:
                logger.error(f"Failed to load EPG cache from disk: {e}")

    # ------------------------------------------------------------------
    # Fetch helpers
    # ------------------------------------------------------------------

    async def _fetch_epg_from_source(
        self, source: dict, path: str, on_received: Callable[[int], None] | None = None
    ) -> bool:
        """Write the guide of a source to *path*, as it arrives. Returns whether there is one."""
        host = source["host"].rstrip("/")
        url = f"{host}/xmltv.php"
        params = {"username": source["username"], "password": source["password"]}
        try:
            async with httpx.AsyncClient(
                headers=HEADERS,
                timeout=httpx.Timeout(connect=30.0, read=300.0, write=30.0, pool=30.0),
                follow_redirects=True,
            ) as client:
                async with maybe_background_fetch(self.provider_gate):
                    async with client.stream("GET", url, params=params) as response:
                        size = await save_body(response, path, on_received)
                if response.status_code == 200:
                    logger.info(
                        f"Fetched EPG from source '{source.get('name', source['id'])}': {size} bytes"
                    )
                    return True
                else:
                    journal(
                        "cache",
                        f"No guide from {source.get('name', source['id'])}",
                        {"reason": f"HTTP {response.status_code}"},
                        "warning",
                    )
        except Exception as e:
            logger.error(f"Error fetching EPG from source '{source.get('name', source['id'])}': {e}", extra=CONSOLE_ONLY)
            journal(
                "cache", f"No guide from {source.get('name', source['id'])}", {"reason": network_problem(e)}, "warning"
            )
        return False

    def _get_filtered_epg_ids_for_source(self, source: dict) -> set | None:
        source_id = source.get("id", "unknown")
        filters = source.get("filters", {})
        live_filters = filters.get("live", {"groups": [], "channels": []})
        group_filters = live_filters.get("groups", [])
        channel_filters = live_filters.get("channels", [])

        categories = self.cache_service.get_cached("live_categories", source_id)
        streams = self.cache_service.get_cached("live_streams", source_id)

        if not streams:
            return None

        cat_map = build_category_map(categories)
        group_kept = compile_filter_rules(group_filters)
        name_kept = compile_filter_rules(channel_filters)

        valid_epg_ids: set[str] = set()
        for stream in streams:
            epg_id = stream.get("epg_channel_id", "")
            if not epg_id:
                continue
            group = cat_map.get(str(stream.get("category_id", "")), UNKNOWN_GROUP)
            if group_kept(group) and name_kept(stream.get("name", "Unknown")):
                valid_epg_ids.add(f"{source_id}_{epg_id}".lower())
        return valid_epg_ids

    # ------------------------------------------------------------------
    # Merge (runs in the background process: parsing takes seconds on a large guide)
    # ------------------------------------------------------------------

    def _copy_guide(
        self,
        source: dict,
        path: str,
        is_new: bool,
        files: dict,
        totals: dict[str, int],
        on_read: Callable[[int], None] | None = None,
    ) -> bool:
        """Copy what a source has in the guide *path* to *files*. Returns whether it has anything.

        A guide that is not new is the merged one: its ids already start with the source.
        """
        prefix = f"{source.get('id', 'unknown')}_".lower()
        valid_epg_ids = self._get_filtered_epg_ids_for_source(source)
        found = False
        for element in _elements(path, on_read):
            id_field = "id" if element.tag == "channel" else "channel"
            new_id = element.get(id_field, "")
            if is_new:
                new_id = f"{prefix}{new_id}".lower() if new_id else ""
            elif not new_id.startswith(prefix):
                continue
            found = True
            kept = not new_id or valid_epg_ids is None or new_id in valid_epg_ids
            totals[f"{element.tag}s_{'included' if kept else 'excluded'}"] += 1
            if kept:
                if new_id:
                    element.set(id_field, new_id)
                files[element.tag].write(_to_xml(element))
        return found

    def _merge_and_save(
        self,
        sources: list[dict],
        guides: list[str | None],
        last_refresh: str,
        on_progress: Callable[[float], None] | None = None,
    ) -> tuple[dict[str, int], int] | None:
        """Merge the guides of *sources*, in files, into the cache file. Returns totals and its size.

        Returns ``None``, and leaves the file alone, when no source sent a guide.
        ``on_progress(share done)`` is called along the way.
        """
        sizes = [os.path.getsize(guide) if guide else 0 for guide in guides]
        read = 0  # of the guides before the current one

        def on_read(size: int) -> None:
            if on_progress is not None:
                on_progress((read + size) / max(sum(sizes), 1))

        totals = dict.fromkeys(
            ("channels_included", "channels_excluded", "programmes_included", "programmes_excluded"), 0
        )
        updated = 0
        # Written beside the current file, so that a reader never gets half a guide.
        # Every channel comes before the first programme, as the format wants.
        merged, programmes = f"{self.epg_cache_file}.tmp", f"{self.epg_cache_file}.programmes.tmp"
        try:
            with open(merged, "wb") as channel_file, open(programmes, "w+b") as programme_file:
                files = {"channel": channel_file, "programme": programme_file}
                channel_file.write(_start_of_guide("XtreamFilter Merged EPG"))
                for source, guide, size in zip(sources, guides, sizes, strict=True):
                    found = guide is not None and self._copy_guide(source, guide, True, files, totals, on_read)
                    read += size
                    if found:
                        updated += 1
                        continue
                    # No usable answer: keep what the last guide had for this source.
                    name = source.get("name", source.get("id", "unknown"))
                    logger.warning(f"No guide received from source '{name}', keeping its previous one")
                    if size:
                        reason = {"reason": "The answer holds no channel and no programme"}
                        journal("cache", f"No guide from {name}", reason, "warning")
                    self._copy_guide(source, self.epg_cache_file, False, files, totals)
                programme_file.seek(0)
                shutil.copyfileobj(programme_file, channel_file, 1024 * 1024)
                channel_file.write(b"</tv>\n")
            if not updated and os.path.exists(self.epg_cache_file):
                return None
            os.replace(merged, self.epg_cache_file)
        finally:
            for path in (merged, programmes):
                with contextlib.suppress(OSError):
                    os.remove(path)
        if not updated:
            return None
        conn = db_connect(self.db_path)
        try:
            conn.execute("INSERT OR REPLACE INTO epg_meta (id, last_refresh) VALUES (1, ?)", (last_refresh,))
            conn.commit()
        finally:
            conn.close()
        return totals, os.path.getsize(self.epg_cache_file)

    # ------------------------------------------------------------------
    # Refresh
    # ------------------------------------------------------------------

    async def refresh_epg_cache(self, on_progress: Callable[[str, str, float], None] | None = None) -> None:
        """Fetch the guide of every source and merge them.

        *on_progress* is told ``("received", source id, bytes so far)``, then
        ``("fetched", source id, whether it worked)``, then ``("merged", "", share done)``.
        """

        def tell(what: str, source_id: str, value: float) -> None:
            if on_progress is not None:
                on_progress(what, source_id, value)

        async def fetch(source: dict, path: str) -> bool:
            source_id = source.get("id", "unknown")
            worked = await self._fetch_epg_from_source(source, path, lambda size: tell("received", source_id, size))
            tell("fetched", source_id, worked)
            return worked

        async with self._epg_cache_lock:
            if self._epg_cache.get("refresh_in_progress"):
                logger.info("EPG refresh already in progress, skipping")
                return
            self._epg_cache["refresh_in_progress"] = True

        try:
            config = self.config_service.config
            enabled_sources = [s for s in config.get("sources", []) if s.get("enabled", True)]
            if not enabled_sources:
                logger.warning("No enabled sources for EPG refresh")
                return

            logger.info(f"Starting EPG refresh from {len(enabled_sources)} source(s)")

            async with BackgroundWorker(self.config_service.data_dir) as worker:
                paths = [worker.new_file() for _ in enabled_sources]
                received = await asyncio.gather(*map(fetch, enabled_sources, paths))
                last_refresh = now_iso()
                merged = await worker.call(
                    "merge_guide",
                    lambda share: tell("merged", "", share),
                    config=self.config_service.config,
                    sources=enabled_sources,
                    guides=[path if ok else None for path, ok in zip(paths, received, strict=True)],
                    last_refresh=last_refresh,
                )
            if merged is None:
                # The date stays as it was, so that the next check tries again.
                self._epg_cache["data"] = True
                journal("cache", "Guide refresh failed: no source sent a guide", level="error")
                return
            total_stats, size = merged

            async with self._epg_cache_lock:
                self._epg_cache["data"] = True  # sentinel — bytes live on disk only
                self._epg_cache["last_refresh"] = last_refresh

            journal(
                "cache",
                f"Guide refresh completed: {total_stats['channels_included']} channels, "
                f"{total_stats['programmes_included']} programmes",
                {"sources": len(enabled_sources), "size_bytes": size, **total_stats},
            )
        except Exception:
            logger.exception("Guide refresh failed")
        finally:
            async with self._epg_cache_lock:
                self._epg_cache["refresh_in_progress"] = False

    # ------------------------------------------------------------------
    # Access
    # ------------------------------------------------------------------

    def read_guide(self) -> Iterator[bytes] | None:
        """The merged guide, piece by piece: it is too long for the memory."""
        if not self._epg_cache.get("data"):
            return None
        try:
            file = open(self.epg_cache_file, "rb")  # noqa: SIM115 - closed at the end of the pieces
        except OSError:
            return None

        def pieces() -> Iterator[bytes]:
            with file:
                while piece := file.read(_PIECE):
                    yield piece

        return pieces()

    def read_source_guide(self, source: dict) -> Iterator[bytes] | None:
        """The part of the merged guide that belongs to one source, piece by piece."""
        if not os.path.exists(self.epg_cache_file):
            return None
        source_id = source.get("id")
        prefix = f"{source_id}_".lower()

        def pieces() -> Iterator[bytes]:
            waiting = bytearray(_start_of_guide(f"XtreamFilter - {source.get('name', source_id)}"))
            for element in _elements(self.epg_cache_file):
                if element.get("id" if element.tag == "channel" else "channel", "").startswith(prefix):
                    waiting += _to_xml(element)
                if len(waiting) >= _PIECE:
                    yield bytes(waiting)
                    waiting.clear()
            yield bytes(waiting) + b"</tv>\n"

        return pieces()

    def get_epg_status(self) -> dict:
        cache_size = 0
        if self._epg_cache.get("data") and self.epg_cache_file:
            try:
                cache_size = os.path.getsize(self.epg_cache_file)
            except OSError:
                pass
        return {
            "cached": bool(self._epg_cache.get("data")),
            "last_refresh": self._epg_cache.get("last_refresh"),
            "refresh_in_progress": self._epg_cache.get("refresh_in_progress", False),
            "cache_valid": self.is_epg_cache_valid(),
            "cache_ttl_seconds": self.config_service.get_epg_cache_ttl(),
            "cache_size_bytes": cache_size,
        }
