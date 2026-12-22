"""EPG service — XMLTV cache with per-source filtering and disk persistence."""
from __future__ import annotations

import asyncio
import io
import logging
import os
from datetime import datetime
from typing import TYPE_CHECKING

import httpx
from lxml import etree

from app.database import DB_NAME, db_connect
from app.services.filter_service import matches_filter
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
            age = (datetime.now() - last_time).total_seconds()
            return age < self.config_service.get_epg_cache_ttl()
        except (ValueError, TypeError):
            return False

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

    async def _fetch_epg_from_source(self, source: dict) -> bytes | None:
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
                    response = await client.get(url, params=params)
                if response.status_code == 200:
                    logger.info(
                        f"Fetched EPG from source '{source.get('name', source['id'])}': {len(response.content)} bytes"
                    )
                    return response.content
                else:
                    logger.warning(
                        f"Failed to fetch EPG from source '{source.get('name', source['id'])}': HTTP {response.status_code}"
                    )
        except Exception as e:
            logger.error(f"Error fetching EPG from source '{source.get('name', source['id'])}': {e}")
        return None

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

        cat_map: dict[str, str] = {}
        for cat in categories:
            if isinstance(cat, dict):
                cat_map[str(cat.get("category_id", ""))] = cat.get("category_name", "")

        valid_epg_ids: set[str] = set()
        for stream in streams:
            name = stream.get("name", "Unknown")
            cat_id = str(stream.get("category_id", ""))
            group = cat_map.get(cat_id, "Unknown")
            epg_id = stream.get("epg_channel_id", "")
            if not epg_id:
                continue
            # Apply group filters
            if group_filters:
                include_rules = [r for r in group_filters if r.get("type") == "include"]
                exclude_rules = [r for r in group_filters if r.get("type") == "exclude"]
                excluded = any(matches_filter(group, r) for r in exclude_rules)
                if excluded:
                    continue
                if include_rules and not any(matches_filter(group, r) for r in include_rules):
                    continue
            # Apply channel filters
            if channel_filters:
                include_rules = [r for r in channel_filters if r.get("type") == "include"]
                exclude_rules = [r for r in channel_filters if r.get("type") == "exclude"]
                excluded = any(matches_filter(name, r) for r in exclude_rules)
                if excluded:
                    continue
                if include_rules and not any(matches_filter(name, r) for r in include_rules):
                    continue
            valid_epg_ids.add(f"{source_id}_{epg_id}".lower())
        return valid_epg_ids

    # ------------------------------------------------------------------
    # Merge (runs in a thread: parsing takes seconds on a large guide)
    # ------------------------------------------------------------------

    @staticmethod
    def _parse_guide(data: bytes | None) -> etree._Element | None:
        """The guide in *data*, or ``None`` when it holds no channel and no programme."""
        if not data:
            return None
        try:
            root = etree.parse(io.BytesIO(data), etree.XMLParser(recover=True)).getroot()
        except etree.XMLSyntaxError:
            return None
        if root is None or (root.find("channel") is None and root.find("programme") is None):
            return None
        return root

    def _read_guide_file(self) -> etree._Element:
        try:
            with open(self.epg_cache_file, "rb") as f:
                root = self._parse_guide(f.read())
        except OSError:
            root = None
        return root if root is not None else etree.Element("tv")

    def _merge_and_save(
        self, sources: list[dict], results: list[bytes | None], last_refresh: str
    ) -> tuple[dict[str, int], int] | None:
        """Merge the guides of *sources* into the cache file. Returns totals and its size.

        Returns ``None``, and leaves the file alone, when no source sent a guide.
        """
        merged_root = etree.Element("tv", attrib={"generator-info-name": "XtreamFilter Merged EPG"})
        totals = dict.fromkeys(
            ("channels_included", "channels_excluded", "programmes_included", "programmes_excluded"), 0
        )
        previous: etree._Element | None = None
        updated = 0
        for source, epg_data in zip(sources, results, strict=True):
            source_id = source.get("id", "unknown")
            root = self._parse_guide(epg_data)
            prefix = f"{source_id}_".lower()
            is_new = root is not None
            if root is None:
                # No usable answer: keep what the last guide had for this source.
                logger.warning(f"No guide received from source '{source.get('name', source_id)}', keeping its previous one")
                if previous is None:
                    previous = self._read_guide_file()
                root = previous
            updated += is_new
            valid_epg_ids = self._get_filtered_epg_ids_for_source(source)
            for tag, id_field, label in (("channel", "id", "channels"), ("programme", "channel", "programmes")):
                for element in root.findall(tag):
                    new_id = element.get(id_field, "")
                    if is_new and new_id:
                        new_id = f"{prefix}{new_id}".lower()
                    elif not is_new and not new_id.startswith(prefix):
                        continue
                    if new_id:
                        if valid_epg_ids is not None and new_id not in valid_epg_ids:
                            totals[f"{label}_excluded"] += 1
                            continue
                        element.set(id_field, new_id)
                    merged_root.append(element)
                    totals[f"{label}_included"] += 1
        if not updated and os.path.exists(self.epg_cache_file):
            return None
        merged_data = etree.tostring(merged_root, encoding="UTF-8", xml_declaration=True, pretty_print=False)

        # Written beside the current file, so that a reader never gets half a guide.
        try:
            os.makedirs(os.path.dirname(self.epg_cache_file), exist_ok=True)
            temp_file = f"{self.epg_cache_file}.tmp"
            with open(temp_file, "wb") as f:
                f.write(merged_data)
            os.replace(temp_file, self.epg_cache_file)
        except OSError as write_err:
            logger.error(f"Failed to write EPG cache to disk: {write_err}")

        if not updated:
            return None
        conn = db_connect(self.db_path)
        try:
            conn.execute("INSERT OR REPLACE INTO epg_meta (id, last_refresh) VALUES (1, ?)", (last_refresh,))
            conn.commit()
        finally:
            conn.close()
        return totals, len(merged_data)

    # ------------------------------------------------------------------
    # Refresh
    # ------------------------------------------------------------------

    async def refresh_epg_cache(self) -> None:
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

            results = await asyncio.gather(*(self._fetch_epg_from_source(s) for s in enabled_sources))
            last_refresh = datetime.now().isoformat()
            merged = await asyncio.to_thread(self._merge_and_save, enabled_sources, results, last_refresh)
            if merged is None:
                # The date stays as it was, so that the next check tries again.
                self._epg_cache["data"] = True
                logger.warning("EPG refresh failed: no source sent a guide")
                return
            total_stats, size = merged

            async with self._epg_cache_lock:
                self._epg_cache["data"] = True  # sentinel — bytes live on disk only
                self._epg_cache["last_refresh"] = last_refresh

            logger.info(
                f"EPG refresh complete. Total: {total_stats['channels_included']} channels, "
                f"{total_stats['programmes_included']} programmes. Size: {size} bytes"
            )
        except Exception as e:
            logger.error(f"EPG refresh failed: {e}")
        finally:
            async with self._epg_cache_lock:
                self._epg_cache["refresh_in_progress"] = False

    # ------------------------------------------------------------------
    # Access
    # ------------------------------------------------------------------

    def get_epg_data(self) -> bytes | None:
        """Return raw EPG XML bytes, reading from disk on demand."""
        if not self._epg_cache.get("data"):
            return None
        try:
            with open(self.epg_cache_file, "rb") as f:
                return f.read()
        except Exception:
            return None

    def get_source_epg_data(self, source: dict) -> bytes | None:
        """The part of the merged guide that belongs to one source. Slow: call it in a thread."""
        if not os.path.exists(self.epg_cache_file):
            return None
        source_id = source.get("id")
        prefix = f"{source_id}_".lower()
        root = etree.parse(self.epg_cache_file, etree.XMLParser(recover=True)).getroot()
        result = etree.Element("tv", attrib={"generator-info-name": f"XtreamFilter - {source.get('name', source_id)}"})
        for tag, id_field in (("channel", "id"), ("programme", "channel")):
            for element in root.findall(tag):
                if element.get(id_field, "").startswith(prefix):
                    result.append(element)
        return etree.tostring(result, encoding="UTF-8", xml_declaration=True, pretty_print=False)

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
