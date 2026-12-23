"""Monitor service — series monitoring and new-episode detection."""
from __future__ import annotations

import asyncio
import json
import logging
import os
import time
import uuid
from contextlib import aclosing
from datetime import datetime
from typing import TYPE_CHECKING

from rapidfuzz import fuzz, process

from app.clock import now_iso
from app.database import DB_NAME, db_connect
from app.journal import journal
from app.live import announce
from app.services.filter_service import UNKNOWN_GROUP, compile_filter_rules, normalize_name
from app.services.http_client import network_problem
from app.services.provider_gate import maybe_background_fetch
from app.services.title_match import title_year, titles_conflict
from app.services.xtream_service import compact_episode_info

if TYPE_CHECKING:
    from app.services.cache_service import CacheService
    from app.services.cart_service import CartService
    from app.services.config_service import ConfigService
    from app.services.notification_service import NotificationService
    from app.services.provider_gate import ProviderGate
    from app.services.xtream_service import XtreamService

logger = logging.getLogger(__name__)


def _safe_episode_num(val) -> int:
    if val is None:
        return 0
    try:
        return int(val)
    except (ValueError, TypeError):
        return 0


def _normalize_tmdb_id(value) -> str | None:
    if value is None:
        return None
    raw = str(value).strip().lower()
    if raw.startswith("tmdb:"):
        raw = raw[5:].strip()
    if raw.isdigit():
        return raw
    return None


def _normalize_imdb_id(value) -> str | None:
    if value is None:
        return None
    raw = str(value).strip().lower()
    if raw.startswith("imdb:"):
        raw = raw[5:].strip()
    if raw.startswith("tt") and raw[2:].isdigit():
        return raw
    if raw.isdigit():
        return f"tt{raw}"
    return None


#: How often a check queues the same failed download again.
MAX_MONITOR_RETRIES = 3
#: Longest time a check keeps the next download waiting, one series aside.
_CHECK_TURN_SECONDS = 60.0
#: How long a movie search keeps the titles it read, for the next keystrokes.
_KEEP_MOVIES_SECONDS = 60.0


def _episode_key(episode: dict) -> tuple[str, int]:
    return str(episode.get("season", "")), _safe_episode_num(episode.get("episode_num"))


def _covers(scope: str | None, season_filter, key: tuple[str, int]) -> bool:
    """Whether a monitoring rule is about this episode."""
    return scope != "season" or not season_filter or key[0] == str(season_filter)


class MonitorService:
    """Manages monitored series and checks for new episodes."""

    provider_gate: ProviderGate | None = None
    _movie_check_in_progress: bool = False
    _movie_rows: list[tuple] | None = None
    _keep_movie_rows_until: float = 0.0

    def __init__(
        self,
        config_service: "ConfigService",
        cache_service: "CacheService",
        xtream_service: "XtreamService",
        notification_service: "NotificationService",
        cart_service: "CartService",
    ):
        self._cfg = config_service
        self.cache_service = cache_service
        self.cart_service = cart_service
        self.notification_service = notification_service
        self.xtream_service = xtream_service
        self.db_path = os.path.join(config_service.data_dir, DB_NAME)
        self._monitored_series: list[dict] = []
        self._monitored_movies: list[dict] = []
        self._check_in_progress: bool = False
        self.log_service = None  # set after init via attribute binding

    def _download_destination(self, content_type: str) -> str | None:
        """Capture a destination when supported by the configured service."""
        getter = getattr(self._cfg, "get_download_destination", None)
        return getter(content_type) if callable(getter) else None

    # ------------------------------------------------------------------
    # Properties
    # ------------------------------------------------------------------

    @property
    def series(self) -> list[dict]:
        return self._monitored_series

    @series.setter
    def series(self, value: list[dict]):
        self._monitored_series = value

    # ------------------------------------------------------------------
    # Persistence
    # ------------------------------------------------------------------

    def load_monitored(self) -> list:
        conn = db_connect(self.db_path)
        try:
            series_rows = conn.execute(
                "SELECT id, series_name, canonical_name, series_id, source_id, source_name, "
                "source_category, cover, scope, season_filter, action, enabled, "
                "created_at, last_checked, last_new_count, tmdb_id, imdb_id, "
                "custom_category_ids, baseline_pending "
                "FROM monitored_series ORDER BY created_at"
            ).fetchall()

            result: list[dict] = []
            for sr in series_rows:
                sid = sr["id"]

                known = conn.execute(
                    "SELECT stream_id, source_id, season, episode_num "
                    "FROM known_episodes WHERE series_id = ?",
                    (sid,),
                ).fetchall()

                downloaded = conn.execute(
                    "SELECT stream_id, source_id, season, episode_num "
                    "FROM downloaded_episodes WHERE series_id = ?",
                    (sid,),
                ).fetchall()

                # Load multi-source slots (new table; may not exist on old DBs yet)
                try:
                    msources = conn.execute(
                        "SELECT source_id, series_ref, source_name, category, series_name "
                        "FROM monitor_sources WHERE series_id = ? ORDER BY id",
                        (sid,),
                    ).fetchall()
                    monitor_sources = [
                        {
                            "source_id": ms["source_id"],
                            "series_ref": ms["series_ref"],
                            "source_name": ms["source_name"],
                            "category": ms["category"],
                            "series_name": ms["series_name"],
                        }
                        for ms in msources
                    ]
                except Exception:
                    monitor_sources = []

                raw_ccids = sr["custom_category_ids"]
                if raw_ccids:
                    try:
                        custom_category_ids = json.loads(raw_ccids)
                    except Exception:
                        custom_category_ids = []
                else:
                    custom_category_ids = []

                result.append({
                    "id": sid,
                    "series_name": sr["series_name"],
                    "canonical_name": sr["canonical_name"],
                    "series_id": sr["series_id"],
                    "source_id": sr["source_id"],
                    "source_name": sr["source_name"],
                    "source_category": sr["source_category"],
                    "monitor_sources": monitor_sources,
                    "custom_category_ids": custom_category_ids,
                    "cover": sr["cover"],
                    "scope": sr["scope"],
                    "season_filter": sr["season_filter"],
                    "action": sr["action"],
                    "enabled": bool(sr["enabled"]),
                    "created_at": sr["created_at"],
                    "last_checked": sr["last_checked"],
                    "last_new_count": sr["last_new_count"],
                    "tmdb_id": sr["tmdb_id"],
                    "imdb_id": sr["imdb_id"],
                    "baseline_pending": json.loads(sr["baseline_pending"] or "[]"),
                    "known_episodes": [
                        {"stream_id": k["stream_id"], "source_id": k["source_id"],
                         "season": k["season"], "episode_num": k["episode_num"]}
                        for k in known
                    ],
                    "downloaded_episodes": [
                        {"stream_id": d["stream_id"], "source_id": d["source_id"],
                         "season": d["season"], "episode_num": d["episode_num"]}
                        for d in downloaded
                    ],
                })

            self._monitored_series = result
            self._backfill_external_ids()
            return self._monitored_series
        except Exception as e:
            logger.error(f"Error loading monitored series from DB: {e}")
            self._monitored_series = []
            return self._monitored_series
        finally:
            conn.close()

    def save_monitored(self, items: list | None = None) -> None:
        if items is not None:
            self._monitored_series = items
        conn = db_connect(self.db_path)
        try:
            for entry in self._monitored_series:
                entry_id = entry.get("id")
                if not entry_id:
                    continue

                _ccids = entry.get("custom_category_ids") or []
                _ccids_json = json.dumps(_ccids) if _ccids else None
                conn.execute(
                    """INSERT OR REPLACE INTO monitored_series
                       (id, series_name, canonical_name, series_id, source_id, source_name,
                        source_category, cover, scope, season_filter, action,
                        enabled, created_at, last_checked, last_new_count,
                        tmdb_id, imdb_id, custom_category_ids, baseline_pending)
                       VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                    (
                        entry_id,
                        entry.get("series_name", ""),
                        entry.get("canonical_name") or None,
                        entry.get("series_id", ""),
                        entry.get("source_id"),
                        entry.get("source_name"),
                        entry.get("source_category"),
                        entry.get("cover"),
                        entry.get("scope", "all"),
                        entry.get("season_filter"),
                        entry.get("action", "notify"),
                        int(entry.get("enabled", True)),
                        entry.get("created_at"),
                        entry.get("last_checked"),
                        int(entry.get("last_new_count", 0)),
                        entry.get("tmdb_id"),
                        entry.get("imdb_id"),
                        _ccids_json,
                        json.dumps(entry.get("baseline_pending") or []),
                    ),
                )

                # Replace episodes (simpler than diffing)
                conn.execute(
                    "DELETE FROM known_episodes WHERE series_id = ?", (entry_id,)
                )
                conn.execute(
                    "DELETE FROM downloaded_episodes WHERE series_id = ?", (entry_id,)
                )

                known_rows = [
                    (entry_id, ep.get("stream_id", ""), ep.get("source_id", ""),
                     ep.get("season"), ep.get("episode_num"))
                    for ep in entry.get("known_episodes", [])
                ]
                if known_rows:
                    conn.executemany(
                        "INSERT OR IGNORE INTO known_episodes "
                        "(series_id, stream_id, source_id, season, episode_num) "
                        "VALUES (?,?,?,?,?)",
                        known_rows,
                    )

                dl_rows = [
                    (entry_id, ep.get("stream_id", ""), ep.get("source_id", ""),
                     ep.get("season"), ep.get("episode_num"))
                    for ep in entry.get("downloaded_episodes", [])
                ]
                if dl_rows:
                    conn.executemany(
                        "INSERT OR IGNORE INTO downloaded_episodes "
                        "(series_id, stream_id, source_id, season, episode_num) "
                        "VALUES (?,?,?,?,?)",
                        dl_rows,
                    )

                # Persist multi-source slots
                try:
                    conn.execute(
                        "DELETE FROM monitor_sources WHERE series_id = ?", (entry_id,)
                    )
                    ms_rows = [
                        (entry_id,
                         ms.get("source_id", ""),
                         ms.get("series_ref", ""),
                         ms.get("source_name"),
                         ms.get("category"),
                         ms.get("series_name"))
                        for ms in entry.get("monitor_sources", [])
                        if ms.get("source_id") and ms.get("series_ref")
                    ]
                    if ms_rows:
                        conn.executemany(
                            "INSERT OR IGNORE INTO monitor_sources "
                            "(series_id, source_id, series_ref, source_name, category, series_name) "
                            "VALUES (?,?,?,?,?,?)",
                            ms_rows,
                        )
                except Exception as ms_err:
                    logger.warning(f"Could not persist monitor_sources: {ms_err}")

            # Remove deleted entries
            current_ids = [e["id"] for e in self._monitored_series if e.get("id")]
            if current_ids:
                placeholders = ",".join("?" * len(current_ids))
                conn.execute(
                    f"DELETE FROM monitored_series WHERE id NOT IN ({placeholders})",
                    current_ids,
                )
            else:
                conn.execute("DELETE FROM monitored_series")

            conn.commit()
        except Exception as e:
            logger.error(f"Error saving monitored series to DB: {e}")
        finally:
            conn.close()
        announce("monitor")

    def _backfill_external_ids(self) -> None:
        """Backfill tmdb/imdb ids for legacy monitored entries when possible."""
        if not self._monitored_series:
            return
        if not hasattr(self, "cache_service") or self.cache_service is None:
            return
        series_list, _ = self.cache_service.get_cached_with_source_info("series", "series_categories")
        if not series_list:
            return

        index_by_source_series: dict[tuple[str, str], dict] = {}
        for item in series_list:
            key = (str(item.get("_source_id", "")), str(item.get("series_id", "")))
            if key[0] and key[1]:
                index_by_source_series[key] = item

        changed = False
        for entry in self._monitored_series:
            has_tmdb = _normalize_tmdb_id(entry.get("tmdb_id") or entry.get("tmdb"))
            has_imdb = _normalize_imdb_id(entry.get("imdb_id") or entry.get("imdb"))
            if has_tmdb or has_imdb:
                continue
            key = (str(entry.get("source_id") or ""), str(entry.get("series_id") or ""))
            candidate = index_by_source_series.get(key)
            if not candidate:
                continue
            tmdb_id = _normalize_tmdb_id(candidate.get("tmdb_id") or candidate.get("tmdb"))
            imdb_id = _normalize_imdb_id(candidate.get("imdb_id") or candidate.get("imdb"))
            if tmdb_id:
                entry["tmdb_id"] = tmdb_id
                changed = True
            if imdb_id:
                entry["imdb_id"] = imdb_id
                changed = True
        if changed:
            self.save_monitored()

    # ------------------------------------------------------------------
    # Canonical-name resolution (TMDB/IMDB cross-source key)
    # ------------------------------------------------------------------

    def resolve_canonical_name(self, tmdb_id: str | None, imdb_id: str | None) -> str | None:
        """Return the user-set canonical_name for a monitored series matching the given
        TMDB or IMDB id, or None if no match is found."""
        if not tmdb_id and not imdb_id:
            return None
        for entry in self._monitored_series:
            canon = entry.get("canonical_name")
            if not canon:
                continue
            if tmdb_id and _normalize_tmdb_id(entry.get("tmdb_id")) == tmdb_id:
                return canon
            if imdb_id and _normalize_imdb_id(entry.get("imdb_id")) == imdb_id:
                return canon
        return None

    def resolve_canonical_name_by_source(self, source_id: str, series_ref: str) -> str | None:
        """Return the user-set canonical_name for a monitored series matching
        the given source_id and series_ref (upstream series id), or None."""
        if not source_id or not series_ref:
            return None
        for entry in self._monitored_series:
            canon = entry.get("canonical_name")
            if not canon:
                continue
            # Check legacy single-source fields
            if entry.get("source_id") == source_id and entry.get("series_id") == series_ref:
                return canon
            # Check multi-source slots
            for ms in entry.get("monitor_sources") or []:
                if ms.get("source_id") == source_id and ms.get("series_ref") == series_ref:
                    return canon
        return None

    def resolve_canonical_name_by_series_name(self, series_name: str) -> str | None:
        """Return the user-set canonical_name for a monitored entry whose
        canonical_name matches *series_name* (case-insensitive, trimmed).
        Used as a last-resort fallback for manual downloads."""
        if not series_name:
            return None
        norm = series_name.lower().strip()
        for entry in self._monitored_series:
            canon = entry.get("canonical_name")
            if canon and canon.lower().strip() == norm:
                return canon
        return None

    # ------------------------------------------------------------------
    # Cross-source lookup
    # ------------------------------------------------------------------

    def find_series_across_sources(
        self,
        series_name: str,
        exclude_source_id: str | None = None,
        tmdb_id=None,
        imdb_id=None,
    ) -> list[dict]:
        """Find a series across enabled sources using IDs first, fuzzy fallback."""
        config = self._cfg.config
        enabled_sources = {s["id"]: s for s in config.get("sources", []) if s.get("enabled", True)}
        target_tmdb_id = _normalize_tmdb_id(tmdb_id)
        target_imdb_id = _normalize_imdb_id(imdb_id)
        target_normalized = normalize_name(series_name)
        if not target_tmdb_id and not target_imdb_id and not target_normalized:
            return []

        matches: list[dict] = []
        series_list, _ = self.cache_service.get_cached_with_source_info("series", "series_categories")

        for s in series_list:
            src_id = s.get("_source_id", "")
            if src_id not in enabled_sources:
                continue
            if exclude_source_id and src_id == exclude_source_id:
                continue
            s_name = s.get("name", "")
            s_normalized = normalize_name(s_name)
            s_tmdb_id = _normalize_tmdb_id(s.get("tmdb_id") or s.get("tmdb"))
            s_imdb_id = _normalize_imdb_id(s.get("imdb_id") or s.get("imdb"))

            matched_by_id = False
            if target_tmdb_id and s_tmdb_id == target_tmdb_id:
                matched_by_id = True
            if target_imdb_id and s_imdb_id == target_imdb_id:
                matched_by_id = True

            if matched_by_id:
                matches.append({
                    "source_id": src_id,
                    "series_id": str(s.get("series_id", "")),
                    "name": s_name,
                    "cover": s.get("cover", "") or s.get("stream_icon", ""),
                    "tmdb_id": s_tmdb_id,
                    "imdb_id": s_imdb_id,
                    "score": 100,
                    "matched_by": "id",
                })
                continue

            if (target_tmdb_id and s_tmdb_id) or (target_imdb_id and s_imdb_id):
                continue  # both are identified, and they differ

            if target_normalized and s_normalized:
                score = fuzz.token_sort_ratio(target_normalized, s_normalized)
                if score >= 90:
                    matches.append({
                        "source_id": src_id,
                        "series_id": str(s.get("series_id", "")),
                        "name": s_name,
                        "cover": s.get("cover", "") or s.get("stream_icon", ""),
                        "tmdb_id": s_tmdb_id,
                        "imdb_id": s_imdb_id,
                        "score": score,
                        "matched_by": "fuzzy",
                    })

        source_order = {s["id"]: i for i, s in enumerate(config.get("sources", []))}
        matches.sort(
            key=lambda m: (
                0 if m.get("matched_by") == "id" else 1,
                -m["score"],
                source_order.get(m["source_id"], 999),
            )
        )
        return matches

    # ------------------------------------------------------------------
    # Check logic
    # ------------------------------------------------------------------

    # ------------------------------------------------------------------
    # Custom category item lookup
    # ------------------------------------------------------------------

    def _get_custom_category_items(self, category_ids: list[str], content_type: str) -> list[dict]:
        """Return {source_id, stream_id} pairs for all items in the given custom categories
        that match the specified content_type (e.g. 'series' or 'vod')."""
        if not category_ids:
            return []
        conn = db_connect(self.db_path)
        try:
            placeholders = ",".join("?" * len(category_ids))
            manual_rows = conn.execute(
                f"SELECT DISTINCT source_id, stream_id FROM category_manual_items "
                f"WHERE category_id IN ({placeholders}) AND content_type = ?",
                category_ids + [content_type],
            ).fetchall()
            cached_rows = conn.execute(
                f"SELECT DISTINCT source_id, stream_id FROM category_cached_items "
                f"WHERE category_id IN ({placeholders}) AND content_type = ?",
                category_ids + [content_type],
            ).fetchall()
            seen: set[tuple[str, str]] = set()
            items: list[dict] = []
            for r in list(manual_rows) + list(cached_rows):
                key = (r["source_id"], r["stream_id"])
                if key not in seen:
                    seen.add(key)
                    items.append({"source_id": r["source_id"], "stream_id": r["stream_id"]})
            return items
        except Exception as e:
            logger.warning(f"_get_custom_category_items error: {e}")
            return []
        finally:
            conn.close()

    # ------------------------------------------------------------------
    # Check logic
    # ------------------------------------------------------------------

    async def episode_sources(self, entry: dict) -> list[tuple[str, str]]:
        """The (source id, series id) pairs a monitored series is looked for in.

        Those the user chose, else the single source of older entries, else
        every source that has the series. Custom categories narrow them down.
        """
        name = entry.get("canonical_name") or entry.get("series_name", "")
        if entry.get("monitor_sources"):
            pairs = [
                (ms["source_id"], str(ms["series_ref"]))
                for ms in entry["monitor_sources"]
                if ms.get("source_id") and ms.get("series_ref")
            ]
        elif entry.get("source_id"):
            pairs = [(entry["source_id"], str(entry.get("series_id", "")))]
        else:
            matches = await asyncio.to_thread(
                self.find_series_across_sources,
                name,
                tmdb_id=entry.get("tmdb_id") or entry.get("tmdb"),
                imdb_id=entry.get("imdb_id") or entry.get("imdb"),
            )
            pairs = [(m["source_id"], str(m["series_id"])) for m in matches]
            if not pairs:
                logger.warning(f"Series monitoring: '{name}' not found in any source")
        categories = entry.get("custom_category_ids") or []
        if categories and pairs:
            items = await asyncio.to_thread(self._get_custom_category_items, categories, "series")
            allowed = {(item["source_id"], str(item["stream_id"])) for item in items}
            pairs = [pair for pair in pairs if pair in allowed]
            if not pairs:
                logger.info(f"Series monitoring: '{name}' — no sources in selected custom categories yet")
        return list(dict.fromkeys(pairs))

    async def _fetch_episodes(self, pair: tuple[str, str], background: bool = False) -> list[dict] | None:
        """Episodes of one series on one source, or ``None`` when that failed.

        In the *background* it waits for a gap between two downloads. What the
        user asked for does not: a download can take an hour.
        """
        try:
            async with maybe_background_fetch(self.provider_gate if background else None):
                return await self.xtream_service.fetch_series_episodes(*pair)
        except Exception as exc:
            logger.warning(f"Series monitoring: no episodes from {pair[0]} for series {pair[1]}: {exc}")
            name = self._cfg.source_names().get(pair[0], pair[0])
            journal(
                "monitor",
                f"{name} did not give the episodes of a series: the next check tries again",
                {"series_id": pair[1], "reason": network_problem(exc)},
                "warning",
                quiet=(("no episodes", pair[0]), 6 * 3600),
            )
            return None

    @staticmethod
    def _add_known(known: list[dict], source_id: str, episodes: list[dict], skip: set[tuple]) -> None:
        """Append to *known* the episodes that neither it nor *skip* has."""
        present = {_episode_key(ep) for ep in known} | skip
        for ep in episodes:
            key = _episode_key(ep)
            if key not in present:
                present.add(key)
                known.append({
                    "stream_id": str(ep.get("stream_id", "")),
                    "source_id": source_id,
                    "season": key[0],
                    "episode_num": key[1],
                })

    async def build_known_episodes_snapshot(
        self,
        entry: dict,
        scope: str,
        season_filter: str | None,
    ) -> list[dict]:
        """The episodes that are out already, and so are not new.

        With the scope ``all`` there are none: every episode is wanted. Sources
        that did not answer are noted in ``entry["baseline_pending"]``: the
        next check takes what they have as known, rather than as new.
        """
        entry["baseline_pending"] = []
        if scope == "all":
            return []
        known: list[dict] = []
        for pair in await self.episode_sources(entry):
            episodes = await self._fetch_episodes(pair)
            if episodes is None:
                entry["baseline_pending"].append(list(pair))
            else:
                covered = [ep for ep in episodes if _covers(scope, season_filter, _episode_key(ep))]
                self._add_known(known, pair[0], covered, set())
            await asyncio.sleep(0.5)
        return known

    async def rule_before_edit(self, entry: dict) -> dict:
        """What :meth:`refresh_known_after_edit` needs to know about the old rule."""
        return {
            "scope": entry.get("scope"),
            "season_filter": entry.get("season_filter"),
            "pairs": await self.episode_sources(entry),
        }

    async def refresh_known_after_edit(self, entry: dict, before: dict) -> None:
        """Adapt the known episodes to an edited rule.

        What the new rule adds, a source or a season, counts as known. An
        episode the old rule had yet to find stays new. When a source does not
        answer, nothing is forgotten, and the next check settles it.
        """
        scope, season_filter = entry.get("scope"), entry.get("season_filter")
        if scope == "all":
            entry["known_episodes"], entry["baseline_pending"] = [], []
            return
        pairs = await self.episode_sources(entry)
        same_rule = (scope, season_filter) == (before["scope"], before["season_filter"])
        unsettled = {tuple(pair) for pair in entry.get("baseline_pending") or []}
        settled = [pair for pair in pairs if pair in before["pairs"] and pair not in unsettled]
        if same_rule and all(pair in before["pairs"] for pair in pairs):
            entry["baseline_pending"] = [list(pair) for pair in pairs if pair in unsettled]
            return
        if not pairs:
            return

        fetched: dict[tuple[str, str], list[dict] | None] = {}
        for pair in pairs:
            fetched[pair] = await self._fetch_episodes(pair)
            await asyncio.sleep(0.5)

        # Read after the requests: a check may have run in the meantime.
        old_known = entry.get("known_episodes") or []
        listed = old_known + (entry.get("downloaded_episodes") or [])
        seen = {_episode_key(ep) for ep in listed}
        for pair in settled:
            if fetched[pair] == [] and any(ep.get("source_id") == pair[0] for ep in listed):
                fetched[pair] = None  # it had episodes: this is no real answer

        waiting: set[tuple] = set()
        if before["scope"] != "all":
            for pair in settled:
                keys = {_episode_key(ep) for ep in fetched[pair] or []}
                waiting |= {key for key in keys if _covers(before["scope"], before["season_filter"], key)} - seen
        unsure = any(fetched[pair] is None for pair in settled)

        known: list[dict] = []
        pending: list[list[str]] = []
        for pair in pairs:
            if fetched[pair] is None or (unsure and pair not in settled):
                if pair not in settled or not same_rule:
                    pending.append(list(pair))
                continue
            covered = [ep for ep in fetched[pair] if _covers(scope, season_filter, _episode_key(ep))]
            self._add_known(known, pair[0], covered, waiting)
        if unsure or pending:
            known, added = list(old_known), known
            present = {_episode_key(ep) for ep in known}
            known += [ep for ep in added if _episode_key(ep) not in present]
        entry["known_episodes"], entry["baseline_pending"] = known, pending
        if known and not unsure and not pending:
            self.forget_stale_downloads(entry)

    @staticmethod
    def forget_stale_downloads(entry: dict) -> None:
        """Drop downloaded episodes that the provider has since renumbered or removed.

        Their old numbers would hide the new episodes that take them.
        """
        known = {_episode_key(ep) for ep in entry.get("known_episodes") or []}
        entry["downloaded_episodes"] = [
            ep for ep in entry.get("downloaded_episodes") or [] if _episode_key(ep) in known
        ]

    async def check_all(self) -> None:
        """Look for new episodes and awaited movies. Started after every catalogue refresh."""
        results = await asyncio.gather(
            self.check_monitored_series(), self.check_monitored_movies(), return_exceptions=True
        )
        for what, result in zip(("Series", "Movie"), results, strict=True):
            if isinstance(result, Exception):
                logger.error(f"{what} monitoring failed: {result}")

    def _retry_failed(self, items: list[dict], wanted) -> int:
        """Queue again the failed downloads that monitoring asked for, a few times each."""
        retried = 0
        for item in items:
            tries = item.get("monitor_retries", 0)
            if item.get("status") == "failed" and tries < MAX_MONITOR_RETRIES and wanted(item):
                self.cart_service.requeue_item(item)
                item["monitor_retries"] = tries + 1
                retried += 1
                journal(
                    "monitor", f"Failed download queued again: {item.get('name')} ({tries + 1}/{MAX_MONITOR_RETRIES})"
                )
        if retried:
            self.cart_service.save_cart()
        return retried

    def _cart_episodes(self, entry: dict, pairs: list[tuple], statuses: tuple[str, ...]) -> dict[tuple, dict]:
        """Episodes of a monitored series that are in the cart, whichever source they come from."""
        names = {(entry.get(field) or "").casefold() for field in ("canonical_name", "series_name")} - {""}
        return {
            _episode_key(item): item
            for item in self.cart_service.cart
            if item.get("status") in statuses
            and item.get("content_type", "series") == "series"
            and (
                (item.get("source_id"), str(item.get("series_id") or "")) in pairs
                or (item.get("series_name") or "").casefold() in names
            )
        }

    async def check_monitored_series(self) -> None:
        """Check all enabled monitored series for new episodes (called after cache refresh)."""
        if self._check_in_progress:
            logger.info("Series monitoring check already in progress, skipping")
            return

        if not self._monitored_series:
            return

        enabled = [m for m in self._monitored_series if m.get("enabled", True)]
        if not enabled:
            return

        self._check_in_progress = True
        logger.info(f"Series monitoring: checking {len(enabled)} monitored series...")
        all_notifications: list[tuple] = []
        asked_for = {
            (ep.get("source_id"), str(ep.get("stream_id")))
            for entry in enabled
            if entry.get("action", "both") in ("download", "both")
            for ep in entry.get("downloaded_episodes") or []
        }
        any_queued = self._retry_failed(
            self.cart_service.cart,
            lambda item: item.get("content_type") == "series"
            and (item.get("source_id"), str(item.get("stream_id"))) in asked_for,
        ) > 0

        try:
            async with aclosing(self._in_turns(enabled)) as turns:
                async for entry in turns:
                    if not entry.get("enabled", True):
                        continue  # turned off or deleted since the check began
                    try:
                        new_eps = await self._check_single_monitored(entry)
                        if new_eps:
                            action = entry.get("action", "both")
                            all_notifications.append((
                                entry.get("series_name", "Unknown"),
                                new_eps,
                                entry.get("cover", ""),
                                action,
                            ))
                            if action in ("download", "both"):
                                any_queued = True
                    except Exception as e:
                        logger.error(f"Error checking monitored series '{entry.get('series_name', '?')}': {e}")
                    await asyncio.sleep(1)

            self.save_monitored()

            for series_name, new_eps, cover, action in all_notifications:
                if action in ("notify", "both"):
                    await self.notification_service.send_monitor_notification(series_name, new_eps, cover, action)

            if any_queued:
                queued = [i for i in self.cart_service.cart if i.get("status") == "queued"]
                if queued:
                    if self.cart_service.is_in_download_window():
                        if self.cart_service._try_start_worker():
                            logger.info(f"Series monitoring: auto-started download worker for {len(queued)} queued items")
                    else:
                        logger.info(f"Series monitoring: {len(queued)} items queued but outside download window, waiting for schedule")

            total_new = sum(len(eps) for _, eps, _, _ in all_notifications)
            journal("monitor", f"Series check completed: {len(enabled)} checked, {total_new} new episode(s)")
            if getattr(self, 'log_service', None) and total_new > 0:
                for series_name, new_eps, _, action in all_notifications:
                    ep_labels = []
                    for ep in new_eps[:5]:
                        s = ep.get("season", "?")
                        e = ep.get("episode_num", "?")
                        ep_labels.append(f"S{s}E{e}")
                    label = ", ".join(ep_labels)
                    if len(new_eps) > 5:
                        label += f" +{len(new_eps) - 5} more"

                    # Collect unique sources and compute output folder
                    _sources_seen: dict[str, str] = {}
                    _output_folder = None
                    for ep in new_eps:
                        _sid = ep.get("source_id", "")
                        if _sid and _sid not in _sources_seen:
                            try:
                                _si = self._cfg.get_source_by_id(_sid)
                                _sources_seen[_sid] = _si.get("name", _sid) if _si else _sid
                            except (AttributeError, Exception):
                                _sources_seen[_sid] = _sid
                        if _output_folder is None:
                            try:
                                _fp = self.cart_service.build_download_filepath(ep)
                                _output_folder = os.path.dirname(_fp)
                            except Exception:
                                pass

                    _source_list = list(_sources_seen.values())
                    _canonical = new_eps[0].get("monitor_canonical")
                    _ep_details = [
                        {
                            "season": ep.get("season"),
                            "episode": ep.get("episode_num"),
                            "title": ep.get("episode_title", ""),
                            "source_id": ep.get("source_id"),
                        }
                        for ep in new_eps[:10]
                    ]

                    await self.log_service.log(
                        "monitor", "info",
                        f"New episode(s) for '{series_name}': {label}",
                        {
                            "series_name": series_name,
                            "canonical_name": _canonical,
                            "count": len(new_eps),
                            "action": action,
                            "sources": _source_list,
                            "output_folder": _output_folder,
                            "episodes": _ep_details,
                        },
                    )
        finally:
            self._check_in_progress = False

    async def _in_turns(self, entries: list[dict]):
        """Yield *entries*, many of them between two downloads instead of one."""
        left = list(entries)
        while left:
            async with maybe_background_fetch(self.provider_gate):
                turn_ends = time.monotonic() + _CHECK_TURN_SECONDS
                while left and time.monotonic() < turn_ends:
                    yield left.pop(0)

    async def _check_single_monitored(self, entry: dict) -> list[dict]:
        """Check one monitored series entry. Returns new episode dicts."""
        series_name = entry.get("canonical_name") or entry.get("series_name", "")
        scope = entry.get("scope", "new_only")
        season_filter = entry.get("season_filter")
        action = entry.get("action", "both")
        should_download = action in ("download", "both")

        # Every source is checked, so an episode that appears on one of them
        # first is not missed. Those without a baseline come last: what they
        # have is known, unless another source just showed it to be new.
        pairs = await self.episode_sources(entry)
        pending = [tuple(pair) for pair in entry.get("baseline_pending") or []] if scope != "all" else []
        pairs.sort(key=lambda pair: pair in pending)
        unsure = False

        all_new_episodes: list[dict] = []
        seen_ep_keys_global: set[tuple] = set()

        for src_source_id, src_series_id in pairs:
            episodes = await self._fetch_episodes((src_source_id, src_series_id), background=True)
            if not entry.get("enabled", True):
                break  # turned off or deleted meanwhile
            is_pending = (src_source_id, src_series_id) in pending
            if not episodes:
                unsure = unsure or (episodes is None and not is_pending)
                await asyncio.sleep(0.5)
                continue

            episodes = [ep for ep in episodes if _covers(scope, season_filter, _episode_key(ep))]

            # Read after the request: an edit may have changed them.
            already_seen = {
                _episode_key(ep)
                for field in ("known_episodes", "downloaded_episodes")
                for ep in entry.get(field) or []
            }
            if is_pending:
                if not unsure:
                    known = entry.setdefault("known_episodes", [])
                    self._add_known(known, src_source_id, episodes, already_seen | seen_ep_keys_global)
                    entry["baseline_pending"] = [
                        pair for pair in entry["baseline_pending"] if tuple(pair) != (src_source_id, src_series_id)
                    ]
                await asyncio.sleep(0.5)
                continue

            in_cart = (
                self._cart_episodes(entry, pairs, ("queued", "downloading", "completed")) if should_download else {}
            )
            for ep in episodes:
                ep_key = _episode_key(ep)
                if ep_key in already_seen or ep_key in seen_ep_keys_global:
                    continue

                stream_id = str(ep.get("stream_id", ""))
                if ep_key in in_cart:
                    # Added by hand, maybe from another source.
                    seen_ep_keys_global.add(ep_key)
                    entry.setdefault("downloaded_episodes", []).append({
                        "stream_id": str(in_cart[ep_key].get("stream_id", "")),
                        "source_id": in_cart[ep_key].get("source_id"),
                        "season": ep.get("season"),
                        "episode_num": ep.get("episode_num", 0),
                    })
                    continue

                _sname = series_name or ep.get("series_name", "")
                _season = ep.get("season")
                _ep_num = ep.get("episode_num", 0)
                _ep_title = ep.get("title", "") or f"Episode {_ep_num}"
                cart_item = {
                    "id": str(uuid.uuid4()),
                    "stream_id": stream_id,
                    "source_id": src_source_id,
                    "content_type": "series",
                    "name": _ep_title,
                    "series_name": _sname,
                    # Preserved so _enrich_item_name_from_metadata never overwrites it
                    "monitor_canonical": _sname if series_name else None,
                    "series_id": src_series_id,
                    "season": _season,
                    "episode_num": _ep_num,
                    "episode_title": ep.get("title", ""),
                    "episode_info": compact_episode_info(ep.get("info", {})),
                    "icon": entry.get("cover", ""),
                    "group": "",
                    "container_extension": ep.get("container_extension", "mp4"),
                    "added_at": now_iso(),
                    "status": "queued",
                    "progress": 0,
                    "error": None,
                    "file_path": None,
                    "file_size": None,
                    "destination": self._download_destination("series"),
                }

                # Resolve source name for logging
                try:
                    _src_info = self._cfg.get_source_by_id(src_source_id)
                    _src_name = _src_info.get("name", src_source_id) if _src_info else src_source_id
                except (AttributeError, Exception):
                    _src_name = src_source_id

                # Compute expected output path for logging
                _expected_path = self.cart_service.build_download_filepath(cart_item)

                logger.info(
                    f"Series monitoring: NEW EPISODE — monitor='{series_name}' "
                    f"(canonical={entry.get('canonical_name')!r}, raw={entry.get('series_name')!r}), "
                    f"source={_src_name} (id={src_source_id}), "
                    f"series_ref={src_series_id}, "
                    f"episode=S{_season}E{_ep_num} — {_ep_title}, "
                    f"output_folder={os.path.dirname(_expected_path)}, "
                    f"action={'download' if should_download else 'notify'}"
                )

                if should_download:
                    filepath = _expected_path
                    if os.path.exists(filepath):
                        logger.info(
                            f"Series monitoring: SKIP (already on disk) — "
                            f"monitor='{series_name}', episode=S{_season}E{_ep_num}, "
                            f"path={filepath}"
                        )
                        entry.setdefault("downloaded_episodes", []).append({
                            "stream_id": stream_id,
                            "source_id": src_source_id,
                            "season": ep.get("season"),
                            "episode_num": ep.get("episode_num", 0),
                        })
                        seen_ep_keys_global.add(ep_key)
                        continue
                    self.cart_service.cart.append(cart_item)

                all_new_episodes.append(cart_item)
                seen_ep_keys_global.add(ep_key)
                entry.setdefault("downloaded_episodes", []).append({
                    "stream_id": stream_id,
                    "source_id": src_source_id,
                    "season": ep.get("season"),
                    "episode_num": ep.get("episode_num", 0),
                })

            await asyncio.sleep(0.5)

        new_episodes = all_new_episodes

        if new_episodes and should_download:
            self.cart_service.save_cart()
            logger.info(f"Series monitoring: '{series_name}' — {len(new_episodes)} new episodes queued")
        elif new_episodes:
            logger.info(f"Series monitoring: '{series_name}' — {len(new_episodes)} new episodes detected (notify only)")

        self._record_check(entry, len(new_episodes))
        return new_episodes

    @staticmethod
    def _record_check(entry: dict, found: int) -> None:
        """Store the time of a check and how many episodes were found that day.

        Checks run after every catalogue refresh, so replacing the count each
        time would forget an episode found an hour earlier.
        """
        try:
            last = datetime.fromisoformat(entry.get("last_checked") or "")
        except ValueError:
            last = None
        same_day = last is not None and last.astimezone().date() == datetime.now().date()
        earlier = int(entry.get("last_new_count") or 0) if same_day else 0
        entry["last_checked"] = now_iso()
        entry["last_new_count"] = earlier + found

    # ------------------------------------------------------------------
    # Backfill – immediate download of existing episodes on monitor add
    # ------------------------------------------------------------------

    async def backfill_episodes(
        self,
        entry: dict,
        backfill: str,
        backfill_season: str | None = None,
    ) -> int:
        """Queue existing episodes for immediate download when adding a monitor entry.

        Args:
            entry: The newly-created monitor entry dict (already saved).
            backfill: ``"all"`` → every episode;
                      ``"season"`` → only ``backfill_season``.
            backfill_season: Season number string (required when backfill='season').

        Returns:
            Number of episodes queued.
        """
        if backfill not in ("all", "season"):
            return 0

        action = entry.get("action", "both")
        if action not in ("download", "both"):
            logger.info(
                f"Series monitoring backfill: skipped for '{entry.get('series_name')}' "
                f"(action={action})"
            )
            return 0

        source_id = entry.get("source_id")
        series_id = entry.get("series_id", "")
        series_name = entry.get("canonical_name") or entry.get("series_name", "")
        monitor_sources: list[dict] = entry.get("monitor_sources") or []

        # --- Build list of source/series pairs to fetch --------------------
        sources_to_try: list[dict] = []
        if monitor_sources:
            for ms in monitor_sources:
                if ms.get("source_id") and ms.get("series_ref"):
                    sources_to_try.append({
                        "source_id": ms["source_id"],
                        "series_id": ms["series_ref"],
                    })
        elif source_id:
            sources_to_try = [{"source_id": source_id, "series_id": series_id}]
        else:
            matches = await asyncio.to_thread(
                self.find_series_across_sources,
                series_name,
                tmdb_id=entry.get("tmdb_id") or entry.get("tmdb"),
                imdb_id=entry.get("imdb_id") or entry.get("imdb"),
            )
            for m in matches:
                sources_to_try.append({"source_id": m["source_id"], "series_id": m["series_id"]})

        if not sources_to_try:
            logger.warning(
                f"Series monitoring backfill: no sources found for '{series_name}'"
            )
            return 0

        # --- Collect episodes from all applicable sources ------------------
        seen_ep_keys: set[tuple] = set()
        queued_count = 0

        for src in sources_to_try:
            used_source_id = src["source_id"]
            used_series_id = str(src["series_id"])

            episodes = await self._fetch_episodes((used_source_id, used_series_id))
            if not episodes:
                await asyncio.sleep(0.5)
                continue

            # Filter by season if requested
            if backfill == "season" and backfill_season:
                episodes = [
                    ep for ep in episodes
                    if str(ep.get("season")) == str(backfill_season)
                ]

            in_cart = self._cart_episodes(
                entry, [(src["source_id"], str(src["series_id"])) for src in sources_to_try], ("queued", "downloading")
            )
            for ep in episodes:
                ep_key = _episode_key(ep)
                if ep_key in seen_ep_keys or ep_key in in_cart:
                    continue

                stream_id = str(ep.get("stream_id", ""))

                _sname_bf = series_name or ep.get("series_name", "")
                cart_item = {
                    "id": str(uuid.uuid4()),
                    "stream_id": stream_id,
                    "source_id": used_source_id,
                    "content_type": "series",
                    "name": ep.get("title", "") or f"Episode {ep.get('episode_num', '')}",
                    "series_name": _sname_bf,
                    # Preserved so _enrich_item_name_from_metadata never overwrites it
                    "monitor_canonical": _sname_bf if series_name else None,
                    "series_id": used_series_id or series_id,
                    "season": ep.get("season"),
                    "episode_num": ep.get("episode_num", 0),
                    "episode_title": ep.get("title", ""),
                    "episode_info": compact_episode_info(ep.get("info", {})),
                    "icon": entry.get("cover", ""),
                    "group": "",
                    "container_extension": ep.get("container_extension", "mp4"),
                    "added_at": now_iso(),
                    "status": "queued",
                    "progress": 0,
                    "error": None,
                    "file_path": None,
                    "file_size": None,
                    "destination": self._download_destination("series"),
                }

                filepath = self.cart_service.build_download_filepath(cart_item)
                if os.path.exists(filepath):
                    entry.setdefault("downloaded_episodes", []).append({
                        "stream_id": stream_id,
                        "source_id": used_source_id,
                        "season": ep.get("season"),
                        "episode_num": ep.get("episode_num", 0),
                    })
                    seen_ep_keys.add(ep_key)
                    continue

                self.cart_service.cart.append(cart_item)
                entry.setdefault("downloaded_episodes", []).append({
                    "stream_id": stream_id,
                    "source_id": used_source_id,
                    "season": ep.get("season"),
                    "episode_num": ep.get("episode_num", 0),
                })
                seen_ep_keys.add(ep_key)
                queued_count += 1

            await asyncio.sleep(0.5)

        if queued_count > 0:
            self.cart_service.save_cart()
            journal("monitor", f"{queued_count} existing episode(s) of '{series_name}' queued for download")
            # Auto-start download worker when inside the download window
            queued = [i for i in self.cart_service.cart if i.get("status") == "queued"]
            if queued:
                if self.cart_service.is_in_download_window():
                    if self.cart_service._try_start_worker():
                        logger.info("Series monitoring backfill: auto-started download worker")
                else:
                    logger.info(
                        f"Series monitoring backfill: {len(queued)} items queued "
                        "but outside download window, waiting for schedule"
                    )

        return queued_count

    # ------------------------------------------------------------------
    # Preview
    # ------------------------------------------------------------------

    async def preview_episodes(self, monitor_id: str) -> dict | None:
        """Get current vs known episode comparison for a monitored entry."""
        entry = None
        for m in self._monitored_series:
            if m.get("id") == monitor_id:
                entry = m
                break
        if not entry:
            return None

        episodes: list[dict] = []
        for pair in await self.episode_sources(entry):
            episodes = await self._fetch_episodes(pair) or []
            if episodes:
                break

        known_keys = {
            (str(k.get("season", "")), _safe_episode_num(k.get("episode_num")))
            for k in entry.get("known_episodes", [])
        }
        downloaded_keys = {
            (str(k.get("season", "")), _safe_episode_num(k.get("episode_num")))
            for k in entry.get("downloaded_episodes", [])
        }

        for ep in episodes:
            key = (str(ep.get("season", "")), _safe_episode_num(ep.get("episode_num")))
            ep["is_known"] = key in known_keys
            ep["is_downloaded"] = key in downloaded_keys
            ep["is_new"] = key not in (known_keys | downloaded_keys)
            if ep["is_downloaded"]:
                ep["status"] = "downloaded"
            elif ep["is_known"]:
                ep["status"] = "known"
            else:
                ep["status"] = "new"

        return {
            "entry": entry,
            "episodes": episodes,
            "known_count": len(known_keys),
            "downloaded_count": len(downloaded_keys),
            "new_count": sum(1 for ep in episodes if ep.get("is_new")),
        }

    # ======================================================================
    # Movie monitoring
    # ======================================================================

    # ------------------------------------------------------------------
    # Movie persistence
    # ------------------------------------------------------------------

    def load_monitored_movies(self) -> list:
        """Load monitored movie rules from the database."""
        conn = db_connect(self.db_path)
        try:
            movie_rows = conn.execute(
                "SELECT id, movie_name, canonical_name, tmdb_id, cover, "
                "action, enabled, status, created_at, last_checked, "
                "custom_category_ids, cart_item_id, use_source_filters "
                "FROM monitored_movies ORDER BY created_at"
            ).fetchall()

            result: list[dict] = []
            for mr in movie_rows:
                mid = mr["id"]
                try:
                    msources = conn.execute(
                        "SELECT source_id, source_name, category_filter "
                        "FROM movie_monitor_sources WHERE movie_id = ? ORDER BY id",
                        (mid,),
                    ).fetchall()
                    monitor_sources = []
                    for ms in msources:
                        raw_cf = ms["category_filter"]
                        if raw_cf is None:
                            cats: list[str] = []
                        elif isinstance(raw_cf, str) and raw_cf.startswith("["):
                            try:
                                cats = json.loads(raw_cf)
                            except Exception:
                                cats = [raw_cf] if raw_cf else []
                        elif isinstance(raw_cf, str) and raw_cf:
                            cats = [raw_cf]   # backward compat: plain single string
                        else:
                            cats = []
                        monitor_sources.append({
                            "source_id": ms["source_id"],
                            "source_name": ms["source_name"],
                            "category_filter": cats,
                        })
                except Exception:
                    monitor_sources = []

                raw_mccids = mr["custom_category_ids"]
                if raw_mccids:
                    try:
                        movie_cc_ids = json.loads(raw_mccids)
                    except Exception:
                        movie_cc_ids = []
                else:
                    movie_cc_ids = []

                result.append({
                    "id": mid,
                    "movie_name": mr["movie_name"],
                    "canonical_name": mr["canonical_name"],
                    "tmdb_id": mr["tmdb_id"],
                    "cover": mr["cover"],
                    "action": mr["action"],
                    "enabled": bool(mr["enabled"]),
                    "status": mr["status"],
                    "monitor_sources": monitor_sources,
                    "custom_category_ids": movie_cc_ids,
                    "created_at": mr["created_at"],
                    "last_checked": mr["last_checked"],
                    "cart_item_id": mr["cart_item_id"],
                    "use_source_filters": bool(mr["use_source_filters"]),
                })

            self._monitored_movies = result
            return self._monitored_movies
        except Exception as e:
            logger.error(f"Error loading monitored movies from DB: {e}")
            self._monitored_movies = []
            return self._monitored_movies
        finally:
            conn.close()

    def save_monitored_movies(self, items: list | None = None) -> None:
        """Persist the current monitored-movies list to the database."""
        if items is not None:
            self._monitored_movies = items
        conn = db_connect(self.db_path)
        try:
            for entry in self._monitored_movies:
                entry_id = entry.get("id")
                if not entry_id:
                    continue
                _mccids = entry.get("custom_category_ids") or []
                _mccids_json = json.dumps(_mccids) if _mccids else None
                conn.execute(
                    """INSERT OR REPLACE INTO monitored_movies
                       (id, movie_name, canonical_name, tmdb_id, cover,
                        action, enabled, status, created_at, last_checked,
                        custom_category_ids, cart_item_id, use_source_filters)
                       VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                    (
                        entry_id,
                        entry.get("movie_name", ""),
                        entry.get("canonical_name") or None,
                        entry.get("tmdb_id"),
                        entry.get("cover"),
                        entry.get("action", "notify"),
                        int(entry.get("enabled", True)),
                        entry.get("status", "watching"),
                        entry.get("created_at"),
                        entry.get("last_checked"),
                        _mccids_json,
                        entry.get("cart_item_id"),
                        int(bool(entry.get("use_source_filters"))),
                    ),
                )
                conn.execute(
                    "DELETE FROM movie_monitor_sources WHERE movie_id = ?", (entry_id,)
                )
                ms_rows = []
                for ms in entry.get("monitor_sources", []):
                    if not ms.get("source_id"):
                        continue
                    cf = ms.get("category_filter") or []
                    if isinstance(cf, str):
                        cf = [cf] if cf else []
                    cf_json = json.dumps(cf) if cf else None
                    ms_rows.append((entry_id, ms.get("source_id", ""), ms.get("source_name"), cf_json))
                if ms_rows:
                    conn.executemany(
                        "INSERT OR IGNORE INTO movie_monitor_sources "
                        "(movie_id, source_id, source_name, category_filter) VALUES (?,?,?,?)",
                        ms_rows,
                    )

            current_ids = [e["id"] for e in self._monitored_movies if e.get("id")]
            if current_ids:
                placeholders = ",".join("?" * len(current_ids))
                conn.execute(
                    f"DELETE FROM monitored_movies WHERE id NOT IN ({placeholders})", current_ids
                )
            else:
                conn.execute("DELETE FROM monitored_movies")

            conn.commit()
        except Exception as e:
            logger.error(f"Error saving monitored movies to DB: {e}")
        finally:
            conn.close()
        announce("monitor")

    # ------------------------------------------------------------------
    # Movie cross-source lookup
    # ------------------------------------------------------------------

    def _read_movie_rows(self) -> list[tuple]:
        """Every movie: source, id, name, normalized name, category, TMDB and IMDB ids."""
        if self._movie_rows is not None and time.monotonic() < self._keep_movie_rows_until:
            return self._movie_rows
        conn = db_connect(self.db_path)
        try:
            # Rows without a group come from an older version: their columns are empty.
            rows = [
                (
                    row[0], str(row[1]), row[2] or "", normalize_name(row[2] or ""), str(row[3] or ""),
                    _normalize_tmdb_id(row[4]), _normalize_imdb_id(row[5]),
                )
                for row in conn.execute(
                    "SELECT source_id, stream_id, name, category_id, "
                    "CASE WHEN group_name IS NULL "
                    "THEN COALESCE(NULLIF(json_extract(data, '$.tmdb_id'), ''), json_extract(data, '$.tmdb')) "
                    "ELSE tmdb_id END, "
                    "CASE WHEN instr(data, '\"imdb') THEN "
                    "COALESCE(NULLIF(json_extract(data, '$.imdb_id'), ''), json_extract(data, '$.imdb')) END "
                    "FROM streams WHERE content_type = 'vod'"
                )
            ]
        finally:
            conn.close()
        self._movie_rows = rows if time.monotonic() < self._keep_movie_rows_until else None
        return rows

    def _keep_movie_rows(self, seconds: float) -> None:
        self._keep_movie_rows_until = time.monotonic() + seconds

    def _drop_movie_rows(self) -> None:
        if time.monotonic() >= self._keep_movie_rows_until:
            self._movie_rows = None

    async def search_movies(self, movie_name: str, tmdb_id: str | None = None, limit: int = 0) -> list[dict]:
        """Movies that look like what the user typed."""
        if not self._movie_check_in_progress:
            self._keep_movie_rows(_KEEP_MOVIES_SECONDS)
            asyncio.get_running_loop().call_later(_KEEP_MOVIES_SECONDS + 1, self._drop_movie_rows)
        return await asyncio.to_thread(
            self.find_movie_across_sources, movie_name, tmdb_id=tmdb_id, limit=limit, strict=False
        )

    def _kept_by_rules(self, rows: list[tuple]) -> list[tuple]:
        """The movies that the rules of their source let through."""
        rules = {
            source.get("id"): (source.get("filters") or {}).get("vod") or {}
            for source in self._cfg.config.get("sources", [])
        }
        checks = {
            source_id: (compile_filter_rules(vod.get("groups")), compile_filter_rules(vod.get("channels")))
            for source_id, vod in rules.items()
            if vod.get("groups") or vod.get("channels")
        }
        if not checks:
            return rows
        conn = db_connect(self.db_path)
        try:
            groups = {
                (row[0], str(row[1])): row[2] or UNKNOWN_GROUP
                for row in conn.execute(
                    "SELECT source_id, category_id, category_name FROM source_categories WHERE content_type = 'vod'"
                )
            }
        finally:
            conn.close()

        def kept(row: tuple) -> bool:
            if row[0] not in checks:
                return True
            group_kept, name_kept = checks[row[0]]
            return group_kept(groups.get((row[0], row[4]), UNKNOWN_GROUP)) and name_kept(row[2])

        return [row for row in rows if kept(row)]

    def find_movie_across_sources(
        self,
        movie_name: str,
        tmdb_id: str | None = None,
        imdb_id: str | None = None,
        source_ids: list[str] | None = None,
        category_filters: dict[str, list[str]] | None = None,
        limit: int = 0,
        strict: bool = True,
        use_source_filters: bool = False,
    ) -> list[dict]:
        """Find VOD movies across enabled sources. Reads the catalogue: call it in a thread.

        Args:
            movie_name: Title to fuzzy-match against (used when IDs are absent).
            tmdb_id: TMDB ID for exact matching (higher priority).
            imdb_id: IMDB ID for exact matching (e.g. tt1234567).
            source_ids: Restrict search to these source IDs (None = all enabled sources).
            category_filters: Optional per-source category_id list filter
                ({source_id: [category_id, ...]}). Empty list or missing key = no filter.
            limit: If > 0, return at most this many results.
            strict: Refuse a look-alike whose ids, year or number differ. Off
                for a search, where the user makes the choice.
            use_source_filters: Leave out what the rules of each source hide.

        Returns:
            List of match dicts sorted by score (id-match first, then fuzzy).
        """
        config = self._cfg.config
        source_order = {s["id"]: i for i, s in enumerate(config.get("sources", [])) if s.get("enabled", True)}
        targets = {sid for sid in (source_ids or source_order) if sid in source_order}
        target_tmdb_id = _normalize_tmdb_id(tmdb_id)
        target_imdb_id = _normalize_imdb_id(imdb_id)
        target_normalized = normalize_name(movie_name)
        if not targets or not (target_tmdb_id or target_imdb_id or target_normalized):
            return []

        allowed = {sid: {str(c) for c in cats} for sid, cats in (category_filters or {}).items() if cats}
        rows = [
            row
            for row in self._read_movie_rows()
            if row[0] in targets and (row[0] not in allowed or row[4] in allowed[row[0]])
        ]
        if use_source_filters:
            rows = self._kept_by_rules(rows)

        def same_id(row: tuple) -> bool:
            return bool((target_tmdb_id and row[5] == target_tmdb_id) or (target_imdb_id and row[6] == target_imdb_id))

        found = [(row, 100, "id") for row in rows if same_id(row)]
        if target_normalized:
            for _, score, index in process.extract(
                target_normalized,
                [row[3] for row in rows],
                scorer=fuzz.token_sort_ratio,
                processor=None,
                score_cutoff=92 if strict else 85,
                limit=None,
            ):
                row = rows[index]
                if not row[3] or same_id(row):
                    continue
                if strict and (
                    (target_tmdb_id and row[5]) or (target_imdb_id and row[6]) or titles_conflict(movie_name, row[2])
                ):
                    continue
                found.append((row, score, "fuzzy"))

        def rank(match: tuple) -> tuple:
            row, score, matched_by = match
            year = title_year(movie_name, row[2])
            confirmed = year is not None and year == title_year(row[2], movie_name)
            return matched_by != "id", -score, not confirmed, source_order[row[0]]

        found.sort(key=rank)
        if limit > 0:
            found = found[:limit]
        details = self._movie_details([row[:2] for row, _, _ in found])
        return [
            {
                "source_id": row[0],
                "stream_id": row[1],
                "name": row[2],
                "cover": next(
                    (data[f] for f in ("stream_icon", "movie_image", "cover", "backdrop_path") if data.get(f)), ""
                ),
                "container_extension": data.get("container_extension") or "mkv",
                "tmdb_id": row[5],
                "category_id": row[4],
                "score": score,
                "matched_by": matched_by,
            }
            for row, score, matched_by in found
            for data in (details.get(row[:2], {}),)
        ]

    def _movie_details(self, keys: list[tuple[str, str]]) -> dict[tuple[str, str], dict]:
        """The provider's own data for a few movies."""
        conn = db_connect(self.db_path)
        try:
            return {
                (row[0], str(row[1])): json.loads(row[2] or "{}")
                for row in conn.execute(
                    "SELECT s.source_id, s.stream_id, s.data FROM json_each(?) k JOIN streams s "
                    "ON s.source_id = json_extract(k.value, '$[0]') AND s.content_type = 'vod' "
                    "AND s.stream_id = json_extract(k.value, '$[1]')",
                    (json.dumps(keys),),
                )
            }
        finally:
            conn.close()

    # ------------------------------------------------------------------
    # Movie check logic
    # ------------------------------------------------------------------

    async def check_monitored_movies(self) -> None:
        """Check all enabled watched movies for availability (called after cache refresh)."""
        if self._movie_check_in_progress:
            logger.info("Movie monitoring check already in progress, skipping")
            return
        self._movie_check_in_progress = True
        # The catalogue is read once for all the movies of this check.
        self._movie_rows = None
        self._keep_movie_rows(float("inf"))
        try:
            await self._check_watched_movies()
        finally:
            self._movie_check_in_progress = False
            self._keep_movie_rows(0)
            self._drop_movie_rows()

    async def _check_watched_movies(self) -> None:
        asked_for = {
            m["cart_item_id"]
            for m in self._monitored_movies
            if m.get("enabled", True) and m.get("cart_item_id") and m.get("action") in ("download", "both")
        }
        retried = self._retry_failed(self.cart_service.cart, lambda item: item.get("id") in asked_for)
        watching = [
            m for m in self._monitored_movies
            if m.get("enabled", True) and m.get("status") == "watching"
        ]
        if not watching and not retried:
            return

        logger.info(f"Movie monitoring: checking {len(watching)} watched movie(s)...")
        all_notifications: list[tuple] = []
        any_queued = retried > 0

        for entry in watching:
            if not entry.get("enabled", True):
                continue  # turned off or deleted since the check began
            try:
                found_item = await self._check_single_movie(entry)
                if found_item:
                    action = entry.get("action", "notify")
                    all_notifications.append((
                        entry.get("canonical_name") or entry.get("movie_name", "Unknown"),
                        found_item,
                        entry.get("cover", ""),
                        action,
                    ))
                    if action in ("download", "both"):
                        any_queued = True
            except Exception as e:
                logger.error(f"Error checking monitored movie '{entry.get('movie_name', '?')}': {e}")
            await asyncio.sleep(0.5)

        self.save_monitored_movies()

        for movie_name, found_item, cover, action in all_notifications:
            if action in ("notify", "both"):
                await self.notification_service.send_movie_monitor_notification(movie_name, found_item, cover, action)

        if any_queued:
            queued = [i for i in self.cart_service.cart if i.get("status") == "queued"]
            if queued:
                if self.cart_service.is_in_download_window():
                    if self.cart_service._try_start_worker():
                        logger.info(f"Movie monitoring: auto-started download worker for {len(queued)} queued item(s)")
                else:
                    logger.info(f"Movie monitoring: {len(queued)} item(s) queued but outside download window")

        journal("monitor", f"Movie check completed: {len(watching)} awaited, {len(all_notifications)} found")
        if getattr(self, 'log_service', None) and all_notifications:
            for movie_name, _, _, action in all_notifications:
                await self.log_service.log("monitor", "info", f"Movie '{movie_name}' is now available", {
                    "movie_name": movie_name,
                    "action": action,
                })

    async def _check_single_movie(self, entry: dict) -> dict | None:
        """Check one monitored movie. Returns a cart-item dict if the movie is now found."""
        movie_name = entry.get("canonical_name") or entry.get("movie_name", "")
        tmdb_id = entry.get("tmdb_id")
        imdb_id = entry.get("imdb_id")
        monitor_sources: list[dict] = entry.get("monitor_sources") or []

        source_ids = [ms["source_id"] for ms in monitor_sources if ms.get("source_id")] or None
        category_filters: dict[str, list[str]] = {}
        for ms in monitor_sources:
            if ms.get("source_id"):
                cats = ms.get("category_filter") or []
                if isinstance(cats, str):
                    cats = [cats] if cats else []
                if cats:
                    category_filters[ms["source_id"]] = cats

        matches = await asyncio.to_thread(
            self.find_movie_across_sources,
            movie_name,
            tmdb_id=tmdb_id,
            imdb_id=imdb_id,
            source_ids=source_ids,
            category_filters=category_filters if category_filters else None,
            use_source_filters=bool(entry.get("use_source_filters")),
        )

        # If custom category channels are configured, restrict matches to only those
        # items (source_id, stream_id) that exist in one of those custom categories.
        custom_category_ids: list[str] = entry.get("custom_category_ids") or []
        if custom_category_ids and matches:
            cat_vod_items = self._get_custom_category_items(custom_category_ids, "vod")
            cat_vod_set = {(item["source_id"], item["stream_id"]) for item in cat_vod_items}
            matches = [m for m in matches if (m["source_id"], m["stream_id"]) in cat_vod_set]

        entry["last_checked"] = now_iso()

        if not matches:
            return None

        best = matches[0]
        action = entry.get("action", "notify")
        should_download = action in ("download", "both")

        cart_item = {
            "id": str(uuid.uuid4()),
            "stream_id": best["stream_id"],
            "source_id": best["source_id"],
            "content_type": "vod",
            "name": entry.get("canonical_name") or entry.get("movie_name") or best["name"],
            "icon": entry.get("cover") or best.get("cover", ""),
            "grp": "",
            "container_extension": best.get("container_extension", "mkv"),
            "added_at": now_iso(),
            "status": "queued",
            "progress": 0,
            "error": None,
            "file_path": None,
            "file_size": None,
            "destination": self._download_destination("vod"),
        }

        if should_download:
            entry["cart_item_id"] = None
            already_in_cart = next((
                i for i in self.cart_service.cart
                if i.get("source_id") == best["source_id"]
                and i.get("stream_id") == best["stream_id"]
                and i.get("status") in ("queued", "downloading", "completed")
            ), None)
            if already_in_cart is None:
                filepath = self.cart_service.build_download_filepath(cart_item)
                if os.path.exists(filepath):
                    entry["status"] = "downloaded"
                    logger.info(f"Movie monitoring: '{movie_name}' already on disk, marking downloaded")
                    return cart_item
                self.cart_service.cart.append(cart_item)
                self.cart_service.save_cart()
            entry["cart_item_id"] = (already_in_cart or cart_item).get("id")
            entry["status"] = "downloaded"
            logger.info(f"Movie monitoring: '{movie_name}' found and queued for download")
        else:
            entry["status"] = "found"
            logger.info(f"Movie monitoring: '{movie_name}' found (notify only)")

        return cart_item
