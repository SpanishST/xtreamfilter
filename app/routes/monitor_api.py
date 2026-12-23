"""Series and movie monitoring API routes."""
from __future__ import annotations

import asyncio
import json
import logging
import os
import uuid

from fastapi import APIRouter, Depends, Query, Request
from fastapi.responses import JSONResponse

from app.clock import now_iso
from app.config_changes import differences
from app.database import DB_NAME, db_connect
from app.dependencies import get_cart_service, get_config_service, get_monitor_service, get_xtream_service
from app.journal import journal
from app.services.config_service import ConfigService
from app.services.filter_service import normalize_name
from app.services.monitor_service import (  # noqa: F401 - _normalize_imdb_id used in series dup checks
    MonitorService,
    _normalize_imdb_id,
    _safe_episode_num,
)
from app.services.xtream_service import XtreamService, compact_episode_info

router = APIRouter(tags=["monitor"])
logger = logging.getLogger(__name__)


def _normalize_tmdb_id(value) -> str | None:
    if value is None:
        return None
    raw = str(value).strip().lower()
    if raw.startswith("tmdb:"):
        raw = raw[5:].strip()
    if raw.isdigit():
        return raw
    return None


def _episode_key(season, episode_num) -> tuple:
    return (str(season if season is not None else ""), _safe_episode_num(episode_num))


def _tell_edit(name: str, before: dict, entry: dict, data: dict) -> None:
    """Write in the journal what an edit changed, if anything."""
    if changes := differences(before, entry, [field for field in data if field in entry]):
        journal("monitor", f"Monitoring changed: {name}", changes)


def _with_current_names(entry: dict, names: dict[str, str]) -> dict:
    """The entry with the names its sources have now, not those of the day it was made."""

    def renamed(ref: dict) -> dict:
        name = names.get(ref.get("source_id") or "")
        return {**ref, "source_name": name} if name else ref

    entry = dict(renamed(entry))
    if entry.get("monitor_sources"):
        entry["monitor_sources"] = [renamed(ref) for ref in entry["monitor_sources"]]
    return entry


def _with_progress(entries: list[dict], history: list[dict]) -> list[dict]:
    """Add ``episode_total`` and ``downloaded_total`` to each monitored series.

    ``downloaded_episodes`` also holds episodes that were only queued or only
    notified, so what is really on disk comes from the download history.
    """
    by_ref: dict[tuple[str, str], set[tuple]] = {}
    by_name: dict[str, set[tuple]] = {}
    for row in history:
        key = _episode_key(row.get("season"), row.get("episode_num"))
        by_ref.setdefault((str(row.get("source_id")), str(row.get("series_id") or "")), set()).add(key)
        by_name.setdefault(normalize_name(row.get("series_name") or ""), set()).add(key)

    result = []
    for entry in entries:
        seen = {
            _episode_key(ep.get("season"), ep.get("episode_num"))
            for field in ("known_episodes", "downloaded_episodes")
            for ep in entry.get(field) or []
        }
        downloaded: set[tuple] = set()
        for ref in entry.get("monitor_sources") or []:
            downloaded |= by_ref.get((str(ref.get("source_id")), str(ref.get("series_ref") or "")), set())
        if entry.get("source_id"):
            downloaded |= by_ref.get((str(entry["source_id"]), str(entry.get("series_id") or "")), set())
        for name in {entry.get("canonical_name"), entry.get("series_name")}:
            if name and normalize_name(name):
                downloaded |= by_name.get(normalize_name(name), set())
        if entry.get("scope") == "season" and entry.get("season_filter"):
            downloaded = {key for key in downloaded if key[0] == str(entry["season_filter"])}
        result.append({
            **entry,
            "episode_total": len(seen | downloaded),
            "downloaded_total": len(downloaded),
        })
    return result


@router.get("/api/monitor")
async def get_monitored(
    monitor: MonitorService = Depends(get_monitor_service),
    cart=Depends(get_cart_service),
    cfg: ConfigService = Depends(get_config_service),
):
    history = await asyncio.to_thread(cart.get_downloaded_series_episodes) if monitor._monitored_series else []
    names = cfg.source_names()
    return {
        "series": [_with_current_names(entry, names) for entry in _with_progress(monitor._monitored_series, history)]
    }


@router.post("/api/monitor")
async def add_monitored(
    request: Request,
    monitor: MonitorService = Depends(get_monitor_service),
):
    data = await request.json()
    series_name = data.get("series_name", "").strip()
    series_id = str(data.get("series_id", ""))
    source_id = data.get("source_id") or None
    source_name = data.get("source_name") or None
    source_category = data.get("source_category") or None
    # New: list of {source_id, series_ref, source_name, category} for multi-source monitoring
    monitor_sources: list[dict] = data.get("monitor_sources") or []
    # Optional list of custom category IDs to restrict monitoring scope
    raw_ccids = data.get("custom_category_ids") or []
    custom_category_ids: list[str] = [str(c) for c in raw_ccids if c] if isinstance(raw_ccids, list) else []
    cover = data.get("cover", "")
    tmdb_id = _normalize_tmdb_id(data.get("tmdb_id") or data.get("tmdb"))
    imdb_id = _normalize_imdb_id(data.get("imdb_id") or data.get("imdb"))
    canonical_name = (data.get("canonical_name") or "").strip() or None
    scope = data.get("scope", "new_only")
    season_filter = data.get("season_filter")
    action = data.get("action", "both")
    backfill = data.get("backfill", "none")          # "none" | "all" | "season"
    backfill_season = data.get("backfill_season")    # season number string

    if not series_name:
        return JSONResponse(status_code=400, content={"error": "Series name is required"})
    if scope not in ("all", "season", "new_only"):
        return JSONResponse(status_code=400, content={"error": "Invalid scope"})
    if action not in ("notify", "download", "both"):
        return JSONResponse(status_code=400, content={"error": "Invalid action (must be notify, download or both)"})
    if scope == "season" and not season_filter:
        return JSONResponse(status_code=400, content={"error": "season_filter required when scope is 'season'"})
    if backfill not in ("none", "all", "season"):
        return JSONResponse(status_code=400, content={"error": "Invalid backfill (must be none, all or season)"})
    if backfill == "season" and not backfill_season:
        return JSONResponse(status_code=400, content={"error": "backfill_season required when backfill is 'season'"})

    # Validate monitor_sources items
    validated_sources: list[dict] = []
    for ms in monitor_sources:
        ms_source_id = str(ms.get("source_id") or "").strip()
        ms_series_ref = str(ms.get("series_ref") or "").strip()
        if ms_source_id and ms_series_ref:
            validated_sources.append({
                "source_id": ms_source_id,
                "series_ref": ms_series_ref,
                "source_name": str(ms.get("source_name") or "").strip() or None,
                "category": str(ms.get("category") or "").strip() or None,
                "series_name": str(ms.get("series_name") or "").strip() or None,
            })

    # Duplicate check
    for m in monitor._monitored_series:
        if source_id:
            if m.get("source_id") == source_id and m.get("series_id") == series_id:
                return JSONResponse(status_code=409, content={"error": "This series is already being monitored from this source"})
        elif validated_sources:
            # Multi-source: check if the same set of sources is already monitored for the same series
            existing_tmdb_id = _normalize_tmdb_id(m.get("tmdb_id") or m.get("tmdb"))
            existing_imdb_id = _normalize_imdb_id(m.get("imdb_id") or m.get("imdb"))
            same_id = (
                (tmdb_id and existing_tmdb_id and tmdb_id == existing_tmdb_id)
                or (imdb_id and existing_imdb_id and imdb_id == existing_imdb_id)
            )
            same_name = normalize_name(m.get("series_name", "")) == normalize_name(series_name)
            if same_id or same_name:
                existing_sources = {
                    (ms.get("source_id"), ms.get("series_ref"))
                    for ms in m.get("monitor_sources", [])
                }
                overlap = any(
                    (vs["source_id"], vs["series_ref"]) in existing_sources
                    for vs in validated_sources
                )
                if overlap:
                    return JSONResponse(status_code=409, content={"error": "One or more selected sources are already monitored for this series"})
        else:
            existing_tmdb_id = _normalize_tmdb_id(m.get("tmdb_id") or m.get("tmdb"))
            existing_imdb_id = _normalize_imdb_id(m.get("imdb_id") or m.get("imdb"))
            same_id = (
                (tmdb_id and existing_tmdb_id and tmdb_id == existing_tmdb_id)
                or (imdb_id and existing_imdb_id and imdb_id == existing_imdb_id)
            )
            same_name = normalize_name(m.get("series_name", "")) == normalize_name(series_name)
            if not m.get("source_id") and (same_id or same_name):
                return JSONResponse(status_code=409, content={"error": "This series is already being monitored (any source)"})

    entry = {
        "id": str(uuid.uuid4()),
        "series_name": series_name,
        "canonical_name": canonical_name,
        "series_id": series_id,
        "source_id": source_id,
        "source_name": source_name,
        "source_category": source_category,
        "monitor_sources": validated_sources,
        "custom_category_ids": custom_category_ids,
        "cover": cover,
        "tmdb_id": tmdb_id,
        "imdb_id": imdb_id,
        "scope": scope,
        "season_filter": str(season_filter) if season_filter else None,
        "action": action,
        "enabled": True,
        "known_episodes": [],
        "downloaded_episodes": [],
        "baseline_pending": [],
        "created_at": now_iso(),
        "last_checked": None,
        "last_new_count": 0,
    }

    # What is out already is not new. A source that does not answer now is
    # settled by the next check.
    if scope in ("new_only", "season"):
        try:
            entry["known_episodes"] = await monitor.build_known_episodes_snapshot(
                entry, scope, entry.get("season_filter"),
            )
        except Exception as e:
            logger.warning(f"Failed to build known-episodes snapshot at creation: {e}")
            entry["known_episodes"] = []

    monitor._monitored_series.append(entry)
    monitor.save_monitored()
    journal("monitor", f"Series monitored: {series_name}", {"action": action, "scope": scope, "season": season_filter})

    # Immediately queue existing episodes if a backfill option was requested
    queued_count = 0
    if backfill != "none":
        queued_count = await monitor.backfill_episodes(
            entry,
            backfill=backfill,
            backfill_season=str(backfill_season) if backfill_season else None,
        )
        if queued_count:
            # Save again so downloaded_episodes list is persisted
            monitor.save_monitored()

    return {"status": "ok", "entry": entry, "backfill_queued": queued_count}


@router.put("/api/monitor/{monitor_id}")
async def update_monitored(monitor_id: str, request: Request, monitor: MonitorService = Depends(get_monitor_service)):
    data = await request.json()
    for entry in monitor._monitored_series:
        if entry.get("id") == monitor_id:
            # What defines the known episodes, to see whether the edit changes it.
            before = await monitor.rule_before_edit(entry)
            previous = dict(entry)

            if "enabled" in data:
                entry["enabled"] = bool(data["enabled"])
            if "scope" in data and data["scope"] in ("all", "season", "new_only"):
                entry["scope"] = data["scope"]
            if "season_filter" in data:
                entry["season_filter"] = str(data["season_filter"]) if data["season_filter"] else None
            if "source_id" in data:
                entry["source_id"] = data["source_id"] or None
                entry["source_name"] = data.get("source_name") or None
            if "tmdb_id" in data or "tmdb" in data:
                entry["tmdb_id"] = _normalize_tmdb_id(data.get("tmdb_id") or data.get("tmdb"))
            if "imdb_id" in data or "imdb" in data:
                entry["imdb_id"] = _normalize_imdb_id(data.get("imdb_id") or data.get("imdb"))
            if "action" in data and data["action"] in ("notify", "download", "both"):
                entry["action"] = data["action"]
            if "canonical_name" in data:
                entry["canonical_name"] = (data["canonical_name"] or "").strip() or None
            if "monitor_sources" in data:
                validated: list[dict] = []
                for ms in (data.get("monitor_sources") or []):
                    ms_sid = str(ms.get("source_id") or "").strip()
                    ms_ref = str(ms.get("series_ref") or "").strip()
                    if ms_sid and ms_ref:
                        validated.append({
                            "source_id": ms_sid,
                            "series_ref": ms_ref,
                            "source_name": str(ms.get("source_name") or "").strip() or None,
                            "category": str(ms.get("category") or "").strip() or None,
                            "series_name": str(ms.get("series_name") or "").strip() or None,
                        })
                entry["monitor_sources"] = validated
                # Clear legacy source fields when switching to explicit multi-source list
                if validated:
                    entry["source_id"] = None
                    entry["source_name"] = None
                    entry["source_category"] = None
            if "custom_category_ids" in data:
                raw = data["custom_category_ids"]
                entry["custom_category_ids"] = [str(c) for c in raw if c] if isinstance(raw, list) else []

            await monitor.refresh_known_after_edit(entry, before)
            monitor.save_monitored()
            _tell_edit(entry.get("series_name", ""), previous, entry, data)

            # Trigger backfill if requested (only makes sense when action involves download)
            backfill = data.get("backfill", "none")
            backfill_queued = 0
            if backfill not in ("none", None) and entry.get("action", "both") != "notify":
                backfill_queued = await monitor.backfill_episodes(
                    entry,
                    backfill=backfill,
                    backfill_season=str(data.get("backfill_season")) if data.get("backfill_season") else None,
                )
                if backfill_queued:
                    monitor.save_monitored()

            return {"status": "ok", "entry": entry, "backfill_queued": backfill_queued}
    return JSONResponse(status_code=404, content={"error": "Monitored entry not found"})


@router.delete("/api/monitor/{monitor_id}")
async def delete_monitored(monitor_id: str, monitor: MonitorService = Depends(get_monitor_service)):
    original_len = len(monitor._monitored_series)
    for entry in monitor._monitored_series:
        if entry.get("id") == monitor_id:
            name = entry.get("series_name", "")
            entry["enabled"] = False  # a check under way must not go on with it
    monitor._monitored_series[:] = [m for m in monitor._monitored_series if m.get("id") != monitor_id]
    if len(monitor._monitored_series) == original_len:
        return JSONResponse(status_code=404, content={"error": "Monitored entry not found"})
    monitor.save_monitored()
    journal("monitor", f"Series no longer monitored: {name}")
    return {"status": "ok"}


@router.post("/api/monitor/{monitor_id}/rebuild-known")
async def rebuild_known_episodes(monitor_id: str, monitor: MonitorService = Depends(get_monitor_service)):
    """Manually rebuild the 'already known' episode snapshot for a monitor.

    Useful when upstream numbering has changed (e.g. an FR source returned
    episode_num=52 for S01E02) and the existing known_episodes rows are
    stale, causing spurious 'new episode' notifications for old episodes.
    After rebuilding, the next monitor check will only notify about
    genuinely new episodes.
    """
    for entry in monitor._monitored_series:
        if entry.get("id") != monitor_id:
            continue
        rebuilt = dict(entry)
        try:
            known = await monitor.build_known_episodes_snapshot(
                rebuilt, entry.get("scope", "new_only"), entry.get("season_filter"),
            )
            problem = "a source did not answer" if rebuilt["baseline_pending"] else ""
        except Exception as e:
            problem = str(e)
        if problem:
            name = entry.get("series_name", "?")
            journal("monitor", f"Known episodes not rebuilt: {name}", {"reason": problem}, "warning")
            return JSONResponse(
                status_code=502,
                content={"error": f"Failed to rebuild snapshot: {problem}"},
            )
        entry["known_episodes"], entry["baseline_pending"] = known, []
        if known:
            monitor.forget_stale_downloads(entry)

        monitor.save_monitored()
        journal("monitor", f"Known episodes rebuilt: {entry.get('series_name', '?')}", {"known_episodes": len(known)})
        return {
            "status": "ok",
            "known_episodes_count": len(entry.get("known_episodes", [])),
            "downloaded_episodes_count": len(entry.get("downloaded_episodes", [])),
        }
    return JSONResponse(status_code=404, content={"error": "Monitored entry not found"})


@router.post("/api/monitor/check")
async def trigger_monitor_check(monitor: MonitorService = Depends(get_monitor_service)):
    if monitor._check_in_progress:
        return JSONResponse(status_code=409, content={"status": "skipped", "message": "Monitoring check already in progress"})

    journal("monitor", "Monitoring check started by hand")
    asyncio.create_task(monitor.check_all())
    return {"status": "ok", "message": "Monitoring check started"}


@router.get("/api/monitor/series-meta/{source_id}/{series_id}")
async def get_series_meta(
    source_id: str,
    series_id: str,
    xtream: XtreamService = Depends(get_xtream_service),
):
    """Fetch TMDB metadata for a series to pre-fill the canonical name."""
    info = await xtream.fetch_series_info(source_id, series_id)
    if not info:
        return JSONResponse(status_code=404, content={"error": "Series info not found"})
    name = (info.get("name") or info.get("title") or "").strip()
    return {
        "name": name,
        "tmdb_id": _normalize_tmdb_id(info.get("tmdb_id") or info.get("tmdb")),
        "imdb_id": _normalize_imdb_id(info.get("imdb_id") or info.get("imdb")),
        "plot": (info.get("plot") or "").strip(),
    }


@router.get("/api/monitor/series-lookup")
async def series_lookup(
    name: str = Query("", description="Series name"),
    tmdb_id: str | None = Query(None),
    imdb_id: str | None = Query(None),
    monitor: MonitorService = Depends(get_monitor_service),
    config_svc: ConfigService = Depends(get_config_service),
):
    """Search all enabled sources for a series by name or TMDB/IMDB ID.
    Used by the edit modal to discover additional sources for a monitored series.
    """
    name = name.strip()
    if not name and not tmdb_id and not imdb_id:
        return {"results": []}

    matches = monitor.find_series_across_sources(
        name,
        tmdb_id=tmdb_id,
        imdb_id=imdb_id,
    )

    results = []
    for m in matches:
        src = config_svc.get_source_by_id(m["source_id"])
        results.append({
            "source_id": m["source_id"],
            "series_ref": m.get("series_id", ""),
            "source_name": (src or {}).get("name", m["source_id"]),
            "name": m.get("name", ""),
            "cover": m.get("cover", ""),
            "tmdb_id": m.get("tmdb_id"),
            "imdb_id": m.get("imdb_id"),
            "score": m.get("score", 0),
            "matched_by": m.get("matched_by", ""),
        })

    return {"results": results}


@router.get("/api/monitor/{monitor_id}/episodes")
async def preview_monitor_episodes(
    monitor_id: str,
    monitor: MonitorService = Depends(get_monitor_service),
    xtream: XtreamService = Depends(get_xtream_service),
):
    return await monitor.preview_episodes(monitor_id)


@router.post("/api/monitor/{monitor_id}/redownload")
async def redownload_episodes(
    monitor_id: str,
    request: Request,
    monitor: MonitorService = Depends(get_monitor_service),
    cart = Depends(get_cart_service),
    xtream: XtreamService = Depends(get_xtream_service),
    config_svc: ConfigService = Depends(get_config_service),
):
    """Re-download selected episodes from a specific source.

    Body: { "source_id": "...", "episodes": [{"season": "1", "episode_num": 1}, ...] }
    """
    data = await request.json()
    source_id = data.get("source_id", "")
    episodes_req = data.get("episodes", [])

    if not source_id:
        return JSONResponse(status_code=400, content={"error": "source_id is required"})
    if not episodes_req:
        return JSONResponse(status_code=400, content={"error": "episodes list is required"})

    # Find the monitor entry
    entry = None
    for e in monitor._monitored_series:
        if e.get("id") == monitor_id:
            entry = e
            break
    if not entry:
        return JSONResponse(status_code=404, content={"error": "Monitor not found"})

    # Resolve the series_ref for the requested source
    series_ref = None
    for ms in entry.get("monitor_sources") or []:
        if ms.get("source_id") == source_id:
            series_ref = ms.get("series_ref")
            break
    if not series_ref and entry.get("source_id") == source_id:
        series_ref = entry.get("series_id")
    if not series_ref:
        return JSONResponse(status_code=400, content={"error": f"Source {source_id} not configured for this monitor"})

    # Build set of requested (season, episode_num) keys
    requested_keys: set[tuple] = set()
    for ep_req in episodes_req:
        s = str(ep_req.get("season", ""))
        e = _safe_episode_num(ep_req.get("episode_num"))
        requested_keys.add((s, e))

    # Fetch episodes from the source
    upstream_episodes = await xtream.fetch_series_episodes(source_id, str(series_ref))
    if not upstream_episodes:
        return JSONResponse(status_code=400, content={"error": "Could not fetch episodes from source"})

    # Match requested episodes
    series_name = entry.get("canonical_name") or entry.get("series_name", "")
    queued_count = 0
    skipped_in_cart = 0

    for ep in upstream_episodes:
        ep_key = (str(ep.get("season", "")), _safe_episode_num(ep.get("episode_num")))
        if ep_key not in requested_keys:
            continue

        stream_id = str(ep.get("stream_id", ""))

        # Skip if already in cart (queued/downloading)
        if any(
            i.get("source_id") == source_id
            and i.get("stream_id") == stream_id
            and i.get("status") in ("queued", "downloading")
            for i in cart.cart
        ):
            skipped_in_cart += 1
            continue

        _sname = series_name or ep.get("series_name", "")
        cart_item = {
            "id": str(uuid.uuid4()),
            "stream_id": stream_id,
            "source_id": source_id,
            "content_type": "series",
            "name": ep.get("title", "") or f"Episode {ep.get('episode_num', '')}",
            "series_name": _sname,
            "monitor_canonical": _sname if series_name else None,
            "series_id": str(series_ref),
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
        }
        cart.cart.append(cart_item)
        queued_count += 1

    if queued_count:
        cart.save_cart()
        cart.start_if_allowed()

    src = config_svc.get_source_by_id(source_id)
    src_name = src.get("name", source_id) if src else source_id
    if queued_count:
        journal(
            "cart",
            f"{queued_count} episode(s) of '{series_name}' to download again",
            {"source": src_name, "already_in_cart": skipped_in_cart},
        )

    return {
        "status": "ok",
        "queued": queued_count,
        "skipped_in_cart": skipped_in_cart,
        "source": src_name,
    }


# ===========================================================================
# Movie monitoring endpoints
# ===========================================================================


@router.get("/api/monitor/movies")
async def list_monitored_movies(
    monitor: MonitorService = Depends(get_monitor_service),
    cart=Depends(get_cart_service),
    cfg: ConfigService = Depends(get_config_service),
):
    """``status`` turns to "downloaded" once a movie is in the cart.

    ``download_status`` says what became of it there: a cart status, "removed",
    or null when it was never queued from here.
    """
    in_cart = {item.get("id"): item.get("status") for item in cart.cart}
    ids = [m["cart_item_id"] for m in monitor._monitored_movies if m.get("cart_item_id")]
    finished = await asyncio.to_thread(cart.get_finished_item_ids, ids) if ids else set()

    def state(movie: dict) -> str | None:
        item_id = movie.get("cart_item_id")
        if not item_id:
            return None
        return "completed" if item_id in finished else in_cart.get(item_id, "removed")

    names = cfg.source_names()
    return {
        "movies": [
            _with_current_names({**movie, "download_status": state(movie)}, names) for movie in monitor._monitored_movies
        ]
    }


@router.get("/api/monitor/movie-lookup")
async def movie_lookup(
    q: str = Query("", description="Movie name or tmdb:<id>"),
    monitor: MonitorService = Depends(get_monitor_service),
):
    """Search the VOD cache for movies matching a name or TMDB ID.
    The result powers the autocomplete in the 'Add movie monitor' form.
    """
    q = q.strip()
    if not q:
        return {"results": []}

    tmdb_id: str | None = None
    movie_name = q

    if q.lower().startswith("tmdb:"):
        raw = q[5:].strip()
        if raw.isdigit():
            tmdb_id = raw
            movie_name = ""
    elif q.isdigit() and len(q) >= 4:
        # Bare numeric string — treat as TMDB ID
        tmdb_id = q
        movie_name = ""

    matches = await monitor.search_movies(movie_name, tmdb_id=tmdb_id, limit=30)

    # Deduplicate by tmdb_id (prefer id-match) then by normalised name
    seen_tmdb: set[str] = set()
    seen_names: set[str] = set()
    deduped: list[dict] = []
    for m in matches:
        tid = m.get("tmdb_id")
        nkey = normalize_name(m["name"])
        if tid:
            if tid in seen_tmdb:
                continue
            seen_tmdb.add(tid)
        else:
            if nkey in seen_names:
                continue
            seen_names.add(nkey)
        deduped.append({
            "name": m["name"],
            "tmdb_id": m.get("tmdb_id"),
            "cover": m.get("cover", ""),
            "source_id": m["source_id"],
            "stream_id": m["stream_id"],
            "container_extension": m.get("container_extension", "mkv"),
            "matched_by": m.get("matched_by"),
        })

    return {"results": deduped[:20]}


@router.get("/api/monitor/custom-categories")
async def get_monitor_custom_categories(
    config_svc: ConfigService = Depends(get_config_service),
):
    """Return user-defined custom categories for use as monitoring channels."""
    conn = db_connect(os.path.join(config_svc.data_dir, DB_NAME))
    try:
        rows = conn.execute(
            "SELECT id, name, icon, content_types FROM custom_categories ORDER BY sort_order, name"
        ).fetchall()
    finally:
        conn.close()

    categories = []
    for row in rows:
        ct_raw = row["content_types"]
        try:
            content_types = json.loads(ct_raw) if ct_raw else []
        except Exception:
            content_types = []
        categories.append({
            "id": row["id"],
            "name": row["name"],
            "icon": row["icon"] or "📁",
            "content_types": content_types,
        })

    return {"categories": categories}


@router.get("/api/monitor/vod-categories")
async def get_vod_categories(
    config_svc: ConfigService = Depends(get_config_service),
    monitor: MonitorService = Depends(get_monitor_service),
):
    """Return VOD categories per enabled source (used for per-source category filter UI)."""
    cfg = config_svc.config
    enabled_ids = [s["id"] for s in cfg.get("sources", []) if s.get("enabled", True)]
    if not enabled_ids:
        return {"by_source": {}}

    conn = db_connect(os.path.join(config_svc.data_dir, DB_NAME))
    try:
        placeholders = ",".join("?" * len(enabled_ids))
        rows = conn.execute(
            f"SELECT source_id, category_id, category_name FROM source_categories "
            f"WHERE content_type = 'vod' AND source_id IN ({placeholders}) "
            f"ORDER BY source_id, category_name",
            enabled_ids,
        ).fetchall()
    finally:
        conn.close()

    by_source: dict[str, list] = {}
    for row in rows:
        sid = row["source_id"]
        by_source.setdefault(sid, []).append({
            "category_id": row["category_id"],
            "category_name": row["category_name"] or row["category_id"],
        })

    # Build source info for the UI
    source_info = [
        {
            "id": s["id"],
            "name": s.get("name", s["id"]),
            "vod_group_filters": s.get("filters", {}).get("vod", {}).get("groups", []),
        }
        for s in cfg.get("sources", [])
        if s.get("enabled", True)
    ]

    return {"by_source": by_source, "sources": source_info}


@router.post("/api/monitor/movies")
async def add_monitored_movie(
    request: Request,
    monitor: MonitorService = Depends(get_monitor_service),
):
    data = await request.json()
    movie_name = (data.get("movie_name") or "").strip()
    tmdb_id = _normalize_tmdb_id(data.get("tmdb_id"))
    cover = (data.get("cover") or "").strip()
    canonical_name = (data.get("canonical_name") or "").strip() or None
    action = data.get("action", "notify")
    monitor_sources_raw: list[dict] = data.get("monitor_sources") or []

    if not movie_name and not tmdb_id:
        return JSONResponse(status_code=400, content={"error": "movie_name or tmdb_id is required"})
    if action not in ("notify", "download", "both"):
        return JSONResponse(status_code=400, content={"error": "Invalid action (must be notify, download or both)"})

    # Optional list of custom category IDs to restrict monitoring scope
    raw_mccids = data.get("custom_category_ids") or []
    movie_custom_category_ids: list[str] = [str(c) for c in raw_mccids if c] if isinstance(raw_mccids, list) else []

    # Validate sources
    validated_sources: list[dict] = []
    for ms in monitor_sources_raw:
        sid = str(ms.get("source_id") or "").strip()
        if sid:
            cf = ms.get("category_filter") or []
            if isinstance(cf, str):
                cf = [cf] if cf else []
            validated_sources.append({
                "source_id": sid,
                "source_name": str(ms.get("source_name") or "").strip() or None,
                "category_filter": cf,
            })

    # Duplicate check (same TMDB id or same normalised name)
    for m in monitor._monitored_movies:
        existing_tmdb = m.get("tmdb_id")
        existing_name_n = normalize_name(m.get("movie_name", ""))
        if tmdb_id and existing_tmdb and tmdb_id == existing_tmdb:
            return JSONResponse(status_code=409, content={"error": "A movie with this TMDB ID is already being monitored"})
        if movie_name and existing_name_n and normalize_name(movie_name) == existing_name_n:
            return JSONResponse(status_code=409, content={"error": "A movie with this title is already being monitored"})

    entry = {
        "id": str(uuid.uuid4()),
        "movie_name": movie_name or f"TMDB:{tmdb_id}",
        "canonical_name": canonical_name,
        "tmdb_id": tmdb_id,
        "cover": cover,
        "action": action,
        "enabled": True,
        "status": "watching",
        "monitor_sources": validated_sources,
        "use_source_filters": bool(data.get("use_source_filters", False)),
        "custom_category_ids": movie_custom_category_ids,
        "created_at": now_iso(),
        "last_checked": None,
    }

    monitor._monitored_movies.append(entry)
    monitor.save_monitored_movies()
    journal("monitor", f"Movie awaited: {entry['movie_name']}", {"action": action})
    return {"status": "ok", "entry": entry}


@router.put("/api/monitor/movies/{movie_id}")
async def update_monitored_movie(
    movie_id: str,
    request: Request,
    monitor: MonitorService = Depends(get_monitor_service),
):
    data = await request.json()
    for entry in monitor._monitored_movies:
        if entry.get("id") != movie_id:
            continue
        previous = dict(entry)
        if "enabled" in data:
            entry["enabled"] = bool(data["enabled"])
        if "action" in data and data["action"] in ("notify", "download", "both"):
            entry["action"] = data["action"]
        if "status" in data and data["status"] in ("watching", "found", "downloaded"):
            entry["status"] = data["status"]
            if data["status"] == "watching":
                entry["cart_item_id"] = None
        if "canonical_name" in data:
            entry["canonical_name"] = (data["canonical_name"] or "").strip() or None
        if "movie_name" in data and data["movie_name"].strip():
            entry["movie_name"] = data["movie_name"].strip()
        if "tmdb_id" in data:
            entry["tmdb_id"] = _normalize_tmdb_id(data["tmdb_id"])
        if "cover" in data:
            entry["cover"] = (data["cover"] or "").strip()
        if "monitor_sources" in data:
            validated: list[dict] = []
            for ms in (data.get("monitor_sources") or []):
                sid = str(ms.get("source_id") or "").strip()
                if sid:
                    cf = ms.get("category_filter") or []
                    if isinstance(cf, str):
                        cf = [cf] if cf else []
                    validated.append({
                        "source_id": sid,
                        "source_name": str(ms.get("source_name") or "").strip() or None,
                        "category_filter": cf,
                    })
            entry["monitor_sources"] = validated
        if "use_source_filters" in data:
            entry["use_source_filters"] = bool(data["use_source_filters"])
        if "custom_category_ids" in data:
            raw = data["custom_category_ids"]
            entry["custom_category_ids"] = [str(c) for c in raw if c] if isinstance(raw, list) else []
        monitor.save_monitored_movies()
        _tell_edit(entry.get("movie_name", ""), previous, entry, data)
        return {"status": "ok", "entry": entry}
    return JSONResponse(status_code=404, content={"error": "Movie monitor entry not found"})


@router.delete("/api/monitor/movies/{movie_id}")
async def delete_monitored_movie(
    movie_id: str,
    monitor: MonitorService = Depends(get_monitor_service),
):
    original_len = len(monitor._monitored_movies)
    for entry in monitor._monitored_movies:
        if entry.get("id") == movie_id:
            name = entry.get("movie_name", "")
            entry["enabled"] = False  # a check under way must not go on with it
    monitor._monitored_movies[:] = [m for m in monitor._monitored_movies if m.get("id") != movie_id]
    if len(monitor._monitored_movies) == original_len:
        return JSONResponse(status_code=404, content={"error": "Movie monitor entry not found"})
    monitor.save_monitored_movies()
    journal("monitor", f"Movie no longer awaited: {name}")
    return {"status": "ok"}
