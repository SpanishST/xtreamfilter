"""Cache management API routes."""

from __future__ import annotations

from datetime import datetime, timedelta

from fastapi import APIRouter, Depends, Query, Request
from fastapi.responses import JSONResponse

from app.dependencies import get_cache_service, get_category_service
from app.services.cache_service import CacheService
from app.services.category_service import CategoryService

router = APIRouter(tags=["cache"])


@router.get("/api/cache/status")
async def cache_status(request: Request, cache: CacheService = Depends(get_cache_service)):
    refresh_progress = cache.load_refresh_progress()
    refresh_in_progress = refresh_progress.get("in_progress", False)

    async with cache._cache_lock:
        last_refresh = cache._api_cache.get("last_refresh")
        sources_cache = cache._api_cache.get("sources", {})

    live_streams = sum(len(s.get("live_streams", [])) for s in sources_cache.values())
    vod_streams = sum(len(s.get("vod_streams", [])) for s in sources_cache.values())
    series_count = sum(len(s.get("series", [])) for s in sources_cache.values())
    live_cats = sum(len(s.get("live_categories", [])) for s in sources_cache.values())
    vod_cats = sum(len(s.get("vod_categories", [])) for s in sources_cache.values())
    series_cats = sum(len(s.get("series_categories", [])) for s in sources_cache.values())

    titles = await cache.reads.run(request, cache.browse_version, cache.title_counts)

    def titles_of(source_id: str = "") -> dict[str, int]:
        """Titles as Browse shows them: the versions of a movie or series count once."""
        found = titles.get(source_id, {})
        return {
            "live_streams": found.get("live", 0),
            "vod_streams": found.get("vod", 0),
            "series": found.get("series", 0),
        }

    cache_valid = cache.is_cache_valid()
    ttl = cache.config_service.get_cache_ttl()

    next_refresh = None
    if last_refresh:
        try:
            last_time = datetime.fromisoformat(last_refresh)
            # The background loop waits for both the interval and the cache TTL.
            wait = max(ttl, cache.config_service.refresh_interval)
            next_refresh = (last_time + timedelta(seconds=wait)).isoformat()
        except (ValueError, TypeError):
            pass

    sources_info = {}
    for source_id, source_cache in sources_cache.items():
        sources_info[source_id] = {
            "live_streams": len(source_cache.get("live_streams", [])),
            "vod_streams": len(source_cache.get("vod_streams", [])),
            "series": len(source_cache.get("series", [])),
            "titles": titles_of(source_id),
            "last_refresh": source_cache.get("last_refresh"),
        }

    return {
        "last_refresh": last_refresh,
        "next_refresh": next_refresh,
        "cache_valid": cache_valid,
        "last_refresh_outcome": refresh_progress.get("status", "idle"),
        "last_refresh_summary": refresh_progress.get("summary", {}),
        "refresh_in_progress": refresh_in_progress,
        "refresh_progress": refresh_progress,
        "ttl_seconds": ttl,
        "sources_count": len(sources_cache),
        "counts": {
            "live_categories": live_cats,
            "vod_categories": vod_cats,
            "series_categories": series_cats,
            "live_streams": live_streams,
            "vod_streams": vod_streams,
            "series": series_count,
        },
        "titles": titles_of(),
        "sources": sources_info,
    }


@router.post("/api/cache/refresh")
async def trigger_cache_refresh(
    after_change: bool = Query(False),
    cache: CacheService = Depends(get_cache_service),
    cat: CategoryService = Depends(get_category_service),
):
    """Start a refresh. With ``after_change``, one that is running is followed by another.

    To use when an account changed: the current run may have read the old one.
    """
    if after_change:
        if cache.refresh_after_change(cat.refresh_pattern_categories_async):
            return {"status": "refresh_started", "message": "Cache refresh has been triggered in the background"}
        return {"status": "refresh_queued", "message": "A refresh will start when the current work ends"}
    if cache.is_maintenance_active():
        return JSONResponse(
            status_code=409,
            content={
                "status": "maintenance_running",
                "message": "Database maintenance is currently running",
            },
        )
    progress = cache.load_refresh_progress()
    if progress.get("in_progress"):
        return {"status": "already_running", "message": "A refresh is already in progress"}
    async with cache._cache_lock:
        if cache._api_cache.get("refresh_in_progress"):
            return {"status": "already_running", "message": "A refresh is already in progress"}

    started = cache.start_refresh(
        on_cache_refreshed=cat.refresh_pattern_categories_async,
    )
    if not started:
        if cache.is_maintenance_active():
            return JSONResponse(
                status_code=409,
                content={
                    "status": "maintenance_running",
                    "message": "Database maintenance is currently running",
                },
            )
        return {"status": "already_running", "message": "A refresh is already in progress"}
    return {"status": "refresh_started", "message": "Cache refresh has been triggered in the background"}


@router.post("/api/cache/cancel-refresh")
async def cancel_cache_refresh(cache: CacheService = Depends(get_cache_service)):
    cancelled = await cache.cancel_refresh()
    return {
        "status": "ok",
        "message": "Refresh cancelled" if cancelled else "Refresh state cleared",
    }


@router.post("/api/cache/clear")
async def clear_cache(cache: CacheService = Depends(get_cache_service)):
    try:
        await cache.clear_cache()
    except RuntimeError as exc:
        return JSONResponse(status_code=409, content={"status": "busy", "message": str(exc)})
    return {"status": "ok", "message": "Cache cleared"}
