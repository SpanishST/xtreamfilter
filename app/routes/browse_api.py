"""Browse API routes — channel listing, groups, search."""
from __future__ import annotations

import asyncio
import json

from fastapi import APIRouter, Depends, Query, Request
from fastapi.responses import JSONResponse

from app.database import db_connect
from app.dependencies import (
    get_cache_service,
    get_cart_service,
    get_category_service,
    get_config_service,
    get_title_details_service,
)
from app.services.cache_service import CacheService
from app.services.cart_service import CartService
from app.services.category_service import CategoryService
from app.services.config_service import ConfigService
from app.services.filter_service import (
    has_rules,
    safe_get_category_name,
    source_rules_predicate,
)
from app.services.title_details_service import TitleDetailsService

router = APIRouter(tags=["browse"])


async def _annotate_download_history(
    items: list[dict], cart: CartService, default_type: str
) -> tuple[set[tuple[str, str, str]], dict[tuple[str, str, str], set[tuple[str, str]]]]:
    """Annotate catalog items and return lookup sets for grouped results."""
    keys: list[tuple[str, str, str]] = []
    seen: set[tuple[str, str, str]] = set()
    for item in items:
        key = (
            str(item.get("source_id", "")),
            item.get("content_type", default_type),
            str(item.get("id", "")),
        )
        if key not in seen and key[1] in ("vod", "series"):
            seen.add(key)
            keys.append(key)

    rows = await asyncio.to_thread(cart.get_download_history_for_browse, keys)
    downloaded_movies: set[tuple[str, str, str]] = set()
    downloaded_episodes: dict[tuple[str, str, str], set[tuple[str, str]]] = {}
    for row in rows:
        key = (str(row["source_id"]), row["content_type"], str(row["stream_id"]))
        if row["content_type"] == "vod":
            downloaded_movies.add(key)
        elif row["content_type"] == "series":
            downloaded_episodes.setdefault(key, set()).add(
                (
                    str(row["season"]) if row["season"] is not None else "",
                    str(row["episode_num"]) if row["episode_num"] is not None else "",
                )
            )

    for item in items:
        key = (
            str(item.get("source_id", "")),
            item.get("content_type", default_type),
            str(item.get("id", "")),
        )
        if key[1] == "vod":
            item["downloaded"] = key in downloaded_movies
        elif key[1] == "series":
            item["downloaded_episode_count"] = len(downloaded_episodes.get(key, set()))
    return downloaded_movies, downloaded_episodes


async def _annotate_episode_totals(
    titles: list[dict], versions: list[dict], cache: CacheService, default_type: str
) -> None:
    """Add how many episodes each series has, where it is known."""
    series = [item for item in versions if item.get("content_type", default_type) == "series"]
    totals = await asyncio.to_thread(cache.episode_totals, [(item["source_id"], item["id"]) for item in series])
    for item in series:
        item["episode_total"] = totals.get((item["source_id"], item["id"]))
    for title in titles:
        known = [item["episode_total"] for item in title.get("items", []) if item.get("episode_total")]
        if known:
            title["episode_total"] = max(known)


def _annotate_download_history_groups(
    groups: list[dict],
    downloaded_movies: set[tuple[str, str, str]],
    downloaded_episodes: dict[tuple[str, str, str], set[tuple[str, str]]],
    default_type: str,
) -> None:
    """Add aggregate download state to grouped browse cards."""
    for group in groups:
        group_type = group["items"][0].get("content_type", default_type)
        if group_type == "vod":
            group["downloaded"] = any(
                (
                    str(item.get("source_id", "")),
                    item.get("content_type", group_type),
                    str(item.get("id", "")),
                )
                in downloaded_movies
                for item in group["items"]
            )
        elif group_type == "series":
            episodes: set[tuple[str, str]] = set()
            for item in group["items"]:
                episodes.update(
                    downloaded_episodes.get(
                        (
                            str(item.get("source_id", "")),
                            item.get("content_type", group_type),
                            str(item.get("id", "")),
                        ),
                        set(),
                    )
                )
            group["downloaded_episode_count"] = len(episodes)


@router.get("/groups")
async def groups(
    type: str = Query("live"),
    source_id: str | None = Query(None),
    cache: CacheService = Depends(get_cache_service),
):
    if type == "live":
        categories = cache.get_cached("live_categories", source_id)
    elif type == "vod":
        categories = cache.get_cached("vod_categories", source_id)
    elif type == "series":
        categories = cache.get_cached("series_categories", source_id)
    else:
        categories = []
    groups_list = sorted({safe_get_category_name(cat) for cat in categories if safe_get_category_name(cat)})
    return {"groups": groups_list}


@router.get("/api/browse/groups")
async def api_browse_groups(
    request: Request,
    type: str = Query("live"),
    source: str = Query(""),
    use_source_filters: bool = Query(False),
    cache: CacheService = Depends(get_cache_service),
    cfg: ConfigService = Depends(get_config_service),
):
    """Return the list of groups with title counts for the given content type and optional source.

    With ``use_source_filters``, only the groups and titles that the rules of
    the sources keep, as in ``/api/browse``.

    This is a lightweight endpoint used to populate the group filter dropdown on page load,
    before the user performs any search.
    """
    TYPE_MAP = {
        "live": ("live_streams", "live_categories"),
        "vod": ("vod_streams", "vod_categories"),
        "series": ("series", "series_categories"),
    }
    if type not in TYPE_MAP:
        return {"groups": []}
    sources = cfg.config.get("sources", []) if use_source_filters else []
    rules = source_rules_predicate({s.get("id"): s for s in sources}, [type]) if has_rules(sources, [type]) else None
    groups_list = await cache.reads.run(
        request, cache.browse_version, cache.browse_group_counts_db, type, source, True, rules
    )
    return {"groups": groups_list}


@router.get("/channels")
async def channels(
    type: str = Query("live"),
    source_id: str | None = Query(None),
    search: str = Query(""),
    group: str = Query(""),
    page: int = Query(1),
    per_page: int = Query(100),
    cache: CacheService = Depends(get_cache_service),
):
    if type not in {"live", "vod", "series"}:
        return {"channels": [], "items": [], "total": 0, "page": page, "per_page": per_page, "total_pages": 0}
    page = max(1, page)
    per_page = min(max(1, per_page), 200)
    result = await asyncio.to_thread(
        cache.browse_channels_db,
        content_type=type,
        source=source_id or "",
        search=search,
        group=group,
        page=page,
        per_page=per_page,
    )
    paginated = result["items"]
    total = result["total"]
    return {
        "channels": [item["name"] for item in paginated],
        "items": paginated,
        "total": total,
        "page": page,
        "per_page": per_page,
        "total_pages": result["total_pages"],
    }


@router.get("/api/browse")
async def api_browse(
    request: Request,
    type: str = Query("live"),
    search: str = Query(""),
    group: str = Query(""),
    source: str = Query(""),
    news_days: int = Query(0),
    category_id: str = Query(""),
    use_source_filters: bool = Query(False),
    sort_by: str = Query(""),
    sort_order: str = Query("desc"),
    min_rating: float = Query(0),
    max_added_days: int = Query(0),
    download_status: str = Query("all", pattern="^(all|downloaded|partial|not_downloaded)$"),
    page: int = Query(1),
    per_page: int = Query(50),
    facets: bool = Query(True),
    cfg: ConfigService = Depends(get_config_service),
    cache: CacheService = Depends(get_cache_service),
    cat_svc: CategoryService = Depends(get_category_service),
    cart: CartService = Depends(get_cart_service),
):
    page = max(1, page)
    per_page = 0 if per_page == 0 else min(max(1, per_page), 200)
    search_lower = search.lower()

    # Handle tmdb:XXXX search prefix
    tmdb_search_id: str | None = None
    if search_lower.startswith("tmdb:"):
        tmdb_search_id = search_lower[5:].strip()
        search_lower = ""  # disable name search
        # TMDB IDs only appear on vod/series — force search over both
        content_types_to_query_override = ["vod", "series"]
    else:
        content_types_to_query_override = None

    sources_config = {}
    # Auto-enable source filters when the viewed category has use_source_filters set
    if use_source_filters:
        sources_config = {s.get("id"): s for s in cfg.config.get("sources", [])}

    # Determine which content types to query
    cat_data = None
    if category_id:
        cat_data = cat_svc.get_category_definition_by_id(category_id)
        if cat_data:
            # If the category itself has use_source_filters enabled, honour it even
            # if the browse request didn't explicitly pass use_source_filters=true.
            if not use_source_filters and cat_data.get("use_source_filters"):
                sources_config = {s.get("id"): s for s in cfg.config.get("sources", [])}

    # When viewing a category, query its configured content types; otherwise
    # query the requested type.
    content_types_to_query = (
        cat_data.get("content_types", ["live", "vod", "series"])
        if category_id and cat_data
        else [type]
    )
    # Override: TMDB search always covers vod+series regardless of current tab
    if content_types_to_query_override:
        content_types_to_query = content_types_to_query_override

    # The versions of a movie or series make one title. Channels stay as they are.
    grouped = bool(category_id) or all(ct in ("vod", "series") for ct in content_types_to_query)
    query = {
        "search": search_lower.strip(),
        "group": group,
        "source": source,
        "news_days": news_days,
        "min_rating": min_rating,
        "max_added_days": max_added_days,
        "tmdb_search_id": tmdb_search_id,
    }
    if cat_data:
        query["category_id"] = category_id
        query["category_mode"] = cat_data.get("mode", "manual")
    predicate = source_rules_predicate(sources_config, content_types_to_query)
    if predicate is not None:
        query["extra_where_sql"], query["extra_where_params"] = predicate

    result = await cache.reads.run(
        request,
        cache.browse_version,
        cache.browse_titles_db if grouped else cache.browse_streams_db,
        content_types_to_query,
        page=page,
        per_page=per_page,
        sort_by=sort_by,
        sort_order=sort_order,
        download_status=download_status,
        facets=facets,
        **query,
    )
    paginated, total = result["items"], result["total"]
    versions = [version for title in paginated for version in title["items"]] if grouped else paginated
    downloaded_movies, downloaded_episodes = await _annotate_download_history(versions, cart, type)
    await _annotate_episode_totals(paginated, versions, cache, type)
    if grouped:
        _annotate_download_history_groups(paginated, downloaded_movies, downloaded_episodes, type)

    # Build category membership for paginated items only (not the full table).
    # Collect the unique (stream_id, source_id, content_type) triples from
    # the current page and query just those from the DB in a single batch.
    _page_keys = list(dict.fromkeys(
        (item["id"], item["source_id"], item.get("content_type", type)) for item in versions
    ))

    category_membership: dict[tuple, list] = {}
    if _page_keys:
        _cm_conn = db_connect(cat_svc.db_path)
        try:
            # Row-value IN over a VALUES list keeps one indexed lookup per key
            # without the OR-chain growing with page size.
            for _start in range(0, len(_page_keys), 300):
                _chunk = _page_keys[_start : _start + 300]
                values_sql = ",".join("(?, ?, ?)" for _ in _chunk)
                params: list[str] = []
                for sid, src, ct in _chunk:
                    params.extend([sid, src, ct])
                for _row in _cm_conn.execute(
                    f"SELECT m.stream_id, m.source_id, m.content_type, m.category_id "
                    f"FROM category_manual_items m "
                    f"WHERE (m.stream_id, m.source_id, m.content_type) "
                    f"IN (VALUES {values_sql})",
                    params,
                ).fetchall():
                    _key = (_row["stream_id"], _row["source_id"], _row["content_type"])
                    category_membership.setdefault(_key, []).append(_row["category_id"])
        finally:
            _cm_conn.close()

    for item in versions:
        key = (item["id"], item["source_id"], item.get("content_type", type))
        item["categories"] = category_membership.get(key, [])

    groups_list = [{"name": g, "count": c} for g, c in sorted(result["group_counts"].items())]
    sources_list = [{"id": sid, "name": sname} for sid, sname in sorted(result["source_set"].items(), key=lambda x: x[1])]

    return {
        "items": paginated,
        "grouped": grouped,
        "groups": groups_list,
        "sources": sources_list,
        "total": total,
        "page": page,
        "per_page": per_page,
        "total_pages": (1 if total > 0 else 0) if per_page == 0 else (total + per_page - 1) // per_page if total > 0 else 0,
        "content_type": type,
    }


@router.get("/api/title-details")
async def title_details(
    type: str = Query(pattern="^(vod|series)$"),
    keys: str = Query(description='The copies of the title: [{"source_id": …, "stream_id": …}]'),
    tmdb_id: str = Query(""),
    language: str = Query("en", max_length=5),
    details: TitleDetailsService = Depends(get_title_details_service),
):
    """Plot, cast, trailer… of a movie or series, from its sources and from TMDB when it is set up."""
    try:
        copies = [(str(copy["source_id"]), str(copy["stream_id"])) for copy in json.loads(keys)]
    except (TypeError, ValueError, KeyError):
        copies = []
    if not copies:
        return JSONResponse(status_code=400, content={"error": "Invalid title keys"})
    return await details.details(type, list(dict.fromkeys(copies)), tmdb_id or None, language)


@router.get("/api/title-details/season")
async def season_details(
    tmdb_id: str = Query(),
    season: int = Query(ge=0),
    language: str = Query("en", max_length=5),
    details: TitleDetailsService = Depends(get_title_details_service),
):
    """Plot, date and length of the episodes of a season, by number. Empty without TMDB."""
    return {"episodes": await details.season(tmdb_id, season, language)}
