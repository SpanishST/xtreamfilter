"""Xtream Codes merged API — combines all sources with virtual IDs."""
from __future__ import annotations

import logging

import httpx
from fastapi import APIRouter, Depends, Request
from fastapi.responses import JSONResponse, Response

from app.dependencies import (
    get_cache_service,
    get_category_service,
    get_config_service,
    get_http_client,
)
from app.player_log import note_player
from app.redact import hide_secrets
from app.responses import json_list_response
from app.services.cache_service import CacheService
from app.services.category_service import CategoryService
from app.services.config_service import ConfigService
from app.services.filter_service import (
    UNKNOWN_GROUP,
    build_category_map,
    safe_copy_category,
    safe_get_category_id,
    safe_get_category_name,
    should_include,
)
from app.services.http_client import HttpClientService
from app.services.xtream_service import (
    LIST_ACTIONS,
    decode_virtual_id,
    encode_virtual_id,
    login_answer,
    relayed_answer,
)

logger = logging.getLogger(__name__)
router = APIRouter(tags=["xtream-merged"])


# Guide of one channel.
_GUIDE_ACTIONS = frozenset(("get_short_epg", "get_simple_data_table"))


@router.get("/player_api.php", dependencies=[Depends(note_player)])
@router.get("/merged/player_api.php", dependencies=[Depends(note_player)])
async def player_api_merged(
    request: Request,
    cfg: ConfigService = Depends(get_config_service),
    http: HttpClientService = Depends(get_http_client),
    cache: CacheService = Depends(get_cache_service),
    cat_svc: CategoryService = Depends(get_category_service),
):
    base = "/merged" if request.url.path.startswith("/merged/") else ""
    return await _answer(request, cfg.get_enabled_sources(), base, cfg, http, cache, cat_svc)


@router.get("/full/player_api.php", dependencies=[Depends(note_player)])
async def player_api_full(
    request: Request,
    cfg: ConfigService = Depends(get_config_service),
    http: HttpClientService = Depends(get_http_client),
    cache: CacheService = Depends(get_cache_service),
    cat_svc: CategoryService = Depends(get_category_service),
):
    """The merged catalogue without the filters, like ``/full.m3u``."""
    sources = [{**source, "filters": {}} for source in cfg.get_enabled_sources()]
    return await _answer(request, sources, "/full", cfg, http, cache, cat_svc)


async def _answer(
    request: Request,
    enabled_sources: list[dict],
    base: str,
    cfg: ConfigService,
    http: HttpClientService,
    cache: CacheService,
    cat_svc: CategoryService,
):
    """Answer a player. *base* is the path of the address it uses."""
    action = request.query_params.get("action", "")

    if not enabled_sources:
        return JSONResponse({"error": "No sources configured"}, status_code=400)

    client = await http.get_client()

    try:
        if not action:
            source = enabled_sources[0]
            host = source["host"].rstrip("/")
            response = await client.get(
                f"{host}/player_api.php",
                params={"username": source["username"], "password": source["password"]},
                timeout=30.0,
            )
            if response.status_code == 200:
                url = str(request.base_url).rstrip("/") + base
                return login_answer(response.json(), request.query_params, url)
            return Response(content=response.content, status_code=response.status_code)

        elif action in LIST_ACTIONS and not cfg.sends(LIST_ACTIONS[action]):
            return JSONResponse([])

        elif action in ("get_live_categories", "get_vod_categories", "get_series_categories"):
            return await json_list_response(_handle_get_categories, action, enabled_sources, cache, cat_svc)

        elif action in ("get_live_streams", "get_vod_streams", "get_series"):
            return await json_list_response(_handle_get_streams, action, request, enabled_sources, cache, cat_svc)

        elif action == "get_series_info":
            return await _handle_get_series_info(request, client, cfg)

        elif action == "get_vod_info":
            return await _handle_get_vod_info(request, client, cfg)

        elif action in _GUIDE_ACTIONS:
            return await _handle_get_guide(action, request, client, cfg)

        else:
            return JSONResponse({"error": f"Unknown action: {action}"}, status_code=400)

    except httpx.TimeoutException:
        return JSONResponse({"error": "Upstream server timeout"}, status_code=504)
    except Exception as e:
        logger.error(f"Merged API error: {e}")
        return JSONResponse({"error": hide_secrets(str(e))}, status_code=500)


# ------------------------------------------------------------------
# Internal helpers
# ------------------------------------------------------------------

_CONTENT_TYPE_MAP = {
    "get_live_categories": ("live", "live_categories"),
    "get_vod_categories": ("vod", "vod_categories"),
    "get_series_categories": ("series", "series_categories"),
}

_STREAM_ACTION_MAP = {
    "get_live_streams": ("live", "live_streams", "live_categories", "stream_id"),
    "get_vod_streams": ("vod", "vod_streams", "vod_categories", "stream_id"),
    "get_series": ("series", "series", "series_categories", "series_id"),
}


def _handle_get_categories(action: str, enabled_sources, cache: CacheService, cat_svc: CategoryService):
    ct, cache_key = _CONTENT_TYPE_MAP[action]
    result = []
    # Custom categories first
    custom_cats = cat_svc.get_custom_categories_for_content_type(ct)
    for cc in custom_cats:
        result.append({
            "category_id": cat_svc.custom_cat_id_to_numeric(cc["id"]),
            "category_name": cc["name"],
            "parent_id": 0,
        })
    for source in enabled_sources:
        source_id = source.get("id")
        number = source["number"]
        prefix = source.get("prefix", "")
        filters = source.get("filters", {}).get(ct, {}).get("groups", [])
        for cat in cache.get_cached(cache_key, source_id):
            cat_name = safe_get_category_name(cat)
            if should_include(cat_name, filters):
                display_name = f"{prefix}{cat_name}" if prefix else cat_name
                cat_copy = safe_copy_category(cat)
                cat_copy["category_name"] = display_name
                cat_copy["category_id"] = str(encode_virtual_id(number, safe_get_category_id(cat)))
                result.append(cat_copy)
    return result


def _handle_get_streams(action: str, request: Request, enabled_sources, cache: CacheService, cat_svc: CategoryService):
    ct, stream_key, cat_key, id_field = _STREAM_ACTION_MAP[action]
    requested_cat_id = request.query_params.get("category_id")
    result = []

    custom_cats = cat_svc.get_custom_categories_for_content_type(ct)
    custom_item_cats: dict[tuple, list] = {}
    for cc in custom_cats:
        cat_id_str = cat_svc.custom_cat_id_to_numeric(cc["id"])
        for item in cc.get("items", []):
            key = (item.get("source_id"), str(item.get("id")))
            custom_item_cats.setdefault(key, []).append(cat_id_str)

    for source in enabled_sources:
        source_id = source.get("id")
        number = source["number"]
        filters = source.get("filters", {})
        group_filters = filters.get(ct, {}).get("groups", [])
        channel_filters = filters.get(ct, {}).get("channels", [])
        categories = cache.get_cached(cat_key, source_id)
        cat_map = build_category_map(categories)
        allowed_category_ids = {
            cat_id
            for cat_id, group_name in cat_map.items()
            if should_include(group_name, group_filters)
        }
        include_unknown_group = should_include(UNKNOWN_GROUP, group_filters)

        # First pass: filter using slim dicts to find matching stream IDs
        matching_ids: list[str] = []
        matching_meta: dict[str, dict] = {}  # stream_id -> {virtual_cat_id, custom_cids, epg_prefix}
        for stream in cache.get_cached(stream_key, source_id):
            cat_id = str(stream.get("category_id", ""))
            stream_id_raw = str(stream.get(id_field, ""))

            group_allowed = (
                cat_id in allowed_category_ids
                if cat_id in cat_map
                else include_unknown_group
            )
            if group_allowed and channel_filters and not should_include(stream.get("name", ""), channel_filters):
                group_allowed = False

            if group_allowed:
                raw_category_id = stream.get("category_id") or 0
                virtual_cat_id = str(encode_virtual_id(number, raw_category_id))
                if requested_cat_id is None or requested_cat_id == virtual_cat_id:
                    matching_ids.append(stream_id_raw)
                    matching_meta[stream_id_raw] = {
                        "virtual_cat_id": virtual_cat_id,
                        "id_value": encode_virtual_id(number, stream.get(id_field, 0)),
                        "epg_prefix": True if ct == "live" else False,
                    }

            cids = custom_item_cats.get((source_id, stream_id_raw), [])
            for cid in cids:
                if requested_cat_id is None or requested_cat_id == cid:
                    if stream_id_raw not in matching_meta:
                        matching_ids.append(stream_id_raw)
                    matching_meta.setdefault(stream_id_raw, {})["custom_cids"] = matching_meta.get(stream_id_raw, {}).get("custom_cids", [])
                    matching_meta[stream_id_raw]["custom_cids"].append(cid)
                    matching_meta[stream_id_raw]["id_value"] = encode_virtual_id(number, stream.get(id_field, 0))

        # Fetch full data from SQLite in batch
        full_data = cache.get_streams_full_data_batch(ct, source_id, matching_ids)

        # Second pass: build result from full data
        seen: set[str] = set()
        for stream_id_raw in matching_ids:
            if stream_id_raw in seen:
                continue
            seen.add(stream_id_raw)
            stream = full_data.get(stream_id_raw)
            if not stream:
                continue
            meta = matching_meta.get(stream_id_raw, {})
            virtual_cat_id = meta.get("virtual_cat_id")
            id_value = meta.get("id_value", encode_virtual_id(number, stream.get(id_field, 0)))

            # Add for the main category
            if virtual_cat_id and (requested_cat_id is None or requested_cat_id == virtual_cat_id):
                stream_copy = stream.copy()
                stream_copy[id_field] = id_value
                stream_copy["category_id"] = virtual_cat_id
                stream_copy["category_ids"] = [int(virtual_cat_id)]
                if ct == "live":
                    epg_id = stream.get("epg_channel_id", "")
                    if epg_id:
                        stream_copy["epg_channel_id"] = f"{source_id}_{epg_id}".lower()
                result.append(stream_copy)

            # Add for custom categories
            for cid in meta.get("custom_cids", []):
                if requested_cat_id is None or requested_cat_id == cid:
                    stream_copy = stream.copy()
                    stream_copy[id_field] = id_value
                    stream_copy["category_id"] = cid
                    stream_copy["category_ids"] = [int(cid)]
                    if ct == "live":
                        epg_id = stream.get("epg_channel_id", "")
                        if epg_id:
                            stream_copy["epg_channel_id"] = f"{source_id}_{epg_id}".lower()
                    result.append(stream_copy)
    return result


async def _handle_get_series_info(request: Request, client, cfg: ConfigService):
    virtual_series_id = request.query_params.get("series_id", "")
    number, original_id = decode_virtual_id(virtual_series_id)
    source = cfg.get_source_by_number(number)
    if not source:
        return JSONResponse({"error": "Source not found"}, status_code=404)
    host = source["host"].rstrip("/")
    params = {"username": source["username"], "password": source["password"], "action": "get_series_info", "series_id": original_id}
    response = await client.get(f"{host}/player_api.php", params=params, timeout=60.0)
    if response.status_code == 200:
        data = response.json()
        if "episodes" in data:
            for season, episodes in data["episodes"].items():
                for ep in episodes:
                    if "id" in ep:
                        ep["id"] = encode_virtual_id(number, ep["id"])
        return data
    return Response(content=response.content, status_code=response.status_code, media_type="application/json")


async def _handle_get_vod_info(request: Request, client, cfg: ConfigService):
    virtual_vod_id = request.query_params.get("vod_id", "")
    number, original_id = decode_virtual_id(virtual_vod_id)
    source = cfg.get_source_by_number(number)
    if not source:
        return JSONResponse({"error": "Source not found"}, status_code=404)
    host = source["host"].rstrip("/")
    params = {"username": source["username"], "password": source["password"], "action": "get_vod_info", "vod_id": original_id}
    response = await client.get(f"{host}/player_api.php", params=params, timeout=60.0)
    if response.status_code == 200:
        data = response.json()
        # Some players build the address of the film from this answer.
        movie = data.get("movie_data") if isinstance(data, dict) else None
        if isinstance(movie, dict):
            for key in ("stream_id", "category_id"):
                if movie.get(key):
                    encoded = encode_virtual_id(number, movie[key])
                    movie[key] = str(encoded) if isinstance(movie[key], str) else encoded
        return data
    return Response(content=response.content, status_code=response.status_code, media_type="application/json")


async def _handle_get_guide(action: str, request: Request, client, cfg: ConfigService):
    """Relay the guide of one channel to the source it comes from."""
    number, original_id = decode_virtual_id(request.query_params.get("stream_id", ""))
    source = cfg.get_source_by_number(number)
    if not source:
        return JSONResponse({"error": "Source not found"}, status_code=404)
    host = source["host"].rstrip("/")
    params = {
        **request.query_params,
        "username": source["username"], "password": source["password"], "action": action, "stream_id": original_id,
    }
    response = await client.get(f"{host}/player_api.php", params=params, timeout=60.0)
    return relayed_answer(response, request.query_params, str(request.base_url).rstrip("/"))
