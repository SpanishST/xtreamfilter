"""Source management API routes."""
from __future__ import annotations

import copy
import json
import uuid

import httpx
from fastapi import APIRouter, Depends, Request
from fastapi.responses import JSONResponse

from app.dependencies import get_cache_service, get_category_service, get_config_service
from app.journal import journal
from app.services.cache_service import CacheService
from app.services.category_service import CategoryService
from app.services.config_service import ConfigService, public_source, route_problem
from app.services.http_client import ONE_CALL_HEADERS, network_problem

router = APIRouter(prefix="/api/sources", tags=["sources"])

_DEFAULT_FILTERS = {
    "live": {"groups": [], "channels": []},
    "vod": {"groups": [], "channels": []},
    "series": {"groups": [], "channels": []},
}


def _public_sources(cfg: ConfigService) -> list[dict]:
    return [public_source(source) for source in cfg.config.get("sources", [])]


@router.get("")
async def get_sources(cfg: ConfigService = Depends(get_config_service)):
    return {"sources": _public_sources(cfg)}


@router.post("")
async def add_source(request: Request, cfg: ConfigService = Depends(get_config_service)):
    data = await request.json()
    config = cfg.config
    problem = route_problem(str(data.get("route") or "").strip(), config.get("sources", []))
    if problem:
        return JSONResponse({"error": problem}, status_code=400)
    new_source = {
        "id": str(uuid.uuid4())[:8],
        "name": data.get("name", "New Source"),
        "host": data.get("host", ""),
        "username": data.get("username", ""),
        "password": data.get("password", ""),
        "enabled": data.get("enabled", True),
        "prefix": data.get("prefix", ""),
        "route": str(data.get("route") or "").strip(),
        "max_connections": int(data.get("max_connections", 1)),
        "filters": data.get("filters", copy.deepcopy(_DEFAULT_FILTERS)),
    }
    config.setdefault("sources", []).append(new_source)
    cfg.save()
    return {"status": "ok", "source": public_source(new_source), "sources": _public_sources(cfg)}


@router.post("/test")
async def test_source(request: Request, cfg: ConfigService = Depends(get_config_service)):
    """Test Xtream source credentials without triggering a cache refresh.

    Body: ``{host, username, password}``. With ``source_id``, an empty password
    stands for the one saved for that source.
    """
    answer = await _test_account(request, cfg)
    refused = isinstance(answer, JSONResponse)
    if not refused or answer.status_code != 400:  # 400: the form is not filled in yet
        text = json.loads(answer.body)["message"] if refused else answer["message"]
        level = "warning" if refused else "info"
        journal("settings", f"Source test {'failed' if refused else 'succeeded'}", {"answer": text}, level)
    return answer


async def _test_account(request: Request, cfg: ConfigService) -> dict | JSONResponse:
    """The answer to a test, an error being a ``JSONResponse``."""
    try:
        data = await request.json()
    except Exception:
        data = {}

    host = str(data.get("host", "") or "").strip().rstrip("/")
    username = str(data.get("username", "") or "").strip()
    password = str(data.get("password", "") or "")
    if not password and data.get("source_id"):
        saved = next((s for s in cfg.config.get("sources", []) if s.get("id") == data["source_id"]), {})
        password = str(saved.get("password", "") or "")

    if not host or not username or not password:
        return JSONResponse(
            status_code=400,
            content={"status": "error", "message": "Host, username and password are required"},
        )

    if not (host.startswith("http://") or host.startswith("https://")):
        return JSONResponse(
            status_code=400,
            content={"status": "error", "message": "Host must start with http:// or https://"},
        )

    url = f"{host}/player_api.php"
    params = {"username": username, "password": password}

    try:
        async with httpx.AsyncClient(
            timeout=httpx.Timeout(10.0),
            follow_redirects=True,
            headers=ONE_CALL_HEADERS,
        ) as client:
            resp = await client.get(url, params=params)
    except httpx.HTTPError as e:
        return JSONResponse(
            status_code=502,
            content={"status": "error", "message": f"Connection failed: {network_problem(e)}"},
        )

    if resp.status_code != 200:
        return JSONResponse(
            status_code=502,
            content={
                "status": "error",
                "message": f"Server returned HTTP {resp.status_code}",
            },
        )

    try:
        payload = resp.json()
    except Exception:
        return JSONResponse(
            status_code=502,
            content={"status": "error", "message": "Invalid JSON response from provider"},
        )

    user_info = payload.get("user_info") if isinstance(payload, dict) else None
    if not isinstance(user_info, dict):
        return JSONResponse(
            status_code=502,
            content={"status": "error", "message": "Provider returned no user_info"},
        )

    auth_ok = str(user_info.get("auth", "1")) not in ("0", "false", "False")
    status_str = str(user_info.get("status", "")).lower()
    if not auth_ok or status_str in ("banned", "disabled", "expired"):
        msg = user_info.get("message") or f"Authentication failed (status: {user_info.get('status', 'unknown')})"
        return JSONResponse(
            status_code=401,
            content={"status": "error", "message": msg, "user_info": user_info},
        )

    allowed = user_info.get("allowed_output_formats", [])
    if isinstance(allowed, str):
        allowed = [allowed]

    return {
        "status": "ok",
        "message": "Connection successful",
        "user_info": {
            "username": user_info.get("username"),
            "status": user_info.get("status"),
            "active_cons": user_info.get("active_cons"),
            "max_connections": user_info.get("max_connections"),
            "exp_date": user_info.get("exp_date"),
            "is_trial": user_info.get("is_trial"),
            "allowed_output_formats": allowed,
        },
        "server_info": payload.get("server_info") if isinstance(payload, dict) else None,
    }


@router.get("/{source_id}")
async def get_source(source_id: str, cfg: ConfigService = Depends(get_config_service)):
    for source in cfg.config.get("sources", []):
        if source.get("id") == source_id:
            return {"source": public_source(source)}
    return JSONResponse({"error": "Source not found"}, status_code=404)


@router.get("/{source_id}/info")
async def get_source_info(source_id: str, request: Request, cfg: ConfigService = Depends(get_config_service)):
    """Return live subscription details for a saved source.

    Calls the upstream Xtream ``player_api.php`` (no action) which returns
    ``user_info`` (status, expiry, trial flag, active/max connections,
    allowed output formats, created_at, message) and ``server_info``
    (timezone, server URL, ports, time_now, etc.).

    Skipped while a download is transferring: on single-connection providers
    this call would otherwise steal the stream's connection. The client-side
    cache is left untouched so the next poll retries.
    """
    gate = getattr(request.app.state, "provider_gate", None)
    if gate is not None and gate.is_transferring():
        return JSONResponse(
            status_code=200,
            content={"status": "skipped", "reason": "download in progress"},
        )

    source = cfg.get_source_by_id(source_id) if hasattr(cfg, "get_source_by_id") else None
    if source is None:
        for s in cfg.config.get("sources", []):
            if s.get("id") == source_id:
                source = s
                break
    if not source:
        return JSONResponse({"error": "Source not found"}, status_code=404)

    host = str(source.get("host", "") or "").strip().rstrip("/")
    username = str(source.get("username", "") or "").strip()
    password = str(source.get("password", "") or "")

    if not host or not username or not password:
        return JSONResponse(
            status_code=400,
            content={"status": "error", "message": "Source is missing host/username/password"},
        )

    url = f"{host}/player_api.php"
    params = {"username": username, "password": password}

    try:
        async with httpx.AsyncClient(
            timeout=httpx.Timeout(10.0),
            follow_redirects=True,
            headers=ONE_CALL_HEADERS,
        ) as client:
            resp = await client.get(url, params=params)
    except httpx.HTTPError as e:
        return JSONResponse(
            status_code=502,
            content={"status": "error", "message": f"Connection failed: {network_problem(e)}"},
        )

    if resp.status_code != 200:
        return JSONResponse(
            status_code=502,
            content={
                "status": "error",
                "message": f"Server returned HTTP {resp.status_code}",
            },
        )

    try:
        payload = resp.json()
    except Exception:
        return JSONResponse(
            status_code=502,
            content={"status": "error", "message": "Invalid JSON response from provider"},
        )

    user_info = payload.get("user_info") if isinstance(payload, dict) else None
    server_info = payload.get("server_info") if isinstance(payload, dict) else None

    if not isinstance(user_info, dict):
        return JSONResponse(
            status_code=502,
            content={"status": "error", "message": "Provider returned no user_info"},
        )

    allowed = user_info.get("allowed_output_formats", [])
    if isinstance(allowed, str):
        allowed = [allowed]
    user_info = {**user_info, "allowed_output_formats": allowed}
    # The provider repeats the password in its answer.
    user_info.pop("password", None)

    return {
        "status": "ok",
        "source_id": source_id,
        "source_name": source.get("name"),
        "user_info": user_info,
        "server_info": server_info if isinstance(server_info, dict) else {},
    }


@router.put("/{source_id}")
async def update_source(
    source_id: str,
    request: Request,
    cfg: ConfigService = Depends(get_config_service),
    cat_svc: CategoryService = Depends(get_category_service),
):
    data = await request.json()
    config = cfg.config
    for i, source in enumerate(config.get("sources", [])):
        if source.get("id") == source_id:
            if "route" in data:
                route = str(data["route"] or "").strip()
                problem = route_problem(route, config["sources"], source_id)
                if problem and route != source.get("route"):
                    return JSONResponse({"error": problem}, status_code=400)
                source["route"] = route
            for key in ("name", "host", "username", "enabled", "filters"):
                if key in data:
                    source[key] = data[key]
            # The API never shows the password: an empty one means "unchanged".
            if data.get("password"):
                source["password"] = data["password"]
            if "prefix" in data:
                source["prefix"] = data["prefix"] if data["prefix"] else ""
            if "max_connections" in data:
                source["max_connections"] = max(1, int(data["max_connections"]))
            config["sources"][i] = source
            cfg.save()
            if "filters" in data:
                await cat_svc.apply_source_filters()
            return {"status": "ok", "source": public_source(source), "sources": _public_sources(cfg)}
    return JSONResponse({"error": "Source not found"}, status_code=404)


@router.delete("/{source_id}")
async def delete_source(
    source_id: str,
    cfg: ConfigService = Depends(get_config_service),
    cache: CacheService = Depends(get_cache_service),
):
    config = cfg.config
    sources = config.get("sources", [])
    config["sources"] = [s for s in sources if s.get("id") != source_id]
    if len(config["sources"]) < len(sources):
        cfg.save()
        remaining_ids = {
            str(source.get("id"))
            for source in config["sources"]
            if source.get("id")
        }
        await cache.prune_sources_to_ids(remaining_ids)
        return {"status": "ok", "sources": _public_sources(cfg)}
    return JSONResponse({"error": "Source not found"}, status_code=404)


@router.get("/{source_id}/filters")
async def get_source_filters(source_id: str, cfg: ConfigService = Depends(get_config_service)):
    for source in cfg.config.get("sources", []):
        if source.get("id") == source_id:
            return {"filters": source.get("filters", {})}
    return JSONResponse({"error": "Source not found"}, status_code=404)


@router.post("/{source_id}/filters")
async def save_source_filters(
    source_id: str,
    request: Request,
    cfg: ConfigService = Depends(get_config_service),
    cat_svc: CategoryService = Depends(get_category_service),
):
    data = await request.json()
    config = cfg.config
    for i, source in enumerate(config.get("sources", [])):
        if source.get("id") == source_id:
            source["filters"] = data
            config["sources"][i] = source
            cfg.save()
            await cat_svc.apply_source_filters()
            return {"status": "ok", "filters": source["filters"]}
    return JSONResponse({"error": "Source not found"}, status_code=404)


@router.post("/{source_id}/filters/add")
async def add_source_filter(
    source_id: str,
    request: Request,
    cfg: ConfigService = Depends(get_config_service),
    cat_svc: CategoryService = Depends(get_category_service),
):
    data = await request.json()
    config = cfg.config
    category = data.get("category", "live")
    target = data.get("target", "groups")
    rule = {
        "type": data.get("type", "exclude"),
        "match": data.get("match", "contains"),
        "value": data.get("value", ""),
        "case_sensitive": data.get("case_sensitive", False),
    }
    for i, source in enumerate(config.get("sources", [])):
        if source.get("id") == source_id:
            source.setdefault("filters", copy.deepcopy(_DEFAULT_FILTERS))
            source["filters"].setdefault(category, {"groups": [], "channels": []})
            source["filters"][category].setdefault(target, [])
            source["filters"][category][target].append(rule)
            config["sources"][i] = source
            cfg.save()
            await cat_svc.apply_source_filters()
            return {"status": "ok", "filters": source["filters"]}
    return JSONResponse({"error": "Source not found"}, status_code=404)


@router.post("/{source_id}/filters/delete")
async def delete_source_filter(
    source_id: str,
    request: Request,
    cfg: ConfigService = Depends(get_config_service),
    cat_svc: CategoryService = Depends(get_category_service),
):
    data = await request.json()
    config = cfg.config
    category = data.get("category", "live")
    target = data.get("target", "groups")
    index = data.get("index", -1)
    for i, source in enumerate(config.get("sources", [])):
        if source.get("id") == source_id:
            if category in source.get("filters", {}) and target in source["filters"][category]:
                filter_list = source["filters"][category][target]
                if 0 <= index < len(filter_list):
                    filter_list.pop(index)
                    config["sources"][i] = source
                    cfg.save()
            await cat_svc.apply_source_filters()
            return {"status": "ok", "filters": source.get("filters", {})}
    return JSONResponse({"error": "Source not found"}, status_code=404)
