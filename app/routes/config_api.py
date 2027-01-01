"""Configuration and options API routes."""
from __future__ import annotations

import asyncio
import contextlib
import copy
import os
import re

from fastapi import APIRouter, Depends, Query, Request
from fastapi.responses import JSONResponse

from app.dependencies import (
    get_cart_service,
    get_config_service,
    get_http_client,
    get_jellyfin_service,
    get_notification_service,
    get_tmdb_service,
    get_webhook_service,
)
from app.journal import journal
from app.models.config import ContentTypes, SetupPayload
from app.models.xtream import PLAYER_PROFILES
from app.services.cart_service import CartService
from app.services.config_service import ConfigService, resolve_download_destination
from app.services.http_client import HttpClientService
from app.services.jellyfin_service import JellyfinService
from app.services.notification_service import NotificationService
from app.services.tmdb_service import TmdbService
from app.services.webhook_service import WebhookService

router = APIRouter(tags=["config"])


# ---- Webhooks ----

@router.get("/api/config/webhooks")
async def get_webhooks(webhooks: WebhookService = Depends(get_webhook_service)):
    return {"endpoints": webhooks.list_endpoints()}


@router.post("/api/config/webhooks")
async def create_webhook(request: Request, webhooks: WebhookService = Depends(get_webhook_service)):
    try:
        endpoint = webhooks.save_endpoint(await request.json())
    except ValueError as exc:
        return JSONResponse(status_code=400, content={"status": "error", "message": str(exc)})
    return {"status": "ok", "endpoint": endpoint}


@router.put("/api/config/webhooks/{endpoint_id}")
async def update_webhook(
    endpoint_id: str,
    request: Request,
    webhooks: WebhookService = Depends(get_webhook_service),
):
    try:
        endpoint = webhooks.save_endpoint(await request.json(), endpoint_id=endpoint_id)
    except KeyError as exc:
        return JSONResponse(status_code=404, content={"status": "error", "message": str(exc).strip("'")})
    except ValueError as exc:
        return JSONResponse(status_code=400, content={"status": "error", "message": str(exc)})
    return {"status": "ok", "endpoint": endpoint}


@router.delete("/api/config/webhooks/{endpoint_id}")
async def delete_webhook(endpoint_id: str, webhooks: WebhookService = Depends(get_webhook_service)):
    if not webhooks.delete_endpoint(endpoint_id):
        return JSONResponse(status_code=404, content={"status": "error", "message": "Webhook endpoint not found"})
    return {"status": "ok"}


def _tell_test(what: str, ok: bool, answer: str) -> None:
    """Write the result of a test asked for in the settings."""
    outcome = "succeeded" if ok else "failed"
    journal("integrations", f"{what} test {outcome}", {"answer": answer}, "info" if ok else "warning")


async def _json_object(request: Request) -> dict:
    """The JSON object sent with a request, empty when there is none."""
    try:
        data = await request.json()
    except ValueError:
        return {}
    return data if isinstance(data, dict) else {}


@router.post("/api/config/webhooks/test")
@router.post("/api/config/webhooks/{endpoint_id}/test")
async def test_webhook(
    request: Request,
    endpoint_id: str | None = None,
    webhooks: WebhookService = Depends(get_webhook_service),
):
    """Send a test to the address given, or to the saved one when left out."""
    typed = await _json_object(request)
    try:
        result = await webhooks.send_test(endpoint_id, url=typed.get("url"), secret=typed.get("secret"))
    except KeyError as exc:
        return JSONResponse(status_code=404, content={"status": "error", "message": str(exc).strip("'")})
    except ValueError as exc:
        return JSONResponse(status_code=400, content={"status": "error", "message": str(exc)})
    name = next((hook["name"] for hook in webhooks.list_endpoints() if hook["id"] == endpoint_id), "not saved yet")
    _tell_test(f"Webhook ({name})", bool(result.get("ok")), result.get("message", ""))
    if not result.get("ok"):
        return JSONResponse(status_code=502, content={"status": "error", **result})
    return {"status": "ok", **result}


@router.get("/api/config/webhooks/deliveries")
def get_webhook_deliveries(
    limit: int = Query(50, ge=1, le=200),
    endpoint_id: str | None = Query(None),
    webhooks: WebhookService = Depends(get_webhook_service),
):
    return {"deliveries": webhooks.list_deliveries(limit=limit, endpoint_id=endpoint_id)}


# ---- Generic options ----

def _public_options(options: dict) -> dict:
    public = copy.deepcopy(options)
    for endpoint in public.get("webhooks", []) or []:
        if isinstance(endpoint, dict):
            endpoint.pop("secret", None)
    if isinstance(public.get("telegram"), dict):
        public["telegram"].pop("bot_token", None)
    if isinstance(public.get("jellyfin"), dict):
        public["jellyfin"].pop("api_key", None)
    if isinstance(public.get("tmdb"), dict):
        public["tmdb"].pop("api_key", None)
    return public


@router.get("/api/options")
async def get_options(cfg: ConfigService = Depends(get_config_service)):
    return _public_options(cfg.config.get("options", {}))


@router.post("/api/options")
async def update_options(request: Request, cfg: ConfigService = Depends(get_config_service)):
    data = await request.json()
    if "options" not in cfg.config:
        cfg.config["options"] = {}
    for key, value in data.items():
        cfg.config["options"][key] = value
    cfg.save()
    return {"status": "ok", "options": _public_options(cfg.config["options"])}


# ---- Setup (first-run wizard / Settings page) ----

@router.get("/api/setup")
async def get_setup(cfg: ConfigService = Depends(get_config_service)):
    """Return the legacy single-source Xtream credentials + content types."""
    xtream = cfg.config.get("xtream") or {}
    content_types = cfg.config.get("content_types") or {}
    return {
        "host": xtream.get("host", ""),
        "username": xtream.get("username", ""),
        "has_password": bool(xtream.get("password")),
        "content_types": {
            "live": bool(content_types.get("live", True)),
            "vod": bool(content_types.get("vod", True)),
            "series": bool(content_types.get("series", True)),
        },
    }


@router.put("/api/setup")
async def update_setup(payload: SetupPayload, cfg: ConfigService = Depends(get_config_service)):
    """Save Xtream credentials + content types; invalidates the API cache.

    Fields that are not sent keep their value.
    """
    config = cfg.config
    xtream = config.get("xtream")
    if not isinstance(xtream, dict):
        xtream = {}
        config["xtream"] = xtream
    for field in ("host", "username", "password"):
        if field in payload.model_fields_set:
            xtream[field] = getattr(payload, field).strip()
    config["content_types"] = {
        **ContentTypes().model_dump(),
        **(config.get("content_types") or {}),
        **payload.content_types.model_dump(exclude_unset=True),
    }
    cfg.save()

    cache_file = os.path.join(cfg.data_dir, "api_cache.json")
    if os.path.exists(cache_file):
        os.remove(cache_file)

    return {"status": "ok"}


# ---- Proxy streaming ----

@router.get("/api/options/proxy")
async def get_proxy_status(cfg: ConfigService = Depends(get_config_service)):
    return {"proxy_enabled": cfg.proxy_enabled}


@router.post("/api/options/proxy")
async def set_proxy_status(request: Request, cfg: ConfigService = Depends(get_config_service)):
    data = await request.json()
    if "options" not in cfg.config:
        cfg.config["options"] = {}
    cfg.config["options"]["proxy_streams"] = data.get("enabled", cfg.proxy_enabled)
    cfg.save()
    return {"status": "ok", "proxy_enabled": cfg.config["options"]["proxy_streams"]}


# ---- Refresh interval ----

@router.get("/api/options/refresh_interval")
async def get_refresh_interval_api(cfg: ConfigService = Depends(get_config_service)):
    return {"refresh_interval": cfg.refresh_interval}


@router.post("/api/options/refresh_interval")
async def set_refresh_interval_api(request: Request, cfg: ConfigService = Depends(get_config_service)):
    data = await request.json()
    if "options" not in cfg.config:
        cfg.config["options"] = {}
    interval = max(int(data.get("refresh_interval", cfg.refresh_interval)), 300)
    cfg.config["options"]["refresh_interval"] = interval
    # The cache must expire on the same schedule, otherwise intervals shorter
    # than cache_ttl never trigger and longer ones look overdue.
    cfg.config["options"]["cache_ttl"] = interval
    cfg.save()
    return {"status": "ok", "refresh_interval": interval}


# ---- Telegram ----

@router.get("/api/config/telegram")
async def get_telegram_config(cfg: ConfigService = Depends(get_config_service)):
    telegram_config = cfg.config.get("options", {}).get("telegram", {
        "enabled": False, "bot_token": "", "chat_id": ""
    })
    masked = telegram_config.copy()
    # The token is a credential: only a masked hint ever leaves the server.
    token = masked.pop("bot_token", "")
    if token:
        masked["bot_token_masked"] = f"***{token[-4:]}" if len(token) > 4 else "***"
    return masked


@router.post("/api/config/telegram")
async def update_telegram_config(request: Request, cfg: ConfigService = Depends(get_config_service)):
    data = await request.json()
    if "options" not in cfg.config:
        cfg.config["options"] = {}
    if "telegram" not in cfg.config["options"]:
        cfg.config["options"]["telegram"] = {"enabled": False, "bot_token": "", "chat_id": ""}
    tg = cfg.config["options"]["telegram"]
    if "enabled" in data:
        tg["enabled"] = data["enabled"]
    if "bot_token" in data:
        tg["bot_token"] = data["bot_token"]
    if "chat_id" in data:
        tg["chat_id"] = data["chat_id"]
    if "interactive_enabled" in data:
        tg["interactive_enabled"] = bool(data["interactive_enabled"])
    if "allowed_chat_ids" in data:
        tg["allowed_chat_ids"] = _parse_chat_id_list(data["allowed_chat_ids"])
    if "admin_chat_ids" in data:
        tg["admin_chat_ids"] = _parse_chat_id_list(data["admin_chat_ids"])
    cfg.save()
    # Restart the interactive bot so config changes apply without a restart.
    bot_service = getattr(request.app.state, "telegram_bot_service", None)
    if bot_service is not None:
        await bot_service.reload()
    return {"status": "ok", "message": "Telegram settings updated"}


def _parse_chat_id_list(value) -> list[str]:
    """Normalize a chat ID input (list or comma/newline/space separated string)."""
    if isinstance(value, str):
        items = re.split(r"[\s,]+", value)
    elif isinstance(value, list):
        items = [str(v) for v in value]
    else:
        items = []
    seen: list[str] = []
    for item in items:
        cleaned = str(item).strip()
        if cleaned and cleaned not in seen:
            seen.append(cleaned)
    return seen


@router.get("/api/config/telegram/bot/status")
async def telegram_bot_status(request: Request, cfg: ConfigService = Depends(get_config_service)):
    bot_service = getattr(request.app.state, "telegram_bot_service", None)
    if bot_service is None:
        return {"interactive_enabled": False, "running": False, "error": "Bot service unavailable"}
    return bot_service.get_status()


@router.post("/api/config/telegram/test")
async def test_telegram_notification(
    request: Request,
    cfg: ConfigService = Depends(get_config_service),
    http: HttpClientService = Depends(get_http_client),
):
    """Send a test with the token and chat given, or the saved ones when left out."""
    typed = await _json_object(request)
    saved = cfg.config.get("options", {}).get("telegram", {})
    bot_token = str(typed.get("bot_token") or "").strip() or saved.get("bot_token", "")
    chat_id = str(typed["chat_id"] or "").strip() if "chat_id" in typed else saved.get("chat_id", "")
    if not bot_token or not chat_id:
        return JSONResponse(status_code=400, content={"status": "error", "message": "Bot token and chat ID are required"})
    try:
        client = await http.get_client()
        url = f"https://api.telegram.org/bot{bot_token}/sendMessage"
        payload = {
            "chat_id": chat_id,
            "text": "🔔 <b>Test Notification</b>\n\nYour Telegram integration is working correctly!",
            "parse_mode": "HTML",
        }
        response = await client.post(url, json=payload)
        result = response.json()
        ok = response.status_code == 200 and bool(result.get("ok"))
        _tell_test("Telegram", ok, result.get("description") or f"HTTP {response.status_code}")
        if ok:
            return {"status": "ok", "message": "Test notification sent successfully"}
        return JSONResponse(status_code=400, content={"status": "error", "message": f"Telegram API error: {result.get('description', 'Unknown error')}"})
    except Exception as e:
        _tell_test("Telegram", False, str(e) or type(e).__name__)
        return JSONResponse(status_code=500, content={"status": "error", "message": f"Failed to send test: {e}"})


@router.post("/api/config/telegram/test-diff")
async def test_telegram_diff_notification(
    request: Request,
    notif: NotificationService = Depends(get_notification_service),
):
    try:
        body = await request.json()
    except Exception:
        body = {}

    single = body.get("single", False)
    album = body.get("album", False)

    if single:
        sample_items = [{"name": "Avatar: The Way of Water (2022) 4K HDR", "cover": "https://image.tmdb.org/t/p/w500/t6HIqrRAclMCA60NsSmeqe9RmNV.jpg"}]
        msg = "Test notification sent with 1 item (photo)"
    elif album:
        sample_items = [
            {"name": "Inception (2010)", "cover": "https://upload.wikimedia.org/wikipedia/en/2/2e/Inception_%282010%29_theatrical_poster.jpg"},
            {"name": "The Dark Knight (2008)", "cover": "https://upload.wikimedia.org/wikipedia/en/1/1c/The_Dark_Knight_%282008_film%29.jpg"},
            {"name": "Interstellar (2014)", "cover": "https://upload.wikimedia.org/wikipedia/en/b/bc/Interstellar_film_poster.jpg"},
        ]
        msg = "Test notification sent with 3 items (album with covers)"
    else:
        sample_items = [
            {"name": "Test Movie 1 - 4K HDR", "cover": ""},
            {"name": "Test Movie 2 - Dolby Vision", "cover": ""},
            {"name": "Test Series S01E01", "cover": ""},
        ]
        msg = "Test notification sent with 3 items (text list)"

    try:
        if await notif.send_category_notification("🧪 Test Category", sample_items):
            return {"status": "ok", "message": msg}
        return JSONResponse(
            status_code=502,
            content={
                "status": "error",
                "message": "Not sent: alerts are off, the same test left less than two minutes ago, "
                "or Telegram did not accept it (see the logs)",
            },
        )
    except Exception as e:
        return JSONResponse(status_code=500, content={"status": "error", "message": f"Failed to send: {e}"})


# ---- Jellyfin ----

@router.get("/api/config/jellyfin")
async def get_jellyfin_config(jellyfin: JellyfinService = Depends(get_jellyfin_service)):
    return jellyfin.get_masked_config()


@router.post("/api/config/jellyfin")
async def update_jellyfin_config(
    request: Request,
    cfg: ConfigService = Depends(get_config_service),
    jellyfin: JellyfinService = Depends(get_jellyfin_service),
):
    data = await request.json()
    if "options" not in cfg.config:
        cfg.config["options"] = {}

    current = cfg.get_jellyfin_config()
    updated = current.copy()

    if "enabled" in data:
        updated["enabled"] = bool(data["enabled"])
    if "trigger_file" in data:
        updated["trigger_file"] = bool(data["trigger_file"])
    if "trigger_queue" in data:
        updated["trigger_queue"] = bool(data["trigger_queue"])
    if "base_url" in data:
        normalized_url = jellyfin.normalize_base_url(data.get("base_url"))
        if normalized_url and not normalized_url.startswith(("http://", "https://")):
            return JSONResponse(status_code=400, content={"status": "error", "message": "Base URL must start with http:// or https://"})
        updated["base_url"] = normalized_url
    if "api_key" in data:
        api_key = str(data.get("api_key", "")).strip()
        if api_key:
            updated["api_key"] = api_key

    cfg.config["options"]["jellyfin"] = updated
    cfg.save()
    return {"status": "ok", "message": "Jellyfin settings updated"}


@router.post("/api/config/jellyfin/test")
async def test_jellyfin_connection(
    request: Request,
    jellyfin: JellyfinService = Depends(get_jellyfin_service),
):
    try:
        data = await request.json()
    except Exception:
        data = {}

    base_url = data.get("base_url") if "base_url" in data else None
    api_key = data.get("api_key")
    if isinstance(api_key, str) and not api_key.strip():
        api_key = None

    result = await jellyfin.test_connection(base_url=base_url, api_key=api_key)
    _tell_test("Jellyfin", bool(result.get("ok")), result.get("message", ""))
    if result.get("ok"):
        return {
            "status": "ok",
            "message": result["message"],
            "server_name": result.get("server_name"),
            "version": result.get("version"),
        }
    return JSONResponse(
        status_code=result.get("status_code", 500),
        content={"status": "error", "message": result.get("message", "Jellyfin test failed")},
    )


# ---- TMDB ----

@router.get("/api/config/tmdb")
async def get_tmdb_config(tmdb: TmdbService = Depends(get_tmdb_service)):
    return tmdb.get_masked_config()


@router.post("/api/config/tmdb")
async def update_tmdb_config(request: Request, cfg: ConfigService = Depends(get_config_service)):
    """Save the settings of TMDB. Without a key, the saved one stays."""
    data = await _json_object(request)
    updated = cfg.get_tmdb_config()
    if "enabled" in data:
        updated["enabled"] = bool(data["enabled"])
    if api_key := str(data.get("api_key") or "").strip():
        updated["api_key"] = api_key
    if updated["enabled"] and not updated["api_key"]:
        return JSONResponse(status_code=400, content={"status": "error", "message": "TMDB needs an API key"})
    cfg.config.setdefault("options", {})["tmdb"] = updated
    cfg.save()
    return {"status": "ok", "message": "TMDB settings updated"}


@router.post("/api/config/tmdb/test")
async def test_tmdb_connection(request: Request, tmdb: TmdbService = Depends(get_tmdb_service)):
    data = await _json_object(request)
    result = await tmdb.test_connection(str(data.get("api_key") or ""))
    _tell_test("TMDB", result["ok"], result["message"])
    if result["ok"]:
        return {"status": "ok", "message": result["message"]}
    return JSONResponse(status_code=result["status_code"], content={"status": "error", "message": result["message"]})


# ---- Download paths ----

@router.get("/api/options/download_destinations")
async def get_download_destinations_api(cfg: ConfigService = Depends(get_config_service)):
    return {
        "download_path": cfg.download_path,
        **cfg.get_download_destinations(),
    }


@router.post("/api/options/download_destinations")
async def set_download_destinations_api(request: Request, cfg: ConfigService = Depends(get_config_service)):
    data = await request.json()
    updates = {
        "movie": data.get("movie_destination") if "movie_destination" in data else None,
        "series": data.get("series_destination") if "series_destination" in data else None,
    }
    normalized: dict[str, str] = {}
    for content_type, value in updates.items():
        if value is None:
            continue
        try:
            normalized[content_type], _ = resolve_download_destination(cfg.download_path, value)
        except (TypeError, ValueError) as exc:
            return JSONResponse(status_code=400, content={"error": str(exc)})

    if "options" not in cfg.config:
        cfg.config["options"] = {}
    if "movie" in normalized:
        cfg.config["options"]["download_movie_destination"] = normalized["movie"]
    if "series" in normalized:
        cfg.config["options"]["download_series_destination"] = normalized["series"]
    cfg.save()
    return {"status": "ok", **cfg.get_download_destinations()}


@router.get("/api/options/download_folders")
async def list_download_folders_api(
    path: str = Query("", max_length=1000),
    cfg: ConfigService = Depends(get_config_service),
):
    try:
        normalized, target = resolve_download_destination(cfg.download_path, path)
    except (TypeError, ValueError) as exc:
        return JSONResponse(status_code=400, content={"error": str(exc)})
    if not os.path.isdir(target):
        return JSONResponse(status_code=404, content={"error": "Folder does not exist"})

    folders = []
    try:
        entries = sorted(os.scandir(target), key=lambda entry: entry.name.casefold())
        for entry in entries:
            if entry.name.startswith(".") or not entry.is_dir(follow_symlinks=False):
                continue
            child_path = f"{normalized}/{entry.name}" if normalized else entry.name
            try:
                _, child_target = resolve_download_destination(cfg.download_path, child_path)
            except ValueError:
                continue
            folders.append({
                "name": entry.name,
                "path": child_path,
                "writable": os.access(child_target, os.W_OK),
            })
    except OSError as exc:
        return JSONResponse(status_code=400, content={"error": f"Cannot read folder: {exc}"})

    return {
        "path": normalized,
        "folders": folders,
        "writable": os.access(target, os.W_OK),
    }


@router.post("/api/options/download_folders")
async def create_download_folder_api(request: Request, cfg: ConfigService = Depends(get_config_service)):
    data = await request.json()
    try:
        _, target = resolve_download_destination(cfg.download_path, data.get("path", ""))
        is_new = not os.path.isdir(target)
        os.makedirs(target, exist_ok=True)
    except (TypeError, ValueError) as exc:
        return JSONResponse(status_code=400, content={"error": str(exc)})
    except OSError as exc:
        return JSONResponse(status_code=400, content={"error": f"Cannot create folder: {exc}"})
    relative_path = (
        os.path.relpath(target, os.path.realpath(cfg.download_path)).replace(os.sep, "/")
        if target != os.path.realpath(cfg.download_path)
        else ""
    )
    if is_new:
        journal("settings", f"Download folder created: {relative_path}")
    return {"status": "ok", "path": relative_path}

@router.get("/api/options/download_path")
async def get_download_path_api(cfg: ConfigService = Depends(get_config_service)):
    return {"download_path": cfg.download_path}


@router.post("/api/options/download_path")
async def set_download_path_api(request: Request, cfg: ConfigService = Depends(get_config_service)):
    data = await request.json()
    path = str(data.get("download_path") or "").strip()
    if not path:
        return JSONResponse(status_code=400, content={"error": "Path cannot be empty"})
    try:
        os.makedirs(path, exist_ok=True)
    except OSError as e:
        return JSONResponse(status_code=400, content={"error": f"Invalid path: {e}"})
    if "options" not in cfg.config:
        cfg.config["options"] = {}
    cfg.config["options"]["download_path"] = path
    cfg.save()
    return {"status": "ok", "download_path": path}


@router.get("/api/options/download_temp_path")
async def get_download_temp_path_api(cfg: ConfigService = Depends(get_config_service)):
    return {"download_temp_path": cfg.download_temp_path}


@router.post("/api/options/download_temp_path")
async def set_download_temp_path_api(request: Request, cfg: ConfigService = Depends(get_config_service)):
    data = await request.json()
    path = str(data.get("download_temp_path") or "").strip()
    if not path:
        return JSONResponse(status_code=400, content={"error": "Path cannot be empty"})
    try:
        os.makedirs(path, exist_ok=True)
    except OSError as e:
        return JSONResponse(status_code=400, content={"error": f"Invalid path: {e}"})
    if "options" not in cfg.config:
        cfg.config["options"] = {}
    cfg.config["options"]["download_temp_path"] = path
    cfg.save()
    return {"status": "ok", "download_temp_path": path}


@router.post("/api/options/test_path")
async def test_path_write(request: Request):
    """Try to write in a folder. One that does not exist is not left behind."""
    data = await request.json()
    path = data.get("path", "").strip()
    if not path:
        return JSONResponse(status_code=400, content={"error": "Path cannot be empty"})
    missing: list[str] = []
    folder = os.path.abspath(path)
    while not os.path.exists(folder) and os.path.dirname(folder) != folder:
        missing.append(folder)
        folder = os.path.dirname(folder)
    try:
        return await asyncio.to_thread(_try_folder, path, bool(missing))
    finally:
        for folder in missing:
            with contextlib.suppress(OSError):
                os.rmdir(folder)


def _try_folder(path: str, is_new: bool) -> dict | JSONResponse:
    try:
        os.makedirs(path, exist_ok=True)
    except OSError as e:
        return JSONResponse(status_code=400, content={"error": f"Cannot create directory: {e}", "writable": False})
    if not os.path.isdir(path):
        return JSONResponse(status_code=400, content={"error": f"Path is not a directory: {path}", "writable": False})
    test_file = os.path.join(path, ".write_test_xtreamfilter")
    try:
        with open(test_file, "w") as f:
            f.write("write test")
        with open(test_file, "r") as f:
            content = f.read()
        if content != "write test":
            return JSONResponse(status_code=500, content={"error": "Write verification failed", "writable": False})
        os.remove(test_file)
    except PermissionError as e:
        return JSONResponse(status_code=403, content={"error": f"Permission denied: {e}", "writable": False})
    except OSError as e:
        return JSONResponse(status_code=500, content={"error": f"Write test failed: {e}", "writable": False})
    try:
        stat = os.statvfs(path)
        free_gb = (stat.f_bavail * stat.f_frsize) / (1024 ** 3)
        space = f", {free_gb:.1f} GB free"
    except Exception:
        space = ""
    msg = f"New folder, it can be created{space}" if is_new else f"Writable{space}"
    return {"writable": True, "message": msg, "exists": not is_new}


# ---- Download throttle ----

@router.get("/api/options/download_throttle")
async def get_download_throttle_api(cfg: ConfigService = Depends(get_config_service)):
    return cfg.download_throttle


@router.post("/api/options/download_throttle")
async def set_download_throttle_api(request: Request, cfg: ConfigService = Depends(get_config_service)):
    """Change the settings that are sent; the others keep their value."""
    data = await request.json()
    changes: dict[str, int | str] = {}
    try:
        for field in ("bandwidth_limit", "pause_interval", "pause_duration", "burst_reconnect"):
            if field in data:
                changes[f"download_{field}"] = max(0, int(data[field]))
    except (ValueError, TypeError):
        return JSONResponse(status_code=400, content={"error": "Invalid numeric values"})
    if "player_profile" in data:
        profile = data["player_profile"]
        changes["download_player_profile"] = profile if profile in PLAYER_PROFILES else "tivimate"
    cfg.config.setdefault("options", {}).update(changes)
    cfg.save()
    return {"status": "ok", **cfg.download_throttle}


@router.get("/api/options/player_profiles")
async def get_player_profiles_api():
    return {k: {"name": v["name"], "user_agent": v["headers"]["User-Agent"]} for k, v in PLAYER_PROFILES.items()}


# ---- Download notifications ----

_NOTIFICATION_OPTIONS = {
    "notify_file": "download_notify_file",
    "notify_queue": "download_notify_queue",
    "clear_on_queue_complete": "download_clear_on_queue_complete",
}


def _download_notifications(cfg: ConfigService) -> dict:
    opts = cfg.config.get("options", {})
    tg = opts.get("telegram", {})
    return {
        "telegram_configured": bool(tg.get("enabled") and tg.get("bot_token") and tg.get("chat_id")),
        **{field: opts.get(key, False) for field, key in _NOTIFICATION_OPTIONS.items()},
    }


@router.get("/api/options/download_notifications")
async def get_download_notifications_api(cfg: ConfigService = Depends(get_config_service)):
    return _download_notifications(cfg)


@router.post("/api/options/download_notifications")
async def set_download_notifications_api(request: Request, cfg: ConfigService = Depends(get_config_service)):
    """Change the settings that are sent; the others keep their value."""
    data = await request.json()
    options = cfg.config.setdefault("options", {})
    for field, key in _NOTIFICATION_OPTIONS.items():
        if field in data:
            options[key] = bool(data[field])
    cfg.save()
    return {"status": "ok", **_download_notifications(cfg)}


# ---- Download schedule ----

VALID_DAYS = ("monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday")


@router.get("/api/options/download_schedule")
async def get_download_schedule_api(cfg: ConfigService = Depends(get_config_service)):
    return cfg.download_schedule


@router.post("/api/options/download_schedule")
async def set_download_schedule_api(
    request: Request,
    cfg: ConfigService = Depends(get_config_service),
    cart: CartService = Depends(get_cart_service),
):
    data = await request.json()
    if "options" not in cfg.config:
        cfg.config["options"] = {}
    schedule = cfg.config["options"].get("download_schedule", {})
    if "enabled" in data:
        schedule["enabled"] = bool(data["enabled"])
    for day in VALID_DAYS:
        if day in data:
            day_data = data[day]
            if day not in schedule:
                schedule[day] = {"enabled": False, "start": "01:00", "end": "07:00"}
            if "enabled" in day_data:
                schedule[day]["enabled"] = bool(day_data["enabled"])
            if "start" in day_data:
                schedule[day]["start"] = str(day_data["start"]).strip()[:5]
            if "end" in day_data:
                schedule[day]["end"] = str(day_data["end"]).strip()[:5]
    cfg.config["options"]["download_schedule"] = schedule
    cfg.save()
    cart.start_if_allowed()
    return {"status": "ok", "schedule": schedule}
