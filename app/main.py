"""XtreamFilter — modular FastAPI application.

The entire codebase is split into models, services, and route modules.
This file only wires everything together via the FastAPI lifespan.
"""

from __future__ import annotations

import asyncio
import logging
import os
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.staticfiles import StaticFiles

from app.access import AccountMiddleware
from app.background import delete_old_folders
from app.clock import convert_local_dates
from app.compression import TextGZipMiddleware
from app.database import DB_NAME, data_folder, init_db
from app.journal import JournalHandler, journal
from app.migrate import run_migration_if_needed
from app.redact import hide_secrets_in_logs
from app.routes import (
    auth_api,
    browse_api,
    cache_api,
    cart_api,
    category_api,
    config_api,
    database_api,
    epg,
    health,
    live_api,
    log_api,
    monitor_api,
    player_api,
    playlist,
    source_api,
    stream_proxy,
    ui,
    xtream_merged,
    xtream_source,
)
from app.services.auth_service import AuthService
from app.services.cache_service import CacheService
from app.services.cart_service import CartService
from app.services.category_service import CategoryService
from app.services.config_service import ConfigService
from app.services.database_maintenance_service import DatabaseMaintenanceService
from app.services.epg_service import EpgService
from app.services.http_client import HttpClientService
from app.services.jellyfin_service import JellyfinService
from app.services.log_service import LogService
from app.services.m3u_service import M3uService
from app.services.monitor_service import MonitorService
from app.services.notification_service import NotificationService
from app.services.provider_gate import ProviderGate
from app.services.telegram_bot_service import TelegramBotService
from app.services.title_details_service import TitleDetailsService
from app.services.tmdb_service import TmdbService
from app.services.webhook_service import WebhookService
from app.services.xtream_service import XtreamService

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
hide_secrets_in_logs()
logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Background refresh loop
# ---------------------------------------------------------------------------


async def background_refresh_loop(
    cache: CacheService,
    epg_svc: EpgService,
    cat: CategoryService | None = None,
) -> None:
    """Periodically refresh cache and EPG. The cache starts the monitoring itself.

    A refresh of the catalogue ends with the guide when it is due: only a guide
    that is late on its own is left to do here.
    """
    logger.info("Background refresh task started")
    await asyncio.sleep(10)

    while True:
        try:
            refreshed = False
            if not cache.is_cache_valid():
                logger.info("Cache expired, triggering refresh…")
                category_callback = cat.refresh_pattern_categories_async if cat else None
                if cache.start_refresh(on_cache_refreshed=category_callback):
                    refreshed = await cache.wait_for_refresh()
            else:
                logger.info(f"Cache still valid. Last refresh: {cache._api_cache.get('last_refresh', 'Never')}")

            if not refreshed and epg_svc.is_refresh_due():
                logger.info("EPG cache expired, triggering refresh…")
                asyncio.create_task(epg_svc.refresh_epg_cache())

            # Sleep until the cache is about to expire, not a full TTL from now.
            # This prevents worst-case 2×TTL drift when the loop checks just
            # before the cache expires and then sleeps a full TTL.
            ttl = cache.config_service.refresh_interval
            remaining = ttl - cache.get_cache_age()
            sleep_secs = max(30, remaining)
            logger.debug(f"Background loop sleeping {sleep_secs:.0f}s (remaining TTL: {remaining:.0f}s)")
            await asyncio.sleep(sleep_secs)

        except asyncio.CancelledError:
            logger.info("Background refresh task cancelled")
            break
        except Exception as exc:
            logger.error(f"Background refresh error: {exc}")
            await asyncio.sleep(60)


async def download_schedule_loop(cart: CartService) -> None:
    """Start the queue when its hours open, and after a restart."""
    logger.info("Download schedule loop started")
    await asyncio.sleep(30)  # Initial delay to let other services start

    while True:
        try:
            if cart.start_if_allowed():
                queued_count = len([i for i in cart.cart if i.get("status") == "queued"])
                journal("cart", f"Download queue started automatically: {queued_count} item(s)")
            await asyncio.sleep(60)
        except asyncio.CancelledError:
            logger.info("Download schedule loop cancelled")
            break
        except Exception as exc:
            logger.error(f"Download schedule loop error: {exc}")
            await asyncio.sleep(60)


# ---------------------------------------------------------------------------
# Lifespan
# ---------------------------------------------------------------------------


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Initialise all services, attach them to app.state, start background work."""
    # The web server may have set up its own handlers since the import.
    hide_secrets_in_logs()
    # By default, a small computer gets six threads: a few slow answers would take them all.
    asyncio.get_running_loop().set_default_executor(ThreadPoolExecutor(32, thread_name_prefix="work"))
    data_dir = data_folder()
    os.makedirs(data_dir, exist_ok=True)
    delete_old_folders(data_dir)

    # --- initialise SQLite DB (schema + JSON migration) ---
    db_path = os.path.join(data_dir, DB_NAME)
    init_db(db_path)

    # --- the journal first, so that it tells what goes wrong below ---
    cfg = ConfigService(data_dir)
    log_svc = LogService(db_path, cfg)
    journal_handler = JournalHandler(log_svc)
    logging.getLogger().addHandler(journal_handler)

    run_migration_if_needed(db_path, data_dir)
    convert_local_dates(db_path)

    # --- instantiate services (minimal init before yield) ---
    cfg.load()
    await log_svc.prune_old_logs()
    journal(
        "system",
        f"XtreamFilter {health.APP_VERSION} started",
        {"sources": len(cfg.get_sources()), "enabled_sources": len(cfg.get_enabled_sources())},
    )

    http = HttpClientService()

    notif = NotificationService(cfg, http)
    webhook_service = WebhookService(cfg, http, db_path)

    cache = CacheService(cfg, http, notif, webhook_service=webhook_service)
    database_maintenance = DatabaseMaintenanceService(cfg, cache)
    database_maintenance.recover_interrupted()

    epg_svc = EpgService(cfg, http, cache)
    xtream = XtreamService(cfg, cache, http)
    jellyfin = JellyfinService(cfg, http)
    tmdb = TmdbService(cfg, http)
    cat = CategoryService(cfg, cache, notif)
    cart = CartService(cfg, http, notif, xtream, jellyfin, webhook_service=webhook_service)
    monitor = MonitorService(cfg, cache, xtream, notif, cart)
    m3u = M3uService(cfg, cache)
    gate = ProviderGate()
    telegram_bot = TelegramBotService(cfg, cache, cart, monitor, cat)

    cache.log_service = log_svc
    cart.log_service = log_svc
    monitor.log_service = log_svc
    notif.log_service = log_svc

    # Bind the shared upstream gate: background fetches (cache/EPG/monitor)
    # defer to an active download stream, and download starts wait for
    # in-flight fetches — single-connection providers can't take both.
    cache.provider_gate = gate
    cart.provider_gate = gate
    epg_svc.provider_gate = gate
    cache.epg_service = epg_svc
    monitor.provider_gate = gate

    # --- attach to app.state for DI ---
    app.state.auth_service = AuthService(db_path)
    app.state.config_service = cfg
    app.state.http_client = http
    app.state.cache_service = cache
    app.state.database_maintenance_service = database_maintenance
    app.state.epg_service = epg_svc
    app.state.xtream_service = xtream
    app.state.notification_service = notif
    app.state.webhook_service = webhook_service
    app.state.jellyfin_service = jellyfin
    app.state.tmdb_service = tmdb
    app.state.title_details_service = TitleDetailsService(xtream, tmdb)
    app.state.category_service = cat
    app.state.cart_service = cart
    app.state.provider_gate = gate
    app.state.monitor_service = monitor
    app.state.m3u_service = m3u
    app.state.log_service = log_svc
    app.state.telegram_bot_service = telegram_bot

    # --- load cache BEFORE yield so is_cache_valid() sees correct state ---
    # This uses aiosqlite which runs on thread pool, doesn't block event loop
    await cache.load_cache_from_disk_async()
    await cache.load_browse_views()

    # --- load monitored series/movies AND cart BEFORE yield so API returns data immediately ---
    monitor.load_monitored()
    monitor.load_monitored_movies()
    cart.load_cart()
    cart.requeue_interrupted()
    cache.cart_service = cart  # bind so refresh can defer to active downloads
    cache.after_refresh = monitor.check_all
    cart.monitor_service = monitor  # bind for canonical name lookup during downloads

    # --- load EPG cache BEFORE yield so is_epg_cache_valid() sees correct state ---
    epg_svc.load_epg_cache_from_disk()

    # --- background tasks (start before yield so they run during app lifetime) ---
    bg_task = asyncio.create_task(background_refresh_loop(cache, epg_svc, cat))
    schedule_task = asyncio.create_task(download_schedule_loop(cart))
    webhook_task = asyncio.create_task(webhook_service.run())

    async def _start_telegram_bot() -> None:
        try:
            await telegram_bot.start()
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # pragma: no cover - defensive
            logger.error(f"Interactive Telegram bot failed to start: {exc}")

    bot_task = asyncio.create_task(_start_telegram_bot())

    # --- yield here so server can start accepting requests ASAP ---
    yield

    # --- shutdown ---
    await cache.cancel_refresh("Application shutdown")
    await cat.stop_updating(seconds=5)
    if preparing := cache.stop_preparing():
        await asyncio.wait([preparing])
    bg_task.cancel()
    for task in cache.after_refresh_tasks:
        task.cancel()
    schedule_task.cancel()
    await cart.shutdown()
    webhook_task.cancel()
    if not bot_task.done():
        try:
            await asyncio.wait_for(bot_task, timeout=20)
        except (TimeoutError, asyncio.CancelledError):
            bot_task.cancel()
            try:
                await bot_task
            except asyncio.CancelledError:
                pass
        except Exception as exc:
            logger.error(f"Interactive Telegram bot start task failed during shutdown: {exc}")
    await telegram_bot.stop()
    await notif.close()
    try:
        await bg_task
    except asyncio.CancelledError:
        pass
    try:
        await schedule_task
    except asyncio.CancelledError:
        pass
    try:
        await webhook_task
    except asyncio.CancelledError:
        pass
    await database_maintenance.shutdown()
    await http.close()
    journal("system", "XtreamFilter stopped")
    logging.getLogger().removeHandler(journal_handler)
    await asyncio.to_thread(log_svc.close)


# ---------------------------------------------------------------------------
# Create the FastAPI application
# ---------------------------------------------------------------------------

app = FastAPI(title="XtreamFilter", lifespan=lifespan)

# Only the person signed in reaches the API of the web UI.
app.add_middleware(AccountMiddleware)

# Compress API/HTML responses (browse payloads shrink ~4x over the network).
app.add_middleware(TextGZipMiddleware, minimum_size=1024)


# Middleware — ensure UTF-8 charset on JSON responses
@app.middleware("http")
async def add_utf8_charset(request: Request, call_next):
    try:
        response = await call_next(request)
    except Exception as exc:
        # The pattern of the address, not the address: that of a stream holds an account.
        path = getattr(request.scope.get("route"), "path", "an unknown address")
        journal(
            "system", f"Request failed: {request.method} {path}", {"error": f"{type(exc).__name__}: {exc}"}, "error"
        )
        raise
    ct = response.headers.get("content-type", "")
    if "application/json" in ct and "charset" not in ct:
        response.headers["content-type"] = "application/json; charset=utf-8"
    return response


# ---------------------------------------------------------------------------
# Register routers  (order matters: specific routes before catch-all)
# ---------------------------------------------------------------------------

app.include_router(ui.router)
app.include_router(health.router)
app.include_router(auth_api.router)
app.include_router(source_api.router)
app.include_router(config_api.router)
app.include_router(cache_api.router)
app.include_router(database_api.router)
app.include_router(cart_api.router)
app.include_router(monitor_api.router)
app.include_router(log_api.router)
app.include_router(live_api.router)
app.include_router(epg.router)
app.include_router(category_api.router)
app.include_router(browse_api.router)
app.include_router(player_api.router)
app.include_router(playlist.router)
app.include_router(xtream_merged.router)
app.include_router(stream_proxy.router)
# xtream_source has catch-all /{source_route}/… patterns — must be last
app.include_router(xtream_source.router)

# SPA static assets (built React frontend). Mounted after every router so it
# can never shadow API or source-catch-all routes; no-op when frontend/dist
# has not been built (UI routes then return a 503 build hint).
_spa_assets = os.path.join(ui.FRONTEND_DIST, "assets")
if os.path.isdir(_spa_assets):
    app.mount("/assets", StaticFiles(directory=_spa_assets), name="spa-assets")


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    import uvicorn

    uvicorn.run(app, host="0.0.0.0", port=5000, timeout_graceful_shutdown=5)
