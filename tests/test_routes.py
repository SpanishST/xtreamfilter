"""Integration tests — hit actual FastAPI routes via Starlette TestClient."""

import asyncio
import json
import os

import pytest
from starlette.testclient import TestClient

from app.database import DB_NAME, db_connect, init_db
from app.services.cache_service import CacheService
from app.services.cart_service import CartService
from app.services.category_service import CategoryService
from app.services.config_service import ConfigService
from app.services.epg_service import EpgService
from app.services.http_client import HttpClientService
from app.services.jellyfin_service import JellyfinService
from app.services.m3u_service import M3uService
from app.services.monitor_service import MonitorService
from app.services.notification_service import NotificationService
from app.services.webhook_service import WebhookService
from app.services.xtream_service import XtreamService


def _build_app(data_dir: str):
    """Build a fully-wired FastAPI app pointing at *data_dir*."""
    from fastapi import FastAPI, Request

    from app.routes import (
        browse_api,
        cache_api,
        cart_api,
        category_api,
        config_api,
        epg,
        filter_api,
        health,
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
    from app.services.log_service import LogService

    cfg = ConfigService(data_dir)
    cfg.load()
    init_db(os.path.join(data_dir, DB_NAME))
    http = HttpClientService()
    notif = NotificationService(cfg, http)
    webhook_service = WebhookService(cfg, http, os.path.join(data_dir, DB_NAME))
    cache = CacheService(cfg, http, notif, webhook_service=webhook_service)
    epg_svc = EpgService(cfg, http, cache)
    xtream = XtreamService(cfg, cache, http)
    jellyfin = JellyfinService(cfg, http)
    cat = CategoryService(cfg, cache, notif)
    cart = CartService(cfg, http, notif, xtream, jellyfin, webhook_service=webhook_service)
    monitor = MonitorService(cfg, cache, xtream, notif, cart)
    m3u = M3uService(cfg, cache)
    log_svc = LogService(os.path.join(data_dir, DB_NAME), cfg)

    cache.log_service = log_svc
    cart.log_service = log_svc
    monitor.log_service = log_svc
    notif.log_service = log_svc

    app = FastAPI()

    # Attach state for DI
    app.state.config_service = cfg
    app.state.http_client = http
    app.state.cache_service = cache
    app.state.epg_service = epg_svc
    app.state.xtream_service = xtream
    app.state.notification_service = notif
    app.state.webhook_service = webhook_service
    app.state.jellyfin_service = jellyfin
    app.state.category_service = cat
    app.state.cart_service = cart
    app.state.monitor_service = monitor
    app.state.m3u_service = m3u
    app.state.log_service = log_svc

    # UTF-8 charset middleware
    @app.middleware("http")
    async def add_utf8_charset(request: Request, call_next):
        response = await call_next(request)
        ct = response.headers.get("content-type", "")
        if "application/json" in ct and "charset" not in ct:
            response.headers["content-type"] = "application/json; charset=utf-8"
        return response

    for r in (
        ui, health, filter_api, source_api, config_api,
        cache_api, cart_api, monitor_api, log_api, epg, category_api,
        browse_api, player_api, playlist, xtream_merged, stream_proxy, xtream_source,
    ):
        app.include_router(r.router)

    return app


@pytest.fixture()
def data_dir(tmp_path):
    """Create a temporary data directory with a minimal config."""
    config = {
        "sources": [],
        "filters": {
            "live": {"groups": [], "channels": []},
            "vod": {"groups": [], "channels": []},
            "series": {"groups": [], "channels": []},
        },
        "content_types": {"live": True, "vod": True, "series": True},
        "options": {},
    }
    (tmp_path / "config.json").write_text(json.dumps(config))
    return str(tmp_path)


@pytest.fixture()
def client(data_dir):
    app = _build_app(data_dir)
    with TestClient(app) as c:
        yield c


# -------------------------------------------------------------------
# Health / Version
# -------------------------------------------------------------------

def test_health(client):
    r = client.get("/health")
    assert r.status_code == 200
    assert r.json()["status"] == "ok"


def test_preview_without_sources(client):
    r = client.get("/preview")
    assert r.status_code == 200
    assert r.json() == {"stats": "# Error: No sources configured", "sample_channels": []}


def test_version(client):
    r = client.get("/api/version")
    assert r.status_code == 200
    data = r.json()
    assert "current" in data


# -------------------------------------------------------------------
# Options / Config API
# -------------------------------------------------------------------

def test_options_get(client):
    r = client.get("/api/options")
    assert r.status_code == 200


def test_webhook_configuration_api_masks_secrets_and_supports_crud(client):
    response = client.post(
        "/api/config/webhooks",
        json={
            "name": "Automation",
            "url": "https://example.test/events",
            "secret": "top-secret",
            "events": ["cache.refresh.started", "download.item.completed"],
        },
    )
    assert response.status_code == 200
    endpoint = response.json()["endpoint"]
    endpoint_id = endpoint["id"]
    assert endpoint["secret_configured"] is True
    assert "secret" not in endpoint

    response = client.get("/api/options")
    assert response.status_code == 200
    assert "secret" not in response.json()["webhooks"][0]

    response = client.put(
        f"/api/config/webhooks/{endpoint_id}",
        json={"name": "Automation v2", "url": "https://example.test/new", "events": ["cache.refresh.failed"]},
    )
    assert response.status_code == 200
    assert response.json()["endpoint"]["secret_configured"] is True

    response = client.get("/api/config/webhooks")
    assert response.json()["endpoints"][0]["name"] == "Automation v2"

    response = client.delete(f"/api/config/webhooks/{endpoint_id}")
    assert response.status_code == 200
    assert client.get("/api/config/webhooks").json()["endpoints"] == []


def test_download_destinations_are_root_scoped_and_persisted(client, tmp_path):
    cfg = client.app.state.config_service
    library_root = tmp_path / "library"
    library_root.mkdir()
    cfg.config["options"]["download_path"] = str(library_root)
    cfg.save()

    response = client.get("/api/options/download_destinations")
    assert response.status_code == 200
    assert response.json()["movie"] == "Films"
    assert response.json()["series"] == "Series"

    response = client.post(
        "/api/options/download_destinations",
        json={"movie_destination": "Movies", "series_destination": "Television/Series"},
    )
    assert response.status_code == 200
    assert response.json()["movie"] == "Movies"
    assert response.json()["series"] == "Television/Series"

    (library_root / "Movies").mkdir()
    response = client.get("/api/options/download_folders")
    assert response.status_code == 200
    assert response.json()["folders"][0]["path"] == "Movies"

    response = client.post("/api/options/download_folders", json={"path": "Kids/Movies"})
    assert response.status_code == 200
    assert response.json()["path"] == "Kids/Movies"
    assert (library_root / "Kids" / "Movies").is_dir()

    assert client.get("/api/options/download_folders", params={"path": "../outside"}).status_code == 400
    assert client.post(
        "/api/options/download_destinations",
        json={"movie_destination": "/outside"},
    ).status_code == 400


def test_cart_items_capture_and_update_destination(client, tmp_path):
    cfg = client.app.state.config_service
    library_root = tmp_path / "library"
    library_root.mkdir()
    cfg.config["options"]["download_path"] = str(library_root)
    cfg.config["options"]["download_movie_destination"] = "Movies"
    cfg.save()

    response = client.post(
        "/api/cart",
        json={
            "source_id": "source-1",
            "stream_id": "movie-1",
            "content_type": "vod",
            "name": "Test Movie",
            "container_extension": "mp4",
        },
    )
    assert response.status_code == 200
    item = response.json()["items"][0]
    assert item["destination"] == "Movies"

    cart = client.app.state.cart_service
    assert cart.build_download_filepath(item) == str(library_root / "Movies" / "Test Movie" / "Test Movie.mp4")

    series_item = {
        "content_type": "series",
        "destination": "Television/Series",
        "name": "Pilot",
        "series_name": "Test Show",
        "season": "1",
        "episode_num": 1,
        "episode_title": "Pilot",
        "container_extension": "mkv",
    }
    assert cart.build_download_filepath(series_item) == str(
        library_root / "Television" / "Series" / "Test Show" / "S01" / "Test Show S01E01.mkv"
    )

    response = client.patch(
        f"/api/cart/{item['id']}/destination",
        json={"destination": "Kids/Movies"},
    )
    assert response.status_code == 200
    assert response.json()["item"]["destination"] == "Kids/Movies"
    assert cart.build_download_filepath(response.json()["item"]) == str(
        library_root / "Kids" / "Movies" / "Test Movie" / "Test Movie.mp4"
    )
    cart.load_cart()
    assert cart._download_cart[0]["destination"] == "Kids/Movies"

    cart._download_cart[0]["status"] = "downloading"
    assert client.patch(
        f"/api/cart/{item['id']}/destination",
        json={"destination": "Other"},
    ).status_code == 400


def test_options_proxy_toggle(client):
    r = client.post("/api/options/proxy", json={"enabled": False})
    assert r.status_code == 200
    assert r.json()["proxy_enabled"] is False

    r = client.get("/api/options/proxy")
    assert r.json()["proxy_enabled"] is False


def test_refresh_interval(client):
    r = client.post("/api/options/refresh_interval", json={"refresh_interval": 100})
    assert r.status_code == 200
    # Minimum is 300
    assert r.json()["refresh_interval"] >= 300


def test_jellyfin_config_masks_api_key(client):
    r = client.post(
        "/api/config/jellyfin",
        json={
            "enabled": True,
            "base_url": "http://jellyfin.local:8096/",
            "api_key": "secret1234",
            "trigger_file": True,
            "trigger_queue": True,
        },
    )
    assert r.status_code == 200

    r = client.get("/api/config/jellyfin")
    assert r.status_code == 200
    data = r.json()
    assert data["enabled"] is True
    assert data["base_url"] == "http://jellyfin.local:8096"
    assert data["api_key"] == ""
    assert data["api_key_masked"] == "***1234"


def test_jellyfin_config_preserves_existing_api_key(client):
    client.post(
        "/api/config/jellyfin",
        json={
            "enabled": True,
            "base_url": "http://jellyfin.local:8096",
            "api_key": "persist-me-1234",
            "trigger_file": True,
        },
    )

    r = client.post(
        "/api/config/jellyfin",
        json={
            "base_url": "http://other.local:8096/",
            "api_key": "",
            "trigger_queue": True,
        },
    )
    assert r.status_code == 200

    saved = client.app.state.config_service.get_jellyfin_config()
    assert saved["base_url"] == "http://other.local:8096"
    assert saved["api_key"] == "persist-me-1234"
    assert saved["trigger_file"] is True
    assert saved["trigger_queue"] is True


def test_jellyfin_test_route_success(client, monkeypatch):
    calls = {}

    async def fake_test_connection(base_url=None, api_key=None):
        calls["base_url"] = base_url
        calls["api_key"] = api_key
        return {
            "ok": True,
            "message": "Connected to Testfin (10.10.0)",
            "status_code": 200,
            "server_name": "Testfin",
            "version": "10.10.0",
        }

    monkeypatch.setattr(client.app.state.jellyfin_service, "test_connection", fake_test_connection)

    r = client.post(
        "/api/config/jellyfin/test",
        json={"base_url": "http://jellyfin.local:8096", "api_key": "secret"},
    )
    assert r.status_code == 200
    assert r.json()["status"] == "ok"
    assert calls == {"base_url": "http://jellyfin.local:8096", "api_key": "secret"}


def test_jellyfin_test_route_propagates_errors(client, monkeypatch):
    async def fake_test_connection(base_url=None, api_key=None):
        return {
            "ok": False,
            "message": "Jellyfin rejected the API key",
            "status_code": 401,
        }

    monkeypatch.setattr(client.app.state.jellyfin_service, "test_connection", fake_test_connection)

    r = client.post("/api/config/jellyfin/test", json={"base_url": "http://jellyfin.local:8096"})
    assert r.status_code == 401
    assert r.json()["message"] == "Jellyfin rejected the API key"


def test_finalize_completed_download_triggers_jellyfin_file(client, monkeypatch):
    cart = client.app.state.cart_service
    calls = {"write": None, "embed": None, "notify": None, "triggers": []}

    async def fake_write_metadata(item, file_path):
        calls["write"] = file_path

    async def fake_embed_metadata(item, file_path):
        calls["embed"] = file_path

    async def fake_file_notification(item):
        calls["notify"] = item["id"]

    async def fake_refresh(trigger):
        calls["triggers"].append(trigger)
        return {"ok": True, "triggered": True, "skipped": False}

    monkeypatch.setattr(cart, "_write_metadata", fake_write_metadata)
    monkeypatch.setattr(cart, "_embed_container_metadata", fake_embed_metadata)
    monkeypatch.setattr(cart.notification_service, "send_download_file_notification", fake_file_notification)
    monkeypatch.setattr(cart.jellyfin_service, "trigger_library_refresh", fake_refresh)

    item = {
        "id": "item-1",
        "status": "completed",
        "file_path": "/tmp/test-file.mkv",
    }

    asyncio.run(cart._finalize_completed_download(item))

    assert calls["write"] == "/tmp/test-file.mkv"
    assert calls["embed"] == "/tmp/test-file.mkv"
    assert calls["notify"] == "item-1"
    assert calls["triggers"] == ["file"]


def test_move_route_reuses_finalize_completed_download(client, monkeypatch):
    cart = client.app.state.cart_service
    download_dir = os.path.join(client.app.state.config_service.data_dir, "downloads")
    temp_dir = os.path.join(client.app.state.config_service.data_dir, "tmp")
    os.makedirs(temp_dir, exist_ok=True)

    client.app.state.config_service.config.setdefault("options", {})
    client.app.state.config_service.config["options"]["download_path"] = download_dir
    client.app.state.config_service.save()

    temp_path = os.path.join(temp_dir, "movie.tmp")
    with open(temp_path, "wb") as f:
        f.write(b"123456")

    item = {
        "id": "move-1",
        "stream_id": "stream-1",
        "source_id": "",
        "content_type": "vod",
        "name": "Recovered Movie",
        "series_name": None,
        "series_id": None,
        "season": None,
        "episode_num": None,
        "episode_title": None,
        "icon": "",
        "group": "",
        "container_extension": "mp4",
        "added_at": "2026-01-01T00:00:00",
        "status": "move_failed",
        "progress": 0,
        "error": "move failed",
        "file_path": None,
        "file_size": None,
        "temp_path": temp_path,
    }
    cart._download_cart = [item]
    cart.save_cart()

    finalized = []

    async def fake_finalize(moved_item):
        finalized.append(moved_item["id"])

    monkeypatch.setattr(cart, "_finalize_completed_download", fake_finalize)

    r = client.post("/api/cart/move-1/move")
    assert r.status_code == 200
    assert finalized == ["move-1"]
    assert cart._download_cart[0]["status"] == "completed"
    assert os.path.exists(cart._download_cart[0]["file_path"])
    conn = db_connect(os.path.join(client.app.state.config_service.data_dir, DB_NAME))
    try:
        history = conn.execute(
            "SELECT cart_item_id, file_path FROM download_history WHERE cart_item_id = ?",
            ("move-1",),
        ).fetchone()
        assert history["cart_item_id"] == "move-1"
        assert history["file_path"] == cart._download_cart[0]["file_path"]
    finally:
        conn.close()


def test_queue_complete_helper_triggers_jellyfin_queue(client, monkeypatch):
    cart = client.app.state.cart_service
    cart._download_cart = [{"id": "done-1", "status": "completed", "file_size": 42, "name": "Movie"}]
    calls = {"queue_items": None, "triggers": []}

    async def fake_queue_notification(items):
        calls["queue_items"] = [item["id"] for item in items]

    async def fake_refresh(trigger):
        calls["triggers"].append(trigger)
        return {"ok": True, "triggered": True, "skipped": False}

    monkeypatch.setattr(cart.notification_service, "send_download_queue_complete_notification", fake_queue_notification)
    monkeypatch.setattr(cart.jellyfin_service, "trigger_library_refresh", fake_refresh)

    asyncio.run(cart._handle_download_queue_complete())

    assert calls["queue_items"] == ["done-1"]
    assert calls["triggers"] == ["queue"]


def test_jellyfin_refresh_cooldown_skips_immediate_duplicate(client, monkeypatch):
    import httpx

    service = client.app.state.jellyfin_service
    client.app.state.config_service.config.setdefault("options", {})
    client.app.state.config_service.config["options"]["jellyfin"] = {
        "enabled": True,
        "base_url": "http://jellyfin.local:8096",
        "api_key": "secret",
        "trigger_file": True,
        "trigger_queue": True,
    }

    class FakeClient:
        def __init__(self):
            self.calls = []

        async def post(self, url, headers=None, timeout=None):
            self.calls.append({"url": url, "headers": headers, "timeout": timeout})
            return httpx.Response(204, request=httpx.Request("POST", url))

    fake_client = FakeClient()

    async def fake_get_client():
        return fake_client

    monkeypatch.setattr(service.http_client, "get_client", fake_get_client)

    first = asyncio.run(service.trigger_library_refresh("file"))
    second = asyncio.run(service.trigger_library_refresh("queue"))

    assert first["triggered"] is True
    assert second["skipped"] is True
    assert len(fake_client.calls) == 1


# -------------------------------------------------------------------
# Filters API
# -------------------------------------------------------------------

def test_get_filters(client):
    r = client.get("/api/filters")
    assert r.status_code == 200
    data = r.json()
    assert "live" in data


def test_add_filter(client):
    rule = {
        "content_type": "live",
        "filter_type": "groups",
        "rule": {"type": "include", "match": "contains", "value": "sports", "case_sensitive": False},
    }
    r = client.post("/api/filters/add", json=rule)
    assert r.status_code == 200

    r = client.get("/api/filters")
    assert len(r.json()["live"]["groups"]) == 1


# -------------------------------------------------------------------
# Sources API
# -------------------------------------------------------------------

def test_sources_crud(client):
    # GET — empty
    r = client.get("/api/sources")
    assert r.status_code == 200
    assert r.json()["sources"] == []

    # POST — create
    source = {
        "name": "Test source",
        "host": "http://example.com",
        "username": "user",
        "password": "pass",
    }
    r = client.post("/api/sources", json=source)
    assert r.status_code == 200
    src_id = r.json()["source"]["id"]

    # GET — now has 1
    r = client.get("/api/sources")
    assert len(r.json()["sources"]) == 1

    # PUT — update
    r = client.put(f"/api/sources/{src_id}", json={"name": "Updated"})
    assert r.status_code == 200
    assert r.json()["source"]["name"] == "Updated"

    # DELETE
    r = client.delete(f"/api/sources/{src_id}")
    assert r.status_code == 200
    r = client.get("/api/sources")
    assert r.json()["sources"] == []


def test_source_replacement_prunes_cache_and_routes_new_source(client, monkeypatch):
    from app.routes import stream_proxy

    old_source = {
        "name": "Old source",
        "host": "http://old.example",
        "username": "old-user",
        "password": "old-pass",
    }
    old_id = client.post("/api/sources", json=old_source).json()["source"]["id"]

    cache = client.app.state.cache_service
    cache._api_cache["sources"] = {
        old_id: {
            "live_streams": [{"stream_id": "7"}],
            "live_categories": [],
            "vod_categories": [],
            "series_categories": [],
            "vod_streams": [],
            "series": [],
            "last_refresh": "2026-09-01T00:00:00+00:00",
        }
    }
    conn = db_connect(os.path.join(client.app.state.config_service.data_dir, DB_NAME))
    try:
        conn.execute(
            "INSERT INTO streams (source_id, content_type, stream_id, name) VALUES (?, ?, ?, ?)",
            (old_id, "live", "7", "Old stream"),
        )
        conn.execute(
            "INSERT INTO source_categories (source_id, content_type, category_id, category_name) VALUES (?, ?, ?, ?)",
            (old_id, "live", "1", "Old category"),
        )
        conn.execute(
            "INSERT INTO source_last_refresh (source_id, last_refresh) VALUES (?, ?)",
            (old_id, "2026-09-01T00:00:00+00:00"),
        )
        conn.commit()
    finally:
        conn.close()

    response = client.delete(f"/api/sources/{old_id}")
    assert response.status_code == 200
    assert cache._api_cache["sources"] == {}
    assert cache.get_source_for_stream("7", "live") is None

    conn = db_connect(os.path.join(client.app.state.config_service.data_dir, DB_NAME))
    try:
        assert conn.execute("SELECT COUNT(*) FROM streams").fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM source_categories").fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM source_last_refresh").fetchone()[0] == 0
    finally:
        conn.close()

    new_source = {
        "name": "New source",
        "host": "http://new.example",
        "username": "new-user",
        "password": "new-pass",
    }
    new_id = client.post("/api/sources", json=new_source).json()["source"]["id"]

    captured = {}

    async def fake_proxy(url, request, stream_type):
        captured.update(url=url, stream_type=stream_type)
        from fastapi.responses import Response

        return Response(status_code=200)

    monkeypatch.setattr(stream_proxy, "proxy_stream", fake_proxy)
    # The channel saved for the old source never plays the new one.
    assert client.get("/merged/live/user/pass/7.ts").status_code == 404
    assert captured == {}

    number = client.get(f"/api/sources/{new_id}").json()["source"]["number"]
    response = client.get(f"/merged/live/user/pass/{number * 10_000_000 + 7}.ts")

    assert response.status_code == 200
    assert captured == {"url": "http://new.example/new-user/new-pass/7.ts", "stream_type": "live"}
    assert client.app.state.config_service.get_source_by_number(number)["id"] == new_id


# -------------------------------------------------------------------
# Cache API
# -------------------------------------------------------------------

def test_cache_status(client):
    r = client.get("/api/cache/status")
    assert r.status_code == 200
    data = r.json()
    assert "counts" in data


def test_cache_status_exposes_refresh_report(client):
    client.app.state.cache_service.save_refresh_progress(
        {
            "in_progress": False,
            "status": "partial",
            "current_source": 1,
            "total_sources": 2,
            "current_source_name": "Source A",
            "current_step": "Complete with warnings",
            "percent": 100,
            "started_at": "2026-04-10T09:00:00",
            "finished_at": "2026-04-10T09:01:00",
            "last_error": "Source B: VOD streams failed with HTTP 400",
            "source_results": [
                {
                    "source_id": "src-a",
                    "source_name": "Source A",
                    "status": "partial",
                    "last_refresh": "2026-04-10T09:01:00",
                    "counts": {
                        "live_categories": 1,
                        "vod_categories": 1,
                        "series_categories": 0,
                        "live_streams": 12,
                        "vod_streams": 5,
                        "series": 0,
                    },
                    "errors": [
                        {
                            "key": "vod_streams",
                            "label": "VOD streams",
                            "type": "http_error",
                            "status_code": 400,
                            "message": "HTTP 400 while fetching get_vod_streams",
                            "preserved_existing": True,
                        }
                    ],
                    "steps": [
                        {
                            "key": "live_categories",
                            "label": "Live categories",
                            "status": "success",
                            "count": 1,
                            "duration_ms": 10,
                            "preserved_existing": False,
                            "error": None,
                        },
                        {
                            "key": "vod_streams",
                            "label": "VOD streams",
                            "status": "failed",
                            "count": 5,
                            "duration_ms": 25,
                            "preserved_existing": True,
                            "error": {
                                "type": "http_error",
                                "status_code": 400,
                                "message": "HTTP 400 while fetching get_vod_streams",
                            },
                        },
                    ],
                }
            ],
            "summary": {
                "total_sources": 2,
                "successful_sources": 0,
                "partial_sources": 1,
                "failed_sources": 1,
                "pending_sources": 0,
                "running_sources": 0,
                "processed_steps": 2,
                "successful_steps": 1,
                "failed_steps": 1,
                "preserved_steps": 1,
                "total_steps": 12,
                "live_categories": 1,
                "vod_categories": 1,
                "series_categories": 0,
                "live_streams": 12,
                "vod_streams": 5,
                "series": 0,
            },
        }
    )

    r = client.get("/api/cache/status")
    assert r.status_code == 200
    data = r.json()
    assert data["last_refresh_outcome"] == "partial"
    assert data["last_refresh_summary"]["failed_sources"] == 1
    assert data["refresh_progress"]["last_error"] == "Source B: VOD streams failed with HTTP 400"
    assert data["refresh_progress"]["source_results"][0]["errors"][0]["status_code"] == 400
    assert data["refresh_progress"]["source_results"][0]["steps"][1]["preserved_existing"] is True


def test_cache_clear(client):
    r = client.post("/api/cache/clear")
    assert r.status_code == 200


# -------------------------------------------------------------------
# Cart API
# -------------------------------------------------------------------

def test_cart_empty(client):
    r = client.get("/api/cart")
    assert r.status_code == 200
    assert r.json()["items"] == []


def test_cart_status(client):
    r = client.get("/api/cart/status")
    assert r.status_code == 200
    data = r.json()
    assert data["total"] == 0
    assert data["is_running"] is False
    assert data["queue_paused"] is False


def test_cart_pause_and_resume(client):
    # Outside the download hours the movie waits instead of starting at once.
    client.post("/api/options/download_schedule", json={"enabled": True})
    r = client.post("/api/cart/pause")
    assert r.status_code == 400

    r = client.post(
        "/api/cart",
        json={
            "content_type": "vod",
            "stream_id": "movie-1",
            "source_id": "source-1",
            "name": "Test movie",
        },
    )
    assert r.status_code == 200

    r = client.post("/api/cart/pause")
    assert r.status_code == 200
    assert client.get("/api/cart/status").json()["queue_paused"] is True

    r = client.post("/api/cart/start")
    assert r.status_code == 409

    r = client.post("/api/cart/pause")
    assert r.status_code == 200

    r = client.post("/api/cart/resume")
    assert r.status_code == 200
    assert client.get("/api/cart/status").json()["queue_paused"] is False


def test_cart_reorder_persists_queued_order_and_keeps_nonqueued_rows_fixed(client):
    cart = client.app.state.cart_service
    cart.cart[:] = [
        {"id": "queued-1", "stream_id": "1", "source_id": "source-1", "content_type": "vod", "name": "One", "status": "queued", "progress": 0},
        {"id": "active", "stream_id": "2", "source_id": "source-1", "content_type": "vod", "name": "Active", "status": "downloading", "progress": 50},
        {"id": "queued-2", "stream_id": "3", "source_id": "source-1", "content_type": "vod", "name": "Two", "status": "queued", "progress": 0},
        {"id": "finished", "stream_id": "4", "source_id": "source-1", "content_type": "vod", "name": "Finished", "status": "completed", "progress": 100},
    ]
    cart.save_cart()

    response = client.post("/api/cart/reorder", json={"item_ids": ["queued-2", "queued-1"]})

    assert response.status_code == 200
    assert [item["id"] for item in cart.cart] == ["queued-2", "active", "queued-1", "finished"]

    cart.load_cart()
    assert [item["id"] for item in cart.cart] == ["queued-2", "active", "queued-1", "finished"]


def test_cart_reorder_rejects_stale_or_invalid_order(client):
    cart = client.app.state.cart_service
    cart.cart[:] = [
        {"id": "queued-1", "stream_id": "1", "source_id": "source-1", "content_type": "vod", "name": "One", "status": "queued", "progress": 0},
        {"id": "queued-2", "stream_id": "2", "source_id": "source-1", "content_type": "vod", "name": "Two", "status": "queued", "progress": 0},
    ]
    cart.save_cart()

    response = client.post("/api/cart/reorder", json={"item_ids": ["queued-1", "queued-1"]})

    assert response.status_code == 409
    assert "duplicates" in response.json()["error"]


def test_cart_batch_adds_movies_from_multiple_sources_and_reports_duplicates(client):
    selections = [
        {
            "content_type": "vod",
            "source_id": "source-1",
            "stream_id": "movie-1",
            "name": "Movie One",
        },
        {
            "content_type": "vod",
            "source_id": "source-2",
            "stream_id": "movie-1",
            "name": "Movie One (backup)",
        },
        {
            "content_type": "vod",
            "source_id": "source-1",
            "stream_id": "movie-1",
            "name": "Movie One duplicate",
        },
    ]

    response = client.post("/api/cart/batch", json={"selections": selections})

    assert response.status_code == 200
    data = response.json()
    assert data["added"] == 2
    assert data["errors"] == []
    assert data["skipped"] == [{
        "index": 2,
        "name": "Movie One duplicate",
        "count": 1,
        "reason": "already_queued",
    }]
    assert {(item["source_id"], item["stream_id"]) for item in data["items"]} == {
        ("source-1", "movie-1"),
        ("source-2", "movie-1"),
    }


def test_cart_batch_resolves_series_scope_server_side(client, monkeypatch):
    client.post("/api/options/download_schedule", json={"enabled": True})  # closed hours: nothing starts
    async def fetch_series_episodes(source_id, series_id):
        assert source_id == "source-1"
        assert series_id == "series-1"
        return [
            {
                "stream_id": "episode-1",
                "season": "1",
                "episode_num": 1,
                "title": "Pilot",
                "container_extension": "mkv",
                "info": {"duration": 42, "codec": "h264"},
                "series_name": "Provider Series",
            },
            {
                "stream_id": "episode-2",
                "season": "1",
                "episode_num": 2,
                "title": "Second",
                "container_extension": "mp4",
                "info": {},
                "series_name": "Provider Series",
            },
            {
                "stream_id": "episode-3",
                "season": "2",
                "episode_num": 1,
                "title": "Return",
                "container_extension": "mp4",
                "info": {},
                "series_name": "Provider Series",
            },
        ]

    monkeypatch.setattr(
        client.app.state.xtream_service,
        "fetch_series_episodes",
        fetch_series_episodes,
    )

    response = client.post("/api/cart/batch", json={"selections": [{
        "content_type": "series",
        "source_id": "source-1",
        "stream_id": "series-1",
        "series_id": "series-1",
        "name": "Example Series",
        "series_name": "Example Series",
        "scope": {"mode": "seasons", "seasons": ["1"]},
    }]})

    assert response.status_code == 200
    data = response.json()
    assert data["added"] == 2
    assert data["errors"] == []
    assert {(item["stream_id"], item["season"], item["episode_num"]) for item in data["items"]} == {
        ("episode-1", "1", 1),
        ("episode-2", "1", 2),
    }
    assert data["items"][0]["episode_info"] == {"duration": 42}


# -------------------------------------------------------------------
# Monitor API
# -------------------------------------------------------------------

def test_monitor_empty(client):
    r = client.get("/api/monitor")
    assert r.status_code == 200
    assert r.json()["series"] == []


def test_monitor_add_persists_external_ids(client):
    payload = {
        "series_name": "Test Show",
        "series_id": "123",
        "scope": "all",
        "action": "notify",
        "tmdb_id": "tmdb:100088",
        "imdb_id": "1234567",
    }
    r = client.post("/api/monitor", json=payload)
    assert r.status_code == 200
    entry = r.json()["entry"]
    assert entry["tmdb_id"] == "100088"
    assert entry["imdb_id"] == "tt1234567"


# -------------------------------------------------------------------
# EPG API
# -------------------------------------------------------------------

def test_epg_status(client):
    r = client.get("/api/epg/status")
    assert r.status_code == 200
    data = r.json()
    assert "cached" in data


# -------------------------------------------------------------------
# Playlist (empty cache → empty m3u)
# -------------------------------------------------------------------

def test_playlist_empty(client):
    r = client.get("/playlist.m3u")
    assert r.status_code == 200
    assert "#EXTM3U" in r.text


# -------------------------------------------------------------------
# Player profiles
# -------------------------------------------------------------------

def test_player_profiles(client):
    r = client.get("/api/options/player_profiles")
    assert r.status_code == 200
    data = r.json()
    assert "tivimate" in data


# -------------------------------------------------------------------
# UI pages serve HTML
# -------------------------------------------------------------------

def _assert_spa_page(r):
    """Assert a UI route serves the SPA shell (or the build hint on 503)."""
    from app.routes import ui

    assert "text/html" in r.headers["content-type"]
    if ui.SPA_AVAILABLE:
        # The SPA shell is served; page content renders client-side
        # (covered by the e2e suite).
        assert r.status_code == 200
        assert '<div id="root"></div>' in r.text
    else:
        # No frontend build: a helpful 503 explains how to build it.
        assert r.status_code == 503
        assert "npm run build" in r.text


def test_index_page(client):
    _assert_spa_page(client.get("/"))


def test_browse_page(client):
    _assert_spa_page(client.get("/browse"))


def test_cart_page(client):
    _assert_spa_page(client.get("/cart"))


def test_monitor_page(client):
    _assert_spa_page(client.get("/monitor"))


def test_history_page(client):
    _assert_spa_page(client.get("/history"))


# -------------------------------------------------------------------
# Xtream filtering performance / malformed category regression tests
# -------------------------------------------------------------------


def _configure_xtream_source(client, *, filters=None):
    """Install a single cached source without making upstream HTTP requests."""
    source = {
        "id": "source-1",
        "name": "Test source",
        "host": "http://upstream.invalid",
        "username": "user",
        "password": "pass",
        "enabled": True,
        "route": "test-source",
        "prefix": "",
        "filters": filters or {
            "live": {"groups": [], "channels": []},
            "vod": {"groups": [], "channels": []},
            "series": {"groups": [], "channels": []},
        },
    }
    cfg = client.app.state.config_service
    cfg.config["sources"] = [source]
    cfg.save()

    cache = client.app.state.cache_service
    cache._api_cache["sources"] = {
        source["id"]: cache._empty_source_cache(),
    }
    return source, cache._api_cache["sources"][source["id"]]


def _mock_full_data_batch(monkeypatch, cache, source_cache):
    """Make tests independent of the production SQLite persistence step."""
    def get_full_data(content_type, source_id, stream_ids):
        key = "series" if content_type == "series" else f"{content_type}_streams"
        id_field = "series_id" if content_type == "series" else "stream_id"
        return {
            str(item.get(id_field)): item
            for item in source_cache.get(key, [])
            if str(item.get(id_field)) in stream_ids
        }

    monkeypatch.setattr(cache, "get_streams_full_data_batch", get_full_data)


def test_source_vod_group_filters_are_evaluated_per_category(client, monkeypatch):
    """Group rules should not be re-evaluated for every VOD item."""
    from app.routes import xtream_source
    from app.services.filter_service import should_include as real_should_include

    filters = {
        "live": {"groups": [], "channels": []},
        "vod": {
            "groups": [{
                "type": "include", "match": "exact", "value": "Allowed",
                "case_sensitive": False,
            }],
            "channels": [],
        },
        "series": {"groups": [], "channels": []},
    }
    _, source_cache = _configure_xtream_source(client, filters=filters)
    source_cache["vod_categories"] = [
        {"category_id": "10", "category_name": "Allowed"},
        {"category_id": "20", "category_name": "Blocked"},
    ]
    source_cache["vod_streams"] = [
        {"stream_id": i, "name": f"Allowed {i}", "category_id": "10"}
        for i in range(100)
    ] + [
        {"stream_id": 1000 + i, "name": f"Blocked {i}", "category_id": "20"}
        for i in range(100)
    ] + [{"stream_id": 9999, "name": "Unknown category", "category_id": None}]
    cache = client.app.state.cache_service
    _mock_full_data_batch(monkeypatch, cache, source_cache)

    calls = []

    def counting_should_include(value, rules):
        calls.append((value, rules))
        return real_should_include(value, rules)

    monkeypatch.setattr(xtream_source, "should_include", counting_should_include)
    response = client.get("/test-source/player_api.php?action=get_vod_streams")

    assert response.status_code == 200
    assert len(response.json()) == 100
    assert {item["category_id"] for item in response.json()} == {"10"}
    assert len(calls) == 3


def test_source_series_filtering_preserves_group_and_channel_semantics(client, monkeypatch):
    filters = {
        "live": {"groups": [], "channels": []},
        "vod": {"groups": [], "channels": []},
        "series": {
            "groups": [{
                "type": "include", "match": "exact", "value": "Allowed Series",
                "case_sensitive": False,
            }],
            "channels": [{
                "type": "exclude", "match": "contains", "value": "Blocked",
                "case_sensitive": False,
            }],
        },
    }
    _, source_cache = _configure_xtream_source(client, filters=filters)
    source_cache["series_categories"] = [
        {"category_id": "10", "category_name": "Allowed Series"},
        {"category_id": "20", "category_name": "Other Series"},
    ]
    source_cache["series"] = [
        {"series_id": 1, "name": "Keep Me", "category_id": "10"},
        {"series_id": 2, "name": "Blocked title", "category_id": "10"},
        {"series_id": 3, "name": "Wrong category", "category_id": "20"},
        {"series_id": 4, "name": "Unknown category", "category_id": None},
    ]
    cache = client.app.state.cache_service
    _mock_full_data_batch(monkeypatch, cache, source_cache)

    response = client.get("/test-source/player_api.php?action=get_series")
    assert response.status_code == 200
    assert [item["series_id"] for item in response.json()] == [1]


def test_merged_vod_handles_null_category_id(client, monkeypatch):
    """A provider item with category_id=null must not fail the whole catalog."""
    _, source_cache = _configure_xtream_source(client)
    source_cache["vod_categories"] = []
    source_cache["vod_streams"] = [{
        "stream_id": 123,
        "name": "Uncategorised movie",
        "category_id": None,
    }]
    _mock_full_data_batch(monkeypatch, client.app.state.cache_service, source_cache)

    response = client.get("/merged/player_api.php?action=get_vod_streams")
    assert response.status_code == 200
    data = response.json()
    assert len(data) == 1
    assert data[0]["stream_id"] == 123
    assert data[0]["category_id"] == "0"
    assert data[0]["category_ids"] == [0]


def test_merged_vod_preserves_category_and_channel_filters(client, monkeypatch):
    filters = {
        "live": {"groups": [], "channels": []},
        "vod": {
            "groups": [{
                "type": "include", "match": "exact", "value": "Allowed",
                "case_sensitive": False,
            }],
            "channels": [{
                "type": "exclude", "match": "contains", "value": "Blocked",
                "case_sensitive": False,
            }],
        },
        "series": {"groups": [], "channels": []},
    }
    _, source_cache = _configure_xtream_source(client, filters=filters)
    source_cache["vod_categories"] = [
        {"category_id": "10", "category_name": "Allowed"},
        {"category_id": "20", "category_name": "Other"},
    ]
    source_cache["vod_streams"] = [
        {"stream_id": 1, "name": "Keep", "category_id": "10"},
        {"stream_id": 2, "name": "Blocked title", "category_id": "10"},
        {"stream_id": 3, "name": "Wrong category", "category_id": "20"},
        {"stream_id": 4, "name": "Unknown category", "category_id": None},
    ]
    _mock_full_data_batch(monkeypatch, client.app.state.cache_service, source_cache)

    response = client.get("/merged/player_api.php?action=get_vod_streams")
    assert response.status_code == 200
    data = response.json()
    assert [item["stream_id"] for item in data] == [1]
    assert data[0]["category_id"] == "10"
    assert data[0]["category_ids"] == [10]


def test_merged_vod_group_filters_are_evaluated_per_category(client, monkeypatch):
    """Merged group rules should scale with categories, not stream count."""
    from app.routes import xtream_merged
    from app.services.filter_service import should_include as real_should_include

    filters = {
        "live": {"groups": [], "channels": []},
        "vod": {
            "groups": [{
                "type": "include", "match": "exact", "value": "Allowed",
                "case_sensitive": False,
            }],
            "channels": [],
        },
        "series": {"groups": [], "channels": []},
    }
    _, source_cache = _configure_xtream_source(client, filters=filters)
    source_cache["vod_categories"] = [
        {"category_id": "10", "category_name": "Allowed"},
        {"category_id": "20", "category_name": "Blocked"},
    ]
    source_cache["vod_streams"] = [
        {"stream_id": i, "name": f"Allowed {i}", "category_id": "10"}
        for i in range(100)
    ] + [
        {"stream_id": 1000 + i, "name": f"Blocked {i}", "category_id": "20"}
        for i in range(100)
    ] + [{"stream_id": 9999, "name": "Unknown category", "category_id": None}]
    cache = client.app.state.cache_service
    _mock_full_data_batch(monkeypatch, cache, source_cache)

    calls = []

    def counting_should_include(value, rules):
        calls.append((value, rules))
        return real_should_include(value, rules)

    monkeypatch.setattr(xtream_merged, "should_include", counting_should_include)
    response = client.get("/merged/player_api.php?action=get_vod_streams")

    assert response.status_code == 200
    assert len(response.json()) == 100
    assert len(calls) == 3
