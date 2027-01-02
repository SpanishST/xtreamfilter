"""The stream that tells the open pages what changed."""
from __future__ import annotations

import asyncio
import json
import socket
import threading
import time

import httpx
import pytest
import uvicorn

from app import live
from app.database import DB_NAME, init_db
from app.routes import live_api
from app.services.cache_service import CacheService
from app.services.cart_service import CartService
from app.services.config_service import ConfigService
from app.services.log_service import LogService
from app.services.monitor_service import MonitorService
from tests.account import sign_up


@pytest.fixture(autouse=True)
def _fast(monkeypatch):
    monkeypatch.setattr(live_api, "PACE_SECONDS", 0.02)


@pytest.fixture
def config(tmp_path):
    init_db(str(tmp_path / DB_NAME))
    service = ConfigService(str(tmp_path))
    service.load()
    return service


class Page:
    """Reads the stream like a browser does."""

    def __init__(self, status=None, snapshots=None):
        self.status = {"is_running": False, "moves": []} if status is None else status
        self._stream = live_api.live_messages(lambda: self.status, snapshots or {})
        self._waiting: list[tuple[str, object]] = []

    async def next(self, seconds: float = 3) -> tuple[str, object]:
        if not self._waiting:
            text = await asyncio.wait_for(anext(self._stream), seconds)
            for block in text.strip().split("\n\n"):
                event, data = block.split("\n")
                self._waiting.append((event.removeprefix("event: "), json.loads(data.removeprefix("data: "))))
        return self._waiting.pop(0)

    async def open(self) -> Page:
        assert await self.next() == ("ready", {})
        assert (await self.next())[0] == "cart-status"
        return self

    async def close(self) -> None:
        await self._stream.aclose()


@pytest.mark.asyncio
async def test_many_changes_make_one_message():
    page = await Page().open()
    for _ in range(500):
        live.announce("cart")
        live.announce("logs")
    assert await page.next() == ("changed", ["cart", "logs"])
    live.announce("monitor")
    assert await page.next() == ("changed", ["monitor"])
    await page.close()
    assert not live._listeners


@pytest.mark.asyncio
async def test_change_made_before_the_first_message_is_not_lost():
    page = Page()
    assert await page.next() == ("ready", {})
    live.announce("cart")
    assert (await page.next())[0] == "cart-status"
    assert await page.next() == ("changed", ["cart"])
    await page.close()


@pytest.mark.asyncio
async def test_change_made_in_a_thread_is_heard():
    page = await Page().open()
    await asyncio.to_thread(live.announce, "logs")
    assert await page.next() == ("changed", ["logs"])
    await page.close()


def test_announcing_to_a_closed_loop_does_not_fail():
    async def listen():
        return live.Listener()

    listener = asyncio.run(listen())
    live._listeners.add(listener)
    try:
        live.announce("cart")
    finally:
        live._listeners.discard(listener)


@pytest.mark.asyncio
async def test_progress_comes_with_its_message():
    progress = {"percent": 10}
    page = await Page(snapshots={"refresh": lambda: progress}).open()
    progress["percent"] = 40
    live.announce("refresh")
    live.announce("cache")
    assert await page.next() == ("refresh", {"percent": 40})
    assert await page.next() == ("changed", ["cache"])
    await page.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("running", [True, False], ids=["download", "only a copy"])
async def test_running_download_is_followed_without_any_announce(running):
    def status(size: int) -> dict:
        return {"is_running": running, "moves": [] if running else [{"bytes_done": size}], "bytes": size}

    page = await Page(status(0)).open()
    for size in (10, 20):
        page.status = status(size)
        assert await page.next() == ("cart-status", page.status)
    await page.close()


@pytest.mark.asyncio
async def test_silent_stream_sends_a_heartbeat(monkeypatch):
    monkeypatch.setattr(live_api, "HEARTBEAT_SECONDS", 0.1)
    page = await Page().open()
    assert await page.next() == ("ping", {})
    await page.close()


async def _heard(listener: live.Listener) -> set[str]:
    await asyncio.sleep(0)
    return await listener.changes(0.05)


@pytest.mark.asyncio
async def test_services_announce_their_changes(config, tmp_path):
    cart = CartService(config, None, None, None)
    cart._closing = True  # nothing to download here
    cache = CacheService(config)
    monitor = MonitorService(config, cache, None, None, cart)
    logs = LogService(str(tmp_path / DB_NAME), config)
    with live.listening() as page:
        await cart.add_to_cart({"content_type": "vod", "source_id": "s1", "stream_id": "1", "name": "Movie"})
        assert "cart" in await _heard(page)
        cart.pause_downloads()
        assert "cart" in await _heard(page)
        cart._write_cart()  # the progress of a download, every 5 seconds
        assert "cart" not in await _heard(page)
        monitor.save_monitored()
        assert "monitor" in await _heard(page)
        monitor.save_monitored_movies()
        assert "monitor" in await _heard(page)
        await logs.log("system", "info", "Hello")
        assert "logs" in await _heard(page)
        await cache.save_refresh_progress_async({"in_progress": True, "percent": 5})
        assert await _heard(page) == {"refresh"}
        await cache.save_refresh_progress_async({"in_progress": False, "percent": 100}, force=True)
        assert await _heard(page) == {"refresh", "cache"}
    await asyncio.to_thread(logs.close)


def test_open_page_over_the_network(tmp_path, monkeypatch):
    """Nothing holds the messages back, a closed page is forgotten, and an open one does not block a stop."""
    monkeypatch.setenv("DATA_DIR", str(tmp_path))
    from app.main import app

    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    server = uvicorn.Server(
        uvicorn.Config(app, host="127.0.0.1", port=port, log_level="critical", timeout_graceful_shutdown=1)
    )
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()

    def until(check):
        end = time.monotonic() + 15
        while not check():
            assert time.monotonic() < end, "timed out"
            time.sleep(0.05)

    until(lambda: server.started)
    base = f"http://127.0.0.1:{port}"
    already = len(live._listeners)
    with httpx.Client(base_url=base, timeout=10, headers={"Accept-Encoding": "gzip"}) as client:
        sign_up(client)
        with client.stream("GET", "/api/events") as answer:
            assert answer.headers["content-type"].startswith("text/event-stream")
            assert "content-encoding" not in answer.headers
            lines = answer.iter_lines()
            assert next(lines) == "event: ready"
            assert next(line for line in lines if line.startswith("event:")) == "event: cart-status"
            assert client.post("/api/categories", json={"name": "Evening", "content_types": ["vod"]}).is_success
            assert "logs" in next(line for line in lines if line.startswith("data: ["))
        until(lambda: len(live._listeners) == already)
        with client.stream("GET", "/api/events") as answer:
            next(answer.iter_lines())
            server.should_exit = True
            thread.join(timeout=15)
            assert not thread.is_alive()
