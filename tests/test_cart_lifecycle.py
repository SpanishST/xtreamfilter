"""When downloads start, and what is left on disk, against a real HTTP provider."""

import asyncio
import errno
import functools
import json
import os
import subprocess
import threading
from contextlib import asynccontextmanager
from datetime import datetime

import httpx
import pytest

from app.services import cart_service as cart_module
from app.services.config_service import ConfigService
from app.services.provider_gate import ProviderGate
from tests.fake_xtream import FakeXtream
from tests.test_routes import _build_app

SIZE = 300_000
BIG = 3_000_000
DAYS = cart_module.DAY_NAMES


def _schedule(*open_days, start="01:00", end="07:00", enabled=True) -> dict:
    return {"enabled": enabled, **{d: {"enabled": d in open_days, "start": start, "end": end} for d in DAYS}}


def _write_config(tmp_path, url: str, **options) -> None:
    sources = [
        {"id": sid, "name": sid, "host": url, "username": "strong", "password": "secret", "enabled": True}
        for sid in ("s1", "s2")
    ]
    options = {
        "download_path": str(tmp_path / "library"),
        "download_temp_path": str(tmp_path / "temp"),
        **options,
    }
    (tmp_path / "config.json").write_text(json.dumps({"sources": sources, "options": options}))


def _movie(stream_id: int, source_id: str = "s1", name: str = "Winter") -> dict:
    return {
        "content_type": "vod",
        "source_id": source_id,
        "stream_id": str(stream_id),
        "name": name,
        "container_extension": "mkv",
    }


@pytest.fixture()
def provider():
    with FakeXtream(file_size=SIZE) as fake:
        yield fake


@pytest.fixture()
def start(tmp_path, provider):
    """Start the API on a fresh data folder: ``async with start() as (cart, api)``."""

    @asynccontextmanager
    async def _start(**options):
        _write_config(tmp_path, provider.url, **options)
        app = _build_app(str(tmp_path))
        cart = app.state.cart_service

        async def keep_name(_item):
            pass

        async def no_metadata(*_args):
            pass

        cart._enrich_item_name_from_metadata = keep_name
        cart._write_metadata = no_metadata
        cart._embed_container_metadata = no_metadata
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as api:
            try:
                yield cart, api
            finally:
                await cart.shutdown()

    return _start


async def _until(check, seconds: float = 10) -> None:
    async with asyncio.timeout(seconds):
        while not check():
            await asyncio.sleep(0.02)


def _slow_and_big(provider) -> None:
    """Several 512 KB chunks, slow enough to be stopped halfway."""
    provider.file_size = BIG
    provider.speed = 2_000_000


def _idle(cart) -> bool:
    return cart.download_task is None


def _set_clock(monkeypatch, moment: str) -> None:
    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime.fromisoformat(moment) if tz is None else datetime.now(tz)

    monkeypatch.setattr(cart_module, "datetime", Clock)


# ---------------------------------------------------------------------------
# When a download starts
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize("schedule", [None, _schedule(*DAYS, start="00:00", end="23:59")], ids=["none", "open"])
async def test_added_movie_downloads_at_once(start, monkeypatch, schedule):
    _set_clock(monkeypatch, "2026-12-23 12:00")
    async with start(**({"download_schedule": schedule} if schedule else {})) as (cart, api):
        assert (await api.post("/api/cart", json=_movie(1000))).status_code == 200
        await _until(lambda: _idle(cart))
        assert cart.cart[0]["status"] == "completed"
        assert os.path.getsize(cart.cart[0]["file_path"]) == SIZE


@pytest.mark.asyncio
async def test_batch_and_retry_start_at_once(start):
    async with start() as (cart, api):
        await api.post("/api/cart/batch", json={"selections": [_movie(1000), _movie(1001, name="Spring")]})
        await _until(lambda: _idle(cart))
        assert [i["status"] for i in cart.cart] == ["completed", "completed"]

        for path in (f"/api/cart/{cart.cart[0]['id']}/retry", "/api/cart/retry-all"):
            cart.cart[0]["status"] = "failed"
            assert (await api.post(path)).status_code == 200
            await _until(lambda: _idle(cart))
            assert cart.cart[0]["status"] == "completed"


@pytest.mark.asyncio
async def test_movie_waits_outside_the_hours_and_starts_when_the_schedule_is_turned_off(start):
    async with start(download_schedule=_schedule()) as (cart, api):
        await api.post("/api/cart", json=_movie(1000))
        await asyncio.sleep(0.1)
        assert _idle(cart) and cart.cart[0]["status"] == "queued"

        await api.post("/api/options/download_schedule", json={"enabled": False})
        await _until(lambda: cart.cart[0]["status"] == "completed")


@pytest.mark.asyncio
async def test_paused_queue_waits_for_resume_even_after_a_restart(start, tmp_path):
    async with start() as (cart, api):
        cart.pause_downloads()
        await api.post("/api/cart", json=_movie(1000))
        assert _idle(cart)
        restarted = _build_app(str(tmp_path)).state.cart_service
        assert restarted.queue_paused is True

        await api.post("/api/cart/resume")
        await _until(lambda: cart.cart[0]["status"] == "completed")
        assert _build_app(str(tmp_path)).state.cart_service.queue_paused is False


@pytest.mark.asyncio
async def test_movie_added_during_the_end_of_queue_messages_is_downloaded(start):
    async with start(download_clear_on_queue_complete=True) as (cart, api):
        sending, sent = asyncio.Event(), asyncio.Event()

        async def slow_notification(_items):
            sending.set()
            await sent.wait()

        cart.notification_service.send_download_queue_complete_notification = slow_notification
        await api.post("/api/cart", json=_movie(1000))
        await asyncio.wait_for(sending.wait(), 10)
        await api.post("/api/cart", json=_movie(1001, name="Spring"))
        second = cart.cart[-1]
        sent.set()
        await _until(lambda: second["status"] == "completed")


@pytest.mark.parametrize(
    ("moment", "is_open"),
    [
        ("2026-12-25 02:00", False),  # Friday morning belongs to Thursday night
        ("2026-12-25 22:59", False),
        ("2026-12-25 23:00", True),
        ("2026-12-26 05:59", True),  # Saturday morning, still Friday's window
        ("2026-12-26 06:00", False),
        ("2026-12-26 23:30", False),
    ],
)
def test_overnight_window_runs_into_the_next_morning(tmp_path, monkeypatch, moment, is_open):
    _write_config(tmp_path, "http://unused", download_schedule=_schedule("friday", start="23:00", end="06:00"))
    cart = _build_app(str(tmp_path)).state.cart_service
    _set_clock(monkeypatch, moment)
    assert cart.is_in_download_window() is is_open


def test_sunday_night_runs_into_monday(tmp_path, monkeypatch):
    _write_config(tmp_path, "http://unused", download_schedule=_schedule("sunday", start="23:00", end="06:00"))
    cart = _build_app(str(tmp_path)).state.cart_service
    _set_clock(monkeypatch, "2026-12-28 01:00")
    assert cart.is_in_download_window() is True


@pytest.mark.parametrize(
    ("moment", "opening"),
    [
        ("2026-12-23 12:00", (0, "wednesday", "23:00")),
        ("2026-12-23 23:30", None),  # open now
        ("2026-12-24 05:59", None),
        ("2026-12-24 06:00", (1, "friday", "01:05")),
        ("2026-12-25 08:00", (5, "wednesday", "23:00")),
    ],
)
def test_next_opening_follows_the_clock_of_the_server(tmp_path, monkeypatch, moment, opening):
    schedule = _schedule("wednesday", start="23:00", end="06:00")
    schedule["friday"] = {"enabled": True, "start": "01:05", "end": "07:00"}
    _write_config(tmp_path, "http://unused", download_schedule=schedule)
    cart = _build_app(str(tmp_path)).state.cart_service
    _set_clock(monkeypatch, moment)
    assert cart.next_opening() == (opening and dict(zip(("in_days", "day", "time"), opening, strict=True)))


def test_a_window_opening_once_a_week_opens_again_the_next(tmp_path, monkeypatch):
    _write_config(tmp_path, "http://unused", download_schedule=_schedule("friday", start="01:00", end="07:00"))
    cart = _build_app(str(tmp_path)).state.cart_service
    _set_clock(monkeypatch, "2026-12-25 08:00")
    assert cart.next_opening() == {"in_days": 7, "day": "friday", "time": "01:00"}


@pytest.mark.parametrize("hour", ["00:00", "12:00"])
def test_window_from_midnight_to_midnight_never_opens(tmp_path, monkeypatch, hour):
    _write_config(tmp_path, "http://unused", download_schedule=_schedule(*DAYS, start="00:00", end="00:00"))
    cart = _build_app(str(tmp_path)).state.cart_service
    _set_clock(monkeypatch, f"2026-12-23 {hour}")
    assert cart.is_in_download_window() is False
    assert cart.next_opening() is None


# ---------------------------------------------------------------------------
# Cancel, remove, restart
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize("action", ["cancel", "delete"])
async def test_stopping_a_movie_goes_on_with_the_next_one(start, provider, tmp_path, action):
    _slow_and_big(provider)
    async with start() as (cart, api):
        await api.post("/api/cart/batch", json={"selections": [_movie(1000), _movie(1001, name="Spring")]})
        first, second = cart.cart
        await _until(lambda: cart.progress["bytes_downloaded"] > 0)
        provider.speed = 0
        if action == "cancel":
            await api.post("/api/cart/cancel")
        else:
            assert (await api.delete(f"/api/cart/{first['id']}")).status_code == 200
            assert cart.cart == [second]
        await _until(lambda: _idle(cart))
        assert (first["status"], second["status"]) == ("cancelled", "completed")
        assert os.listdir(tmp_path / "temp") == []
        assert not (tmp_path / "library" / "Films" / "Winter" / "Winter.mkv").exists()


@pytest.mark.asyncio
async def test_movie_removed_while_waiting_for_the_provider_is_not_downloaded(start):
    async with start() as (cart, api):
        cart.provider_gate = ProviderGate(poll_interval=0.01)
        async with cart.provider_gate.background_fetch():
            await api.post("/api/cart", json=_movie(1000))
            item = cart.cart[0]
            await _until(lambda: cart.current_item is item)
            await api.post("/api/cart/clear", json={"mode": "all"})
        await _until(lambda: _idle(cart))
        assert item["status"] == "queued"
        assert cart.get_download_history()["items"] == []


@pytest.mark.asyncio
@pytest.mark.parametrize("answer", ["whole file again", "wrong place"])
async def test_server_that_cannot_resume_still_gives_a_whole_file(start, monkeypatch, answer):
    """Reconnecting regularly must neither corrupt the file nor go on for ever."""
    content = os.urandom(5 * 64 * 1024)

    async def body(data: bytes):
        for at in range(0, len(data), 64 * 1024):
            await asyncio.sleep(0.02)
            yield data[at : at + 64 * 1024]

    def handler(request: httpx.Request) -> httpx.Response:
        headers = {"content-length": str(len(content))}
        if "range" in request.headers and answer == "wrong place":
            headers["content-range"] = f"bytes 0-{len(content) - 1}/{len(content)}"
            return httpx.Response(206, headers=headers, content=body(content))
        return httpx.Response(200, headers=headers, content=body(content))

    client = functools.partial(httpx.AsyncClient, transport=httpx.MockTransport(handler))
    async with start() as (cart, api):
        settings = {**cart.config_service.get_download_throttle_settings(), "bandwidth_limit": 1024}
        cart.config_service.get_download_throttle_settings = lambda: {**settings, "burst_reconnect": 0.05}
        with monkeypatch.context() as patch:
            patch.setattr(cart_module.httpx, "AsyncClient", client)
            await cart.add_to_cart(_movie(1000))
            await _until(lambda: _idle(cart))
        assert cart.cart[0]["status"] == "completed"
        with open(cart.cart[0]["file_path"], "rb") as saved:
            assert saved.read() == content


@pytest.mark.asyncio
async def test_retry_does_not_append_to_an_old_partial_file(start, tmp_path):
    async with start(download_schedule=_schedule()) as (cart, api):
        await api.post("/api/cart", json=_movie(1000))
        item = cart.cart[0]
        (tmp_path / "temp").mkdir()
        (tmp_path / "temp" / f"{item['id']}_Winter.mkv").write_bytes(b"x" * 1000)
        old = tmp_path / "temp" / f"{item['id']}_Old name.mkv"
        old.write_bytes(b"x")
        item["temp_path"] = str(old)

        await api.post("/api/cart/start")
        await _until(lambda: _idle(cart))
        assert item["status"] == "completed"
        assert os.path.getsize(item["file_path"]) == SIZE
        assert os.listdir(tmp_path / "temp") == []


@pytest.mark.asyncio
@pytest.mark.parametrize("stop", ["clean", "killed"])
async def test_interrupted_download_is_whole_after_a_restart(tmp_path, provider, monkeypatch, stop):
    from app import main

    monkeypatch.setenv("DATA_DIR", str(tmp_path))
    _write_config(tmp_path, provider.url)
    _slow_and_big(provider)
    async with main.app.router.lifespan_context(main.app):
        cart = main.app.state.cart_service
        await cart.add_to_cart(_movie(1000))
        await _until(lambda: cart.progress["bytes_downloaded"] > 0)
        if stop == "killed":
            # What a kill leaves behind: the row still says "downloading".
            cart.requeue_interrupted = lambda: 0
            cart.save_cart()

    provider.speed = 0
    async with main.app.router.lifespan_context(main.app):
        cart = main.app.state.cart_service
        assert [i["status"] for i in cart.cart] == ["queued"]
        assert cart.start_if_allowed() is True
        await _until(lambda: _idle(cart))
        assert cart.cart[0]["status"] == "completed"
        assert os.path.getsize(cart.cart[0]["file_path"]) == BIG


@pytest.mark.asyncio
async def test_unexpected_error_fails_one_item_and_not_the_queue(start):
    async with start() as (cart, api):
        broken = _movie(1000) | {"content_type": "series", "season": "not a number", "series_name": "Show"}
        await api.post("/api/cart/batch", json={"selections": [_movie(1001, name="Spring")]})
        await _until(lambda: _idle(cart))
        await api.post("/api/cart", json=broken)
        await api.post("/api/cart", json=_movie(1002, name="Autumn"))
        await _until(lambda: _idle(cart))
        assert [i["status"] for i in cart.cart] == ["completed", "failed", "completed"]


# ---------------------------------------------------------------------------
# Files in the library
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_same_name_from_another_source_is_kept_beside_the_first(start, provider, tmp_path):
    folder = tmp_path / "library" / "Films" / "Winter"
    async with start() as (cart, api):

        async def download(source: str, size: int) -> None:
            provider.file_size = size
            await api.post("/api/cart", json=_movie(1000, source))
            await _until(lambda: _idle(cart))

        await download("s1", 1000)
        await download("s2", 2000)
        assert {f.name: f.stat().st_size for f in folder.iterdir()} == {
            "Winter.mkv": 1000,
            "Winter - Version 2.mkv": 2000,
        }
        # Downloading either one again replaces its own file.
        await download("s1", 1500)
        await download("s2", 2500)
        assert {f.name: f.stat().st_size for f in folder.iterdir()} == {
            "Winter.mkv": 1500,
            "Winter - Version 2.mkv": 2500,
        }


@pytest.mark.asyncio
async def test_failed_rename_keeps_the_download_and_the_old_file(start, tmp_path, monkeypatch):
    async with start() as (cart, _api):
        temp, final = tmp_path / "new.mkv", tmp_path / "library" / "Winter.mkv"
        final.parent.mkdir()
        final.write_bytes(b"old")
        temp.write_bytes(b"new film")
        item = {"id": "one", "name": "Winter"}

        def refuse(*_args):
            raise PermissionError("in use")

        with monkeypatch.context() as patch:
            patch.setattr(cart_module.os, "replace", refuse)
            assert await cart._move_temp_to_destination(item, str(temp), str(final)) is False
        assert item["status"] == "move_failed"
        assert final.read_bytes() == b"old"
        with open(item["temp_path"], "rb") as kept:
            assert kept.read() == b"new film"
        assert await cart._move_temp_to_destination(item, item["temp_path"], str(final)) is True
        assert final.read_bytes() == b"new film"


@pytest.mark.asyncio
@pytest.mark.parametrize("outcome", ["ok", "timeout"])
async def test_ffmpeg_keeps_every_track_and_leaves_no_partial_copy(start, tmp_path, monkeypatch, outcome):
    video = tmp_path / "Winter.mp4"
    video.write_bytes(b"video")
    commands = []

    def run(cmd, **_kwargs):
        commands.append(cmd)
        with open(cmd[-1], "wb") as out:
            out.write(b"remux")
        if outcome == "timeout":
            raise subprocess.TimeoutExpired(cmd, 120)
        return subprocess.CompletedProcess(cmd, 0, "", "")

    async with start() as (cart, _api):
        monkeypatch.setattr(cart_module.subprocess, "run", run)
        if outcome == "timeout":
            with pytest.raises(subprocess.TimeoutExpired):
                await cart._embed_ffmpeg_metadata(str(video), {"title": "Winter"})
        else:
            await cart._embed_ffmpeg_metadata(str(video), {"title": "Winter"})
    assert commands[0][commands[0].index("-map") + 1] == "0"
    assert video.read_bytes() == (b"remux" if outcome == "ok" else b"video")
    assert not [f for f in os.listdir(tmp_path) if "meta_tmp" in f]


# ---------------------------------------------------------------------------
# Settings file
# ---------------------------------------------------------------------------


def test_interrupted_save_keeps_the_previous_settings(tmp_path, monkeypatch):
    config = ConfigService(str(tmp_path))
    config.config["options"]["marker"] = 1
    config.save()

    def full_disk(_fd):
        raise OSError("No space left on device")

    config.config["options"]["marker"] = 2
    monkeypatch.setattr("app.services.config_service.os.fsync", full_disk)
    with pytest.raises(OSError, match="No space left"):
        config.save()
    assert ConfigService(str(tmp_path)).load()["options"]["marker"] == 1
    assert "config.json.tmp" not in os.listdir(tmp_path)


def test_unreadable_settings_are_copied_before_being_replaced(tmp_path):
    (tmp_path / "config.json").write_text('{"sources": [')
    config = ConfigService(str(tmp_path))
    config.load()
    config.save()
    assert (tmp_path / "config.json.unreadable").read_text() == '{"sources": ['


# ---------------------------------------------------------------------------
# A provider that comes and goes
# ---------------------------------------------------------------------------


@pytest.fixture()
def quick_retries(monkeypatch):
    monkeypatch.setattr(cart_module, "NETWORK_RETRY_DELAYS", (0, 0, 0, 0))


def _content(item: dict) -> bytes:
    with open(item["file_path"], "rb") as f:
        return f.read()


@pytest.mark.asyncio
@pytest.mark.parametrize("resumable", [True, False])
async def test_download_goes_on_after_lost_connections(start, provider, quick_retries, resumable):
    provider.file_size = BIG
    provider.resumable = resumable
    provider.cuts = [600_000] * 4 if resumable else [1_500_000] * 3
    async with start() as (cart, api):
        await api.post("/api/cart", json=_movie(1000))
        await _until(lambda: _idle(cart))
        assert cart.cart[0]["status"] == "completed", cart.cart[0]["error"]
        assert _content(cart.cart[0]) == provider.media(0, BIG)
        assert not cart.cart[0].get("retried_once")


@pytest.mark.asyncio
async def test_connection_always_cut_at_the_same_place_ends_in_a_failure(start, provider, quick_retries):
    provider.file_size = BIG
    provider.resumable = False
    provider.cuts = [1_500_000] * 50
    async with start() as (cart, api):
        await api.post("/api/cart", json=_movie(1000))
        await _until(lambda: _idle(cart))
        assert cart.cart[0]["status"] == "failed"
        assert "connection to the provider was lost" in cart.cart[0]["error"]
        assert len(provider.cuts) > 40
        assert os.listdir(cart.config_service.get_download_temp_path()) == []


@pytest.mark.asyncio
async def test_short_outage_does_not_fail_the_queue(start, provider, monkeypatch):
    monkeypatch.setattr(cart_module, "NETWORK_RETRY_DELAYS", (1, 1, 1, 1))
    async with start() as (cart, api):
        connect = httpx.AsyncHTTPTransport.handle_async_request
        down = True

        async def unreachable(self, request):
            if down:
                raise httpx.ConnectError("All connection attempts failed")
            return await connect(self, request)

        monkeypatch.setattr(httpx.AsyncHTTPTransport, "handle_async_request", unreachable)
        selections = [_movie(1000 + n, name=f"Movie {n}") for n in range(3)]
        await api.post("/api/cart/batch", json={"selections": selections})
        await _until(lambda: "Connection lost" in (cart.cart[0]["error"] or ""))
        down = False
        await _until(lambda: _idle(cart))
        assert [item["status"] for item in cart.cart] == ["completed"] * 3


@pytest.mark.asyncio
@pytest.mark.parametrize("wait", ["stalled", "retry"])
async def test_cancel_is_immediate_while_the_provider_is_silent(start, provider, wait):
    provider.file_size = BIG
    if wait == "stalled":
        provider.stalled.set()
    else:
        provider.cuts = [600_000]
    async with start() as (cart, api):
        await api.post("/api/cart/batch", json={"selections": [_movie(1000), _movie(1001, name="Spring")]})
        if wait == "stalled":
            await _until(lambda: cart._download_progress["bytes_downloaded"] > 0)
            await asyncio.sleep(0.2)
        else:
            await _until(lambda: "Connection lost" in (cart.cart[0]["error"] or ""))
        assert (await api.post("/api/cart/cancel")).status_code == 200
        await _until(lambda: cart.cart[0]["status"] == "cancelled", seconds=2)
        provider.stalled.clear()
        await _until(lambda: _idle(cart))
        assert cart.cart[1]["status"] == "completed"
        assert os.listdir(cart.config_service.get_download_temp_path()) == []


# ---------------------------------------------------------------------------
# The copy into the library, when it is on another disk
# ---------------------------------------------------------------------------

MB = 1024 * 1024


@pytest.fixture()
def other_disk(monkeypatch):
    """The library is on another disk, which writes one more megabyte each time the test releases this."""
    written = threading.Semaphore(0)

    def rename(*_args):
        raise OSError(errno.EXDEV, "Invalid cross-device link")

    monkeypatch.setattr(cart_module.os, "rename", rename)
    monkeypatch.setattr(cart_module, "_COPY_SYNC_BYTES", MB)
    monkeypatch.setattr(cart_module, "_write_to_disk", lambda _fd: written.acquire(timeout=10))
    yield written
    written.release(100)


@pytest.mark.asyncio
async def test_a_copy_tells_how_far_it_is(start, provider, other_disk):
    provider.file_size = 3 * MB
    async with start() as (cart, api):

        async def moves() -> list[dict]:
            return (await api.get("/api/cart/status")).json()["moves"]

        await api.post("/api/cart", json=_movie(1000))
        item = cart.cart[0]
        await _until(lambda: cart._moves)
        assert await moves() == [{"id": item["id"], "bytes_done": 0, "total_bytes": 3 * MB, "speed": 0}]
        other_disk.release()
        await _until(lambda: cart._moves[item["id"]]["bytes_done"] == MB)
        (move,) = await moves()
        assert move["speed"] > 0
        assert cart.get_status()["current"]["id"] == item["id"]
        assert not os.path.exists(item["file_path"])
        other_disk.release(100)
        await _until(lambda: item["status"] == "completed")
        await _until(lambda: not cart._moves)
        assert os.path.getsize(item["file_path"]) == 3 * MB
        assert os.listdir(os.path.dirname(item["file_path"])) == [os.path.basename(item["file_path"])]
        assert os.listdir(cart.config_service.get_download_temp_path()) == []


@pytest.mark.asyncio
async def test_a_copy_can_be_cancelled(start, provider, other_disk):
    provider.file_size = 3 * MB
    async with start() as (cart, api):
        await api.post("/api/cart/batch", json={"selections": [_movie(1000), _movie(1001, name="Spring")]})
        first, second = cart.cart
        await _until(lambda: cart._moves)
        assert (await api.post("/api/cart/cancel")).status_code == 200
        other_disk.release(100)
        await _until(lambda: second["status"] == "completed" and not cart._moves)
        assert first["status"] == "cancelled"
        assert os.listdir(os.path.dirname(first["file_path"])) == []
        assert os.listdir(cart.config_service.get_download_temp_path()) == []


@pytest.mark.asyncio
async def test_a_move_tried_again_tells_how_far_it_is_and_cancels_nothing(start, tmp_path, other_disk):
    temp = tmp_path / "kept.mkv"
    temp.write_bytes(b"x" * 3 * MB)
    async with start() as (cart, api):
        item = {**_movie(1000), "id": "one", "status": "move_failed", "temp_path": str(temp)}
        cart._download_cart.append(item)
        retry = asyncio.create_task(api.post("/api/cart/one/retry"))
        await _until(lambda: cart._moves)
        status = cart.get_status()
        assert (status["is_running"], status["moves"][0]["id"]) == (False, "one")
        assert not cart.cancel_download()
        other_disk.release(100)
        assert (await retry).json()["result"] == "moved"
        assert not cart._moves
        assert os.path.getsize(item["file_path"]) == 3 * MB


def test_a_disk_that_cannot_flush_still_gets_its_copy_but_a_full_one_is_an_error(tmp_path, monkeypatch):
    source, target = tmp_path / "source", tmp_path / "target"
    source.write_bytes(b"film")
    os.utime(source, (1_000_000_000, 1_000_000_000))
    reason = errno.EINVAL

    def flush(_fd):
        raise OSError(reason, "no")

    monkeypatch.setattr(cart_module.os, "fdatasync", flush, raising=False)
    cart_module.copy_file(str(source), str(target), lambda _done: None)
    assert target.read_bytes() == b"film"
    assert target.stat().st_mtime == 1_000_000_000
    reason = errno.ENOSPC
    with pytest.raises(OSError, match="no"):
        cart_module.copy_file(str(source), str(target), lambda _done: None)


def test_missing_names_still_give_a_file_name(tmp_path, provider):
    _write_config(tmp_path, provider.url)
    cart = cart_module.CartService(ConfigService(str(tmp_path)), None, None, None)
    episode = {"content_type": "series", "name": "Pilot", "series_name": None, "season": "1", "episode_num": 2}
    assert os.path.basename(cart.build_download_filepath(episode)) == "Pilot S01E02.mp4"
    movie = {"content_type": "vod", "name": None, "container_extension": "mkv"}
    assert os.path.basename(cart.build_download_filepath(movie)) == "untitled.mkv"
