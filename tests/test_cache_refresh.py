"""Focused cache refresh behavior tests."""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
import json
import os

from app.background import BackgroundWorker
from app.database import DB_NAME, db_connect, init_db
from app.services.cache_service import CacheService
from app.services.config_service import ConfigService
from app.services.http_client import HttpClientService
from tests.fetched import fetched


def _build_cache_service(tmp_path) -> CacheService:
    config = {
        "sources": [
            {
                "id": "src-1",
                "name": "Primary",
                "host": "http://provider.test",
                "username": "user",
                "password": "pass",
                "enabled": True,
                "prefix": "",
                "filters": {
                    "live": {"groups": [], "channels": []},
                    "vod": {"groups": [], "channels": []},
                    "series": {"groups": [], "channels": []},
                },
            }
        ],
        "filters": {
            "live": {"groups": [], "channels": []},
            "vod": {"groups": [], "channels": []},
            "series": {"groups": [], "channels": []},
        },
        "content_types": {"live": True, "vod": True, "series": True},
        "options": {"cache_ttl": 3600, "refresh_interval": 3600},
    }
    (tmp_path / "config.json").write_text(json.dumps(config))
    init_db(os.path.join(tmp_path, DB_NAME))
    cfg = ConfigService(str(tmp_path))
    cfg.load()
    return CacheService(cfg, HttpClientService())


def _seed_existing_source(cache: CacheService):
    old_vod_streams = [{"stream_id": "vod-old", "name": "Old Movie", "category_id": "20"}]
    old_series = [{"series_id": "series-old", "name": "Legacy Series", "category_id": "30"}]
    cache._api_cache["sources"] = {
        "src-1": {
            "live_categories": [{"category_id": "10", "category_name": "Old Live"}],
            "vod_categories": [{"category_id": "20", "category_name": "Old VOD"}],
            "series_categories": [{"category_id": "30", "category_name": "Old Series"}],
            "live_streams": [{"stream_id": "live-old", "name": "Old Live", "category_id": "10"}],
            "vod_streams": old_vod_streams,
            "series": old_series,
            "last_refresh": "2026-04-09T12:00:00",
        }
    }
    cache._api_cache["last_refresh"] = "2026-04-09T12:00:00"
    return old_vod_streams, old_series


def _partial_refresh_responses() -> dict:
    return {
        "get_live_categories": {
            "ok": True,
            "action": "get_live_categories",
            "data": [{"category_id": "10", "category_name": "Fresh Live"}],
            "status_code": 200,
            "duration_ms": 10,
            "attempts": 1,
            "error": None,
        },
        "get_vod_categories": {
            "ok": True,
            "action": "get_vod_categories",
            "data": [{"category_id": "20", "category_name": "Fresh VOD"}],
            "status_code": 200,
            "duration_ms": 10,
            "attempts": 1,
            "error": None,
        },
        "get_series_categories": {
            "ok": True,
            "action": "get_series_categories",
            "data": [{"category_id": "30", "category_name": "Fresh Series"}],
            "status_code": 200,
            "duration_ms": 10,
            "attempts": 1,
            "error": None,
        },
        "get_live_streams": {
            "ok": True,
            "action": "get_live_streams",
            "data": [{"stream_id": "live-new", "name": "Fresh Live", "category_id": "10"}],
            "status_code": 200,
            "duration_ms": 12,
            "attempts": 1,
            "error": None,
        },
        "get_vod_streams": {
            "ok": False,
            "action": "get_vod_streams",
            "data": None,
            "status_code": 400,
            "duration_ms": 14,
            "attempts": 1,
            "error": {
                "type": "http_error",
                "message": "HTTP 400 while fetching get_vod_streams",
                "status_code": 400,
            },
        },
        "get_series": {
            "ok": True,
            "action": "get_series",
            "data": [{"series_id": "series-new", "name": "Fresh Series", "category_id": "30"}],
            "status_code": 200,
            "duration_ms": 11,
            "attempts": 1,
            "error": None,
        },
    }


def test_refresh_cache_preserves_stale_data_on_partial_failure(tmp_path):
    cache = _build_cache_service(tmp_path)

    class _Webhook:
        def __init__(self):
            self.events = []

        async def publish_event(self, event_name, data):
            self.events.append((event_name, data))

    webhook = _Webhook()
    cache.webhook_service = webhook
    old_vod_streams, _ = _seed_existing_source(cache)
    responses = _partial_refresh_responses()

    async def fake_fetch(worker, _host, _username, _password, action, retries=2, on_received=None):
        return fetched(worker, responses[action], action)

    cache.fetch_from_upstream = fake_fetch

    refreshed = asyncio.run(cache.refresh_cache())

    assert refreshed is True
    progress = cache.load_refresh_progress()
    assert progress["status"] == "partial"
    assert progress["summary"]["failed_steps"] == 1
    assert progress["summary"]["preserved_steps"] == 1
    assert progress["summary"]["partial_sources"] == 1

    source_result = progress["source_results"][0]
    assert source_result["status"] == "partial"
    assert source_result["errors"][0]["label"] == "VOD streams"
    assert source_result["errors"][0]["preserved_existing"] is True

    vod_step = next(step for step in source_result["steps"] if step["key"] == "vod_streams")
    assert vod_step["status"] == "failed"
    assert vod_step["preserved_existing"] is True
    assert vod_step["count"] == len(old_vod_streams)

    refreshed_source = cache._api_cache["sources"]["src-1"]
    assert refreshed_source["live_streams"][0]["stream_id"] == "live-new"
    assert refreshed_source["vod_streams"][0]["stream_id"] == old_vod_streams[0]["stream_id"]
    assert refreshed_source["vod_streams"][0]["name"] == old_vod_streams[0]["name"]
    assert refreshed_source["series"][0]["series_id"] == "series-new"
    assert cache._api_cache["last_refresh"] is not None
    assert [event for event, _ in webhook.events] == ["cache.refresh.started", "cache.refresh.completed"]
    assert webhook.events[-1][1]["status"] == "partial"


def test_refresh_cache_replaces_successful_steps_in_database(tmp_path):
    cache = _build_cache_service(tmp_path)
    _seed_existing_source(cache)
    cache._save_cache_to_disk_sync()

    responses = _partial_refresh_responses()
    responses["get_vod_streams"] = {
        "ok": True,
        "action": "get_vod_streams",
        "data": [{"stream_id": "vod-new", "name": "Fresh Movie", "category_id": "20"}],
        "status_code": 200,
        "duration_ms": 10,
        "attempts": 1,
        "error": None,
    }

    async def fake_fetch(worker, _host, _username, _password, action, retries=2, on_received=None):
        return fetched(worker, responses[action], action)

    cache.fetch_from_upstream = fake_fetch
    assert asyncio.run(cache.refresh_cache()) is True

    conn = db_connect(os.path.join(tmp_path, DB_NAME))
    try:
        stream_rows = conn.execute(
            "SELECT content_type, stream_id FROM streams ORDER BY content_type, stream_id"
        ).fetchall()
        category_rows = conn.execute(
            "SELECT content_type, category_id FROM source_categories ORDER BY content_type, category_id"
        ).fetchall()
        fts_old = conn.execute(
            "SELECT COUNT(*) FROM streams_fts WHERE streams_fts MATCH ?", ("Old",)
        ).fetchone()[0]
        fts_new = conn.execute(
            "SELECT COUNT(*) FROM streams_fts WHERE streams_fts MATCH ?", ("Fresh",)
        ).fetchone()[0]
    finally:
        conn.close()

    assert [(row["content_type"], row["stream_id"]) for row in stream_rows] == [
        ("live", "live-new"),
        ("series", "series-new"),
        ("vod", "vod-new"),
    ]
    assert [(row["content_type"], row["category_id"]) for row in category_rows] == [
        ("live", "10"),
        ("series", "30"),
        ("vod", "20"),
    ]
    assert fts_old == 0
    assert fts_new == 3


def test_refresh_cache_dispatches_failure_notification(tmp_path):
    cache = _build_cache_service(tmp_path)
    _seed_existing_source(cache)
    responses = _partial_refresh_responses()
    sent_statuses = []

    class FakeNotificationService:
        async def send_cache_refresh_failure_notification(self, progress):
            sent_statuses.append(progress["status"])

    cache.notification_service = FakeNotificationService()

    async def fake_fetch(worker, _host, _username, _password, action, retries=2, on_received=None):
        return fetched(worker, responses[action], action)

    cache.fetch_from_upstream = fake_fetch

    refreshed = asyncio.run(cache.refresh_cache())

    assert refreshed is True
    assert sent_statuses == ["partial"]


def test_refresh_reports_browse_category_phase_before_completion(tmp_path):
    cache = _build_cache_service(tmp_path)
    responses = _partial_refresh_responses()
    category_started = asyncio.Event()
    release_categories = asyncio.Event()

    async def fake_fetch(worker, _host, _username, _password, action, retries=2, on_received=None):
        return fetched(worker, responses[action], action)

    async def refresh_categories():
        category_started.set()
        await release_categories.wait()

    cache.fetch_from_upstream = fake_fetch

    async def exercise():
        refresh_task = asyncio.create_task(cache.refresh_cache(on_cache_refreshed=refresh_categories))
        await category_started.wait()

        progress = cache.load_refresh_progress()
        assert progress["in_progress"] is True
        assert progress["phase"] == "categories"
        assert progress["current_step"] == "Refreshing configured browse categories..."
        assert progress["percent"] == 85
        persisted_progress = await cache.load_refresh_progress_async()
        assert persisted_progress["phase"] == "categories"
        assert persisted_progress["percent"] == 85

        release_categories.set()
        assert await refresh_task is True

    asyncio.run(exercise())

    progress = cache.load_refresh_progress()
    assert progress["in_progress"] is False
    assert progress["phase"] == "complete"
    assert progress["percent"] == 100


def test_refresh_cache_slims_memory_cache_when_persistence_fails(tmp_path):
    cache = _build_cache_service(tmp_path)
    responses = _partial_refresh_responses()
    responses["get_vod_streams"]["ok"] = True
    responses["get_vod_streams"]["data"] = [
        {
            "stream_id": "vod-new",
            "name": "New Movie",
            "category_id": "20",
            "plot": "Large metadata that must not remain in memory",
        }
    ]

    async def fake_fetch(worker, _host, _username, _password, action, retries=2, on_received=None):
        return fetched(worker, responses[action], action)

    async def failed_save(_worker, _full_lists, _on_progress):
        raise RuntimeError("database unavailable")

    cache.fetch_from_upstream = fake_fetch
    cache.save_cache_to_disk_async = failed_save

    refreshed = asyncio.run(cache.refresh_cache())

    assert refreshed is False
    assert cache.load_refresh_progress()["status"] == "failed"
    stream = cache._api_cache["sources"]["src-1"]["vod_streams"][0]
    assert stream["stream_id"] == "vod-new"
    assert "plot" not in stream


def test_refresh_cache_does_not_overlap(tmp_path):
    cache = _build_cache_service(tmp_path)
    active = 0
    maximum_active = 0

    async def fake_refresh(_callback=None):
        nonlocal active, maximum_active
        active += 1
        maximum_active = max(maximum_active, active)
        await asyncio.sleep(0.01)
        active -= 1
        return True

    cache._refresh_cache_locked = fake_refresh

    async def exercise():
        return await asyncio.gather(cache.refresh_cache(), cache.refresh_cache())

    results = asyncio.run(exercise())

    assert sorted(results) == [False, True]
    assert maximum_active == 1


def test_start_refresh_owns_one_background_task(tmp_path):
    cache = _build_cache_service(tmp_path)
    started = 0

    async def fake_refresh(on_cache_refreshed=None):
        nonlocal started
        started += 1
        await asyncio.sleep(0)
        return True

    cache.refresh_cache = fake_refresh

    async def exercise():
        assert cache.start_refresh() is True
        assert cache.start_refresh() is False
        await cache._refresh_task
        assert cache.start_refresh() is True
        await cache._refresh_task

    asyncio.run(exercise())

    assert started == 2


def test_cancel_refresh_stops_task_and_persists_terminal_state(tmp_path):
    cache = _build_cache_service(tmp_path)
    first_fetch_started = asyncio.Event()
    calls = []

    async def blocked_fetch(worker, _host, _username, _password, action, retries=2, on_received=None):
        calls.append(action)
        first_fetch_started.set()
        await asyncio.Event().wait()

    cache.fetch_from_upstream = blocked_fetch

    async def exercise():
        assert cache.start_refresh() is True
        await first_fetch_started.wait()

        assert await cache.cancel_refresh() is True
        await asyncio.sleep(0)

    asyncio.run(exercise())

    assert calls == ["get_live_categories"]
    assert cache._refresh_task is None
    assert cache._api_cache["refresh_in_progress"] is False
    assert cache.load_refresh_progress()["status"] == "cancelled"

    conn = db_connect(os.path.join(tmp_path, DB_NAME))
    try:
        row = conn.execute(
            "SELECT in_progress, status, current_step, last_error FROM refresh_progress WHERE id = 1"
        ).fetchone()
    finally:
        conn.close()

    assert row["in_progress"] == 0
    assert row["status"] == "cancelled"
    assert row["current_step"] == "Cancelled"
    assert row["last_error"] == "Cancelled by user"


def test_cancel_refresh_does_not_publish_partial_cache_or_run_callback(tmp_path):
    cache = _build_cache_service(tmp_path)
    old_vod_streams, _ = _seed_existing_source(cache)
    second_fetch_started = asyncio.Event()
    calls = []
    callback_calls = []

    async def fetch_with_block(worker, _host, _username, _password, action, retries=2, on_received=None):
        calls.append(action)
        if action == "get_live_categories":
            result = {"ok": True, "data": [{"category_id": "10", "category_name": "Fresh Live"}], "duration_ms": 1}
            return fetched(worker, result, action)
        second_fetch_started.set()
        await asyncio.Event().wait()

    async def post_refresh_callback():
        callback_calls.append(True)

    cache.fetch_from_upstream = fetch_with_block

    async def exercise():
        assert cache.start_refresh(on_cache_refreshed=post_refresh_callback) is True
        await second_fetch_started.wait()
        assert await cache.cancel_refresh() is True

    asyncio.run(exercise())

    assert calls == ["get_live_categories", "get_vod_categories"]
    assert callback_calls == []
    assert cache._api_cache["sources"]["src-1"]["vod_streams"] == old_vod_streams
    assert cache.load_refresh_progress()["status"] == "cancelled"


class _StubResponse:
    status_code = 200

    async def aiter_bytes(self):
        yield b'[{"category_id": "1", '
        yield b'"category_name": "A"}]'


class _StubClient:
    def __init__(self):
        self.calls = 0

    @asynccontextmanager
    async def stream(self, method, url, params=None):
        self.calls += 1
        yield _StubResponse()


class _StubHttpClient:
    def __init__(self, client):
        self._client = client

    async def get_client(self):
        return self._client


def test_fetch_from_upstream_defers_to_active_transfer(tmp_path):
    from app.services.provider_gate import ProviderGate

    cache = _build_cache_service(tmp_path)
    gate = ProviderGate(poll_interval=0.01)
    cache.provider_gate = gate
    client = _StubClient()
    cache.http_client = _StubHttpClient(client)

    async def exercise():
        worker = BackgroundWorker(str(tmp_path))
        await gate.begin_transfer()
        task = asyncio.create_task(
            cache.fetch_from_upstream(worker, "http://provider.test", "user", "pass", "get_live_categories")
        )
        await asyncio.sleep(0.05)
        assert client.calls == 0  # fetch is parked while the download streams
        assert not task.done()
        gate.end_transfer()
        try:
            return await asyncio.wait_for(task, timeout=30)
        finally:
            await worker.close()

    result = asyncio.run(exercise())

    assert result["ok"] is True
    assert client.calls == 1
    assert not gate.has_background_fetches()


def test_transfer_handshake_waits_for_inflight_fetch(tmp_path):
    from app.services.provider_gate import ProviderGate

    cache = _build_cache_service(tmp_path)
    gate = ProviderGate(poll_interval=0.01)
    cache.provider_gate = gate
    client = _StubClient()
    cache.http_client = _StubHttpClient(client)

    fetch_started = asyncio.Event()
    release_fetch = asyncio.Event()

    class _BlockingClient(_StubClient):
        @asynccontextmanager
        async def stream(self, method, url, params=None):
            fetch_started.set()
            await release_fetch.wait()
            async with super().stream(method, url, params=params) as response:
                yield response

    cache.http_client = _StubHttpClient(_BlockingClient())

    async def exercise():
        worker = BackgroundWorker(str(tmp_path))
        task = asyncio.create_task(
            cache.fetch_from_upstream(worker, "http://provider.test", "user", "pass", "get_live_categories")
        )
        await fetch_started.wait()
        transfer = asyncio.create_task(gate.begin_transfer())
        await asyncio.sleep(0.05)
        assert not gate.is_transferring()  # download must not start mid-fetch
        assert not transfer.done()
        release_fetch.set()
        await asyncio.wait_for(transfer, timeout=1)
        assert gate.is_transferring()
        gate.end_transfer()
        try:
            return await asyncio.wait_for(task, timeout=30)
        finally:
            await worker.close()

    result = asyncio.run(exercise())

    assert result["ok"] is True


# ---------------------------------------------------------------------------
# What the pages see while a refresh runs
# ---------------------------------------------------------------------------


def test_progress_moves_while_lists_arrive_and_are_saved(tmp_path, monkeypatch):
    monkeypatch.setattr("app.services.cache_service._PROGRESS_PACE_SECONDS", 0)
    cache = _build_cache_service(tmp_path)
    lists = {
        "get_live_categories": [{"category_id": "1", "category_name": "Group"}],
        "get_vod_categories": [{"category_id": "1", "category_name": "Group"}],
        "get_series_categories": [{"category_id": "1", "category_name": "Group"}],
        "get_live_streams": [{"stream_id": n, "name": f"Channel {n}"} for n in range(50)],
        "get_vod_streams": [{"stream_id": n, "name": f"Movie {n}"} for n in range(5000)],
        "get_series": [{"series_id": n, "name": f"Series {n}"} for n in range(50)],
    }

    async def fake_fetch(worker, _host, _username, _password, action, retries=2, on_received=None):
        for size in (100, 200, 300, 400):
            on_received(size)
        return fetched(worker, {"ok": True, "data": lists[action], "duration_ms": 1}, action)

    cache.fetch_from_upstream = fake_fetch
    seen: list[dict] = []
    monkeypatch.setattr(
        "app.services.cache_service.announce",
        lambda topic: seen.append(dict(cache._api_cache["refresh_progress"])) if topic == "refresh" else None,
    )

    def run() -> list[dict]:
        seen.clear()
        assert asyncio.run(cache.refresh_cache()) is True
        return list(seen)

    def movies(progress: dict) -> dict:
        return next(step for step in progress["source_results"][0]["steps"] if step["key"] == "vod_streams")

    first = run()
    assert {movies(p)["received"] for p in first} == {0, 100, 200, 300, 400}
    assert {movies(p)["expected"] for p in first} == {0}
    saving = {p["percent"] for p in first if p["phase"] == "saving"}
    assert min(saving) == 60 and max(saving) == 85 and len(saving) > 4
    preparing = {p["percent"] for p in first if p["phase"] == "browse"}
    assert min(preparing) == 85 and max(preparing) < 95 and len(preparing) > 4
    assert {p["current_source_name"] for p in first if p["phase"] == "saving"} >= {"Primary"}

    # The second time, the size of each list is known: it counts while it arrives.
    second = run()
    assert {movies(p)["expected"] for p in second} == {400}
    arriving = {p["percent"] for p in second if movies(p)["status"] == "running"}
    assert len(arriving) >= 4
    for progress in (first, second):
        percents = [p["percent"] for p in progress]
        assert percents == sorted(percents) and percents[-1] == 100


def test_size_of_a_list_is_remembered_after_a_failure():
    done = {"key": "series", "status": "success", "received": 70, "expected": 50}
    cut = {"key": "vod_streams", "status": "failed", "received": 10, "expected": 90}
    old = {"key": "live_streams", "status": "success"}  # saved by an earlier version
    sizes = CacheService._expected_sizes([{"source_id": "s1", "steps": [done, cut, old]}])
    assert sizes == {("s1", "series"): 70, ("s1", "vod_streams"): 90, ("s1", "live_streams"): 0}


# ---------------------------------------------------------------------------
# The TV guide, last part of a refresh
# ---------------------------------------------------------------------------


class _Guide:
    """Stands for the EpgService."""

    def __init__(self, due: bool = True):
        self.due = due
        self.started = asyncio.Event()
        self.hold = False

    def is_refresh_due(self) -> bool:
        return self.due

    async def refresh_epg_cache(self, on_progress) -> None:
        self.started.set()
        for size in (100, 200, 400):
            on_progress("received", "src-1", size)
        if self.hold:
            await asyncio.Event().wait()
        on_progress("fetched", "src-1", True)
        for share in (0.5, 1):
            on_progress("merged", "", share)


def _cache_with_guide(tmp_path, monkeypatch, guide: _Guide) -> tuple[CacheService, list[dict]]:
    monkeypatch.setattr("app.services.cache_service._PROGRESS_PACE_SECONDS", 0)
    cache = _build_cache_service(tmp_path)
    responses = _partial_refresh_responses()
    responses["get_vod_streams"] = {"ok": True, "data": [{"stream_id": 1, "name": "Movie"}], "duration_ms": 1}

    async def fake_fetch(worker, _host, _username, _password, action, retries=2, on_received=None):
        return fetched(worker, responses[action], action)

    cache.fetch_from_upstream = fake_fetch
    cache.epg_service = guide
    seen: list[dict] = []
    monkeypatch.setattr(
        "app.services.cache_service.announce",
        lambda topic: seen.append(dict(cache._api_cache["refresh_progress"])) if topic == "refresh" else None,
    )
    return cache, seen


def test_the_guide_is_the_last_part_of_the_progress(tmp_path, monkeypatch):
    guide = _Guide()
    cache, seen = _cache_with_guide(tmp_path, monkeypatch, guide)
    monitored = []

    async def after_refresh():
        monitored.append(cache._api_cache["refresh_progress"]["phase"])

    cache.after_refresh = after_refresh
    for expected in (0, 400):  # the size of the last guide is what the next one is measured with
        seen.clear()
        assert asyncio.run(cache.refresh_cache()) is True
        phases = list(dict.fromkeys(p["phase"] for p in seen))
        assert phases == ["sources", "saving", "browse", "guide", "complete"]
        percents = [p["percent"] for p in seen]
        assert percents == sorted(percents) and percents[-1] == 100
        browse = [p for p in seen if p["phase"] == "browse"]
        assert {p["current_source_name"] for p in browse} >= {"", "movies", "series", "channels"}
        assert browse[0]["percent"] == 63 and len({p["percent"] for p in browse}) >= 4
        during = [p for p in seen if p["phase"] == "guide"]
        assert 65 < during[0]["percent"] < 75 and during[-1]["percent"] == 99
        assert {p["source_results"][0]["guide"]["received"] for p in during} == {0, 100, 200, 400}
        assert {p["source_results"][0]["guide"]["expected"] for p in during} == {expected}
    # New episodes do not wait for the guide, and are looked for once.
    assert monitored == ["guide", "guide"]

    guide.due = False
    seen.clear()
    assert asyncio.run(cache.refresh_cache()) is True
    assert "guide" not in {p["phase"] for p in seen}
    assert cache.load_refresh_progress()["source_results"][0]["guide"] == {
        "status": "skipped", "received": 0, "expected": 400
    }


def test_stopping_the_guide_keeps_the_refresh_complete(tmp_path, monkeypatch):
    guide = _Guide()
    guide.hold = True
    cache, _ = _cache_with_guide(tmp_path, monkeypatch, guide)

    async def exercise():
        assert cache.start_refresh() is True
        await guide.started.wait()
        assert await asyncio.wait_for(cache.cancel_refresh(), 10) is True
        assert cache._refresh_task is None

    asyncio.run(exercise())
    progress = cache.load_refresh_progress()
    assert (progress["status"], progress["phase"], progress["in_progress"]) == ("success", "complete", False)
    assert cache.get_cached("vod_streams", "src-1")[0]["name"] == "Movie"
