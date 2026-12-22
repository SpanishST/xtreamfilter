"""Monitoring that survives outages, look-alike titles, failed downloads and long queues."""

import asyncio
import json
import os

import pytest
from starlette.testclient import TestClient

from app.database import DB_NAME, db_connect, init_db
from app.routes import monitor_api
from app.services import monitor_service as monitor_module
from app.services.cache_service import CacheService
from app.services.cart_service import CartService
from app.services.config_service import ConfigService
from app.services.monitor_service import MonitorService
from app.services.provider_gate import ProviderGate
from app.services.title_match import titles_conflict


class _QuickAsyncio:
    """asyncio, without the pauses between two requests to a provider."""

    def __getattr__(self, name):
        return getattr(asyncio, name)

    @staticmethod
    async def sleep(_seconds):
        await asyncio.sleep(0)


class _Provider:
    def __init__(self):
        self.series: dict[tuple[str, str], list[dict]] = {}
        self.down: set[str] = set()
        self.calls: list[tuple[str, str]] = []

    def release(self, source: str, ref: str, count: int) -> None:
        self.series[(source, ref)] = [
            {"stream_id": f"{source}{ref}-{n}", "season": "1", "episode_num": n, "title": f"Ep {n}"}
            for n in range(1, count + 1)
        ]

    async def fetch_series_episodes(self, source_id, series_id):
        self.calls.append((source_id, str(series_id)))
        await asyncio.sleep(0)
        if source_id in self.down:
            return None
        return [dict(ep) for ep in self.series.get((source_id, str(series_id)), [])]


class _Messages:
    def __init__(self):
        self.sent: list[tuple[str, int]] = []

    async def send_monitor_notification(self, name, episodes, *_args):
        self.sent.append((name, len(episodes)))

    async def send_movie_monitor_notification(self, name, *_args):
        self.sent.append((name, 1))


class _World:
    def __init__(self, tmp_path):
        (tmp_path / "config.json").write_text(json.dumps({
            "sources": [
                {"id": sid, "name": sid, "enabled": True, "host": "http://provider.test", "username": "u", "password": "p"}
                for sid in ("A", "B")
            ],
            "options": {"download_path": str(tmp_path / "dl")},
        }))
        self.db_path = os.path.join(str(tmp_path), DB_NAME)
        init_db(self.db_path)
        config = ConfigService(str(tmp_path))
        config.load()
        self.provider, self.messages = _Provider(), _Messages()
        self.cache = CacheService(config, None, None)
        self.cart = CartService(config, None, self.messages, self.provider, None)
        self.cart._try_start_worker = lambda: False
        self.monitor = MonitorService(config, self.cache, self.provider, self.messages, self.cart)
        from fastapi import FastAPI

        app = FastAPI()
        app.state.config_service, app.state.monitor_service = config, self.monitor
        app.state.cart_service, app.state.xtream_service = self.cart, self.provider
        app.include_router(monitor_api.router)
        self.api = TestClient(app)

    def follow(self, *pairs, **fields) -> dict:
        """Monitor "Show" on (source, ref) pairs and return the entry."""
        body = {
            "series_name": "Show", "canonical_name": "Show", "scope": "new_only", "action": "both",
            "monitor_sources": [{"source_id": s, "series_ref": r} for s, r in pairs],
            "source_id": pairs[0][0] if len(pairs) == 1 else None, "series_id": pairs[0][1], **fields,
        }
        answer = self.api.post("/api/monitor", json=body)
        assert answer.status_code == 200, answer.text
        return self.monitor._monitored_series[-1]

    def edit(self, entry: dict, *pairs, **fields) -> None:
        """What the Monitor panel sends when "Save" is pressed."""
        body = {
            "scope": entry["scope"], "season_filter": entry["season_filter"], "action": entry["action"],
            "canonical_name": entry["canonical_name"], "custom_category_ids": [], "source_id": None,
            "monitor_sources": [{"source_id": s, "series_ref": r} for s, r in pairs], **fields,
        }
        answer = self.api.put(f"/api/monitor/{entry['id']}", json=body)
        assert answer.status_code == 200, answer.text

    def check(self) -> list[int]:
        """Run a check; the episode numbers it added to the cart."""
        before = {item["id"] for item in self.cart.cart}
        asyncio.run(self.monitor.check_all())
        return [item["episode_num"] for item in self.cart.cart if item["id"] not in before]

    def movies(self, *rows) -> None:
        """Fill the catalogue with (source, stream id, name, TMDB id) movies."""
        conn = db_connect(self.db_path)
        try:
            conn.execute("DELETE FROM streams WHERE content_type='vod'")
            conn.executemany(
                "INSERT INTO streams (source_id, content_type, stream_id, name, category_id, data, group_name, tmdb_id) "
                "VALUES (?, 'vod', ?, ?, '1', '{}', 'Movies', ?)",
                rows,
            )
            conn.commit()
        finally:
            conn.close()

    def await_movie(self, name: str, tmdb_id: str | None = None) -> dict:
        answer = self.api.post("/api/monitor/movies", json={"movie_name": name, "tmdb_id": tmdb_id, "action": "both"})
        assert answer.status_code == 200, answer.text
        return self.monitor._monitored_movies[-1]


@pytest.fixture()
def world(tmp_path, monkeypatch):
    monkeypatch.setattr(monitor_module, "asyncio", _QuickAsyncio())
    return _World(tmp_path)


# ---- Known episodes -------------------------------------------------------


@pytest.mark.parametrize("change", ["rename", "add a source", "one season only"])
def test_edit_during_an_outage_forgets_nothing(world, change):
    world.provider.release("A", "7", 60)
    world.provider.release("B", "9", 60)
    entry = world.follow(("A", "7"))
    world.provider.down = {"A", "B"}
    if change == "rename":
        world.edit(entry, ("A", "7"), canonical_name="The Show")
    elif change == "add a source":
        world.edit(entry, ("A", "7"), ("B", "9"))
    else:
        world.edit(entry, ("A", "7"), scope="season", season_filter="1")
    assert len(entry["known_episodes"]) == 60

    world.provider.down = set()
    assert world.check() == []
    world.provider.release("A", "7", 61)
    world.provider.release("B", "9", 61)
    assert world.check() == [61]


def test_rename_asks_the_provider_nothing(world):
    world.provider.release("A", "7", 3)
    entry = world.follow(("A", "7"))
    world.provider.calls.clear()
    world.edit(entry, ("A", "7"), canonical_name="The Show")
    assert world.provider.calls == []


def test_monitoring_created_during_an_outage_does_not_download_everything(world):
    world.provider.release("A", "7", 60)
    world.provider.down = {"A"}
    world.follow(("A", "7"))
    assert world.check() == []
    world.monitor.load_monitored()  # the pending source survives a restart
    world.provider.down = set()
    assert world.check() == []
    world.provider.release("A", "7", 61)
    assert world.check() == [61]


def test_episode_released_just_before_an_edit_is_still_new(world):
    world.provider.release("A", "7", 3)
    world.provider.release("B", "9", 4)
    entry = world.follow(("A", "7"))
    world.provider.release("A", "7", 4)
    world.edit(entry, ("A", "7"), ("B", "9"))
    assert world.check() == [4]
    assert world.messages.sent == [("Show", 1)]


def test_rebuild_during_an_outage_says_so_and_keeps_the_list(world):
    world.provider.release("A", "7", 3)
    entry = world.follow(("A", "7"))
    world.provider.down = {"A"}
    assert world.api.post(f"/api/monitor/{entry['id']}/rebuild-known").status_code == 502
    assert len(entry["known_episodes"]) == 3


# ---- The same episode from two sources, failed downloads ------------------


def test_episode_added_by_hand_is_not_queued_again_from_another_source(world):
    world.provider.release("A", "7", 3)
    world.provider.release("B", "9", 3)
    world.follow(("A", "7"), ("B", "9"))
    world.provider.release("A", "7", 4)
    world.provider.release("B", "9", 4)
    asyncio.run(world.cart.add_to_cart({
        "content_type": "series", "add_mode": "episodes", "episode_ids": ["B9-4"],
        "source_id": "B", "series_id": "9", "series_name": "Show (US)",
    }))
    assert len(world.cart.cart) == 1
    assert world.check() == []


def test_failed_episode_is_tried_again_a_few_times(world):
    world.provider.release("A", "7", 1)
    world.follow(("A", "7"))
    world.provider.release("A", "7", 2)
    assert world.check() == [2]
    item = world.cart.cart[0]
    for _ in range(3):
        item["status"], item["error"] = "failed", "HTTP 404"
        assert world.check() == []
        assert item["status"] == "queued"
    item["status"] = "failed"
    world.check()
    assert item["status"] == "failed"


def test_cancelled_episode_is_left_alone(world):
    world.provider.release("A", "7", 1)
    world.follow(("A", "7"))
    world.provider.release("A", "7", 2)
    world.check()
    world.cart.cart[0]["status"] = "cancelled"
    assert world.check() == []
    assert world.cart.cart[0]["status"] == "cancelled"


def test_awaited_movie_says_what_became_of_its_download(world):
    world.movies(("A", "1", "Winter (2024)", "77"))
    entry = world.await_movie("Winter", "77")
    asyncio.run(world.monitor.check_all())

    def state():
        return world.api.get("/api/monitor/movies").json()["movies"][0]["download_status"]

    assert entry["status"] == "downloaded" and state() == "queued"
    world.cart.cart[0]["status"] = "failed"
    assert state() == "failed"
    asyncio.run(world.monitor.check_all())
    assert state() == "queued"
    world.cart.cart.clear()
    assert state() == "removed"
    world.api.put(f"/api/monitor/movies/{entry['id']}", json={"status": "watching"})
    assert state() is None


# ---- Look-alike titles ----------------------------------------------------


@pytest.mark.parametrize(("wanted", "wanted_id", "found", "found_id", "same"), [
    ("Gladiator II", None, "Gladiator", None, False),
    ("Gladiator II", None, "FR - Gladiator II (2024)", None, True),
    ("Gladiator II", "558449", "Gladiator II", "98", False),
    ("Dune (2021)", None, "Dune (1984)", None, False),
    ("Dune (2021)", None, "Dune", None, True),
    ("Dune (2021)", "438631", "Dune", "tmdb:438631", True),
    ("Blade Runner 2049", None, "Blade Runner 2049 (2017)", None, True),
])
def test_awaited_movie_is_not_mistaken_for_another(world, wanted, wanted_id, found, found_id, same):
    world.movies(("A", "1", found, found_id))
    world.await_movie(wanted, wanted_id)
    asyncio.run(world.monitor.check_all())
    assert [item["stream_id"] for item in world.cart.cart] == (["1"] if same else [])


@pytest.mark.parametrize(("wanted", "found", "conflict"), [
    ("Dune: Part Two", "Dune: Part One", True),
    ("Gladiator II", "Gladiator 2 (2024)", False),
    ("Rocky", "Rocky 1", False),
    ("Rocky IV", "Rocky V", True),
    ("Ocean's Eleven", "Ocean's 11 (2001)", False),
    ("Avatar", "Avatar 4K DTS 5.1", False),
    ("1917", "1917 (2019)", False),
    ("Wonder Woman 1984 (2020)", "Wonder Woman (2017)", True),
    ("Dune (2021)", "Dune 2020", False),
])
def test_numbers_and_years_tell_movies_apart(wanted, found, conflict):
    assert titles_conflict(wanted, found) is conflict


def test_search_still_offers_look_alikes(world):
    world.movies(("A", "1", "Gladiator", "98"), ("A", "2", "Gladiator II", "558449"))
    found = world.api.get("/api/monitor/movie-lookup", params={"q": "Gladiator"}).json()
    assert "Gladiator" in json.dumps(found)


def test_series_with_another_id_is_not_a_match(world, monkeypatch):
    listed = [
        {"_source_id": "A", "series_id": "1", "name": "The Office (UK)", "tmdb": "2996"},
        {"_source_id": "B", "series_id": "2", "name": "The Office (US)", "tmdb": "2316"},
    ]
    monkeypatch.setattr(world.cache, "get_cached_with_source_info", lambda *_a: (listed, []))
    found = world.monitor.find_series_across_sources("The Office (US)", tmdb_id="2316")
    assert [match["series_id"] for match in found] == ["2"]


def test_the_catalogue_is_read_once_for_all_awaited_movies(world, monkeypatch):
    world.movies(("A", "1", "Winter", None))
    for name in ("Spring", "Summer", "Autumn"):
        world.await_movie(name)
    reads = []

    def connect(*args, **kwargs):
        conn = db_connect(*args, **kwargs)
        conn.set_trace_callback(lambda sql: reads.append(sql) if "FROM streams WHERE content_type = 'vod'" in sql else None)
        return conn

    monkeypatch.setattr(monitor_module, "db_connect", connect)
    asyncio.run(world.monitor.check_monitored_movies())
    assert len(reads) == 1
    assert world.monitor._movie_rows is None  # not kept in memory afterwards


# ---- Downloads and refreshes at the same time -----------------------------


@pytest.mark.asyncio
async def test_all_series_are_checked_between_two_downloads(world, monkeypatch):
    # The pause between two series is when the next download used to cut in.
    monkeypatch.setattr(_QuickAsyncio, "sleep", staticmethod(lambda _seconds: asyncio.sleep(0.05)))
    gate = world.monitor.provider_gate = ProviderGate(poll_interval=0.01)
    for ref in ("1", "2", "3", "4"):
        world.provider.release("A", ref, 1)
        world.monitor._monitored_series.append({
            "id": ref, "series_name": f"S{ref}", "source_id": "A", "series_id": ref, "scope": "all", "action": "notify",
        })
    await gate.begin_transfer()
    check = asyncio.create_task(world.monitor.check_monitored_series())
    await asyncio.sleep(0.05)
    assert world.provider.calls == []
    gate.end_transfer()
    await asyncio.wait_for(gate.begin_transfer(), 5)  # the next download follows at once
    assert len(world.provider.calls) == 4
    gate.end_transfer()
    await asyncio.wait_for(check, 5)
    assert not gate.has_background_fetches()


@pytest.mark.asyncio
async def test_stopping_a_check_lets_downloads_go_on(world):
    gate = world.monitor.provider_gate = ProviderGate(poll_interval=0.01)
    world.monitor._monitored_series.append({
        "id": "1", "series_name": "S", "source_id": "A", "series_id": "1", "scope": "all", "action": "notify",
    })
    asked = asyncio.Event()

    async def silent(*_args):
        asked.set()
        await asyncio.Event().wait()

    world.provider.fetch_series_episodes = silent
    check = asyncio.create_task(world.monitor.check_monitored_series())
    await asyncio.wait_for(asked.wait(), 5)
    check.cancel()
    await asyncio.gather(check, return_exceptions=True)
    assert not gate.has_background_fetches()
    await asyncio.wait_for(gate.begin_transfer(), 5)


@pytest.mark.asyncio
async def test_an_edit_does_not_wait_for_the_current_download(world):
    gate = world.monitor.provider_gate = ProviderGate(poll_interval=0.01)
    world.provider.release("A", "7", 3)
    holder = asyncio.create_task(gate.begin_transfer())
    await holder
    entry = {"series_name": "Show", "monitor_sources": [{"source_id": "A", "series_ref": "7"}]}
    known = await asyncio.wait_for(world.monitor.build_known_episodes_snapshot(entry, "new_only", None), 2)
    assert len(known) == 3


@pytest.mark.asyncio
async def test_every_refresh_starts_the_check_without_waiting_for_it(world, monkeypatch):
    started, release = asyncio.Event(), asyncio.Event()

    async def check():
        started.set()
        await release.wait()

    async def refreshed(_callback):
        return True

    monkeypatch.setattr(world.cache, "_refresh_cache_locked", refreshed)
    world.cache.after_refresh = check
    assert await asyncio.wait_for(world.cache.refresh_cache(), 2)
    await asyncio.wait_for(started.wait(), 2)
    assert await asyncio.wait_for(world.cache.refresh_cache(), 2)  # the next one is not held up
    release.set()
    await asyncio.gather(*world.cache.after_refresh_tasks)
