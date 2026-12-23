"""Empty lists, missing names, failed guides, and sources deleted meanwhile."""

import asyncio
import json
import os
from pathlib import Path

import httpx
import pytest
from lxml import etree

from app.database import db_connect
from app.services.epg_service import EpgService
from tests.fake_xtream import FakeXtream
from tests.test_routes import _build_app


@pytest.fixture()
def provider():
    with FakeXtream() as fake:
        yield fake


@pytest.fixture()
def app(tmp_path, provider):
    sources = [
        {
            "id": sid, "name": sid, "route": sid, "host": provider.url,
            "username": sid, "password": "secret", "enabled": True,
        }
        for sid in ("strong", "trex")
    ]
    (tmp_path / "config.json").write_text(json.dumps({"sources": sources, "options": {}}))
    return _build_app(str(tmp_path))


def _api(app) -> httpx.AsyncClient:
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test")


def _count(cache, source_id: str, content_type: str) -> int:
    conn = db_connect(cache.db_path)
    try:
        return conn.execute(
            "SELECT COUNT(*) FROM streams WHERE source_id=? AND content_type=?", (source_id, content_type)
        ).fetchone()[0]
    finally:
        conn.close()


@pytest.mark.asyncio
async def test_empty_answers_keep_the_catalogue_and_say_so(app, provider, monkeypatch):
    cache = app.state.cache_service
    assert await cache.refresh_cache()
    movies = _count(cache, "strong", "vod")
    assert movies

    monkeypatch.setattr(provider, "vod", lambda account: [])
    monkeypatch.setattr(provider, "live", lambda: [None, "broken"])
    assert await cache.refresh_cache()
    assert len(cache.get_cached("vod_streams", "strong")) == movies == _count(cache, "strong", "vod")
    assert cache.get_cached("live_streams", "strong")
    progress = cache.load_refresh_progress()
    assert progress["status"] == "partial"
    steps = {step["key"]: step for step in progress["source_results"][0]["steps"]}
    assert steps["vod_streams"]["preserved_existing"] is True
    assert "empty list" in steps["vod_streams"]["error"]["message"]
    assert steps["series"]["status"] == "success"

    # A type that never had anything is simply empty.
    await cache.clear_cache()
    assert await cache.refresh_cache()
    assert cache.load_refresh_progress()["status"] == "success"
    assert cache.get_cached("vod_streams", "strong") == []


@pytest.mark.asyncio
async def test_missing_names_do_not_break_pages(app, provider, monkeypatch):
    movies = [
        {"stream_id": 1, "name": None, "category_id": "1", "container_extension": None, "added": None},
        {"stream_id": 2, "name": 1917, "category_id": "9", "added": "5"},
        {"stream_id": 3, "name": "  ", "category_id": None},
        {"stream_id": 4, "name": "Winter", "category_id": "1"},
    ]
    monkeypatch.setattr(provider, "vod", lambda account: movies)
    answer = provider._api

    def api(account, action, query):
        if action == "get_vod_categories":
            return [{"category_id": "1", "category_name": None}]
        return answer(account, action, query)

    monkeypatch.setattr(provider, "_api", api)
    cache = app.state.cache_service
    app.state.config_service.config["sources"][0]["filters"] = {
        "vod": {
            "groups": [],
            "channels": [{"type": "exclude", "match": "contains", "value": "zzz", "case_sensitive": False}],
        }
    }
    assert await cache.refresh_cache()

    async def check():
        async with _api(app) as client:
            for sort in ("name", "added", "rating"):
                answer = await client.get(f"/api/browse?type=vod&sort_by={sort}&use_source_filters=true")
                assert answer.status_code == 200, sort
            names = {item["name"] for item in answer.json()["items"]}
            assert {"Untitled", "1917", "Winter"} <= names
            for path in ("/playlist.m3u", "/strong/playlist.m3u", "/api/browse/groups?type=vod"):
                assert (await client.get(path)).status_code == 200, path
            listed = (await client.get("/merged/player_api.php?action=get_vod_streams")).json()
            assert all(isinstance(movie["name"], str) for movie in listed)

    await check()
    # The same titles, saved by a version that kept the missing names.
    conn = db_connect(cache.db_path)
    conn.execute("UPDATE streams SET name = NULL, data = json_set(data, '$.name', NULL) WHERE stream_id = '1'")
    conn.commit()
    conn.close()
    cache.load_cache_from_disk()
    await check()


@pytest.mark.asyncio
async def test_source_deleted_during_a_refresh_stays_deleted(app, monkeypatch):
    cache = app.state.cache_service
    assert await cache.refresh_cache()
    fetch = cache.fetch_from_upstream
    reached, go_on = asyncio.Event(), asyncio.Event()

    async def slow_fetch(worker, host, username, password, action, retries=2, on_received=None):
        if action == "get_series":
            reached.set()
            await go_on.wait()
        return await fetch(worker, host, username, password, action, retries, on_received)

    monkeypatch.setattr(cache, "fetch_from_upstream", slow_fetch)
    cache.start_refresh()
    await reached.wait()
    async with _api(app) as client:
        assert (await client.delete("/api/sources/trex")).status_code == 200
    go_on.set()
    await cache.wait_for_refresh()
    assert list(cache._api_cache["sources"]) == ["strong"]
    assert _count(cache, "trex", "vod") == 0
    assert _count(cache, "strong", "vod")


@pytest.mark.asyncio
async def test_episodes_with_php_style_empty_values(app, provider, monkeypatch):
    episodes = [[], [{"id": 7, "episode_num": 1, "title": None, "container_extension": None}]]
    monkeypatch.setattr(provider, "series_info", lambda series_id: {"info": [], "episodes": episodes})
    found = await app.state.xtream_service.fetch_series_episodes("strong", "500")
    assert [(ep["stream_id"], ep["season"], ep["title"], ep["container_extension"]) for ep in found] == [
        ("7", "1", "", "mp4")
    ]


# ---------------------------------------------------------------------------
# TV guide
# ---------------------------------------------------------------------------


def _guide(name: str) -> bytes:
    return (
        f'<tv><channel id="C1"><display-name>{name}</display-name></channel>'
        f'<programme channel="C1" start="1"><title>{name}</title></programme></tv>'
    ).encode()


@pytest.mark.asyncio
@pytest.mark.parametrize("bad", [None, b"", b"<tv></tv>", b"<html><body>Down</body></html>", b"not xml"])
async def test_failed_guide_keeps_the_previous_one(app, monkeypatch, bad):
    epg = EpgService(app.state.config_service, None, app.state.cache_service)
    answers = {"strong": _guide("old strong"), "trex": _guide("old trex")}

    async def fetch(source, path, _on_received):
        if answers[source["id"]] is None:
            return False
        Path(path).write_bytes(answers[source["id"]])
        return True

    monkeypatch.setattr(epg, "_fetch_epg_from_source", fetch)
    await epg.refresh_epg_cache()
    first_date = epg.get_epg_status()["last_refresh"]

    def titles() -> list[str]:
        return [title.text for title in etree.parse(epg.epg_cache_file).getroot().iter("title")]

    # One source fails: the other one is updated.
    answers.update(strong=_guide("new strong"), trex=bad)
    await epg.refresh_epg_cache()
    assert titles() == ["new strong", "old trex"]
    channels = [c.get("id") for c in etree.parse(epg.epg_cache_file).getroot().iter("channel")]
    assert channels == ["strong_c1", "trex_c1"]
    second_date = epg.get_epg_status()["last_refresh"]
    assert second_date > first_date

    # Every source fails: nothing moves, and the date does not pretend otherwise.
    answers.update(strong=bad)
    await epg.refresh_epg_cache()
    assert titles() == ["new strong", "old trex"]
    assert epg.get_epg_status()["last_refresh"] == second_date


@pytest.mark.asyncio
async def test_first_guide_failing_is_tried_again(app, monkeypatch):
    epg = EpgService(app.state.config_service, None, app.state.cache_service)

    async def fetch(source, path, _on_received):
        return False

    monkeypatch.setattr(epg, "_fetch_epg_from_source", fetch)
    await epg.refresh_epg_cache()
    assert not epg.is_epg_cache_valid()
    assert os.path.exists(epg.epg_cache_file)
