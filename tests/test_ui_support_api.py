"""API behaviour the web interface relies on."""

from __future__ import annotations

import copy
from datetime import datetime, timedelta

import pytest

from app.routes.monitor_api import _with_progress
from app.routes.ui import SPA_AVAILABLE
from app.services.monitor_service import MonitorService
from tests.test_routes import client, data_dir  # noqa: F401  (fixtures)


def _add_source(client, name: str, **extra) -> dict:  # noqa: F811
    response = client.post(
        "/api/sources",
        json={"name": name, "host": "http://example.com", "username": "u", "password": "p", **extra},
    )
    assert response.status_code == 200
    return response.json()["source"]


def _record_episode(client, episode_num: int, **extra) -> None:  # noqa: F811
    client.app.state.cart_service.record_download_history(
        {
            "id": f"cart-{extra.get('season', '1')}-{episode_num}-{extra.get('source_id', 'src')}",
            "stream_id": f"s{episode_num}",
            "source_id": "src",
            "content_type": "series",
            "name": f"Episode {episode_num}",
            "series_name": "The Show",
            "series_id": "10",
            "season": "1",
            "episode_num": episode_num,
            "file_path": f"/downloads/{episode_num}.mkv",
            "file_size": 1,
            **extra,
        }
    )


# -- Sources and filters ----------------------------------------------------


def test_new_sources_do_not_share_filters(client):  # noqa: F811
    first, second = _add_source(client, "First"), _add_source(client, "Second")
    rule = {"type": "exclude", "match": "contains", "value": "ADULT", "case_sensitive": False}
    stored = {s["id"]: s for s in client.app.state.config_service.config["sources"]}
    stored[first["id"]]["filters"]["vod"]["groups"].append(rule)
    assert stored[second["id"]]["filters"]["vod"]["groups"] == []
    third = _add_source(client, "Third")
    assert third["filters"]["vod"]["groups"] == []


def test_new_source_keeps_its_route(client):  # noqa: F811
    assert _add_source(client, "Living room", route="salon")["route"] == "salon"


# -- Secrets ----------------------------------------------------------------


def test_saved_secrets_are_never_returned(client):  # noqa: F811
    token, key = "123456:very-secret-token", "very-secret-key"
    options = client.app.state.config_service.config.setdefault("options", {})
    options["telegram"] = {"enabled": True, "bot_token": token, "chat_id": "42"}
    options["jellyfin"] = {"enabled": True, "base_url": "http://jellyfin", "api_key": key}

    for path in ("/api/options", "/api/config/telegram", "/api/config/jellyfin"):
        response = client.get(path)
        assert response.status_code == 200, path
        assert token not in response.text, path
        assert key not in response.text, path
    assert client.get("/api/config/telegram").json()["chat_id"] == "42"
    # Hiding the values must not erase them.
    assert options["telegram"]["bot_token"] == token
    assert options["jellyfin"]["api_key"] == key


# -- Refresh interval -------------------------------------------------------


def test_refresh_interval_moves_the_next_refresh(client):  # noqa: F811
    last = datetime.now().replace(microsecond=0)
    client.app.state.cache_service._api_cache["last_refresh"] = last.isoformat()
    for seconds in (900, 21_600):
        client.post("/api/options/refresh_interval", json={"refresh_interval": seconds})
        status = client.get("/api/cache/status").json()
        assert datetime.fromisoformat(status["next_refresh"]) == last + timedelta(seconds=seconds)


# -- Monitoring progress ----------------------------------------------------


def _entry(**extra) -> dict:
    return {
        "id": "m1",
        "series_name": "The Show",
        "series_id": "10",
        "source_id": "src",
        "scope": "new_only",
        "known_episodes": [{"season": "1", "episode_num": n} for n in (1, 2, 3)],
        "downloaded_episodes": [{"season": "1", "episode_num": 4}],
        **extra,
    }


def test_progress_counts_files_not_queued_episodes():
    history = [
        {"source_id": "src", "series_id": "10", "series_name": "x", "season": "1", "episode_num": 1},
        # Same episode from another source, matched by name.
        {"source_id": "other", "series_id": "99", "series_name": "The Show", "season": "1", "episode_num": 1},
    ]
    entry = _entry()
    before = copy.deepcopy(entry)
    result = _with_progress([entry], history)[0]
    assert (result["episode_total"], result["downloaded_total"]) == (4, 1)
    assert entry == before, "the stored entry must not change"


def test_progress_of_one_season_ignores_the_others():
    history = [
        {"source_id": "src", "series_id": "10", "series_name": "x", "season": season, "episode_num": 1}
        for season in ("1", "2")
    ]
    entry = _entry(scope="season", season_filter="2", known_episodes=[], downloaded_episodes=[])
    result = _with_progress([entry], history)[0]
    assert (result["episode_total"], result["downloaded_total"]) == (1, 1)


def test_monitor_list_reads_the_download_history(client):  # noqa: F811
    client.post(
        "/api/monitor",
        json={"series_name": "The Show", "series_id": "10", "source_id": "src", "scope": "all", "action": "notify"},
    )
    _record_episode(client, 1)
    _record_episode(client, 2)
    assert client.get("/api/monitor").json()["series"][0]["downloaded_total"] == 2


def test_series_episodes_tell_which_ones_are_downloaded(client, monkeypatch):  # noqa: F811
    async def fetch(_source_id, _series_id):
        return [
            {"stream_id": f"s{n}", "season": "1", "episode_num": n, "title": f"E{n}", "series_name": "The Show"}
            for n in (1, 2)
        ]

    monkeypatch.setattr(client.app.state.xtream_service, "fetch_series_episodes", fetch)
    _record_episode(client, 2)
    episodes = client.get("/api/cart/series-episodes/src/10").json()["seasons"]["1"]
    assert [episode["downloaded"] for episode in episodes] == [False, True]


def test_new_episodes_add_up_during_the_day():
    entry = {"last_checked": None, "last_new_count": 0}
    MonitorService._record_check(entry, 2)
    MonitorService._record_check(entry, 0)
    assert entry["last_new_count"] == 2, "a later check must not forget what was found today"
    MonitorService._record_check(entry, 1)
    assert entry["last_new_count"] == 3
    entry["last_checked"] = (datetime.now() - timedelta(days=1)).isoformat()
    MonitorService._record_check(entry, 0)
    assert entry["last_new_count"] == 0


# -- Pages ------------------------------------------------------------------


@pytest.mark.skipif(not SPA_AVAILABLE, reason="frontend not built")
@pytest.mark.parametrize(
    "path",
    [
        "/",
        "/browse",
        "/cart",
        "/monitor",
        "/downloads",
        "/history",
        "/filters",
        "/logs",
        "/more",
        "/settings",
        "/settings/downloads",
        "/settings/integrations",
    ],
)
def test_every_page_can_be_opened_directly(client, path):  # noqa: F811
    response = client.get(path)
    assert response.status_code == 200
    assert '<div id="root">' in response.text
    assert response.headers["cache-control"] == "no-cache"
