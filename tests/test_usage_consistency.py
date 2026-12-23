"""A setting does what its screen says, wherever it is used."""

from __future__ import annotations

import asyncio

import pytest

from app.database import db_connect
from app.services.webhook_service import WebhookService
from tests.test_api_consistency import _source, provider, start  # noqa: F401
from tests.test_browse_titles import _movie, browse  # noqa: F401
from tests.test_cache_refresh import _build_cache_service

LISTS = {
    "live": ("get_live_categories", "get_live_streams"),
    "vod": ("get_vod_categories", "get_vod_streams"),
    "series": ("get_series_categories", "get_series"),
}
TITLES = [{"name": f"Some {kind}", "type": kind, "group": "Films"} for kind in LISTS]


@pytest.mark.parametrize("off", list(LISTS))
def test_a_type_that_is_off_is_sent_to_no_player(start, off):  # noqa: F811
    client = start([_source("a")], TITLES)
    playlists = ("/playlist.m3u", "/full.m3u", "/a/playlist.m3u")
    addresses = ("/merged", "/full", "/a", "/a/full")

    def sent() -> dict[str, set]:
        answer = {}
        for path in playlists:
            response = client.get(path)
            assert response.status_code == 200, path
            answer[path] = {kind for kind in LISTS if f"Some {kind}" in response.text}
        for base in addresses:
            answer[base] = set()
            for kind, actions in LISTS.items():
                rows = [client.get(f"{base}/player_api.php?action={action}").json() for action in actions]
                assert bool(rows[0]) == bool(rows[1]), (base, kind)
                if rows[1]:
                    answer[base].add(kind)
        return answer

    assert sent() == dict.fromkeys([*playlists, *addresses], set(LISTS))
    assert client.put("/api/setup", json={"content_types": {off: False}}).status_code == 200
    assert sent() == dict.fromkeys([*playlists, *addresses], set(LISTS) - {off})


@pytest.mark.parametrize("cancelled", [False, True])
def test_a_change_during_a_refresh_starts_another_one(tmp_path, monkeypatch, cancelled):
    cache = _build_cache_service(tmp_path)
    runs = []

    async def scenario():
        gate = asyncio.Event()

        async def refresh(on_cache_refreshed=None):
            runs.append(on_cache_refreshed)
            await gate.wait()
            return True

        monkeypatch.setattr(cache, "refresh_cache", refresh)
        assert cache.refresh_after_change("first") is True
        await asyncio.sleep(0)
        # Twice: a single run is enough for both changes.
        assert cache.refresh_after_change("second") is False
        assert cache.refresh_after_change("second") is False
        assert runs == ["first"]
        if cancelled:
            await cache.cancel_refresh()
        gate.set()
        for _ in range(10):
            await asyncio.sleep(0)
        assert runs == (["first"] if cancelled else ["first", "second"])
        assert cache.start_refresh() is True
        await cache.wait_for_refresh()

    asyncio.run(scenario())


def test_a_change_during_the_maintenance_is_not_forgotten(tmp_path, monkeypatch):
    cache = _build_cache_service(tmp_path)
    runs = []

    async def refresh(on_cache_refreshed=None):
        runs.append(on_cache_refreshed)
        return True

    async def scenario():
        monkeypatch.setattr(cache, "refresh_cache", refresh)
        assert cache.try_begin_maintenance()
        assert cache.refresh_after_change("later") is False
        await asyncio.sleep(0)
        assert runs == []
        cache.end_maintenance()
        await cache.wait_for_refresh()
        assert runs == ["later"]

    asyncio.run(scenario())


# ---------------------------------------------------------------------------
# Folder of a series
# ---------------------------------------------------------------------------


@pytest.fixture()
def series(start, monkeypatch):  # noqa: F811
    """The same series on two sources, and another one."""
    client = start([_source("a"), _source("b")], [
        {"name": "Salt Road (2020)", "type": "series", "group": "Films"},
        {"name": "Salt Road (2020)", "type": "series", "group": "Films", "source": "b"},
        {"name": "Harbour (2021)", "type": "series", "group": "Films"},
    ])
    cart = client.app.state.cart_service
    cart.monitor_service = client.app.state.monitor_service

    async def episodes(_source_id, series_id):
        return [{"stream_id": f"{series_id}0{n}", "season": "1", "episode_num": n, "title": f"E{n}"} for n in (1, 2, 3)]

    monkeypatch.setattr(cart.xtream_service, "fetch_series_episodes", episodes)
    monkeypatch.setattr(cart, "start_if_allowed", lambda: False)

    def add(source: str, number: int, episode: int, **more) -> str | None:
        body = {
            "content_type": "series", "add_mode": "episodes", "source_id": source, "series_id": str(number),
            "stream_id": str(number), "name": "Raw", "series_name": "Raw", "episode_ids": [f"{number}0{episode}"], **more,
        }
        answer = client.post("/api/cart", json=body)
        assert answer.status_code == 200, answer.text
        return cart.cart[-1]["monitor_canonical"]

    client.add = add
    client.folder = lambda source, number: client.get(f"/api/cart/series-folder/{source}/{number}").json()["folder"]
    return client


def test_a_chosen_folder_is_used_again(series):
    assert series.folder("a", 1) is None
    assert series.add("a", 1, 1) is None
    # Nobody chose that name: the metadata may still improve it.
    assert series.folder("a", 1) is None

    series.add("a", 1, 2, monitor_canonical="My Salt")
    assert series.folder("a", 1) == series.folder("b", 2) == "My Salt"
    assert series.folder("a", 3) is None
    # Added without a folder, from the other source.
    assert series.add("b", 2, 1) == "My Salt"
    assert series.add("a", 3, 1) is None


def test_the_folder_of_the_last_download_is_used_again(series):
    conn = db_connect(series.app.state.cart_service.db_path)
    conn.executemany(
        "INSERT INTO download_history (cart_item_id, stream_id, source_id, content_type, series_name, series_id, "
        "file_path, completed_at) VALUES (?, '9', 'a', 'series', ?, '1', '/x', ?)",
        [("1", "Old", "2026-01-01T00:00:00+00:00"), ("2", "Salt Road", "2026-02-01T00:00:00+00:00")],
    )
    conn.commit()
    conn.close()
    assert series.folder("b", 2) == "Salt Road"
    assert series.add("a", 1, 1) == "Salt Road"

    # The name given to the monitoring always wins, even found through the other source.
    series.app.state.monitor_service._monitored_series.append(
        {"id": "m", "series_name": "Salt", "canonical_name": "Watched", "source_id": "b", "series_id": "2"}
    )
    assert series.folder("a", 1) == "Watched"
    assert series.add("a", 1, 2) == "Watched"


def test_a_renamed_source_has_its_new_name_at_once(browse):  # noqa: F811
    browse.save("a", [_movie(1, "Salt (2020)", 1)])
    ref = {"source_id": "a", "source_name": "A"}
    series = {"series_name": "Show", "series_id": "1", "monitor_sources": [{**ref, "series_ref": "1"}]}
    gone = {"source_id": "gone", "source_name": "Old one"}
    assert browse.client.post("/api/monitor", json=series).status_code == 200
    movie = {"movie_name": "Pepper", "monitor_sources": [ref, gone]}
    assert browse.client.post("/api/monitor/movies", json=movie).status_code == 200

    assert browse.client.put("/api/sources/a", json={"name": "Living room"}).status_code == 200
    answer = browse()
    assert [version["source_name"] for item in answer["items"] for version in item["items"]] == ["Living room"]
    assert "Living room" in str(answer["sources"])
    [entry] = browse.client.get("/api/monitor").json()["series"]
    assert [found["source_name"] for found in entry["monitor_sources"]] == ["Living room"]
    # A source that was deleted keeps the name it had.
    [entry] = browse.client.get("/api/monitor/movies").json()["movies"]
    assert [found["source_name"] for found in entry["monitor_sources"]] == ["Living room", "Old one"]


class _Receiver:
    """Stands in for Telegram and for the receiver of a webhook."""

    status_code = 200

    def __init__(self):
        self.sent = []

    async def get_client(self):
        return self

    async def post(self, url, json=None, **more):
        self.sent.append((url, json, more))
        return self

    def json(self):
        return {"ok": True}


def test_telegram_test_uses_what_is_typed(browse, monkeypatch):  # noqa: F811
    receiver = _Receiver()
    monkeypatch.setattr(browse.app.state.http_client, "get_client", receiver.get_client)

    def send(**typed) -> tuple:
        status = browse.client.post("/api/config/telegram/test", json=typed).status_code
        if status != 200:
            return (status,)
        url, message, _more = receiver.sent.pop()
        return url.split("/bot")[1].split("/")[0], message["chat_id"]

    assert send() == (400,)
    assert send(bot_token="typed", chat_id="7") == ("typed", "7")
    assert send(bot_token="typed") == (400,)
    browse.client.post("/api/config/telegram", json={"bot_token": "saved", "chat_id": "1"})
    assert send() == ("saved", "1")
    assert send(chat_id="7") == ("saved", "7")
    # An empty token means the saved one, an emptied chat means none.
    assert send(bot_token="", chat_id="7") == ("saved", "7")
    assert send(chat_id="") == (400,)
    assert browse.client.post("/api/config/telegram/test").status_code == 200
    assert browse.client.get("/api/config/telegram").json()["chat_id"] == "1"


def test_webhook_test_uses_what_is_typed(browse, monkeypatch):  # noqa: F811
    receiver = _Receiver()
    state = browse.app.state
    webhooks = state.webhook_service = WebhookService(state.config_service, receiver, browse.path)
    keys = []
    sign = webhooks._signature_headers
    monkeypatch.setattr(webhooks, "_signature_headers", lambda body, key, *rest: keys.append(key) or sign(body, key, *rest))
    saved = {"name": "Home", "url": "https://saved.test/hook", "secret": "one", "events": ["cart.item.added"]}
    path = f"/api/config/webhooks/{browse.client.post('/api/config/webhooks', json=saved).json()['endpoint']['id']}/test"

    def send(path: str, **typed) -> tuple:
        status = browse.client.post(path, json=typed).status_code
        return (receiver.sent.pop()[0], keys.pop()) if status == 200 else (status,)

    assert send(path) == ("https://saved.test/hook", "one")
    assert send(path, url="https://typed.test/hook") == ("https://typed.test/hook", "one")
    assert send(path, url="https://typed.test/hook", secret="two") == ("https://typed.test/hook", "two")
    assert send("/api/config/webhooks/test", url="https://new.test/hook") == ("https://new.test/hook", "")
    assert send("/api/config/webhooks/test") == (400,)
    assert send(path, url="ftp://typed.test") == (400,)
    assert send("/api/config/webhooks/unknown/test", url="https://typed.test") == (404,)
    [endpoint] = browse.client.get("/api/config/webhooks").json()["endpoints"]
    assert endpoint["url"] == "https://saved.test/hook"
