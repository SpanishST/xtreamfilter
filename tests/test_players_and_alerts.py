"""Stable numbers of the merged catalogue, addresses for players, Telegram."""

from __future__ import annotations

import asyncio
import json
import time
from types import SimpleNamespace

import httpx
import pytest
from fastapi.testclient import TestClient

from app.database import DB_NAME, db_connect
from app.services import notification_service as alerts_module
from app.services import telegram_bot_service as bot_module
from app.services.config_service import ConfigService
from app.services.notification_service import NotificationService
from app.services.telegram_bot_service import TelegramBotService
from tests.test_routes import _build_app

OFFSET = 10_000_000


def _source(name: str, enabled: bool = True, **more) -> dict:
    return {
        "id": name, "name": name.upper(), "host": f"http://{name}.test",
        "username": f"{name}-user", "password": f"{name}-pass", "enabled": enabled, "prefix": "", **more,
    }


def _write(path, sources: list[dict], **more) -> None:
    (path / "config.json").write_text(json.dumps({"sources": sources, "options": {"proxy_streams": False}, **more}))


def _load(path) -> ConfigService:
    cfg = ConfigService(str(path))
    cfg.load()
    return cfg


def _numbers(cfg: ConfigService) -> dict[str, int]:
    return {source["id"]: source["number"] for source in cfg.get_sources()}


# ---------------------------------------------------------------------------
# Numbers of the sources
# ---------------------------------------------------------------------------


def test_first_numbers_keep_the_channels_already_saved(tmp_path):
    """IDs used to count the enabled sources only: that order is taken over."""
    _write(tmp_path, [_source("off", enabled=False), _source("a"), _source("b")])
    cfg = _load(tmp_path)
    assert _numbers(cfg) == {"a": 0, "b": 1, "off": 2}
    # Saved at once: the next start must not count again from other positions.
    saved = json.loads((tmp_path / "config.json").read_text())
    assert {s["id"]: s["number"] for s in saved["sources"]} == {"a": 0, "b": 1, "off": 2}


def test_numbers_never_move_and_are_never_given_again(tmp_path):
    _write(tmp_path, [_source("a"), _source("b"), _source("c")])
    cfg = _load(tmp_path)
    cfg.config["sources"][0]["enabled"] = False
    cfg.config["sources"].reverse()
    cfg.save()
    cfg = _load(tmp_path)
    assert _numbers(cfg) == {"a": 0, "b": 1, "c": 2}
    # The last one is deleted, then another one is added after a restart.
    cfg.config["sources"] = [s for s in cfg.config["sources"] if s["id"] != "c"]
    cfg.save()
    cfg = _load(tmp_path)
    cfg.config["sources"].append(_source("d"))
    cfg.save()
    assert _numbers(cfg) == {"a": 0, "b": 1, "d": 3}


def test_a_copied_source_gets_its_own_number(tmp_path):
    _write(tmp_path, [_source("a", number=4), _source("copy", number=4), _source("odd", number="x")])
    assert _numbers(_load(tmp_path)) == {"a": 4, "copy": 5, "odd": 6}


# ---------------------------------------------------------------------------
# Addresses for players
# ---------------------------------------------------------------------------

STREAMS = {
    "live": ("live_streams", {"stream_id": 7, "name": "News", "category_id": "1", "epg_channel_id": "news.tv"}),
    "vod": ("vod_streams", {"stream_id": 8, "name": "Film", "category_id": "2", "container_extension": "mkv"}),
    "series": ("series", {"series_id": 9, "name": "Show", "category_id": "3"}),
}


class _Provider:
    """Stands for the HTTP client: answers like the player API of a source."""

    def __init__(self):
        self.calls: list[tuple[str, dict]] = []

    async def get(self, url, params=None, timeout=None):
        params = dict(params or {})
        self.calls.append((url, params))
        action = params.get("action")
        if action == "get_vod_info":
            body = {"info": {}, "movie_data": {"stream_id": int(params["vod_id"]), "category_id": "2"}}
        elif action in ("get_short_epg", "get_simple_data_table"):
            body = {"epg_listings": [{"title": "Tm93", "asked": params["stream_id"]}]}
        elif action == "get_series_info":
            body = {"episodes": {"1": [{"id": "55", "episode_num": 1}]}}
        else:
            body = {"user_info": {"auth": 1}, "server_info": {"url": "provider.test"}}
        return httpx.Response(200, json=body)


@pytest.fixture()
def app(tmp_path):
    hidden = {"live": {"groups": [{"type": "exclude", "match": "contains", "value": "News"}], "channels": []}}
    _write(tmp_path, [_source("a"), _source("b", filters=hidden)])
    app = _build_app(str(tmp_path))
    conn = db_connect(str(tmp_path / DB_NAME))
    for source in ("a", "b"):
        for ct, (_key, row) in STREAMS.items():
            row = {**row, "name": f"{row['name']} {source}"}
            group = "News" if ct == "live" else "Films"
            stream_id = str(row.get("stream_id") or row.get("series_id"))
            conn.execute(
                "INSERT INTO source_categories (source_id, content_type, category_id, category_name, data) VALUES (?,?,?,?,?)",
                (source, ct, row["category_id"], group, json.dumps({"category_id": row["category_id"], "category_name": group})),
            )
            conn.execute(
                "INSERT INTO streams (source_id, content_type, stream_id, name, category_id, data) VALUES (?,?,?,?,?,?)",
                (source, ct, stream_id, row["name"], row["category_id"], json.dumps(row)),
            )
    conn.commit()
    conn.close()
    asyncio.run(app.state.cache_service.load_cache_from_disk_async())
    provider = _Provider()

    async def get_client():
        return provider

    app.state.http_client.get_client = get_client
    app.state.provider = provider
    return app


@pytest.fixture()
def client(app):
    with TestClient(app, follow_redirects=False) as client:
        yield client


def _location(client, path: str) -> str | int:
    answer = client.get(path)
    return answer.headers["location"] if answer.status_code == 302 else answer.status_code


def test_disabling_a_source_moves_no_channel(client):
    films = client.get("/merged/player_api.php?action=get_vod_streams").json()
    saved = {film["name"]: film["stream_id"] for film in films}
    playlist = client.get("/playlist.m3u").text
    assert saved == {"Film a": 8, "Film b": OFFSET + 8}
    assert f"/merged/movie/user/pass/{OFFSET + 8}.mkv" in playlist
    before = _location(client, f"/merged/movie/u/p/{saved['Film b']}.mkv")
    assert before == "http://b.test/movie/b-user/b-pass/8.mkv"

    client.put("/api/sources/a", json={"enabled": False})

    assert _location(client, f"/merged/movie/u/p/{saved['Film b']}.mkv") == before
    # The channel of the disabled source stops, it does not play the other one.
    assert _location(client, f"/merged/movie/u/p/{saved['Film a']}.mkv") == 404
    assert f"/merged/movie/user/pass/{OFFSET + 8}.mkv" in client.get("/playlist.m3u").text
    films = client.get("/merged/player_api.php?action=get_vod_streams").json()
    assert [(film["name"], film["stream_id"]) for film in films] == [("Film b", OFFSET + 8)]


def test_the_player_of_the_page_uses_the_same_numbers(client):
    client.put("/api/sources/a", json={"enabled": False})
    number = next(s["number"] for s in client.get("/api/sources").json()["sources"] if s["id"] == "b")
    info = client.get(f"/api/player/info/vod/{number}/8?ext=mkv").json()
    assert _location(client, info["stream_url"]) == "http://b.test/movie/b-user/b-pass/8.mkv"


@pytest.mark.parametrize("base", ["", "/merged", "/full"])
def test_every_address_connects_lists_and_plays(client, base):
    answer = client.get(f"{base}/player_api.php?username=u&password=p")
    assert answer.status_code == 200
    assert answer.json()["server_info"]["url"] == f"http://testserver{base}"

    lists = {
        ct: client.get(f"{base}/player_api.php?action={action}").json()
        for ct, action in (("live", "get_live_streams"), ("vod", "get_vod_streams"), ("series", "get_series"))
    }
    # "News" of source b is hidden by a filter, except in the full list.
    assert [row["name"] for row in lists["live"]] == (["News a", "News b"] if base == "/full" else ["News a"])
    film = next(row for row in lists["vod"] if row["name"] == "Film b")
    assert _location(client, f"{base}/movie/u/p/{film['stream_id']}.mkv") == "http://b.test/movie/b-user/b-pass/8.mkv"
    show = next(row for row in lists["series"] if row["name"] == "Show b")
    details = client.get(f"{base}/player_api.php?action=get_series_info&series_id={show['series_id']}").json()
    episode = details["episodes"]["1"][0]["id"]
    assert _location(client, f"{base}/series/u/p/{episode}.mkv") == "http://b.test/series/b-user/b-pass/55.mkv"
    for path in ("/live/u/p", "/u/p"):
        assert _location(client, f"{base}{path}/{OFFSET + 7}.ts") == "http://b.test/b-user/b-pass/7.ts"
        assert _location(client, f"{base}{path}/7") == "http://a.test/a-user/a-pass/7.ts"


def test_unknown_api_address_is_not_a_channel(client):
    assert client.get("/api/unknown/7").status_code == 404


@pytest.mark.parametrize("path", ["/xmltv.php", "/merged/xmltv.php", "/merged/epg.xml", "/full/xmltv.php", "/full/epg.xml"])
def test_guide_addresses_answer(app, client, path):
    app.state.epg_service.read_guide = lambda: iter([b"<tv/>"])
    answer = client.get(path)
    assert (answer.status_code, answer.text) == (200, "<tv/>")


@pytest.mark.parametrize("action", ["get_short_epg", "get_simple_data_table"])
def test_short_guide_is_asked_to_the_right_source(app, client, action):
    answer = client.get(f"/merged/player_api.php?username=u&password=p&action={action}&stream_id={OFFSET + 7}&limit=4")
    assert answer.status_code == 200
    assert answer.json()["epg_listings"][0]["title"] == "Tm93"
    url, params = app.state.provider.calls[-1]
    assert url == "http://b.test/player_api.php"
    assert params == {
        "username": "b-user", "password": "b-pass", "action": action, "stream_id": 7, "limit": "4",
    }
    assert client.get(f"/merged/player_api.php?action={action}&stream_id={5 * OFFSET + 7}").status_code == 404


def test_film_details_keep_the_merged_number(client):
    details = client.get(f"/merged/player_api.php?action=get_vod_info&vod_id={OFFSET + 8}").json()
    assert details["movie_data"] == {"stream_id": OFFSET + 8, "category_id": str(OFFSET + 2)}


# ---------------------------------------------------------------------------
# Telegram alerts
# ---------------------------------------------------------------------------


class _Telegram:
    """Answers in the order of *answers*, then accepts everything."""

    def __init__(self, *answers):
        self.answers = list(answers)
        self.accepted: list[tuple[str, dict]] = []
        self.asked = 0

    async def post(self, url, json=None, timeout=None):
        self.asked += 1
        answer = self.answers.pop(0) if self.answers else 200
        if isinstance(answer, Exception):
            raise answer
        if answer == 200:
            self.accepted.append((url.rsplit("/", 1)[1], json))
            return httpx.Response(200, json={"ok": True})
        body = {"ok": False, "description": f"refused {answer}"}
        if answer == 429:
            body["parameters"] = {"retry_after": 0.05}
        return httpx.Response(answer, json=body)


class _Journal:
    def __init__(self):
        self.entries = []

    async def log(self, category, level, message, details=None):
        self.entries.append((category, level, message, details))


@pytest.fixture()
def alerts(tmp_path, monkeypatch):
    monkeypatch.setattr(alerts_module, "_RETRY_WAITS", (0.01,), raising=False)
    monkeypatch.setattr(alerts_module, "_LAST_WAIT", 0.01, raising=False)
    telegram = {"enabled": True, "bot_token": "TOKEN", "chat_id": "1"}
    _write(tmp_path, [_source("a")], options={"telegram": telegram, "download_notify_file": True})

    def build(*answers):
        fake = _Telegram(*answers)

        async def get_client():
            return fake

        service = NotificationService(_load(tmp_path), SimpleNamespace(get_client=get_client))
        service.log_service = _Journal()
        return service, fake

    return build


async def _until(condition, seconds: float = 3.0) -> None:
    end = time.monotonic() + seconds
    while not condition():
        assert time.monotonic() < end, "nothing happened in time"
        await asyncio.sleep(0.005)


EPISODE = [{"season": "1", "episode_num": 2, "stream_id": "5", "episode_title": "Two"}]


@pytest.mark.asyncio
@pytest.mark.parametrize("problem", [429, 502, httpx.ConnectError("https://api.telegram.org/botTOKEN/ down")])
async def test_alert_leaves_later_when_telegram_cannot_take_it(alerts, caplog, problem):
    service, telegram = alerts(problem, problem)
    await service.send_monitor_notification("Show", EPISODE, "", "notify")
    assert telegram.accepted == []
    assert "Telegram alert sent" not in caplog.text
    await service.send_monitor_notification("Other", EPISODE, "", "notify")
    await _until(lambda: len(telegram.accepted) == 2)
    texts = [payload["text"] for _method, payload in telegram.accepted]
    assert ["Show" in texts[0], "Other" in texts[1]] == [True, True]
    assert service.log_service.entries == []
    assert "TOKEN" not in caplog.text


@pytest.mark.asyncio
async def test_refused_alert_leaves_a_trace_and_can_leave_again(alerts, caplog):
    service, telegram = alerts(403)
    with caplog.at_level("INFO"):
        await service.send_monitor_notification("Show", EPISODE, "", "notify")
    assert "sent" not in caplog.text
    [(area, level, message, details)] = service.log_service.entries
    assert (area, level, details) == ("monitor", "error", {"reason": "refused 403"})
    assert "Show" in message
    # The same alert is not taken for one that already left.
    await service.send_monitor_notification("Show", EPISODE, "", "notify")
    assert len(telegram.accepted) == 1


@pytest.mark.asyncio
async def test_only_the_missing_part_of_an_alert_is_sent_again(alerts):
    service, telegram = alerts(200, 200, 502)
    items = [{"name": f"Film {i:03d} {'x' * 60}", "source_id": "a", "cover": f"http://c/{i}"} for i in range(100, 180)]
    await service.send_category_notification("New", items)
    await _until(lambda: not service._waiting)
    assert [method for method, _ in telegram.accepted] == ["sendMediaGroup"] + ["sendMessage"] * (len(telegram.accepted) - 1)
    texts = "".join(payload.get("text", "") for _m, payload in telegram.accepted)
    assert [texts.count(f"Film {i:03d}") for i in range(100, 180)] == [1] * 80


@pytest.mark.asyncio
async def test_refused_cover_is_replaced_by_text(alerts):
    service, telegram = alerts(400)
    await service.send_movie_monitor_notification("Film", {"stream_id": "1"}, "http://c/1", "notify")
    assert [method for method, _ in telegram.accepted] == ["sendMessage"]
    assert service.log_service.entries == []


@pytest.mark.asyncio
async def test_alert_with_one_cover_names_every_title(alerts):
    service, telegram = alerts()
    await service.send_category_notification("New", [
        {"name": "Alpha", "source_id": "a", "cover": ""},
        {"name": "Something else", "source_id": "a", "cover": "http://c/2"},
    ])
    [(method, payload)] = telegram.accepted
    assert method == "sendPhoto"
    assert "Alpha" in payload["caption"] and "Something else" in payload["caption"]


@pytest.mark.asyncio
async def test_look_alike_titles_are_all_named(alerts):
    service, telegram = alerts()
    await service.send_category_notification("New", [
        {"name": name, "source_id": "a", "cover": "", "tmdb_id": tmdb}
        for name, tmdb in (("Rocky II", None), ("Rocky III", None), ("The Great Escape", 1), ("The Great Escapes", 2), ("FR| The Great Escape HD", None))
    ])
    [(_method, payload)] = telegram.accepted
    assert "4 new unique title(s)" in payload["text"]
    for name in ("Rocky II ", "Rocky III ", "The Great Escape ", "The Great Escapes "):
        assert f"• {name}(" in payload["text"]


@pytest.mark.asyncio
async def test_titles_cannot_break_the_message(alerts):
    service, telegram = alerts()
    await service.send_category_notification("<New>", [{"name": "I <3 you", "source_id": "a", "cover": ""}])
    await service.send_monitor_notification("A < B", EPISODE, "", "notify")
    await service.send_movie_monitor_notification("C <D>", {"stream_id": "1"}, "", "notify")
    await service.send_download_file_notification({"name": "E <F", "status": "failed", "error": "<urlopen error>"})
    texts = "\n".join(payload["text"] for _m, payload in telegram.accepted)
    for text in ("&lt;New&gt;", "I &lt;3 you", "A &lt; B", "C &lt;D&gt;", "E &lt;F", "&lt;urlopen error&gt;"):
        assert text in texts
    assert "<" not in texts.replace("<b>", "").replace("</b>", "")


@pytest.mark.asyncio
async def test_waiting_alerts_are_noted_when_the_app_stops(alerts, monkeypatch):
    monkeypatch.setattr(alerts_module, "_RETRY_WAITS", (60,), raising=False)
    service, _telegram = alerts(502)
    await service.send_monitor_notification("Show", EPISODE, "", "notify")
    await service.close()
    assert [entry[2] for entry in service.log_service.entries] == ["Telegram alert not delivered: Show, 1 new episode(s)"]


def test_category_alert_names_the_title_of_its_own_type(app, client):
    """A film and a channel of one source can carry the same ID."""
    conn = db_connect(app.state.category_service.db_path)
    conn.execute(
        "INSERT INTO streams (source_id, content_type, stream_id, name, category_id, data) VALUES (?,?,?,?,?,?)",
        ("a", "vod", "7", "Newsroom, the film", "2", "{}"),
    )
    conn.commit()
    conn.close()
    body = {
        "name": "Films", "mode": "automatic", "content_types": ["vod"], "notify_telegram": True,
        "patterns": [{"match": "contains", "value": "news", "case_sensitive": False}],
    }
    assert client.post("/api/categories", json=body).status_code == 200
    conn = db_connect(app.state.category_service.db_path)
    conn.execute("DELETE FROM category_cached_items")
    conn.commit()
    conn.close()
    [(_name, items)] = app.state.category_service._refresh_pattern_categories_internal()
    assert [item["name"] for item in items] == ["Newsroom, the film"]


def test_sample_alert_can_be_sent(app, client):
    telegram = _Telegram(200, 400)
    app.state.config_service.config["options"]["telegram"] = {"enabled": True, "bot_token": "T", "chat_id": "1"}

    async def get_client():
        return telegram

    app.state.notification_service.http_client = SimpleNamespace(get_client=get_client)
    assert client.post("/api/config/telegram/test-diff", json={}).status_code == 200
    assert len(telegram.accepted) == 1
    # Not sent again so soon, and not said to be.
    assert client.post("/api/config/telegram/test-diff", json={}).status_code == 502


# ---------------------------------------------------------------------------
# Telegram bot
# ---------------------------------------------------------------------------


class _Bots:
    """Replaces the Telegram library, with a network that can be missing."""

    def __init__(self):
        self.problem: Exception | None = None
        self.polling_problem: Exception | None = None
        self.made = []
        self.delay = 0.0

    def builder(self):
        bots = self

        class Updater:
            running = False

            async def start_polling(self, **_options):
                await asyncio.sleep(bots.delay)
                if bots.polling_problem:
                    raise bots.polling_problem
                self.running = True

            async def stop(self):
                self.running = False

        class App:
            def __init__(self):
                self.updater, self.running, self.bot, self.closed = Updater(), False, self, False
                bots.made.append(self)

            def add_handler(self, *_args):
                pass

            async def initialize(self):
                await asyncio.sleep(bots.delay)

            async def get_me(self):
                if bots.problem:
                    raise bots.problem
                return SimpleNamespace(username="demo_bot")

            async def start(self):
                self.running = True

            async def stop(self):
                self.running = False

            async def shutdown(self):
                self.closed = True

        builder = SimpleNamespace(build=App)
        builder.token = builder.concurrent_updates = lambda _value: builder
        return builder

    @property
    def polling(self) -> int:
        return sum(app.updater.running for app in self.made)


@pytest.fixture()
def bots(monkeypatch):
    bots = _Bots()
    monkeypatch.setattr(bot_module, "Application", bots)
    monkeypatch.setattr(bot_module, "_START_RETRY_WAITS", (0.01,), raising=False)
    return bots


def _bot() -> TelegramBotService:
    telegram = {"interactive_enabled": True, "bot_token": "42:SECRET", "chat_id": "1"}
    config = SimpleNamespace(get_telegram_config=lambda: telegram)
    return TelegramBotService(config, None, None, None)


@pytest.mark.asyncio
@pytest.mark.parametrize("where", ["problem", "polling_problem"])
async def test_bot_starts_when_the_network_comes_back(bots, where):
    setattr(bots, where, bot_module.TelegramError("network unreachable"))
    bot = _bot()
    await bot.start()
    status = bot.get_status()
    assert (status["running"], status["retrying"]) == (False, True)
    assert "network unreachable" in status["error"]
    await _until(lambda: len(bots.made) > 3)
    setattr(bots, where, None)
    await _until(lambda: bot.get_status()["running"])
    await _until(lambda: not bot.get_status()["retrying"])
    assert bot.get_status()["error"] is None
    assert bots.polling == 1
    # The failed ones do not keep their connections.
    assert all(app.closed for app in bots.made[:-1])
    await bot.stop()
    assert bots.polling == 0


@pytest.mark.asyncio
async def test_refused_token_is_not_tried_again_nor_shown(bots):
    bots.problem = bot_module.InvalidToken("The token `42:SECRET` was rejected by the server.")
    bot = _bot()
    await bot.start()
    status = bot.get_status()
    assert status["retrying"] is False
    assert status["error"] == "The token `***` was rejected by the server."
    assert len(bots.made) == 1


@pytest.mark.asyncio
async def test_stop_ends_the_new_tries(bots):
    bots.problem = bot_module.TelegramError("network unreachable")
    bot = _bot()
    await bot.start()
    await bot.stop()
    tries = len(bots.made)
    bots.problem = None
    await asyncio.sleep(0.05)
    assert (len(bots.made), bots.polling) == (tries, 0)


@pytest.mark.asyncio
async def test_start_and_a_settings_change_leave_one_bot(bots):
    bots.delay = 0.01
    bot = _bot()
    await asyncio.gather(bot.start(), bot.reload(), bot.start())
    assert bots.polling == 1
    await bot.stop()
    assert bots.polling == 0
