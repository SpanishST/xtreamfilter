"""The journal of the Logs page: what reaches it, and what must not."""

from __future__ import annotations

import copy
import json
import logging
import threading
import time
import uuid

import pytest
from starlette.testclient import TestClient

from app.config_changes import config_changes
from app.database import DB_NAME, db_connect, init_db
from app.journal import CONSOLE_ONLY, JournalHandler, journal
from app.services.config_service import ConfigService
from app.services.log_service import LogService
from tests.account import sign_up

SOURCE = {
    "id": "a",
    "name": "Strong",
    "host": "http://127.0.0.1:9",
    "username": "alice-account",
    "password": "hunter2-secret",
    "enabled": True,
    "prefix": "",
    "route": "strong",
    "max_connections": 1,
    "filters": {kind: {"groups": [], "channels": []} for kind in ("live", "vod", "series")},
}


def _rows(path) -> list[dict]:
    conn = db_connect(str(path / DB_NAME))
    try:
        return [dict(row) for row in conn.execute("SELECT * FROM activity_logs ORDER BY id")]
    finally:
        conn.close()


@pytest.fixture()
def page(tmp_path):
    """The journal connected to a database, as the application does it."""
    init_db(str(tmp_path / DB_NAME))
    config = ConfigService(str(tmp_path))
    service = LogService(str(tmp_path / DB_NAME), config)
    handler = JournalHandler(service)
    logging.getLogger().addHandler(handler)

    def read() -> list[dict]:
        service._writer.submit(lambda: None).result()  # everything before is written
        return _rows(tmp_path)

    read.service = service
    yield read
    logging.getLogger().removeHandler(handler)
    service.close()


# --- what is written -------------------------------------------------------


def test_lines_keep_their_order_from_any_thread(page):
    journal("system", "first", {"size": 3})
    thread = threading.Thread(target=journal, args=("cart", "second"), kwargs={"level": "warning"})
    thread.start()
    thread.join()
    journal("players", "third", level="error")
    rows = page()
    assert [(row["category"], row["level"], row["message"]) for row in rows] == [
        ("system", "info", "first"), ("cart", "warning", "second"), ("players", "error", "third"),
    ]
    assert json.loads(rows[0]["details"]) == {"size": 3}
    assert rows[1]["details"] is None


def test_errors_reach_the_page_on_their_own(page):
    logger = logging.getLogger("app.services.webhook_service")
    logger.warning("only for the console")
    try:
        raise ValueError("no more disk")
    except ValueError:
        logger.exception("Webhook dispatcher loop failed")
    logging.getLogger("asyncio").error("Task exception was never retrieved")
    logger.error("told elsewhere", extra=CONSOLE_ONLY)
    rows = page()
    assert [(row["category"], row["message"]) for row in rows] == [
        ("integrations", "Webhook dispatcher loop failed"), ("system", "Task exception was never retrieved"),
    ]
    assert json.loads(rows[0]["details"]) == {"error": "ValueError: no more disk"}


def test_an_error_that_repeats_is_written_once(page):
    for _ in range(5):
        logging.getLogger("app.main").error("Background refresh error: down")
    assert len(page()) == 1


def test_bursts_are_written_once(page):
    key = uuid.uuid4()
    for _ in range(5):
        journal("players", "Playing: Film", quiet=(key, 60))
    journal("players", "Playing: Film", quiet=(uuid.uuid4(), 60))
    assert len(page()) == 2


def test_a_burst_ends_after_a_silence(page):
    key = uuid.uuid4()
    journal("players", "one", quiet=(key, 0.05))
    time.sleep(0.1)
    journal("players", "two", quiet=(key, 0.05))
    assert [row["message"] for row in page()] == ["one", "two"]


def test_accounts_stay_out_of_the_page(page):
    journal("players", "Failed http://h/movie/alice/hunter2/5.mkv", {"reason": "x?username=alice&password=hunter2"})
    text = json.dumps(page())
    assert "alice" not in text and "hunter2" not in text


def test_a_failed_write_does_not_feed_itself(page, tmp_path):
    conn = db_connect(str(tmp_path / DB_NAME))
    conn.execute("DROP TABLE activity_logs")
    conn.commit()
    conn.close()
    journal("system", "lost")
    done = page.service._writer.submit(lambda: page.service._writer._work_queue.qsize())
    assert done.result(timeout=5) == 0


def test_closed_journal_accepts_lines_without_failing(page):
    page.service.close()
    journal("system", "too late")


# --- settings --------------------------------------------------------------


def _config(**options) -> dict:
    return {"sources": [copy.deepcopy(SOURCE)], "options": options}


def _changed(change) -> list[tuple[str, dict]]:
    before = _config(
        refresh_interval=3600,
        cache_ttl=3600,
        telegram={"enabled": False, "bot_token": "old"},
        webhooks=[{"id": "w", "name": "Hook", "url": "http://old", "enabled": True, "events": []}],
    )
    after = copy.deepcopy(before)
    change(after)
    return config_changes(before, after)


def test_nothing_changed_nothing_told():
    assert _changed(lambda config: None) == []


@pytest.mark.parametrize(
    ("change", "message", "details"),
    [
        (lambda c: c["sources"].clear(), "Source deleted: Strong", {}),
        (lambda c: c["sources"][0].update(enabled=False), "Source changed: Strong", {"enabled": "on → off"}),
        (lambda c: c["sources"][0].update(password="new"), "Source changed: Strong", {"account_password": "changed"}),
        (
            lambda c: c["options"].update(refresh_interval=600, cache_ttl=600),
            "Settings changed",
            {"refresh_interval": "3600 → 600"},
        ),
        (
            lambda c: c["options"]["telegram"].update(enabled=True, bot_token="new"),
            "Telegram settings changed",
            {"enabled": "off → on", "bot_token": "changed"},
        ),
        (lambda c: c["options"].update(download_path="/films"), "Download settings changed", {"path": "/films"}),
        (lambda c: c["options"]["webhooks"].clear(), "Webhook deleted: Hook", {}),
        (lambda c: c["options"]["webhooks"][0].update(url="http://new"), "Webhook changed: Hook", {"url": "changed"}),
        (
            lambda c: c["options"].update(
                download_schedule={"enabled": True, "monday": {"enabled": True, "start": "01:00", "end": "07:00"}}
            ),
            "Download settings changed",
            {"schedule_enabled": "off → on", "schedule_monday": "closed → 01:00–07:00"},
        ),
    ],
)
def test_changes_are_told_in_words(change, message, details):
    assert _changed(change) == [(message, details)]


def test_filter_rules_are_told_one_by_one():
    rule = {"type": "exclude", "match": "contains", "value": "ADULTS", "case_sensitive": False}
    [(message, details)] = _changed(lambda c: c["sources"][0]["filters"]["vod"]["groups"].append(rule))
    assert message == "Filters changed: Strong"
    assert details == {"added": ["vod groups exclude contains ADULTS"], "rules": 1}


def test_pausing_the_queue_is_left_to_the_cart():
    assert _changed(lambda c: c["options"].update(download_queue_paused=True)) == []


def test_saving_tells_only_the_change(page, tmp_path):
    (tmp_path / "config.json").write_text(json.dumps(_config()))
    config = ConfigService(str(tmp_path))
    config.load()
    config.save()
    assert page() == []
    config.config["sources"][0]["name"] = "Stronger"
    config.save()
    config.save()
    assert [row["message"] for row in page()] == ["Source changed: Stronger"]


# --- the whole application -------------------------------------------------


@pytest.fixture()
def running(tmp_path, monkeypatch):
    (tmp_path / "config.json").write_text(json.dumps(_config(proxy_streams=True)))
    monkeypatch.setenv("DATA_DIR", str(tmp_path))
    from app.main import app

    async def nothing(*_args) -> None:
        """What runs in the background writes in the journal and in the database at its own pace."""

    monkeypatch.setattr("app.main.background_refresh_loop", nothing)
    monkeypatch.setattr("app.main.WebhookService.run", nothing)
    with TestClient(app, raise_server_exceptions=False) as client:
        client.headers["user-agent"] = f"Player/{uuid.uuid4().hex}"  # the bursts are remembered between tests
        sign_up(client)
        yield client


def _entries(client, area: str) -> list[dict]:
    client.app.state.log_service._writer.submit(lambda: None).result()
    return client.get("/api/logs", params={"category": area}).json()


def _messages(client, area: str) -> list[str]:
    return [entry["message"] for entry in _entries(client, area)][::-1]


def test_start_and_stop_are_written(tmp_path, monkeypatch):
    monkeypatch.setenv("DATA_DIR", str(tmp_path))
    from app.main import app

    handlers = list(logging.getLogger().handlers)
    with TestClient(app):
        pass
    messages = [row["message"] for row in _rows(tmp_path) if row["category"] == "system"]
    assert messages[0].endswith("started") and messages[-1] == "XtreamFilter stopped"
    assert logging.getLogger().handlers == handlers


def test_what_the_user_does_is_written(running):
    category = running.post("/api/categories", json={"name": "Kids", "content_types": ["vod"]}).json()["category"]
    running.put(f"/api/categories/{category['id']}", json={"name": "Kids", "content_types": ["vod"]})
    running.put(f"/api/categories/{category['id']}", json={"name": "Children"})
    running.delete(f"/api/categories/{category['id']}")
    running.post("/api/options/proxy", json={"enabled": False})
    assert _messages(running, "settings") == [
        "Category created: Kids", "Category changed: Children", "Category deleted: Children", "Settings changed",
    ]
    movie = running.post("/api/monitor/movies", json={"movie_name": "Dune", "action": "notify"}).json()["entry"]
    running.put(f"/api/monitor/movies/{movie['id']}", json={"action": "both", "movie_name": "Dune"})
    running.delete(f"/api/monitor/movies/{movie['id']}")
    entries = _entries(running, "monitor")[::-1]
    assert [e["message"] for e in entries] == ["Movie awaited: Dune", "Monitoring changed: Dune", "Movie no longer awaited: Dune"]
    assert entries[1]["details"] == {"action": "notify → both"}


def test_players_are_written_once_and_without_accounts(running):
    for _ in range(3):
        running.get("/playlist.m3u")
    running.get("/nowhere/playlist.m3u")
    for _ in range(3):
        # Nothing listens there: the stream fails.
        running.get("/strong/movie/alice-account/hunter2-secret/5.mkv")
    messages = _messages(running, "players")
    assert messages[0].startswith("Player connected: Player/")
    assert "/nowhere" in messages[1]
    assert messages[2:4] == ["Playing: movie 5", "Playback problem: movie 5"]
    assert len(messages) == 4
    text = json.dumps(running.get("/api/logs", params={"limit": 500}).json())
    assert "alice-account" not in text and "hunter2-secret" not in text


def test_a_request_that_breaks_is_written(running, monkeypatch):
    def broken():
        raise RuntimeError("no such luck")

    monkeypatch.setattr(running.app.state.cart_service, "get_status", broken)
    monkeypatch.setattr(running.app.state.cart_service, "is_in_download_window", broken)
    monkeypatch.setattr(running.app.state.cart_service, "next_opening", broken)
    assert running.get("/api/cart/status").status_code == 500
    [entry] = [entry for entry in _entries(running, "system") if entry["level"] == "error"]
    assert entry["message"] == "Request failed: GET /api/cart/status"
    assert entry["details"] == {"error": "RuntimeError: no such luck"}


def test_every_area_can_be_read_and_cleared(running):
    from app.journal import AREAS

    assert list(running.get("/api/logs/counts").json()) == list(AREAS)
    for area in AREAS:
        assert running.get("/api/logs", params={"category": area}).status_code == 200
        assert running.delete("/api/logs", params={"category": area}).status_code == 200
