"""The account: created on the first visit, then asked for by everything but the players."""

from __future__ import annotations

import importlib
import json
import pkgutil
import re
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing

import pytest
from fastapi.routing import APIRoute
from starlette.testclient import TestClient

import app.routes
from app import reset_account
from app.access import OPEN_API, SESSION_COOKIE
from app.database import DB_NAME, init_db
from app.services import auth_service
from app.services.auth_service import AuthService
from tests.account import ACCOUNT, sign_up

NOBODY = {"account": False, "email": None}
SIGNED_OUT = {"account": True, "email": None}
SIGNED_IN = {"account": True, "email": ACCOUNT["email"]}


@pytest.fixture()
def client(tmp_path, monkeypatch):
    (tmp_path / "config.json").write_text(json.dumps({"sources": [], "options": {}}))
    monkeypatch.setenv("DATA_DIR", str(tmp_path))
    from app.main import app

    async def nothing(*_args) -> None:
        pass

    monkeypatch.setattr("app.main.background_refresh_loop", nothing)
    monkeypatch.setattr("app.main.WebhookService.run", nothing)
    with TestClient(app, raise_server_exceptions=False) as client:
        yield client


def _other_browser(client) -> TestClient:
    return TestClient(client.app, raise_server_exceptions=False)


def _rows(tmp_path, sql: str) -> list[tuple]:
    with closing(sqlite3.connect(tmp_path / DB_NAME)) as conn:
        return conn.execute(sql).fetchall()


# --- what is closed ---------------------------------------------------------


def test_only_players_and_pages_work_without_an_account(client):
    """Goes through every route, so that a new one cannot be left open by mistake."""
    open_modules = {f"app.routes.{name}" for name in ("ui", "playlist", "stream_proxy", "xtream_merged", "xtream_source")}
    # Read from the modules: how the application itself keeps them depends on the version of FastAPI.
    modules = [importlib.import_module(f"app.routes.{module.name}") for module in pkgutil.iter_modules(app.routes.__path__)]
    routes = [route for module in modules for route in module.router.routes if isinstance(route, APIRoute)]
    closed = set()
    for route in routes:
        guide = route.path.endswith((".php", ".xml"))
        if route.endpoint.__module__ in open_modules or guide or route.path == "/health" or route.path in OPEN_API:
            continue
        path = re.sub(r"\{[^}]+\}", "1", route.path)
        for method in route.methods:
            assert client.request(method, path).status_code == 401, f"{method} {route.path}"
        closed.add(route.path)
    assert {"/groups", "/channels", "/api/sources", "/api/events", "/api/version", "/api/epg/refresh"} <= closed
    assert len(closed) > 80


@pytest.mark.parametrize("path", ["/%61pi/options", "/api/options/", "/api/auth/anything", "/api/player_api.php"])
def test_other_spellings_do_not_open_the_api(client, path):
    assert client.get(path).status_code == 401


def test_players_need_no_account(client):
    sign_up(client)
    player = _other_browser(client)
    assert player.get("/health").status_code == 200
    assert player.get("/playlist.m3u").status_code == 200
    assert player.get("/merged/xmltv.php").status_code != 401
    assert player.get("/player_api.php").json() == {"error": "No sources configured"}


def test_a_made_up_cookie_is_refused(client):
    sign_up(client)
    other = _other_browser(client)
    other.cookies.set(SESSION_COOKIE, "made-up")
    assert other.get("/api/options").status_code == 401
    assert other.get("/api/auth").json() == SIGNED_OUT


# --- the account ------------------------------------------------------------


def test_first_visit_creates_the_account(client, tmp_path):
    assert client.get("/api/auth").json() == NOBODY
    answer = client.post("/api/auth/setup", json={**ACCOUNT, "email": " Me@Example.com "})
    assert answer.json() == SIGNED_IN
    cookie = answer.headers["set-cookie"].lower()
    assert "httponly" in cookie and "samesite=strict" in cookie and "secure" not in cookie
    assert client.get("/api/options").status_code == 200
    # Neither the password nor the token can be read in the database.
    stored = str(_rows(tmp_path, "SELECT * FROM users") + _rows(tmp_path, "SELECT * FROM sessions"))
    assert ACCOUNT["password"] not in stored and client.cookies[SESSION_COOKIE] not in stored


def test_there_is_only_one_account(client):
    sign_up(client)
    other = _other_browser(client)
    assert other.post("/api/auth/setup", json={"email": "you@example.com", "password": "long enough"}).status_code == 409
    assert other.get("/api/auth").json() == SIGNED_OUT


def test_two_people_cannot_create_it_together(tmp_path):
    init_db(str(tmp_path / DB_NAME))
    auth = AuthService(str(tmp_path / DB_NAME))
    with ThreadPoolExecutor(4) as pool:
        created = list(pool.map(lambda n: auth.create_account(f"{n}@example.com", "long enough"), range(4)))
    assert created.count(True) == 1


@pytest.mark.parametrize(
    ("email", "password", "message"),
    [("me", "long enough", "valid email"), ("a b@c", "long enough", "valid email"), ("me@example.com", "short", "8 characters")],
)
def test_account_is_checked(client, email, password, message):
    answer = client.post("/api/auth/setup", json={"email": email, "password": password})
    assert answer.status_code == 422 and message in answer.json()["detail"]
    assert client.get("/api/auth").json() == NOBODY


def test_https_makes_the_cookie_secure(client):
    client.base_url = "https://testserver"
    assert "secure" in client.post("/api/auth/setup", json=ACCOUNT).headers["set-cookie"].lower()


# --- signing in and out -----------------------------------------------------


def test_sign_out_then_in(client):
    sign_up(client)
    token = client.cookies[SESSION_COOKIE]
    assert client.post("/api/auth/logout").status_code == 200
    assert SESSION_COOKIE not in client.cookies
    assert client.get("/api/auth").json() == SIGNED_OUT
    client.cookies.set(SESSION_COOKIE, token)
    assert client.get("/api/options").status_code == 401  # a copy of the cookie is worth nothing now
    client.cookies.clear()
    assert client.post("/api/auth/login", json={**ACCOUNT, "email": "ME@example.com"}).json() == SIGNED_IN
    assert client.get("/api/options").status_code == 200


def test_signing_out_leaves_the_other_browsers(client):
    sign_up(client)
    other = _other_browser(client)
    assert other.post("/api/auth/login", json=ACCOUNT).status_code == 200
    client.post("/api/auth/logout")
    assert other.get("/api/options").status_code == 200


@pytest.mark.parametrize("wrong", [{"password": "wrong horse"}, {"email": "you@example.com"}])
def test_wrong_details_are_refused(client, wrong):
    sign_up(client)
    other = _other_browser(client)
    answer = other.post("/api/auth/login", json={**ACCOUNT, **wrong})
    assert answer.status_code == 401 and answer.json() == {"detail": "Wrong email or password"}
    assert other.get("/api/options").status_code == 401


def test_guessing_has_to_wait(client, monkeypatch):
    sign_up(client)
    other = _other_browser(client)
    wrong = {**ACCOUNT, "password": "wrong horse"}
    assert [other.post("/api/auth/login", json=wrong).status_code for _ in range(6)] == [401] * 5 + [429]
    answer = other.post("/api/auth/login", json=ACCOUNT)
    assert answer.status_code == 429 and 0 < int(answer.headers["retry-after"]) <= 60
    assert client.get("/api/options").status_code == 200  # whoever is signed in is not disturbed
    later = auth_service.time.monotonic() + 61
    monkeypatch.setattr(auth_service.time, "monotonic", lambda: later)
    assert other.post("/api/auth/login", json=ACCOUNT).status_code == 200


def test_sessions_end_and_are_renewed_by_visits(client, monkeypatch):
    sign_up(client)
    day, now = 24 * 3600, auth_service.time.time()
    assert "set-cookie" not in client.get("/api/auth").headers
    monkeypatch.setattr(auth_service.time, "time", lambda: now + 20 * day)
    assert "set-cookie" in client.get("/api/auth").headers
    monkeypatch.setattr(auth_service.time, "time", lambda: now + 49 * day)
    assert client.get("/api/options").status_code == 200
    monkeypatch.setattr(auth_service.time, "time", lambda: now + 51 * day)
    assert client.get("/api/options").status_code == 401


# --- a forgotten password ---------------------------------------------------


def test_reset_while_the_server_runs(client, capsys):
    sign_up(client)
    assert reset_account.main() == 0
    assert "removed" in capsys.readouterr().out
    assert client.get("/api/options").status_code == 401
    assert client.get("/api/auth").json() == NOBODY
    sign_up(client)


def test_reset_without_a_database(tmp_path, monkeypatch, capsys):
    monkeypatch.setenv("DATA_DIR", str(tmp_path))
    assert reset_account.main() == 1
    assert "DATA_DIR" in capsys.readouterr().err
    assert not (tmp_path / DB_NAME).exists()
