"""The API behaves the same whichever way it is used."""

from __future__ import annotations

import asyncio
import json
import sqlite3
from datetime import UTC, datetime, timedelta

import httpx
import pytest
from fastapi.testclient import TestClient

from app.clock import convert_local_dates
from app.database import DB_NAME, db_connect, init_db
from app.services import filter_service
from app.services.filter_service import matches_filter
from app.services.monitor_service import MonitorService
from tests.test_routes import _build_app

SECRET = "provider-pass"


def _source(name: str, **more) -> dict:
    return {
        "id": name, "name": name.upper(), "host": f"http://{name}.test", "username": f"{name}-user",
        "password": SECRET, "enabled": True, "prefix": "", "route": name, **more,
    }


class _Provider:
    """Stands for the HTTP client. Like real providers, repeats the account in its answer."""

    def __init__(self):
        self.calls: list[dict] = []

    async def get(self, url, params=None, timeout=None):
        self.calls.append({"url": url, **(params or {})})
        account = {"username": params["username"], "password": params["password"], "auth": 1, "status": "Active"}
        return httpx.Response(200, json={"user_info": account, "server_info": {"url": "provider.test"}})

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_error):
        pass


@pytest.fixture()
def provider(monkeypatch):
    provider = _Provider()
    monkeypatch.setattr("app.routes.source_api.httpx.AsyncClient", lambda **_options: provider)
    return provider


@pytest.fixture()
def start(tmp_path, provider):
    """Build the application on the given sources and titles."""
    clients = []

    def build(sources: list[dict], titles: list[dict] = ()) -> TestClient:
        (tmp_path / "config.json").write_text(json.dumps({
            "sources": sources, "xtream": {"host": "http://old.test", "username": "old", "password": SECRET},
            "options": {},
        }))
        app = _build_app(str(tmp_path))
        conn = db_connect(str(tmp_path / DB_NAME))
        for number, title in enumerate(titles, start=1):
            source, ct, group = title.get("source", "a"), title.get("type", "vod"), title.get("group")
            category_id = str(1 + ["Films", "DRAME ", "Drâme", None].index(group))
            row = {"stream_id": number, "name": title["name"], "category_id": category_id}
            if ct == "series":
                row["series_id"] = row.pop("stream_id")
            if group:
                conn.execute(
                    "INSERT OR IGNORE INTO source_categories "
                    "(source_id, content_type, category_id, category_name, data) VALUES (?,?,?,?,?)",
                    (source, ct, category_id, group, json.dumps({"category_id": category_id, "category_name": group})),
                )
            conn.execute(
                "INSERT INTO streams (source_id, content_type, stream_id, name, category_id, data) VALUES (?,?,?,?,?,?)",
                (source, ct, str(number), title["name"], category_id, json.dumps(row)),
            )
        conn.commit()
        conn.close()
        # The next start fills the columns that Browse reads.
        init_db(str(tmp_path / DB_NAME))
        asyncio.run(app.state.cache_service.load_cache_from_disk_async())

        async def get_client():
            return provider

        app.state.http_client.get_client = get_client
        client = TestClient(app).__enter__()
        clients.append(client)
        return client

    yield build
    for client in clients:
        client.__exit__(None, None, None)


# ---------------------------------------------------------------------------
# Passwords of the providers
# ---------------------------------------------------------------------------


def test_provider_password_never_comes_back(start):
    client = start([_source("a")])
    answers = [
        client.get("/api/sources"), client.get("/api/sources/a"), client.get("/api/sources/a/info"),
        client.get("/api/setup"), client.get("/api/options"),
        client.put("/api/sources/a", json={"name": "Renamed", "password": SECRET}),
        client.post("/api/sources", json=_source("b")),
        client.get("/player_api.php?username=me&password=mine"),
        client.get("/merged/player_api.php?username=me&password=mine"),
        client.get("/a/player_api.php?username=me&password=mine"),
        client.get("/a/full/player_api.php?username=me&password=mine"),
        # Providers answer an action they do not know as if it were a login.
        client.get("/a/player_api.php?action=unknown"),
        client.get("/a/full/player_api.php?action=unknown"),
        client.get("/merged/player_api.php?action=get_short_epg&stream_id=1"),
    ]
    added = answers[6].json()["source"]
    answers.append(client.delete(f"/api/sources/{added['id']}"))
    assert [answer.status_code for answer in answers] == [200] * len(answers)
    assert [str(answer.url) for answer in answers if SECRET in answer.text] == []
    assert added["has_password"] is True
    assert client.get("/api/setup").json()["has_password"] is True


def test_player_gets_its_own_account_back(start):
    client = start([_source("a")])
    for base in ("", "/merged", "/a", "/a/full"):
        user = client.get(f"{base}/player_api.php?username=me&password=mine").json()["user_info"]
        assert (user["username"], user["password"], user["status"]) == ("me", "mine", "Active")


@pytest.mark.parametrize("change", [{"name": "Renamed"}, {"name": "Renamed", "password": ""}])
def test_saving_a_source_without_password_keeps_it(start, change):
    client = start([_source("a")])
    assert client.put("/api/sources/a", json=change).status_code == 200
    [saved] = client.app.state.config_service.get_sources()
    assert (saved["name"], saved["password"]) == ("Renamed", SECRET)
    client.put("/api/sources/a", json={"password": "new"})
    assert client.app.state.config_service.get_sources()[0]["password"] == "new"


def test_connection_test_can_use_the_saved_password(start, provider):
    client = start([_source("a")])
    account = {"host": "http://moved.test", "username": "a-user", "password": ""}
    assert client.post("/api/sources/test", json=account).status_code == 400
    assert client.post("/api/sources/test", json={**account, "source_id": "a"}).status_code == 200
    assert provider.calls[-1] == {
        "url": "http://moved.test/player_api.php", "username": "a-user", "password": SECRET,
    }
    client.post("/api/sources/test", json={**account, "source_id": "a", "password": "typed"})
    assert provider.calls[-1]["password"] == "typed"


# ---------------------------------------------------------------------------
# Address of a source
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("route", ["a", " a ", "merged", "API", "assets", "with/slash", "é"])
def test_api_refuses_an_address_that_cannot_work(start, route):
    client = start([_source("a"), _source("b")])
    assert client.post("/api/sources", json=_source("c", route=route)).status_code == 400
    answer = client.put("/api/sources/b", json={"route": route, "name": "Changed"})
    assert answer.status_code == 400
    assert answer.json()["error"]
    # Nothing of a refused change is kept.
    assert [(s["name"], s["route"]) for s in client.app.state.config_service.get_sources()] == [("A", "a"), ("B", "b")]


def test_api_accepts_the_other_addresses(start):
    client = start([_source("a"), _source("b", route="merged")])
    assert client.put("/api/sources/a", json={"route": "a", "name": "Same"}).status_code == 200
    assert client.put("/api/sources/a", json={"route": ""}).status_code == 200
    # An address saved before this check does not block the other fields.
    assert client.put("/api/sources/b", json={"route": "merged", "name": "Old"}).status_code == 200


# ---------------------------------------------------------------------------
# One comparison of names
# ---------------------------------------------------------------------------

NAMES = [
    "", " ", "News", "news ", " NEWS", "Ne  ws", "Ne\tws", "Ne\u00a0ws", "Les Élus", "LES E\u0301LUS", "les elus",
    "100% Ma_rée", "100X Ma-rée", "Straße", "S01 E02", "a\\b", "Œuvre", "News\x1f",
]
VALUES = ["", " ", "news", "News ", "ne ws", "élus", "ELUS", "100%", "ma_r", "S\\d+ E\\d+", "\\S+ws$", "^\\s", "(", "a\\b", "œ"]


@pytest.mark.parametrize("match", ["contains", "not_contains", "starts_with", "ends_with", "exact", "regex", "all"])
def test_sql_and_python_give_the_same_answer(match):
    conn = sqlite3.connect(":memory:")
    filter_service.register_filter_functions(conn)
    conn.execute("CREATE TABLE titles (name TEXT)")
    conn.executemany("INSERT INTO titles VALUES (?)", [(name,) for name in NAMES])
    for value in VALUES:
        for case_sensitive in (False, True):
            rule = {"match": match, "value": value, "case_sensitive": case_sensitive}
            sql, params = filter_service.rule_to_sql("name", rule)
            found = [bool(row[0]) for row in conn.execute(f"SELECT {sql} FROM titles ORDER BY rowid", params)]
            assert found == [matches_filter(name, rule) for name in NAMES], rule
            if match != "regex" and not case_sensitive:
                predicate = filter_service.source_rules_predicate(
                    {"a": {"filters": {"vod": {"channels": [{**rule, "type": "include"}]}}}}, ["vod"]
                )
                rows = conn.execute(
                    f"SELECT {predicate[0]} FROM (SELECT rowid AS n, 'a' AS source_id, 'vod' AS content_type, "
                    "'' AS group_name, name FROM titles) s ORDER BY n", predicate[1],
                )
                assert [bool(row[0]) for row in rows] == found, rule


TITLES = [
    {"name": "Les Élus", "group": "Films"},
    {"name": "Cinéma ", "group": "Films"},
    {"name": "Low Orbit", "group": "DRAME "},
    {"name": "Harbour", "group": "Drâme"},
    {"name": "S01 E02", "group": "Films"},
    {"name": "Lost", "group": None},
]


@pytest.mark.parametrize("target, rule, hidden", [
    ("channels", {"match": "contains", "value": "elus"}, {"Les Élus"}),
    ("channels", {"match": "exact", "value": "cinema"}, {"Cinéma "}),
    ("channels", {"match": "contains", "value": "ORBIT", "case_sensitive": True}, set()),
    ("channels", {"match": "regex", "value": r"^S\d+\sE\d+$"}, {"S01 E02"}),
    ("groups", {"match": "exact", "value": "drame"}, {"Low Orbit", "Harbour"}),
    ("groups", {"match": "exact", "value": "Unknown"}, {"Lost"}),
    ("groups", {"match": "contains", "value": "movies"}, set()),
])
def test_a_title_is_hidden_everywhere_or_nowhere(start, target, rule, hidden):
    rules = {"vod": {"groups": [], "channels": [], target: [{"type": "exclude", **rule}]}}
    client = start([_source("a", filters=rules)], TITLES)
    kept = {title["name"] for title in TITLES} - hidden

    playlist = client.get("/playlist.m3u").text.splitlines()
    shown = {
        "playlist": {line.rsplit(",", 1)[1] for line in playlist if line.startswith("#EXTINF")},
        "merged": {row["name"] for row in client.get("/merged/player_api.php?action=get_vod_streams").json()},
        "source": {row["name"] for row in client.get("/a/player_api.php?action=get_vod_streams").json()},
        "browse": {
            row["name"] for row in client.get("/api/browse?type=vod&use_source_filters=true&per_page=100").json()["items"]
        },
    }
    category = {
        "name": "All", "mode": "automatic", "content_types": ["vod"], "use_source_filters": True,
        "patterns": [{"match": "all", "value": "", "case_sensitive": False}],
    }
    category_id = client.post("/api/categories", json=category).json()["category"]["id"]
    client.app.state.category_service._refresh_pattern_categories_internal()
    names = {str(number): title["name"] for number, title in enumerate(TITLES, start=1)}
    items = client.app.state.category_service.get_category_by_id(category_id)["cached_items"]
    shown["category"] = {names[str(item["id"])] for item in items}
    assert shown == dict.fromkeys(shown, kept)


@pytest.mark.parametrize("pattern, found", [
    ({"match": "contains", "value": "ELUS"}, {"Les Élus"}),
    ({"match": "ends_with", "value": "cinéma"}, {"Cinéma "}),
    ({"match": "contains", "value": "orbit", "case_sensitive": True}, set()),
    ({"match": "regex", "value": r"^\S+\s\S+$"}, {"Les Élus", "Low Orbit", "S01 E02"}),
])
def test_categories_compare_names_like_the_filters(start, pattern, found):
    client = start([_source("a")], TITLES)
    # The empty line of the form is not a condition.
    patterns = [{"case_sensitive": False, **pattern}, {"match": "contains", "value": " ", "case_sensitive": False}]
    category = {"name": "Some", "mode": "automatic", "content_types": ["vod"], "pattern_logic": "and", "patterns": patterns}
    category_id = client.post("/api/categories", json=category).json()["category"]["id"]
    client.app.state.category_service._refresh_pattern_categories_internal()
    items = client.app.state.category_service.get_category_by_id(category_id)["cached_items"]
    assert {TITLES[int(item["id"]) - 1]["name"] for item in items} == found


# ---------------------------------------------------------------------------
# Trying again
# ---------------------------------------------------------------------------


def _item(name: str, status: str, **more) -> dict:
    return {
        "id": name, "stream_id": "1", "source_id": "a", "content_type": "vod", "name": name,
        "container_extension": "mkv", "status": status, "added_at": "2026-01-01T00:00:00+00:00", **more,
    }


@pytest.fixture()
def cart(start, tmp_path):
    client = start([_source("a")])
    options = client.app.state.config_service.config["options"]
    options.update(download_path=str(tmp_path / "library"), download_temp_path=str(tmp_path / "tmp"))
    service = client.app.state.cart_service
    service.pause_downloads()
    (tmp_path / "tmp").mkdir()
    for name, content in (("here", b"film"), ("empty", b"")):
        (tmp_path / "tmp" / f"{name}.mkv").write_bytes(content)
    service._download_cart[:] = [
        _item("here", "move_failed", temp_path=str(tmp_path / "tmp" / "here.mkv")),
        _item("empty", "move_failed", temp_path=str(tmp_path / "tmp" / "empty.mkv")),
        _item("gone", "move_failed", temp_path=str(tmp_path / "tmp" / "gone.mkv")),
        _item("failed", "failed"),
        _item("cancelled", "cancelled"),
        _item("done", "completed"),
    ]
    service.save_cart()
    return client


def _states(client) -> dict[str, str]:
    return {item["id"]: item["status"] for item in client.get("/api/cart").json()["items"]}


def test_retry_all_only_moves_what_is_already_downloaded(cart, tmp_path):
    answer = cart.post("/api/cart/retry-all").json()
    assert answer == {"status": "ok", "retried": 5, "queued": 4, "moved": 1, "failed": 0}
    assert _states(cart) == {
        "here": "completed", "empty": "queued", "gone": "queued", "failed": "queued", "cancelled": "queued", "done": "completed",
    }
    assert [path.read_bytes() for path in (tmp_path / "library").rglob("*.mkv")] == [b"film"]


def test_retry_of_one_file_follows_the_same_rule(cart):
    assert cart.post("/api/cart/here/retry").json()["result"] == "moved"
    assert cart.post("/api/cart/gone/retry").json()["result"] == "queued"
    assert _states(cart)["here"] == "completed"


def test_a_move_that_fails_again_is_reported(cart, tmp_path):
    (tmp_path / "library").write_text("a file where the folder should be")
    answer = cart.post("/api/cart/retry-all").json()
    assert (answer["moved"], answer["failed"]) == (0, 1)
    assert _states(cart)["here"] == "move_failed"
    assert cart.post("/api/cart/here/retry").status_code == 500


# ---------------------------------------------------------------------------
# Dates
# ---------------------------------------------------------------------------


def test_new_dates_say_their_time_zone(start):
    client = start([_source("a")], [{"name": "Film", "group": "Films"}])
    client.app.state.cart_service.pause_downloads()
    film = {"stream_id": "1", "source_id": "a", "content_type": "vod", "name": "Film", "container_extension": "mkv"}
    assert client.post("/api/cart", json=film).status_code == 200
    movie = {"movie_name": "Later", "action": "notify", "sources": [{"source_id": "a"}], "monitor_sources": [{"source_id": "a"}]}
    assert client.post("/api/monitor/movies", json=movie).status_code == 200
    dates = [client.get("/api/cart").json()["items"][0]["added_at"]]
    dates.append(client.get("/api/monitor/movies").json()["movies"][0]["created_at"])
    for value in dates:
        date = datetime.fromisoformat(value)
        assert date.utcoffset() == timedelta(0)
        assert abs(datetime.now(UTC) - date) < timedelta(minutes=1)


def test_dates_of_older_versions_are_converted_once(tmp_path):
    path = str(tmp_path / DB_NAME)
    init_db(path)
    local = "2026-07-14T22:30:00.123456"
    saved = [local, "2026-07-14 22:30:00", "2026-07-14T22:30:00+00:00", None, "not a date"]
    conn = db_connect(path)
    conn.executemany(
        "INSERT INTO monitored_movies (id, movie_name, last_checked) VALUES (?, 'x', ?)",
        [(str(i), value) for i, value in enumerate(saved)],
    )
    conn.commit()
    expected = [
        datetime.fromisoformat(local).astimezone(UTC).isoformat(),
        "2026-07-14T22:30:00+00:00", "2026-07-14T22:30:00+00:00", None, "not a date",
    ]
    for _start in range(2):
        convert_local_dates(path)
        rows = conn.execute("SELECT last_checked FROM monitored_movies ORDER BY id").fetchall()
        assert [row[0] for row in rows] == expected
    conn.close()


def test_episodes_found_are_counted_by_local_day():
    midnight = datetime.now().astimezone().replace(hour=0, minute=0, second=0, microsecond=0)
    entry = {"last_checked": midnight.astimezone(UTC).isoformat(), "last_new_count": 2}
    MonitorService._record_check(entry, 1)
    assert entry["last_new_count"] == 3
    entry["last_checked"] = (midnight - timedelta(seconds=1)).astimezone(UTC).isoformat()
    MonitorService._record_check(entry, 1)
    assert entry["last_new_count"] == 1
