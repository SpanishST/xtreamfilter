"""The rules of a source count the same in every place that follows them."""

from __future__ import annotations

import threading
import time
from types import SimpleNamespace

import pytest

from app.database import db_connect
from tests.test_browse_titles import _movie, browse  # noqa: F401
from tests.test_movie_monitor import _insert_vod_stream, _make_ms

HIDE_ALL = {"type": "exclude", "match": "all", "value": "*", "case_sensitive": False}


def _rule(kind: str, value: str) -> dict:
    return {"type": kind, "match": "contains", "value": value, "case_sensitive": False}


def _rules(groups=(), channels=()) -> dict:
    empty = {"groups": [], "channels": []}
    return {"live": empty, "series": empty, "vod": {"groups": list(groups), "channels": list(channels)}}


@pytest.fixture()
def catalogue(browse):  # noqa: F811
    browse.save("a", [
        _movie(1, "One", 11), _movie(2, "One 4K", 11), _movie(3, "Two", 12, category_id="2"), _movie(4, "Three", 13),
    ])

    def set_rules(**rules) -> None:
        assert browse.client.post("/api/sources/a/filters", json=_rules(**rules)).status_code == 200

    def settle() -> None:
        """Wait for the end of the update."""
        end = time.monotonic() + 10
        while browse.client.get("/api/categories/progress").json()["in_progress"]:
            assert time.monotonic() < end
            time.sleep(0.01)

    def update() -> None:
        assert browse.client.post("/api/categories/update").status_code == 200
        settle()

    browse.rules, browse.settle, browse.update = set_rules, settle, update
    with browse.client:
        yield browse


@pytest.mark.parametrize("rules, groups", [
    ({}, {"Drama": 1, "Films": 2}),
    ({"groups": [_rule("exclude", "drama")]}, {"Films": 2}),
    ({"groups": [HIDE_ALL]}, {}),
    ({"groups": [HIDE_ALL, _rule("include", "drama")]}, {"Drama": 1}),
    ({"groups": [_rule("include", "drama"), HIDE_ALL]}, {"Drama": 1}),
    ({"channels": [_rule("exclude", "one")]}, {"Drama": 1, "Films": 1}),
])
def test_group_menu_offers_what_browse_shows(catalogue, rules, groups):
    catalogue.rules(**rules)
    answer = catalogue.client.get("/api/browse/groups?type=vod&use_source_filters=true").json()["groups"]
    assert {group["name"]: group["count"] for group in answer} == groups
    for name in ("Drama", "Films"):
        shown = catalogue(f"type=vod&use_source_filters=true&group={name}")["total"]
        assert shown == groups.get(name, 0)
    everything = catalogue.client.get("/api/browse/groups?type=vod").json()["groups"]
    assert {group["name"]: group["count"] for group in everything} == {"Drama": 1, "Films": 2}


def _category(client, **more) -> str:
    body = {
        "name": "All", "mode": "automatic", "content_types": ["vod"], "use_source_filters": True, "notify_telegram": True,
        "patterns": [{"match": "all", "value": "", "case_sensitive": False}], **more,
    }
    return client.post("/api/categories", json=body).json()["category"]["id"]


def _count(client, category_id: str, query: str = "") -> int:
    summary = client.get(f"/api/categories/summary{query}").json()["categories"]
    return next(item["title_count"] for item in summary if item["id"] == category_id)


def test_automatic_categories_follow_a_change_of_rules(catalogue, monkeypatch):
    client = catalogue.client
    told = []

    async def tell(*args):
        told.append(args)

    monkeypatch.setattr(catalogue.app.state.category_service.notification_service, "send_category_notification", tell)
    following, free = _category(client), _category(client, name="Free", use_source_filters=False)
    assert (_count(client, following), _count(client, free)) == (3, 3)

    catalogue.rules(groups=[_rule("exclude", "films")])
    catalogue.update()
    assert (_count(client, following), _count(client, free)) == (1, 3)
    assert catalogue(f"category_id={following}")["total"] == 1
    # Browse with the option on: the chip announces what the category opens on.
    assert _count(client, free, "?use_source_filters=true") == 1
    assert catalogue(f"category_id={free}&use_source_filters=true")["total"] == 1

    deleted = client.post("/api/sources/a/filters/delete", json={"category": "vod", "target": "groups", "index": 0})
    assert deleted.status_code == 200
    catalogue.update()
    assert _count(client, following) == 3
    added = {"category": "vod", "target": "channels", "type": "exclude", "match": "contains", "value": "two"}
    assert client.post("/api/sources/a/filters/add", json=added).status_code == 200
    catalogue.update()
    assert _count(client, following) == 2
    assert client.put("/api/sources/a", json={"filters": _rules()}).status_code == 200
    catalogue.update()
    assert _count(client, following) == 3
    # Titles that a rule brings back are not new in the catalogue.
    assert told == []


@pytest.fixture()
def held(catalogue, monkeypatch):
    """The categories wait before each one until told to go on."""
    service = catalogue.app.state.category_service
    real, started, go = service._refresh_single_pattern_category, threading.Semaphore(0), threading.Semaphore(0)

    def refresh(*args):
        started.release()
        assert go.acquire(timeout=10)
        return real(*args)

    def hold() -> None:
        monkeypatch.setattr(service, "_refresh_single_pattern_category", refresh)

    yield SimpleNamespace(hold=hold, started=lambda: started.acquire(timeout=10), go=go.release)
    go.release(100)


def _progress(client) -> dict:
    return client.get("/api/categories/progress").json()


IDLE = {"in_progress": False, "done": 0, "total": 0, "failed": False, "outdated": 0}


def test_the_categories_wait_until_their_update_is_asked_for(catalogue, held):
    client = catalogue.client
    first, second = _category(client), _category(client, name="Second")
    _category(client, name="Free", use_source_filters=False)
    assert _progress(client) == IDLE

    held.hold()
    for value in ("films", "drama", "films"):  # as many changes as wanted: nothing starts
        catalogue.rules(groups=[_rule("exclude", value)])
        assert _progress(client) == {**IDLE, "outdated": 2}
    assert (_count(client, first), _count(client, second)) == (3, 3)

    assert client.post("/api/categories/update").json() == {**IDLE, "in_progress": True, "total": 2, "outdated": 2}
    assert held.started()
    client.post("/api/categories/update")  # a second click changes nothing
    held.go()
    assert held.started()
    assert _progress(client) == {**IDLE, "in_progress": True, "done": 1, "total": 2, "outdated": 1}
    held.go()
    catalogue.settle()
    assert _progress(client)["outdated"] == 0
    assert _progress(client)["failed"] is False
    assert (_count(client, first), _count(client, second)) == (1, 1)
    # Nothing is left to do.
    assert client.post("/api/categories/update").json()["in_progress"] is False


def test_rules_changed_during_an_update_stop_it(catalogue, held):
    client = catalogue.client
    first, second = _category(client), _category(client, name="Second")
    held.hold()
    catalogue.rules(groups=[_rule("exclude", "films")])
    client.post("/api/categories/update")
    assert held.started()
    catalogue.rules(groups=[_rule("exclude", "drama")])
    # The category being filled follows the old rules: both have to be done again.
    assert _progress(client) == {**IDLE, "total": 2, "outdated": 2}
    # Asked for again before the first one has let go.
    assert client.post("/api/categories/update").json()["in_progress"] is True
    for _ in range(2):
        held.go()
        assert held.started()
    assert _progress(client)["in_progress"] is True
    held.go()
    catalogue.settle()
    assert _progress(client) == {**IDLE, "done": 2, "total": 2}
    assert (_count(client, first), _count(client, second)) == (2, 2)


def test_a_category_that_cannot_be_updated_is_told(catalogue, monkeypatch):
    client, service = catalogue.client, catalogue.app.state.category_service
    category = _category(client)
    catalogue.rules(groups=[_rule("exclude", "films")])
    with monkeypatch.context() as patch:
        patch.setattr(service, "_refresh_single_pattern_category", lambda *_: 1 / 0)
        catalogue.update()
    assert _progress(client) == {**IDLE, "done": 1, "total": 1, "failed": True, "outdated": 1}
    catalogue.update()
    assert _progress(client) == {**IDLE, "done": 1, "total": 1}
    assert _count(client, category) == 1


def test_no_category_that_applies_the_rules_leaves_nothing_to_update(catalogue):
    _category(catalogue.client, use_source_filters=False)
    catalogue.rules(groups=[_rule("exclude", "films")])
    assert _progress(catalogue.client) == IDLE


def test_a_category_saved_after_the_rules_follows_them(catalogue):
    client = catalogue.client
    category = _category(client)
    # Without a rule of its own, a category has nothing to fill, but is not left waiting.
    empty = _category(client, name="Empty", patterns=[])
    catalogue.rules(groups=[_rule("exclude", "films")])
    assert _progress(client)["outdated"] == 2
    assert client.put(f"/api/categories/{category}", json={"name": "Renamed"}).status_code == 200
    assert _count(client, category) == 1
    assert _progress(client)["outdated"] == 1
    catalogue.update()
    assert _progress(client)["outdated"] == 0
    catalogue.rules()
    client.delete(f"/api/categories/{empty}")
    assert _progress(client)["outdated"] == 1


def test_a_refresh_of_the_catalogue_updates_the_categories(catalogue, monkeypatch):
    client, service = catalogue.client, catalogue.app.state.category_service
    told = []

    async def tell(name, items):
        told.append((name, [item["name"] for item in items]))

    monkeypatch.setattr(service.notification_service, "send_category_notification", tell)
    catalogue.rules(groups=[_rule("exclude", "films")])
    category = _category(client)
    assert _count(client, category) == 1
    catalogue.rules()
    assert _progress(client)["outdated"] == 1
    conn = db_connect(service.db_path)
    # "One" was there before the last update of the category, "One 4K" came with the refresh.
    conn.execute("UPDATE streams SET added = 1000 WHERE stream_id = '1'")
    conn.execute("UPDATE streams SET added = ? WHERE stream_id = '2'", (int(time.time()) + 60,))
    conn.commit()
    conn.close()
    client.portal.call(service.refresh_pattern_categories_async)  # what a refresh ends with
    assert _progress(client) == IDLE
    assert _count(client, category) == 3
    assert told == [("All", ["One 4K"])]


def test_the_categories_still_wait_after_a_restart(catalogue):
    client, service = catalogue.client, catalogue.app.state.category_service
    _category(client)
    catalogue.rules(groups=[_rule("exclude", "films")])
    again = type(service)(service.config_service, None, None)
    assert again.rules_progress == {**IDLE, "outdated": 1}


@pytest.mark.parametrize("rules, found", [
    ({}, ["1", "2"]),
    ({"groups": [_rule("exclude", "4k")]}, ["1"]),
    ({"groups": [HIDE_ALL, _rule("include", "4k")]}, ["2"]),
    ({"channels": [_rule("exclude", "multi")]}, ["1"]),
])
def test_an_awaited_movie_is_checked_with_the_current_rules(tmp_path, rules, found):
    service = _make_ms(str(tmp_path))
    _insert_vod_stream(service.db_path, source_id="srcA", stream_id="1", name="Dune", category_id="1", tmdb_id="438631")
    _insert_vod_stream(service.db_path, source_id="srcA", stream_id="2", name="Dune MULTI", category_id="2", tmdb_id="438631")
    conn = db_connect(service.db_path)
    conn.executemany(
        "INSERT INTO source_categories (source_id, content_type, category_id, category_name, data) VALUES ('srcA','vod',?,?,'{}')",
        [("1", "Films"), ("2", "Films 4K")],
    )
    conn.commit()
    conn.close()
    service._cfg.config["sources"][0]["filters"] = _rules(**rules)

    def ids(**options) -> list[str]:
        return sorted(row["stream_id"] for row in service.find_movie_across_sources("Dune", tmdb_id="438631", **options))

    assert ids(use_source_filters=True) == found
    assert ids() == ["1", "2"]


def test_an_awaited_movie_remembers_that_it_follows_the_rules(tmp_path):
    service = _make_ms(str(tmp_path))
    service._monitored_movies = [
        {"id": "m1", "movie_name": "Dune", "use_source_filters": True, "monitor_sources": []},
        {"id": "m2", "movie_name": "Tide", "monitor_sources": []},
    ]
    service.save_monitored_movies()
    service._monitored_movies = []
    service.load_monitored_movies()
    assert {m["id"]: m["use_source_filters"] for m in service._monitored_movies} == {"m1": True, "m2": False}
