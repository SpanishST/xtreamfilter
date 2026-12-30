"""The rules of a source count the same in every place that follows them."""

from __future__ import annotations

import threading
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
        """The categories follow the rules in the background."""
        browse.client.portal.call(browse.app.state.category_service.finish_applying_rules)
        assert browse.client.get("/api/categories/progress").json()["in_progress"] is False

    browse.rules, browse.settle = set_rules, settle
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
    catalogue.settle()
    assert (_count(client, following), _count(client, free)) == (1, 3)
    assert catalogue(f"category_id={following}")["total"] == 1
    # Browse with the option on: the chip announces what the category opens on.
    assert _count(client, free, "?use_source_filters=true") == 1
    assert catalogue(f"category_id={free}&use_source_filters=true")["total"] == 1

    deleted = client.post("/api/sources/a/filters/delete", json={"category": "vod", "target": "groups", "index": 0})
    assert deleted.status_code == 200
    catalogue.settle()
    assert _count(client, following) == 3
    added = {"category": "vod", "target": "channels", "type": "exclude", "match": "contains", "value": "two"}
    assert client.post("/api/sources/a/filters/add", json=added).status_code == 200
    catalogue.settle()
    assert _count(client, following) == 2
    assert client.put("/api/sources/a", json={"filters": _rules()}).status_code == 200
    catalogue.settle()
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


def test_rules_are_saved_before_the_categories_follow(catalogue, held):
    client = catalogue.client
    progress = lambda: client.get("/api/categories/progress").json()  # noqa: E731
    first, second = _category(client), _category(client, name="Second")
    _category(client, name="Free", use_source_filters=False)
    assert progress() == {"in_progress": False, "done": 0, "total": 0, "failed": False}

    held.hold()
    catalogue.rules(groups=[_rule("exclude", "films")])  # answers although nothing has been updated
    assert held.started()
    assert progress() == {"in_progress": True, "done": 0, "total": 2, "failed": False}
    held.go()
    assert held.started()
    assert progress() == {"in_progress": True, "done": 1, "total": 2, "failed": False}

    # Changed again meanwhile: it starts over, and ends with the last rules.
    catalogue.rules(groups=[_rule("exclude", "drama")])
    assert progress()["done"] == 0
    held.go()
    assert held.started()
    held.go()
    assert held.started()
    held.go()
    catalogue.settle()
    assert progress() == {"in_progress": False, "done": 2, "total": 2, "failed": False}
    assert (_count(client, first), _count(client, second)) == (2, 2)


def test_a_category_that_cannot_follow_the_rules_is_told(catalogue, monkeypatch):
    client, service = catalogue.client, catalogue.app.state.category_service
    category = _category(client)
    with monkeypatch.context() as patch:
        patch.setattr(service, "_refresh_single_pattern_category", lambda *_: 1 / 0)
        catalogue.rules(groups=[_rule("exclude", "films")])
        catalogue.settle()
    assert client.get("/api/categories/progress").json()["failed"] is True
    assert client.post("/api/categories/refresh").status_code == 200
    assert client.get("/api/categories/progress").json()["failed"] is False
    assert _count(client, category) == 1


def test_no_category_to_update_shows_nothing(catalogue):
    _category(catalogue.client, use_source_filters=False)
    catalogue.rules(groups=[_rule("exclude", "films")])
    assert catalogue.client.get("/api/categories/progress").json()["in_progress"] is False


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
