"""Browse stays quick on a large catalogue, and never holds up the other pages."""

import asyncio
import threading
import time

import pytest
from fastapi import HTTPException

from app.background import BackgroundWorker
from app.shared_reads import SharedReads
from tests.test_browse_titles import _movie, _names, _versions, browse  # noqa: F401


class _Browser:
    """Stands for the request of a page."""

    def __init__(self):
        self.gone = False

    async def is_disconnected(self) -> bool:
        return self.gone


# ---------------------------------------------------------------------------
# Shared reads
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_the_same_question_is_read_once():
    reads, calls, go = SharedReads(), [], threading.Event()

    def titles(kind):
        calls.append(kind)
        go.wait(10)
        return {"items": [kind]}

    asked = [asyncio.create_task(reads.run(_Browser(), 1, titles, "vod")) for _ in range(20)]
    asked.append(asyncio.create_task(reads.run(_Browser(), 2, titles, "vod")))  # the catalogue changed meanwhile
    await asyncio.sleep(0.1)
    go.set()
    answers = await asyncio.gather(*asked)
    assert calls == ["vod", "vod"]
    answers[0]["items"].append("mine")
    assert answers[1] == {"items": ["vod"]}
    assert not reads._reads


@pytest.mark.asyncio
async def test_what_nobody_waits_for_is_not_read_and_other_work_goes_on():
    reads, calls, go = SharedReads(), [], threading.Event()

    def titles(page):
        calls.append(page)
        go.wait(10)
        return page

    browser = _Browser()
    left = [asyncio.create_task(reads.run(browser, 1, titles, page)) for page in range(40)]
    stays = asyncio.create_task(reads.run(_Browser(), 1, titles, "last"))
    await asyncio.sleep(0.1)
    started = time.perf_counter()
    assert await asyncio.to_thread(lambda: "cart") == "cart"
    assert time.perf_counter() - started < 1
    browser.gone = True
    outcomes = await asyncio.gather(*left, return_exceptions=True)
    assert all(isinstance(outcome, HTTPException) for outcome in outcomes)
    go.set()
    assert await stays == "last"
    assert calls == [0, 1, "last"]


@pytest.mark.asyncio
async def test_a_failed_read_is_an_error_for_all_and_is_tried_again():
    reads, calls = SharedReads(), []

    def titles():
        calls.append(1)
        time.sleep(0.05)
        raise ValueError("broken")

    outcomes = await asyncio.gather(*(reads.run(_Browser(), 1, titles) for _ in range(3)), return_exceptions=True)
    assert [str(outcome) for outcome in outcomes] == ["broken"] * 3
    with pytest.raises(ValueError):
        await reads.run(_Browser(), 1, titles)
    assert len(calls) == 2


# ---------------------------------------------------------------------------
# Views kept in memory
# ---------------------------------------------------------------------------


def _count_lists(cache, monkeypatch) -> list:
    made, original = [], cache._list_titles
    monkeypatch.setattr(cache, "_list_titles", lambda *args: made.append(1) or original(*args))
    return made


def test_a_view_is_sorted_once_for_all_its_pages(browse, monkeypatch):  # noqa: F811
    browse.save("a", [_movie(n, f"Movie {n}", n) for n in range(1, 121)])
    made = _count_lists(browse.app.state.cache_service, monkeypatch)
    pages = [_names(browse(f"type=vod&sort_by=added&page={page}")) for page in (1, 2, 3, 4)]
    assert [name for page in pages for name in page] == [f"Movie {n}" for n in range(1, 121)]
    assert len(made) == 1
    assert _names(browse("type=vod&sort_by=added&sort_order=asc"))[0] == "Movie 120"
    assert len(made) == 2

    browse.save("b", [_movie(0, "Movie 0", 5000)])
    assert _names(browse("type=vod&sort_by=added"))[0] == "Movie 0"


def test_a_search_only_shows_the_versions_with_the_words(browse):  # noqa: F811
    browse.save("a", [_movie(1, "Dune (2021)", 438631), _movie(2, "Dune 4K (2021)", 438631)])
    for _ in range(2):
        assert _versions(browse("type=vod&search=4k")) == {"Dune 4K (2021)": ["a2"]}
        assert _versions(browse("type=vod&search=films")) == {"Dune (2021)": ["a1", "a2"]}


def test_a_search_by_group_finds_channels_and_movies_of_a_category(browse):  # noqa: F811
    browse.save("a", [_movie(1, "One", 1)], live=[_movie(2, "Two")])
    category = browse.client.post("/api/categories", json={
        "name": "All", "mode": "automatic", "content_types": ["live", "vod"], "patterns": [{"match": "all", "value": ""}],
    }).json()["category"]["id"]
    assert sorted(_names(browse(f"category_id={category}&search=films"))) == ["One", "Two"]
    assert _names(browse(f"category_id={category}&search=two")) == ["Two"]


def test_a_preparation_that_fails_changes_nothing_else(browse, tmp_path, caplog):  # noqa: F811
    cache = browse.app.state.cache_service
    browse.save("a", [_movie(1, "One", 1)])

    class _Broken(BackgroundWorker):
        async def call(self, *_args, **_kwargs):
            raise ValueError("no process")

    asyncio.run(cache.prepare_browse(_Broken(str(tmp_path)), replace=True))
    assert "Browse could not be prepared" in caplog.text
    assert _names(browse("type=vod&sort_by=added")) == ["One"]


def test_old_views_make_room_for_new_ones(browse, monkeypatch):  # noqa: F811
    monkeypatch.setattr("app.services.cache_service._MOST_LISTED_TITLES", 25)
    browse.save("a", [_movie(n, f"Movie {n}", n) for n in range(1, 11)])
    cache = browse.app.state.cache_service
    for sort in ("added", "name", "rating"):
        browse(f"type=vod&sort_by={sort}")
    assert len(cache._title_lists) == 2


# ---------------------------------------------------------------------------
# Views prepared in advance
# ---------------------------------------------------------------------------


def test_views_are_prepared_and_serve_until_the_new_ones_are_ready(browse, monkeypatch, tmp_path):  # noqa: F811
    cache = browse.app.state.cache_service
    browse.save("a", [_movie(n, f"Movie {n}", n) for n in range(1, 61)], live=[_movie(1, "News")])
    usual = "type=vod&sort_by=added&use_source_filters=true"
    browse("type=vod&sort_by=name&sort_order=asc")  # looked at lately

    async def prepare(replace):
        async with BackgroundWorker(str(tmp_path)) as worker:
            await cache.prepare_browse(worker, replace)

    asyncio.run(prepare(False))
    made = _count_lists(cache, monkeypatch)
    assert browse(usual)["total"] == 60
    assert cache._title_counts[""] == {"vod": 60, "live": 1}
    assert not made

    # The background process saves without this one knowing.
    known = cache.invalidate_group_counts_cache
    monkeypatch.setattr(cache, "invalidate_group_counts_cache", lambda *args: None)
    browse.save("a", [_movie(n, f"Movie {n}", n) for n in range(0, 61)])
    monkeypatch.setattr(cache, "invalidate_group_counts_cache", known)
    assert browse(usual)["total"] == 60
    asyncio.run(prepare(True))
    assert browse(usual)["total"] == 61
    assert _names(browse("type=vod&sort_by=name&sort_order=asc"))[0] == "Movie 0"
    assert not made


def test_a_catalogue_that_changes_meanwhile_is_not_hidden_by_old_views(browse, tmp_path):  # noqa: F811
    cache = browse.app.state.cache_service
    browse.save("a", [_movie(1, "One", 1)])

    async def exercise():
        async with BackgroundWorker(str(tmp_path)) as worker:
            original = worker.call

            async def call(*args, **kwargs):
                await original(*args, **kwargs)
                browse.save("b", [_movie(2, "Two", 2)])

            worker.call = call
            await cache.prepare_browse(worker)

    asyncio.run(exercise())
    assert browse("type=vod&sort_by=added&use_source_filters=true")["total"] == 2


def test_a_category_that_changes_leaves_the_other_views(browse, monkeypatch):  # noqa: F811
    browse.save("a", [_movie(1, "One", 1), _movie(2, "Two", 2)])
    made = _count_lists(browse.app.state.cache_service, monkeypatch)
    category = browse.client.post("/api/categories", json={
        "name": "Mine", "mode": "automatic", "content_types": ["vod"], "patterns": [{"match": "contains", "value": "one"}],
    }).json()["category"]["id"]
    assert _names(browse("type=vod&sort_by=added")) == ["One", "Two"]
    assert _names(browse(f"category_id={category}")) == ["One"]
    changed = browse.client.put(f"/api/categories/{category}", json={
        "name": "Mine", "mode": "automatic", "content_types": ["vod"], "patterns": [{"match": "contains", "value": "two"}],
    })
    assert changed.status_code == 200, changed.text
    assert _names(browse(f"category_id={category}")) == ["Two"]
    assert len(made) == 3
    browse("type=vod&sort_by=added")
    assert len(made) == 3
