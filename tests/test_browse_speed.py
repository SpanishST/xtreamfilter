"""Browse stays quick on a large catalogue, and never holds up the other pages."""

import asyncio
import threading
import time

import pytest
from fastapi import HTTPException

from app.background import BackgroundWorker
from app.browse_views import views_are_old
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
    views_are_old(str(tmp_path))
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


# ---------------------------------------------------------------------------
# Views kept on disk
# ---------------------------------------------------------------------------


USUAL = ("type=vod&sort_by=added&use_source_filters=true", "type=live&use_source_filters=true")


def _prepare(browse, tmp_path, replace=True):  # noqa: F811
    async def prepare():
        async with BackgroundWorker(str(tmp_path)) as worker:
            await browse.app.state.cache_service.prepare_browse(worker, replace)

    asyncio.run(prepare())


def _restart(browse, monkeypatch):  # noqa: F811
    """The same data with a service that remembers nothing. Returns what is computed again from now on."""
    from app.services.cache_service import CacheService

    old = browse.app.state.cache_service
    cache = CacheService(old.config_service)
    cache._api_cache["sources"] = old._api_cache["sources"]
    browse.app.state.cache_service = browse.app.state.category_service.cache_service = cache
    computed = []
    for name in ("_list_titles", "_query_group_counts", "_scope_count", "_is_large_category"):
        original = getattr(cache, name)
        monkeypatch.setattr(cache, name, lambda *a, _o=original, _n=name, **k: computed.append(_n) or _o(*a, **k))
    monkeypatch.setattr(cache, "prepare_browse_soon", lambda **_: computed.append("prepare"))
    asyncio.run(cache.load_browse_views())
    return computed


def _mine(browse, word="one"):  # noqa: F811
    return browse.client.post("/api/categories", json={
        "name": "Mine", "mode": "automatic", "content_types": ["vod"], "patterns": [{"match": "contains", "value": word}],
    }).json()["category"]["id"]


def test_a_restart_computes_nothing_again(browse, monkeypatch, tmp_path):  # noqa: F811
    browse.save("a", [_movie(1, "One", 1), _movie(2, "Two", 2)], series=[_movie(3, "Three", 3)], live=[_movie(4, "News")])
    category = _mine(browse)
    asked = [f"/api/browse?facets=false&{query}" for query in (
        *USUAL, "type=series&sort_by=added&use_source_filters=true",
        f"category_id={category}&sort_by=added&use_source_filters=true",
    )]
    asked += [f"/api/browse/groups?type={kind}&use_source_filters=true" for kind in ("vod", "series", "live")]
    asked.append("/api/categories/summary?use_source_filters=true")
    before = [browse.client.get(url).json() for url in asked]
    assert before[3]["total"] == 1 and before[-1]["categories"][-1]["title_count"] == 1
    _prepare(browse, tmp_path)

    computed = _restart(browse, monkeypatch)
    assert [browse.client.get(url).json() for url in asked] == before
    assert browse.app.state.cache_service.title_counts()[""] == {"vod": 2, "series": 1, "live": 1}
    assert computed == []


def test_a_restart_after_a_change_of_category_keeps_the_titles(browse, monkeypatch, tmp_path):  # noqa: F811
    browse.save("a", [_movie(1, "One", 1), _movie(2, "Two", 2)])
    category = _mine(browse)
    _prepare(browse, tmp_path)
    browse.client.put(f"/api/categories/{category}", json={
        "name": "Mine", "mode": "automatic", "content_types": ["vod"], "patterns": [{"match": "contains", "value": "two"}],
    })
    computed = _restart(browse, monkeypatch)
    assert computed == ["prepare"]
    assert browse(f"facets=false&{USUAL[0]}")["total"] == 2
    assert computed == ["prepare"]
    assert _names(browse(f"category_id={category}&sort_by=added&use_source_filters=true")) == ["Two"]


def test_a_restart_in_the_middle_of_a_save_shows_the_old_views_meanwhile(browse, monkeypatch, tmp_path):  # noqa: F811
    browse.save("a", [_movie(1, "One", 1)])
    _prepare(browse, tmp_path)
    views_are_old(str(tmp_path))
    computed = _restart(browse, monkeypatch)
    assert computed == ["prepare"]
    assert _names(browse(f"facets=false&{USUAL[0]}")) == ["One"]
    assert computed == ["prepare"]
    _prepare(browse, tmp_path)
    assert [path.name for path in tmp_path.glob("browse_views*")] == ["browse_views.json"]


@pytest.mark.parametrize("content", ["", "{}", '{"format": 0}', '{"format": 1, "stamps": {}, "views": {}}'])
def test_a_damaged_file_is_only_computed_again(browse, monkeypatch, tmp_path, content):  # noqa: F811
    browse.save("a", [_movie(1, "One", 1)])
    (tmp_path / "browse_views.json").write_text(content)
    computed = _restart(browse, monkeypatch)
    assert computed == ["prepare"]
    assert _names(browse(USUAL[0])) == ["One"]


def test_cleaning_the_database_forgets_the_views(browse, tmp_path):  # noqa: F811
    browse.save("a", [_movie(1, "One", 1)])
    _prepare(browse, tmp_path)
    assert browse.app.state.cache_service.try_begin_maintenance()
    assert not list(tmp_path.glob("browse_views*"))


def test_a_large_category_has_the_same_titles(browse, monkeypatch):  # noqa: F811
    browse.save("a", [_movie(n, f"Movie {n}", n) for n in range(1, 30)], live=[_movie(50, "Movie news")])
    category = _mine(browse, "movie")
    query = f"category_id={category}&sort_by=added"
    small, count = browse(query), browse.client.get("/api/categories/summary").json()
    browse.app.state.cache_service.invalidate_group_counts_cache()
    monkeypatch.setattr("app.services.cache_service._LARGE_CATEGORY", 5)
    assert browse(query) == small and small["total"] == 29
    assert browse.client.get("/api/categories/summary").json() == count


def _category_query(category):
    return f"category_id={category}&sort_by=added&use_source_filters=true&facets=false"


def test_changing_a_category_only_computes_that_one_again(browse, monkeypatch, tmp_path):  # noqa: F811
    browse.save("a", [_movie(1, "One", 1), _movie(2, "Two", 2)])
    kept, changed = _mine(browse, "one"), _mine(browse, "one")
    _prepare(browse, tmp_path)
    created = _mine(browse, "two")
    browse.client.put(f"/api/categories/{changed}", json={"patterns": [{"match": "contains", "value": "two"}]})

    # In the web server, the others are still there.
    cache = browse.app.state.cache_service
    assert {key[-1] for key in cache._title_lists if key[-1]} == {"favorites", kept}

    # The background process starts from the file.
    listed = []
    original = type(cache)._list_titles
    monkeypatch.setattr(
        type(cache), "_list_titles",
        lambda self, *a, **k: listed.append(a[-1].get("category_id")) or original(self, *a, **k),
    )
    type(cache)(cache.config_service).compute_views([])
    assert sorted(listed) == sorted([changed, created])
    monkeypatch.undo()

    computed = _restart(browse, monkeypatch)
    assert [_names(browse(_category_query(category))) for category in (kept, changed, created)] == [["One"], ["Two"], ["Two"]]
    counts = browse.client.get("/api/categories/summary?use_source_filters=true").json()["categories"]
    assert [category["title_count"] for category in counts] == [0, 1, 1, 1]
    assert computed == []


def test_every_change_of_a_category_has_it_prepared(browse, monkeypatch):  # noqa: F811
    browse.save("a", [_movie(1, "One", 1)])
    asked = []
    monkeypatch.setattr(browse.app.state.cache_service, "prepare_browse_soon", lambda **how: asked.append(how["delay"] > 0))
    category = _mine(browse)
    browse.client.put(f"/api/categories/{category}", json={"name": "Other"})
    browse.client.post("/api/categories/favorites/items", json={"id": "1", "source_id": "a", "content_type": "vod"})
    browse.client.delete("/api/categories/favorites/items/vod/a/1")
    browse.client.post("/api/categories/refresh")
    assert asked == [True] * 5


def test_replacing_a_title_of_a_category_is_seen_after_a_restart(browse, monkeypatch, tmp_path):  # noqa: F811
    browse.save("a", [_movie(1, "One", 1), _movie(2, "Two", 2)])
    items = "/api/categories/favorites/items"
    browse.client.post(items, json={"id": "1", "source_id": "a", "content_type": "vod"})
    _prepare(browse, tmp_path)
    browse.client.delete(f"{items}/vod/a/1")
    browse.client.post(items, json={"id": "2", "source_id": "a", "content_type": "vod"})
    computed = _restart(browse, monkeypatch)
    assert computed == ["prepare"]
    assert _names(browse(_category_query("favorites"))) == ["Two"]


def test_a_category_changed_during_the_preparation_does_not_come_back(browse, tmp_path):  # noqa: F811
    browse.save("a", [_movie(1, "One", 1), _movie(2, "Two", 2)])
    category = _mine(browse)
    cache = browse.app.state.cache_service

    class _Changed(BackgroundWorker):
        async def call(self, *args, **kwargs):
            result = await super().call(*args, **kwargs)
            await asyncio.to_thread(
                browse.client.put, f"/api/categories/{category}",
                json={"patterns": [{"match": "contains", "value": "two"}]},
            )
            return result

    async def prepare():
        async with _Changed(str(tmp_path)) as worker:
            await cache.prepare_browse(worker, replace=True)

    asyncio.run(prepare())
    assert [key for key in cache._title_lists if not key[-1]]
    assert _names(browse(_category_query(category))) == ["Two"]


def test_a_changed_category_is_prepared_without_a_visit(browse, monkeypatch, tmp_path):  # noqa: F811
    monkeypatch.setattr("app.services.category_service.PREPARE_DELAY", 0.05)
    browse.save("a", [_movie(1, "One", 1), _movie(2, "Two", 2)])
    category = _mine(browse)
    cache = browse.app.state.cache_service

    async def change():
        browse.app.state.category_service.prepare_views()
        browse.app.state.category_service.prepare_views()  # the first one is dropped
        await cache._preparing

    asyncio.run(change())
    assert category in {key[-1] for key in cache._title_lists}
    assert (tmp_path / "browse_views.json").exists()


def test_changing_a_category_leaves_the_titles_and_the_place_of_the_others(browse):  # noqa: F811
    browse.save("a", [_movie(1, "One", 1), _movie(2, "Two", 2)])
    first, second, third = _mine(browse, "one"), _mine(browse, "two"), _mine(browse, "one")
    url = f"/api/categories/{second}"

    def listed():
        categories = browse.client.get("/api/categories").json()["categories"]
        return [(category["id"], [item["id"] for item in category["cached_items"]]) for category in categories]

    renamed = browse.client.put(url, json={"name": "Renamed"}).json()["category"]
    assert renamed["name"] == "Renamed"
    assert "cached_items" not in renamed  # there can be a great many
    assert listed() == [("favorites", []), (first, ["1"]), (second, ["2"]), (third, ["1"])]
    browse.client.put(url, json={"mode": "manual"})
    browse.client.delete(f"/api/categories/{first}")
    fourth = _mine(browse, "two")
    assert listed() == [("favorites", []), (second, []), (third, ["1"]), (fourth, ["2"])]
    assert browse.client.delete(f"/api/categories/{first}").status_code == 404
