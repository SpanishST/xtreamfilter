"""Saving the catalogue: only the differences, in order, without holding up the rest."""

import asyncio
import gzip
import json
import os
import threading
import time

import httpx
import pytest
from fastapi import FastAPI
from fastapi.responses import Response, StreamingResponse
from lxml import etree

from app.compression import TextGZipMiddleware
from app.database import DB_NAME, db_connect, init_db
from app.services.cache_service import CacheService
from app.services.cart_service import CartService
from app.services.config_service import ConfigService
from app.services.epg_service import EpgService

SOURCE = {"id": "s1", "name": "One", "host": "http://unused", "username": "u", "password": "p", "enabled": True}


def _movie(number: int, name: str | None = None, **extra) -> dict:
    return {
        "num": number,
        "stream_id": 1000 + number,
        "name": name or f"Movie {number}",
        "category_id": "1",
        "tmdb": str(number),
        "plot": "A long story",
        **extra,
    }


@pytest.fixture()
def cache(tmp_path):
    return _cache(tmp_path)


def _cache(tmp_path) -> CacheService:
    init_db(str(tmp_path / DB_NAME))
    config = ConfigService(str(tmp_path))
    config.config["sources"] = [SOURCE]
    return CacheService(config)


def _fill(cache: CacheService, movies: list[dict], source_id: str = "s1") -> None:
    cache._api_cache["sources"][source_id] = {
        **cache._empty_source_cache(),
        "vod_categories": [{"category_id": "1", "category_name": "Films"}],
        "vod_streams": [dict(movie) for movie in movies],
        "last_refresh": "2026-12-22T10:00:00+00:00",
    }


def _save(cache: CacheService) -> dict[str, int]:
    """Save, and return how many rows were inserted, updated and deleted."""
    conn = db_connect(cache.db_path)
    conn.executescript(
        "CREATE TABLE IF NOT EXISTS seen (what TEXT); DELETE FROM seen;"
        "CREATE TRIGGER IF NOT EXISTS t1 AFTER INSERT ON streams BEGIN INSERT INTO seen VALUES ('insert'); END;"
        "CREATE TRIGGER IF NOT EXISTS t2 AFTER UPDATE ON streams BEGIN INSERT INTO seen VALUES ('update'); END;"
        "CREATE TRIGGER IF NOT EXISTS t3 AFTER DELETE ON streams BEGIN INSERT INTO seen VALUES ('delete'); END;"
    )
    cache._save_cache_to_disk_sync()
    counts = dict(conn.execute("SELECT what, COUNT(*) FROM seen GROUP BY what").fetchall())
    conn.close()
    return counts


def _found(cache: CacheService, word: str) -> list[str]:
    return [item["name"] for item in cache.browse_streams_db("vod", search=word)["items"]]


def test_only_differences_are_written(cache):
    movies = [_movie(n) for n in range(1, 51)]
    _fill(cache, movies)
    assert _save(cache) == {"insert": 50}
    assert _save(cache) == {}

    # A new title at the top moves every "num": still a single row to write.
    movies = [_movie(1, "Brand new", stream_id=9999)] + [
        {**movie, "num": movie["num"] + 1} for movie in movies if movie["num"] != 7
    ]
    movies[3]["name"] = "Renamed"
    _fill(cache, movies)
    assert _save(cache) == {"insert": 1, "update": 1, "delete": 1}


def test_search_follows_the_changes(cache):
    _fill(cache, [_movie(1, "Winter"), _movie(2, "Summer")])
    _save(cache)
    _fill(cache, [_movie(1, "Autumn"), _movie(2, "Summer", plot="Another story")])
    _save(cache)
    assert _found(cache, "Winter") == []
    assert _found(cache, "Autumn") == ["Autumn"]
    assert _found(cache, "Summer") == ["Summer"]
    conn = db_connect(cache.db_path)
    try:
        conn.execute("INSERT INTO streams_fts(streams_fts, rank) VALUES ('integrity-check', 1)")
    finally:
        conn.close()


def test_provider_order_and_numbers_survive_a_restart(cache, tmp_path):
    _fill(cache, [_movie(n) for n in (1, 2, 3)])
    _save(cache)
    moved = [_movie(1, "First", stream_id=5), {**_movie(3), "num": 2}, {**_movie(1), "num": 3}]
    _fill(cache, moved)
    _save(cache)

    restarted = _cache(tmp_path)
    restarted.load_cache_from_disk()
    streams = restarted.get_cached("vod_streams", "s1")
    assert [(s["stream_id"], s["num"]) for s in streams] == [(5, 1), (1003, 2), (1001, 3)]
    full = restarted.get_streams_full_data_batch("vod", "s1", ["1003"])["1003"]
    assert (full["num"], full["plot"]) == (2, "A long story")
    assert "_source_id" not in full


def test_catalogue_without_a_saved_order_still_loads(cache, tmp_path):
    """A database written by an earlier version."""
    _fill(cache, [_movie(n) for n in (3, 1, 2)])
    _save(cache)
    conn = db_connect(cache.db_path)
    conn.execute("DELETE FROM stream_order")
    conn.commit()
    conn.close()
    restarted = _cache(tmp_path)
    restarted.load_cache_from_disk()
    assert [s["stream_id"] for s in restarted.get_cached("vod_streams", "s1")] == [1003, 1001, 1002]


def test_removed_source_and_preserved_lists(cache):
    _fill(cache, [_movie(1)])
    _fill(cache, [_movie(2)], "s2")
    _save(cache)
    del cache._api_cache["sources"]["s2"]
    # The provider failed: memory only holds the slim title, the saved one stays whole.
    cache._slim_cache_in_memory()
    cache._api_cache["sources"]["s1"]["_preserved_steps"] = ["vod_streams"]
    assert _save(cache) == {"delete": 1}
    assert cache.get_streams_full_data_batch("vod", "s1", ["1001"])["1001"]["plot"] == "A long story"


@pytest.mark.asyncio
async def test_cart_is_saved_quickly_during_a_catalogue_save(cache, tmp_path):
    _fill(cache, [_movie(n) for n in range(30_000)])
    cart = CartService(cache.config_service, None, None, None)
    cart._closing = True  # nothing to download here
    save = asyncio.create_task(cache.save_cache_to_disk_async())
    waits = []
    while not save.done():
        started = time.perf_counter()
        await cart.add_to_cart(
            {"content_type": "vod", "source_id": "s1", "stream_id": str(len(waits)), "name": "Movie"}
        )
        waits.append(time.perf_counter() - started)
        await asyncio.sleep(0.05)
    await save
    assert len(waits) > 3
    assert max(waits) < 2
    assert len(CartService(cache.config_service, None, None, None).load_cart()) == len(waits)


@pytest.mark.asyncio
async def test_cancelled_save_stops_and_the_next_one_completes_it(cache):
    _fill(cache, [_movie(n) for n in range(20_000)])
    save = asyncio.create_task(cache.save_cache_to_disk_async())
    await asyncio.sleep(0.4)
    save.cancel()
    with pytest.raises(asyncio.CancelledError):
        await save
    assert not cache._db_write_lock.locked()
    await cache.save_cache_to_disk_async()
    assert cache.browse_streams_db("vod")["total"] == 20_000


def test_tmdb_search_uses_its_index(cache):
    _fill(cache, [_movie(n) for n in range(1, 200)])
    _save(cache)
    result = cache.browse_streams_db("vod", tmdb_search_id="42")
    assert [item["name"] for item in result["items"]] == ["Movie 42"]
    assert result["group_counts"] == {"Films": 1}
    conn = db_connect(cache.db_path)
    plan = " ".join(
        row[3]
        for row in conn.execute(
            "EXPLAIN QUERY PLAN SELECT COUNT(*) FROM streams s WHERE s.content_type = ? AND s.title_key = ?",
            ("vod", "42"),
        )
    )
    conn.close()
    assert "idx_streams_title (content_type=? AND title_key=?)" in plan


# ---------------------------------------------------------------------------
# TV guide
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_guide_is_merged_off_the_event_loop(cache, monkeypatch):
    epg = EpgService(cache.config_service, None, cache)
    guide = (
        b'<tv><channel id="A.fr"><display-name>A</display-name><icon src="x"/><url>u</url></channel>'
        b'<programme start="1" channel="A.fr"><title>News</title></programme></tv>'
    )

    async def fetch(_source):
        return guide

    threads = []
    merge = epg._merge_and_save

    def watched_merge(*args):
        threads.append(threading.current_thread())
        return merge(*args)

    monkeypatch.setattr(epg, "_fetch_epg_from_source", fetch)
    monkeypatch.setattr(epg, "_merge_and_save", watched_merge)
    await epg.refresh_epg_cache()
    assert threads and threads[0] is not threading.main_thread()
    assert epg.is_epg_cache_valid()
    root = etree.fromstring(epg.get_source_epg_data(SOURCE))
    assert root.find("channel").get("id") == "s1_a.fr"
    assert [child.tag for child in root.find("channel")] == ["display-name", "icon", "url"]
    assert root.find("programme/title").text == "News"
    assert not os.path.exists(f"{epg.epg_cache_file}.tmp")


# ---------------------------------------------------------------------------
# Compression
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_text_is_compressed_and_video_is_not():
    app = FastAPI()
    app.add_middleware(TextGZipMiddleware, minimum_size=1024)
    text = json.dumps(["abc"] * 50_000).encode()

    async def chunks():
        for at in range(0, len(text), 50_000):
            yield text[at : at + 50_000]

    @app.get("/small")
    async def small():
        return Response(b"[]", media_type="application/json")

    @app.get("/list")
    async def whole():
        return Response(text, media_type="application/json")

    @app.get("/stream")
    async def stream():
        return StreamingResponse(chunks(), media_type="text/plain")

    @app.get("/video")
    async def video():
        return StreamingResponse(chunks(), media_type="video/mp2t", headers={"Content-Length": str(len(text))})

    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        for path in ("/list", "/stream"):
            answer = await client.get(path)
            assert answer.headers["content-encoding"] == "gzip", path
            assert answer.content == text
        async with client.stream("GET", "/list") as answer:
            raw = b"".join([part async for part in answer.aiter_raw()])
        assert int(answer.headers["content-length"]) == len(raw) < len(text)
        assert gzip.decompress(raw) == text
        for path, size in (("/video", len(text)), ("/small", 2)):
            answer = await client.get(path)
            assert "content-encoding" not in answer.headers, path
            assert int(answer.headers["content-length"]) == size


def test_incomplete_titles_do_not_stop_the_save(cache):
    odd = [
        _movie(1),
        {"stream_id": 2, "name": None, "category_id": None, "added": None},
        {"stream_id": 3, "name": 1917, "category_id": 1, "tmdb": 530915},
        {"stream_id": None, "name": "No id"},
        _movie(1, "Same id again"),
    ]
    _fill(cache, odd)
    cache._api_cache["sources"]["s1"]["vod_categories"].append({"category_id": "2", "category_name": None})
    _save(cache)
    names = {item["name"] for item in cache.browse_streams_db("vod")["items"]}
    assert {"Movie 1", "1917"} <= names
    assert "Same id again" not in names
    assert _save(cache) == {}
