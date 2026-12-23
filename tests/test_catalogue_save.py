"""Saving the catalogue: only the differences, in order, without holding up the rest."""

import asyncio
import gzip
import json
import os
import time
from pathlib import Path

import httpx
import pytest
from fastapi import FastAPI
from fastapi.responses import Response, StreamingResponse
from lxml import etree

from app.background import BackgroundWorker, SavedList
from app.compression import TextGZipMiddleware
from app.database import DB_NAME, db_connect, init_db
from app.services.cache_service import CacheService
from app.services.cart_service import CartService
from app.services.config_service import ConfigService
from app.services.epg_service import EpgService, _elements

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


async def _save_in_background(cache: CacheService, worker: BackgroundWorker) -> None:
    lists = {
        key: SavedList.write(worker.new_file(), cache._api_cache["sources"]["s1"][key])
        for key in ("vod_categories", "vod_streams")
    }
    await cache.save_cache_to_disk_async(worker, {"s1": lists})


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
    cache._api_cache["sources"]["s1"]["vod_streams"] = [cache._slim_stream(_movie(1), "vod")]
    cache._api_cache["sources"]["s1"]["_preserved_steps"] = ["vod_streams"]
    assert _save(cache) == {"delete": 1}
    assert cache.get_streams_full_data_batch("vod", "s1", ["1001"])["1001"]["plot"] == "A long story"


@pytest.mark.asyncio
async def test_cart_is_saved_quickly_during_a_catalogue_save(cache, tmp_path):
    _fill(cache, [_movie(n) for n in range(30_000)])
    cart = CartService(cache.config_service, None, None, None)
    cart._closing = True  # nothing to download here
    worker = BackgroundWorker(str(tmp_path))
    save = asyncio.create_task(_save_in_background(cache, worker))
    waits = []
    while not save.done():
        started = time.perf_counter()
        await cart.add_to_cart(
            {"content_type": "vod", "source_id": "s1", "stream_id": str(len(waits)), "name": "Movie"}
        )
        waits.append(time.perf_counter() - started)
        await asyncio.sleep(0.05)
    await save
    await worker.close()
    assert len(waits) > 3
    assert max(waits) < 2
    assert len(CartService(cache.config_service, None, None, None).load_cart()) == len(waits)


@pytest.mark.asyncio
async def test_cancelled_save_stops_and_the_next_one_completes_it(cache, tmp_path):
    _fill(cache, [_movie(n) for n in range(20_000)])

    def saved() -> int:
        conn = db_connect(cache.db_path)
        try:
            return conn.execute("SELECT COUNT(*) FROM streams").fetchone()[0]
        finally:
            conn.close()

    async with BackgroundWorker(str(tmp_path)) as worker:
        save = asyncio.create_task(_save_in_background(cache, worker))
        while not saved():
            await asyncio.sleep(0.02)
        save.cancel()
        with pytest.raises(asyncio.CancelledError):
            await save
        assert saved() < 20_000
        assert not cache._db_write_lock.locked()
        # The same worker starts a new process.
        await _save_in_background(cache, worker)
    assert cache.browse_streams_db("vod")["total"] == 20_000
    assert cache.title_counts() == {"": {"vod": 20_000}, "s1": {"vod": 20_000}}
    assert not list(tmp_path.glob("work-*"))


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
async def test_guide_is_merged_in_the_background(cache, monkeypatch, tmp_path):
    epg = EpgService(cache.config_service, None, cache)
    guide = (
        b'<tv><channel id="A.fr"><display-name>A</display-name><icon src="x"/><url>u</url></channel>'
        b'<channel id="B.fr"/><programme start="1" channel="A.fr"><title>News</title></programme></tv>'
    )

    async def fetch(_source, path, _on_received):
        Path(path).write_bytes(guide)
        return True

    # The channels come from the saved catalogue: B is not one of them.
    cache._api_cache["sources"]["s1"] = {
        **cache._empty_source_cache(),
        "live_streams": [{"stream_id": 1, "name": "A", "epg_channel_id": "A.fr", "category_id": "1"}],
    }
    cache._save_cache_to_disk_sync()
    monkeypatch.setattr(epg, "_fetch_epg_from_source", fetch)
    monkeypatch.setattr(epg, "_merge_and_save", lambda *_: pytest.fail("Merged in the web server"))
    await epg.refresh_epg_cache()
    assert epg.is_epg_cache_valid()
    root = etree.fromstring(b"".join(epg.read_source_guide(SOURCE)))
    assert [channel.get("id") for channel in root.findall("channel")] == ["s1_a.fr"]
    assert [child.tag for child in root.find("channel")] == ["display-name", "icon", "url"]
    assert root.find("programme/title").text == "News"
    assert b"".join(epg.read_guide()) == Path(epg.epg_cache_file).read_bytes()
    assert not list(tmp_path.glob("*.tmp"))


def test_guide_is_read_one_element_at_a_time(cache, tmp_path):
    """Whole, a guide took ten times its size in memory: enough to make a small server swap."""
    programme = '<programme start="1" channel="A.fr"><title>Été & co</title></programme>\n'.replace("&", "&amp;")
    path = tmp_path / "guide"
    # The format wants the channels first, but not every provider knows.
    path.write_text(f'<tv>{programme * 3000}<url>x</url><channel id="A.fr"/><channel id="B.fr"/></tv>', "utf-8")
    # The file is read in small blocks: only the last one is in memory.
    assert max(len(element.getparent()) for element in _elements(str(path))) < 1000

    cache._api_cache["sources"]["s1"] = {
        **cache._empty_source_cache(),
        "live_streams": [{"stream_id": 1, "name": "A", "epg_channel_id": "A.fr", "category_id": "1"}],
    }
    epg = EpgService(cache.config_service, None, cache)
    totals, size = epg._merge_and_save([SOURCE], [str(path)], "2026-12-23T10:00:00+00:00")
    assert totals == {
        "channels_included": 1, "channels_excluded": 1, "programmes_included": 3000, "programmes_excluded": 0
    }
    assert size == os.path.getsize(epg.epg_cache_file)
    root = etree.parse(epg.epg_cache_file).getroot()
    assert [root[0].tag, root[1].tag, len(root)] == ["channel", "programme", 3001]
    assert root[1].findtext("title") == "Été & co"

    # Cut in the middle of the download: what came is good.
    path.write_bytes(path.read_bytes()[:50_000])
    totals, _ = epg._merge_and_save([SOURCE], [str(path)], "2026-12-23T11:00:00+00:00")
    assert 500 < totals["programmes_included"] < 3000
    etree.parse(epg.epg_cache_file)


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
