"""The process of the heavy work: what it hands over, and what happens when it goes wrong."""

import asyncio
import json
import logging
import time

import pytest

from app.background import BackgroundError, BackgroundWorker, SavedList, delete_old_folders
from app.database import DB_NAME, init_db


def _answer(worker: BackgroundWorker, content: str) -> str:
    path = worker.new_file()
    with open(path, "w", encoding="utf-8") as file:
        file.write(content)
    return path


def test_saved_list_keeps_the_order_and_can_be_read_twice(tmp_path):
    items = [{"name": f"Été {n}"} for n in range(1201)]
    saved = SavedList.write(str(tmp_path / "list"), iter(items))
    assert len(saved) == 1201
    assert list(saved) == items == list(saved)
    assert not SavedList.write(str(tmp_path / "empty"), [])


@pytest.mark.asyncio
async def test_lists_are_read_and_slimmed(tmp_path):
    movies = [{"stream_id": 1, "name": None, "plot": "Long"}, None, {"stream_id": 2, "name": "Été"}]
    async with BackgroundWorker(str(tmp_path)) as worker:
        read = await worker.call("read_list", path=_answer(worker, json.dumps(movies)), key="vod_streams")
        full, slim = (list(SavedList(read[kind], read["count"])) for kind in ("full", "slim"))
        assert [movie["name"] for movie in full] == ["Untitled", "Été"] == [movie["name"] for movie in slim]
        assert full[0]["plot"] == "Long" and "plot" not in slim[0]

        broken = await worker.call("read_list", path=_answer(worker, "<html>"), key="vod_streams")
        assert broken["error"]["type"] == "parse_error"
        other = await worker.call("read_list", path=_answer(worker, "{}"), key="vod_streams")
        assert other["error"]["type"] == "invalid_payload"
    assert not list(tmp_path.iterdir())


@pytest.mark.asyncio
async def test_a_failed_job_does_not_stop_the_next_one(tmp_path):
    async with BackgroundWorker(str(tmp_path)) as worker:
        with pytest.raises(BackgroundError, match="FileNotFoundError"):
            await worker.call("read_list", path=str(tmp_path / "missing"), key="series")
        assert (await worker.call("read_list", path=_answer(worker, "[]"), key="series"))["count"] == 0


@pytest.mark.asyncio
async def test_a_process_that_dies_is_an_error_and_not_a_wait(tmp_path):
    async with BackgroundWorker(str(tmp_path)) as worker:
        await worker.call("read_list", path=_answer(worker, "[]"), key="series")
        worker._process.kill()
        await worker._process.wait()
        with pytest.raises((BackgroundError, ConnectionError)):
            await asyncio.wait_for(worker.call("read_list", path=_answer(worker, "[]"), key="series"), 20)
        assert (await worker.call("read_list", path=_answer(worker, "[]"), key="series"))["count"] == 0


@pytest.mark.asyncio
async def test_what_the_process_logs_reaches_the_journal(tmp_path, caplog):
    init_db(str(tmp_path / DB_NAME))
    with caplog.at_level(logging.INFO):
        async with BackgroundWorker(str(tmp_path)) as worker:
            sources = [{"id": "s1", "name": "One"}]
            guide = _answer(worker, "<tv/>")
            await worker.call(
                "merge_guide", config={"sources": sources}, sources=sources, guides=[guide], last_refresh="now"
            )
    line = next(record for record in caplog.records if record.getMessage() == "No guide from One")
    assert (line.journal, line.levelno) == ("cache", logging.WARNING)
    assert line.details == {"reason": "The answer holds no channel and no programme"}


@pytest.mark.asyncio
async def test_the_server_answers_while_a_huge_list_is_read(tmp_path):
    """Reading it here would hold everything for as long as the list is."""
    content = json.dumps([{"stream_id": n, "name": f"Movie {n}", "plot": "x" * 300} for n in range(150_000)])
    async with BackgroundWorker(str(tmp_path)) as worker:
        await worker.call("read_list", path=_answer(worker, "[]"), key="series")  # started
        path = _answer(worker, content)
        reading = asyncio.create_task(worker.call("read_list", path=path, key="vod_streams"))
        longest, started = 0.0, time.perf_counter()
        while not reading.done():
            before = time.perf_counter()
            await asyncio.sleep(0.005)
            longest = max(longest, time.perf_counter() - before)
        assert (await reading)["count"] == 150_000
        assert longest < max(0.15, (time.perf_counter() - started) / 4)


def test_folders_left_by_a_killed_server_are_deleted(tmp_path):
    (tmp_path / "work-abc").mkdir()
    (tmp_path / "work-abc" / "file").write_text("x")
    (tmp_path / "config.json").write_text("{}")
    delete_old_folders(str(tmp_path))
    assert [path.name for path in tmp_path.iterdir()] == ["config.json"]
