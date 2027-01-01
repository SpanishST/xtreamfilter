"""Plot, cast and trailer of a title: from its sources, and from TMDB with a key."""

from __future__ import annotations

import asyncio
import json
import logging

import httpx
import pytest
from fastapi.testclient import TestClient

from app.config_changes import config_changes
from app.redact import hide_secrets
from app.services.title_details_service import from_source, from_tmdb
from tests import fake_tmdb
from tests.fake_xtream import PASSWORD, FakeXtream
from tests.test_routes import _build_app

SALT_ROAD, ORCHARD, STATION_NORD, IRON_COAST = "1003", "1002", "500", "503"


@pytest.fixture()
def world(tmp_path):
    """Three sources and TMDB, without a key."""
    with FakeXtream() as fake:
        sources = [
            {"id": name, "name": name, "host": fake.url, "username": name, "password": PASSWORD, "enabled": True,
             "route": name, "filters": {}}
            for name in ("strong", "smarters", "trex")
        ]
        (tmp_path / "config.json").write_text(json.dumps({"sources": sources, "options": {}}))
        # One loop for the whole test, as on the server: the connections stay open.
        with TestClient(_build_app(str(tmp_path))) as client:
            client.app.state.tmdb_service.URL = f"{fake.url}/3"
            yield client, fake


def _ask(client, kind: str, copies: list[tuple[str, str]], tmdb_id: object = "", language: str = "en") -> dict:
    keys = json.dumps([{"source_id": source, "stream_id": number} for source, number in copies])
    answer = client.get(
        "/api/title-details", params={"type": kind, "keys": keys, "tmdb_id": tmdb_id, "language": language}
    )
    assert answer.status_code == 200, answer.text
    return answer.json()


def _use_tmdb(client, key: str = fake_tmdb.KEY) -> None:
    assert client.post("/api/config/tmdb", json={"enabled": True, "api_key": key}).status_code == 200


def _calls(fake: FakeXtream, text: str) -> int:
    return sum(text in path for path in fake.requests)


# -- The sheet of a source ---------------------------------------------------


def test_the_sheet_of_the_source_is_enough(world):
    client, fake = world
    found = _ask(client, "vod", [("trex", ORCHARD)], 900003)
    assert found["plot"].startswith("Three sisters")
    assert [person["name"] for person in found["cast"]] == ["Ilse Brandt", "Pavel Orsa", "June Okafor"]
    assert (found["directors"], found["genres"]) == (["Marek Dunn"], ["Drama", "Family"])
    assert (found["minutes"], found["released"], found["trailer"]) == (105, "2026-05-02", "orchardLine")
    assert found["backdrop"].startswith(fake.url)
    assert not found["from_tmdb"]
    assert _calls(fake, "/3/") == 0, "nothing goes to TMDB without a key"


@pytest.mark.parametrize("info", [None, [], "", {}, {"plot": None, "cast": [], "duration": {}, "backdrop_path": [None]}])
def test_a_sheet_with_nothing_in_it(info):
    assert not any(from_source(info).values())


@pytest.mark.parametrize(
    ("info", "minutes"),
    [
        ({"duration_secs": "5400"}, 90),
        ({"duration_secs": 0, "duration": "01:30:29"}, 90),
        ({"duration": "00:00:00", "runtime": "95 min"}, 95),
        ({"episode_run_time": [45, 60]}, 45),
        ({"duration": "unknown"}, None),
    ],
)
def test_the_ways_to_write_a_length(info, minutes):
    assert from_source(info)["minutes"] == minutes


@pytest.mark.parametrize(
    ("sent", "video"),
    [
        ("abcdefghi_1", "abcdefghi_1"),
        ("https://youtu.be/abcdefghi-1?t=3", "abcdefghi-1"),
        ("https://www.youtube.com/watch?app=desktop&v=abcdefghi-1", "abcdefghi-1"),
        ("https://example.com/trailer.mp4", ""),
        ("javascript:alert(1)", ""),
    ],
)
def test_only_a_youtube_video_is_a_trailer(sent, video):
    assert from_source({"youtube_trailer": sent})["trailer"] == video


def test_other_forms_of_a_sheet():
    found = from_source(
        {"description": " A plot. ", "actors": ["Ann", "Bob"], "genre": "N/A", "releaseDate": "2024", "backdrop_path": "javascript:x"}
    )
    assert (found["plot"], [person["name"] for person in found["cast"]]) == ("A plot.", ["Ann", "Bob"])
    assert (found["genres"], found["released"], found["backdrop"]) == ([], "", "")


def test_another_copy_is_asked_when_the_first_says_nothing(world, monkeypatch):
    client, _fake = world
    asked = []

    async def fetch(source_id, _vod_id):
        asked.append(source_id)
        return {"a": None, "b": {"director": "Ada"}, "c": {"plot": "Here.", "director": "Not Ada"}}.get(source_id, {})

    monkeypatch.setattr(client.app.state.xtream_service, "fetch_vod_info", fetch)
    copies = [(source, "1") for source in "abcd"]
    found = _ask(client, "vod", copies)
    assert (found["plot"], found["directors"], asked) == ("Here.", ["Ada"], ["a", "b", "c"])
    _ask(client, "vod", copies)
    assert len(asked) == 3, "the answer is kept"


def test_a_failure_is_not_kept(world, monkeypatch):
    client, _fake = world
    answers = [None, {"plot": "Back."}]

    async def fetch(_source_id, _vod_id):
        return answers.pop(0)

    monkeypatch.setattr(client.app.state.xtream_service, "fetch_vod_info", fetch)
    assert _ask(client, "vod", [("strong", "1")])["plot"] == ""
    assert _ask(client, "vod", [("strong", "1")])["plot"] == "Back."


@pytest.mark.parametrize("keys", ["", "{", "[]", "[1]", '[{"source_id": "a"}]', "3"])
def test_wrong_keys_are_refused(world, keys):
    client, _fake = world
    assert client.get("/api/title-details", params={"type": "vod", "keys": keys}).status_code == 400


def test_a_series_is_asked_once_for_its_sheet_and_its_episodes(world):
    client, fake = world
    fake.list_seconds = 0.5
    service = client.app.state.xtream_service

    async def open_the_panel():
        return await asyncio.gather(
            service.fetch_series_info("strong", IRON_COAST), service.fetch_series_episodes("strong", IRON_COAST)
        )

    sheet, episodes = client.portal.call(open_the_panel)
    assert sheet["plot"].startswith("A harbour town")
    assert len(episodes) == 8
    assert _calls(fake, "get_series_info") == 1
    fake.list_seconds = 0
    client.portal.call(service.fetch_series_info, "strong", IRON_COAST)
    assert _calls(fake, "get_series_info") == 2, "a later question gets the present list"


def test_one_who_leaves_does_not_stop_the_others(world):
    client, fake = world
    fake.list_seconds = 0.5
    service = client.app.state.xtream_service

    async def leave_early():
        first = asyncio.create_task(service.fetch_series_info("strong", IRON_COAST))
        second = asyncio.create_task(service.fetch_series_episodes("strong", IRON_COAST))
        await asyncio.sleep(0.1)
        first.cancel()
        return await second

    assert len(client.portal.call(leave_early)) == 8
    assert _calls(fake, "get_series_info") == 1


# -- TMDB --------------------------------------------------------------------


@pytest.mark.parametrize("key", [fake_tmdb.KEY, fake_tmdb.TOKEN], ids=["key", "token"])
def test_tmdb_answers_in_the_language_of_the_page(world, key):
    client, fake = world
    _use_tmdb(client, key)
    found = _ask(client, "vod", [("strong", SALT_ROAD)], 900004, "fr")
    assert found["plot"].startswith("Un marchand de sel")
    assert found["cast"][0] == {
        "name": "Mara Voss",
        "role": "Ines",
        "photo": "https://image.tmdb.org/t/p/w185/mara.jpg",
    }
    assert (found["directors"], found["minutes"], found["trailer"]) == (["Ada Lind"], 118, "trailer-fr1")
    assert found["from_tmdb"]
    assert _calls(fake, "get_vod_info") == 0, "the source has nothing to add"
    assert _ask(client, "vod", [("strong", SALT_ROAD)], 900004, "en")["plot"].startswith("A salt trader")


def test_tmdb_describes_a_series(world):
    client, _fake = world
    _use_tmdb(client)
    found = _ask(client, "series", [("strong", STATION_NORD)], 800001)
    assert (found["directors"], found["minutes"]) == (["Noor Haddad"], 48)
    assert found["cast"] == [{"name": "Elin Falk", "role": "Doctor Berg", "photo": ""}]


def test_a_plot_nobody_translated_is_in_english(world):
    client, _fake = world
    _use_tmdb(client)
    assert _ask(client, "series", [("strong", STATION_NORD)], 800001, "gl")["plot"].startswith("Nine people")


def test_the_source_can_give_the_tmdb_id(world):
    client, _fake = world
    _use_tmdb(client)
    found = _ask(client, "vod", [("strong", SALT_ROAD)])
    assert (found["from_tmdb"], found["tmdb_id"], found["minutes"]) == (True, "900004", 118)


def test_the_source_fills_what_tmdb_does_not_know(world):
    client, _fake = world
    _use_tmdb(client)
    found = _ask(client, "vod", [("trex", ORCHARD)], 900003)
    assert found["plot"].startswith("Three sisters")
    assert not found["from_tmdb"]


@pytest.mark.parametrize("trouble", ["key", "down", "busy", "garbage"])
def test_the_source_answers_when_tmdb_does_not(world, monkeypatch, trouble):
    client, fake = world
    _use_tmdb(client, "wrong" if trouble == "key" else fake_tmdb.KEY)
    tmdb = client.app.state.tmdb_service
    ask = tmdb._ask

    async def fail(*_args):
        if trouble == "down":
            raise httpx.ConnectTimeout("")
        return httpx.Response(429) if trouble == "busy" else httpx.Response(200, text="<html>")

    if trouble != "key":
        monkeypatch.setattr(tmdb, "_ask", fail)
    assert _ask(client, "vod", [("trex", ORCHARD)], 900003)["plot"].startswith("Three sisters")
    # Not kept: TMDB is asked again.
    monkeypatch.setattr(tmdb, "_ask", ask)
    calls = _calls(fake, "/3/movie/900003")
    _ask(client, "vod", [("trex", ORCHARD)], 900003)
    assert _calls(fake, "/3/movie/900003") == calls + 1


def test_new_settings_replace_what_was_kept(world):
    client, _fake = world
    copies = [("strong", SALT_ROAD)]
    assert _ask(client, "vod", copies, 900004)["plot"] == ""
    _use_tmdb(client)
    assert _ask(client, "vod", copies, 900004)["plot"].startswith("A salt trader")
    client.post("/api/config/tmdb", json={"enabled": False})
    assert _ask(client, "vod", copies, 900004)["plot"] == ""


def test_the_episodes_of_a_season(world):
    client, fake = world
    query = {"tmdb_id": 800001, "season": 1, "language": "fr"}
    assert client.get("/api/title-details/season", params=query).json() == {"episodes": {}}
    assert _calls(fake, "/3/") == 0
    _use_tmdb(client)
    episodes = client.get("/api/title-details/season", params=query).json()["episodes"]
    assert len(episodes) == 6
    assert episodes["1"] == {
        "plot": "La radio se tait dès la première nuit.",
        "released": "2024-01-10",
        "minutes": 48,
    }
    client.get("/api/title-details/season", params=query)
    assert _calls(fake, "/season/1") == 1, "the answer is kept"


def test_an_empty_answer_of_tmdb():
    assert not any(from_tmdb(None, "en").values())
    assert not any(from_tmdb({"credits": None, "videos": None, "genres": None, "backdrop_path": 3}, "en").values())


# -- Settings ----------------------------------------------------------------


def test_the_key_never_comes_back(world, caplog):
    client, _fake = world
    _use_tmdb(client)
    with caplog.at_level(logging.INFO):
        _ask(client, "vod", [("strong", SALT_ROAD)], 900004)
        client.post("/api/config/tmdb/test", json={})
    assert client.get("/api/config/tmdb").json() == {"enabled": True, "api_key_masked": "***cdef"}
    for path in ("/api/config/tmdb", "/api/options"):
        assert fake_tmdb.KEY not in client.get(path).text, path
    assert fake_tmdb.KEY not in hide_secrets(caplog.text)
    before, after = ({"options": {"tmdb": {"enabled": True, "api_key": key}}} for key in ("old-key", "new-key"))
    assert config_changes(before, after) == [("TMDB settings changed", {"api_key": "changed"})]


def test_the_saved_key_stays_until_another_comes(world):
    client, _fake = world
    assert client.post("/api/config/tmdb", json={"enabled": True}).status_code == 400
    _use_tmdb(client)
    client.post("/api/config/tmdb", json={"enabled": False, "api_key": ""})
    assert client.app.state.config_service.get_tmdb_config() == {"enabled": False, "api_key": fake_tmdb.KEY}


def test_a_key_can_be_tried(world):
    client, _fake = world

    def attempt(**sent) -> tuple[int, str]:
        answer = client.post("/api/config/tmdb/test", json=sent)
        return answer.status_code, answer.json()["message"]

    assert attempt() == (400, "TMDB needs an API key")
    assert attempt(api_key="wrong") == (400, "TMDB rejected the API key")
    assert attempt(api_key=fake_tmdb.KEY) == (200, "Connected to TMDB")
    assert client.get("/api/config/tmdb").json()["api_key_masked"] == "", "a test saves nothing"
    client.app.state.tmdb_service.URL = "http://127.0.0.1:9"
    status, message = attempt(api_key=fake_tmdb.KEY)
    assert (status, message.startswith("Failed to reach TMDB: ")) == (502, True)
    assert fake_tmdb.KEY not in message
