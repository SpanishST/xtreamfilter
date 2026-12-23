"""What is counted and called downloaded is the same on every page."""

from __future__ import annotations

import asyncio

import pytest

from app.database import db_connect
from tests.test_api_consistency import _source, provider, start  # noqa: F401
from tests.test_browse_api import _seed_download_history
from tests.test_browse_titles import _movie, _names, browse  # noqa: F401


def _episodes(source: str, series: int, numbers) -> list[dict]:
    return [
        {"cart_item_id": f"{source}-{series}-{number}", "source_id": source, "stream_id": f"{series}0{number}",
         "content_type": "series", "series_id": str(series), "season": "1", "episode_num": number}
        for number in numbers
    ]


def _status(browse, status: str, more: str = "") -> set[str]:  # noqa: F811
    answer = browse(f"type=series&download_status={status}{more}")
    assert answer["total"] == len(answer["items"])
    return set(_names(answer))


def test_status_counts_titles_like_browse(browse):  # noqa: F811
    movies = [_movie(1, "Salt (2020)", 1), _movie(2, "Salt (2020) 4K", 1), _movie(3, "Pepper (2021)", 2)]
    browse.save("a", movies, [_movie(1, "Show (2020)", 7)], [_movie(1, "News"), _movie(2, "News")])
    browse.save("b", movies[:1], [_movie(9, "Show (2020)", 7)])
    status = browse.client.get("/api/cache/status").json()
    assert status["counts"]["vod_streams"] == 4
    assert status["titles"] == {"live_streams": 2, "vod_streams": 2, "series": 1}
    assert status["sources"]["a"]["titles"] == {"live_streams": 2, "vod_streams": 2, "series": 1}
    assert status["sources"]["b"]["titles"] == {"live_streams": 0, "vod_streams": 1, "series": 1}
    for kind, key in (("live", "live_streams"), ("vod", "vod_streams"), ("series", "series")):
        assert browse(f"type={kind}")["total"] == status["titles"][key]
        for source in ("a", "b"):
            assert browse(f"type={kind}&source={source}")["total"] == status["sources"][source]["titles"][key]
    browse.save("b", movies)
    assert browse.client.get("/api/cache/status").json()["sources"]["b"]["titles"]["vod_streams"] == 2


@pytest.fixture()
def shows(browse, tmp_path):  # noqa: F811
    """Four series: one complete, one started, one that nobody opened, one untouched."""
    browse.save("a", [_movie(1, "Film (2020)", 1)], [
        _movie(1, "Complete (2020)", 11), _movie(2, "Started (2020)", 12), _movie(3, "Unknown (2020)", 13),
        _movie(4, "Untouched (2020)", 14),
    ])
    browse.save("b", [], [_movie(21, "Complete (2020)", 11)])
    cache = browse.app.state.cache_service
    for source, series, total in (("a", 1, 3), ("b", 21, 3), ("a", 2, 12), ("a", 4, 5)):
        cache.save_episode_total(source, str(series), total)
    # The three episodes of the first one come from two sources.
    _seed_download_history(str(tmp_path), [
        *_episodes("a", 1, (1, 2)), *_episodes("b", 21, (2, 3)), *_episodes("a", 2, (1,)), *_episodes("a", 3, (1, 2)),
        {"cart_item_id": "film", "source_id": "a", "stream_id": "1", "content_type": "vod"},
    ])
    return browse


def test_a_series_is_downloaded_once_it_is_complete(shows):
    assert _status(shows, "downloaded") == {"Complete (2020)"}
    assert _status(shows, "partial") == {"Started (2020)", "Unknown (2020)"}
    assert _status(shows, "not_downloaded") == {"Untouched (2020)"}
    assert _status(shows, "all") == {"Complete (2020)", "Started (2020)", "Unknown (2020)", "Untouched (2020)"}
    # One source alone does not have them all.
    assert _status(shows, "partial", "&source=b") == {"Complete (2020)"}
    assert _status(shows, "downloaded", "&source=b") == set()
    # Searching goes the same way.
    assert _status(shows, "partial", "&search=started") == {"Started (2020)"}
    assert _status(shows, "downloaded", "&search=started") == set()
    assert shows("type=vod&download_status=downloaded")["total"] == 1
    assert shows("type=vod&download_status=partial")["total"] == 0
    cards = {item["name"]: item for item in shows("type=series")["items"]}
    counts = {name: (card["downloaded_episode_count"], card.get("episode_total")) for name, card in cards.items()}
    assert counts == {
        "Complete (2020)": (3, 3), "Started (2020)": (1, 12), "Unknown (2020)": (2, None), "Untouched (2020)": (0, 5),
    }


def test_groups_follow_each_download(shows, tmp_path):
    def groups(status):
        return shows(f"type=series&download_status={status}")["groups"]

    assert groups("partial") == [{"name": "Films", "count": 2}]
    assert groups("downloaded") == [{"name": "Films", "count": 1}]
    # Asked twice, so that an old answer would be seen.
    _seed_download_history(str(tmp_path), _episodes("a", 4, (1,)))
    assert groups("partial") == [{"name": "Films", "count": 3}]
    # New episodes came out.
    shows.app.state.cache_service.save_episode_total("a", "1", 4)
    assert groups("downloaded") == []
    assert groups("partial") == [{"name": "Films", "count": 4}]


def test_every_page_of_a_status(shows):
    seen = [_names(shows(f"type=series&download_status=partial&per_page=1&page={page}")) for page in (1, 2, 3)]
    assert sorted(sum(seen, [])) == ["Started (2020)", "Unknown (2020)"]
    assert shows("type=series&download_status=partial&per_page=1&page=3")["total"] == 2


def test_a_category_with_channels_and_a_status(shows):
    items = [{"id": str(n), "source_id": "a", "content_type": "series"} for n in (1, 2, 4)]
    items.append({"id": "1", "source_id": "a", "content_type": "vod"})
    shows.app.state.category_service.save_categories({"categories": [
        {"id": "all", "name": "All", "mode": "manual", "content_types": ["live", "vod", "series"], "items": items}]})
    names = lambda status: sorted(_names(shows(f"category_id=all&download_status={status}")))  # noqa: E731
    assert names("not_downloaded") == ["Untouched (2020)"]
    # Its other version, which completes it, is not in this category; the series is complete all the same.
    assert names("downloaded") == ["Complete (2020)", "Film (2020)"]
    assert names("partial") == ["Started (2020)"]


def test_opening_a_series_counts_its_episodes(start):  # noqa: F811
    client = start([_source("a")], [{"name": "Salt Road (2020)", "type": "series", "group": "Films"}])
    answer = {"info": {}, "episodes": {
        "1": [{"id": n, "episode_num": n, "title": f"E{n}"} for n in (1, 2, 3)], "2": [{"id": 9, "episode_num": 1}],
    }}

    class Client:
        async def get(self, *_args, **_options):
            import httpx

            return httpx.Response(200, json=answer)

    async def get_client():
        return Client()

    client.app.state.xtream_service.http_client.get_client = get_client
    assert client.get("/api/browse?type=series").json()["items"][0].get("episode_total") is None
    assert client.get("/api/cart/series-episodes/a/1").json()["total_episodes"] == 4
    assert client.get("/api/browse?type=series").json()["items"][0]["episode_total"] == 4


def test_an_episode_from_another_source_is_known(start, tmp_path, monkeypatch):  # noqa: F811
    show = {"name": "Salt Road (2020)", "type": "series", "group": "Films"}
    client = start([_source("a"), _source("b")], [show, {**show, "source": "b"}, {**show, "name": "Other (2020)"}])

    async def episodes(_source_id, series_id):
        return [{"stream_id": f"{series_id}0{n}", "season": "1", "episode_num": n, "title": f"E{n}"} for n in (1, 2, 3)]

    monkeypatch.setattr(client.app.state.xtream_service, "fetch_series_episodes", episodes)
    _seed_download_history(str(tmp_path), _episodes("a", 1, (2,)))

    def downloaded(source, series):
        seasons = client.get(f"/api/cart/series-episodes/{source}/{series}").json()["seasons"]
        return [episode["episode_num"] for episode in seasons["1"] if episode["downloaded"]]

    assert downloaded("a", 1) == downloaded("b", 2) == [2]
    assert downloaded("a", 3) == []


def test_status_tells_what_was_downloaded(start):  # noqa: F811
    client = start([_source("a")])
    cart = client.app.state.cart_service
    assert client.get("/api/cart/status").json()["downloads"] == {"count": 0, "last": []}
    item = {"id": "1", "source_id": "a", "stream_id": "7", "content_type": "vod", "file_path": "/x"}
    cart.record_download_history(item)
    answer = client.get("/api/cart/status").json()["downloads"]
    assert answer == {
        "count": 1, "last": [{"content_type": "vod", "source_id": "a", "stream_id": "7", "series_id": None}],
    }


def test_totals_go_with_their_source(shows):
    cache = shows.app.state.cache_service
    asyncio.run(cache.prune_sources_to_ids({"a"}))
    conn = db_connect(shows.path)
    assert {row[0] for row in conn.execute("SELECT source_id FROM series_episode_totals")} == {"a"}
    conn.close()


def test_playlist_of_one_source_without_filters(start):  # noqa: F811
    rule = {"type": "exclude", "match": "contains", "value": "Hidden", "case_sensitive": False}
    client = start(
        [_source("a", filters={"vod": {"groups": [], "channels": [rule]}}), _source("b")],
        [{"name": "Shown", "group": "Films"}, {"name": "Hidden one", "group": "Films"},
         {"name": "Elsewhere", "group": "Films", "source": "b"}],
    )
    filtered, full = client.get("/a/playlist.m3u").text, client.get("/a/full/playlist.m3u").text
    assert ("Shown" in filtered, "Hidden one" in filtered) == (True, False)
    assert ("Shown" in full, "Hidden one" in full, "Elsewhere" in full) == (True, True, False)
    address = next(line for line in full.splitlines() if line.startswith("http"))
    assert "/a/full/movie/" in address
    # A player that follows it reaches the provider.
    client.post("/api/options/proxy", json={"enabled": False})
    answer = client.get(address, follow_redirects=False)
    assert (answer.status_code, answer.headers["location"].split("/")[2]) == (302, "a.test")
    assert client.get("/a/full/get.php").text == full
    assert client.get("/nobody/full/playlist.m3u").status_code == 404
