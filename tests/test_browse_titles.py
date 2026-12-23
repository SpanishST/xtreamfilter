"""Browse counts and pages movies and series, not their versions."""

from __future__ import annotations

import time
from urllib.parse import quote

import pytest
from fastapi.testclient import TestClient

from app.database import DB_NAME, db_connect, init_db
from app.title_keys import name_key, tmdb_number
from tests.test_browse_api import _build_app, _seed_config, _seed_download_history

NOW = int(time.time())
DAY = 86_400


def _movie(number: int, name: str, tmdb=None, **extra) -> dict:
    return {
        "stream_id": number, "series_id": number, "name": name, "category_id": "1", "added": str(NOW - number * DAY),
        "container_extension": "mkv", **({"tmdb": tmdb} if tmdb else {}), **extra,
    }


@pytest.fixture()
def browse(tmp_path):
    """Save catalogues like a refresh does, then ask Browse."""
    _seed_config(tmp_path, [
        {"id": source, "name": source.upper(), "host": f"http://{source}", "username": "u", "password": "p",
         "enabled": True, "route": source, "filters": {}}
        for source in ("a", "b")
    ])
    app = _build_app(str(tmp_path))
    client = TestClient(app)
    cache = app.state.cache_service

    def ask(query: str = "type=vod") -> dict:
        answer = client.get(f"/api/browse?{query}")
        assert answer.status_code == 200, answer.text
        return answer.json()

    def save(source: str, movies: list[dict] = (), series: list[dict] = (), live: list[dict] = ()) -> None:
        names = {"1": "Films", "2": "Drama"}
        categories = [{"category_id": key, "category_name": name} for key, name in names.items()]
        cache._api_cache["sources"][source] = {
            **cache._empty_source_cache(),
            **{f"{kind}_categories": categories for kind in ("live", "vod", "series")},
            "vod_streams": [dict(item) for item in movies],
            "series": [dict(item) for item in series],
            "live_streams": [dict(item) for item in live],
            "last_refresh": "2026-12-22T10:00:00+00:00",
        }
        cache._save_cache_to_disk_sync()

    ask.save, ask.client, ask.app, ask.path = save, client, app, str(tmp_path / DB_NAME)
    return ask


def _names(answer: dict) -> list[str]:
    return [item["name"] for item in answer["items"]]


def _versions(answer: dict) -> dict[str, list[str]]:
    return {item["name"]: sorted(f"{v['source_id']}{v['id']}" for v in item["items"]) for item in answer["items"]}


# ---------------------------------------------------------------------------
# Pages and total
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("sort", ["added", "name", "rating", ""])
@pytest.mark.parametrize("order", ["asc", "desc"])
@pytest.mark.parametrize("rule", [None, "contains", "regex"])
def test_large_catalogue_has_full_pages_of_titles(browse, sort, order, rule):
    """300 movies in 2 to 4 versions each: above the 500 lines that used to break the grouping."""
    versions = [
        _movie(number * 10 + copy, f"{prefix}Movie {number:03d} (2020)", 5000 + number, rating=(number * 7) % 10,
               added=str(NOW - number * DAY - copy * 40 * DAY))
        for number in range(1, 301)
        for copy, prefix in enumerate(("", "FR - ", "4K - ")[: 1 + number % 3])
    ]
    browse.save("a", versions)
    browse.save("b", [_movie(n, f"Movie {n:03d} (2020)", 5000 + n, rating=n % 9) for n in range(1, 301)])
    query = f"type=vod&per_page=50&sort_by={sort}&sort_order={order}"
    if rule:
        value = {"contains": "movie 00", "regex": r"movie 00\d "}[rule]
        for source in browse.app.state.config_service.config["sources"]:
            source["filters"] = {"vod": {"channels": [{"type": "exclude", "match": rule, "value": value}]}}
        query += "&use_source_filters=true"
    expected = 291 if rule else 300

    pages = [browse(f"{query}&page={page}") for page in range(1, 8)]
    assert {page["total"] for page in pages} == {expected}
    assert {page["total_pages"] for page in pages} == {6}
    assert [len(page["items"]) for page in pages] == [50] * 5 + [expected - 250, 0]
    titles = [item for page in pages for item in page["items"]]
    assert len({item["tmdb_id"] for item in titles}) == expected
    assert sum(item["count"] for item in titles) == (len(versions) + 300 if not rule else 900 - 27)
    assert browse(f"{query}&per_page=0")["items"] == titles

    if sort:
        values = [item[sort].lower() if sort == "name" else item[sort] for item in titles]
        assert values == sorted(values, reverse=order == "desc")


def test_groups_and_categories_count_titles(browse):
    browse.save("a", [_movie(1, "One", 11), _movie(2, "One 4K", 11), _movie(3, "Two", 12, category_id="2")])
    browse.save("b", [_movie(1, "FR - One", 11), _movie(2, "Two", 12)])
    expected = [{"name": "Drama", "count": 1}, {"name": "Films", "count": 2}]
    assert browse.client.get("/api/browse/groups?type=vod").json()["groups"] == expected
    assert browse()["groups"] == expected
    for group in expected:
        assert browse(f"type=vod&group={group['name']}")["total"] == group["count"]

    items = [{"id": str(n), "source_id": "a", "content_type": "vod"} for n in (1, 2, 3, 99)]
    browse.app.state.category_service.save_categories({"categories": [
        {"id": "mine", "name": "Mine", "mode": "manual", "content_types": ["vod"], "items": items},
        {"id": "auto", "name": "Auto", "mode": "automatic", "content_types": ["vod"], "patterns": [
            {"match": "contains", "value": "one", "case_sensitive": False}]},
    ]})
    browse.app.state.category_service._refresh_pattern_categories_internal()
    for category in browse.client.get("/api/categories/summary").json()["categories"]:
        assert category["title_count"] == {"mine": 2, "auto": 1}[category["id"]]
        assert browse(f"category_id={category['id']}")["total"] == category["title_count"]


# ---------------------------------------------------------------------------
# Which versions belong together
# ---------------------------------------------------------------------------


def test_versions_are_recognised(browse):
    browse.save("a", [
        _movie(1, "Dune (2021)", "438631"),
        _movie(2, "Dune (1984)", 841),
        _movie(3, "Rocky II (1979)", 1367),
        _movie(4, "Rocky III (1982)", 1371),
        _movie(5, "No Number (2020)"),
        _movie(6, "Twice (2019)", 21),
        _movie(7, "Twice (2019) 4K", 22),
        _movie(8, "Dune - Part Two (2024)"),
        _movie(9, "Saw - Part Two (2024)"),
    ])
    browse.save("b", [
        _movie(1, "FR - Dune (2021) 4K"),
        _movie(2, "Dune", "tmdb:438631"),
        _movie(3, "VF: No Number (2020)"),
        _movie(4, "No Number (1950)"),
        _movie(5, "EN - Twice (2019)"),
    ])
    assert _versions(browse("type=vod&per_page=0")) == {
        # The name and the year are enough when only one numbered title has them.
        "Dune": ["a1", "b1", "b2"],
        "Dune (1984)": ["a2"],
        "Rocky II (1979)": ["a3"],
        "Rocky III (1982)": ["a4"],
        "No Number (2020)": ["a5", "b3"],
        "No Number (1950)": ["b4"],
        # Two numbers for one name: nobody can tell which one is right.
        "Twice (2019)": ["a6"],
        "Twice (2019) 4K": ["a7"],
        "EN - Twice (2019)": ["b5"],
        "Dune - Part Two (2024)": ["a8"],
        "Saw - Part Two (2024)": ["a9"],
    }


def test_a_movie_and_a_series_with_the_same_number_stay_apart(browse):
    browse.save("a", [_movie(1, "The Movie", 42)], [_movie(1, "The Series", 42)])
    answer = browse("search=tmdb:42")
    assert answer["total"] == 2
    assert _versions(answer) == {"The Movie": ["a1"], "The Series": ["a1"]}


def test_a_number_finds_the_versions_without_number(browse):
    browse.save("a", [_movie(1, "Dune (2021)", 438631)])
    browse.save("b", [_movie(1, "Dune (2021)")])
    assert _versions(browse("search=tmdb:438631")) == {"Dune (2021)": ["a1", "b1"]}


def test_versions_follow_the_catalogue(browse):
    browse.save("a", [_movie(1, "Dune (2021)", 438631)])
    browse.save("b", [_movie(1, "Dune (2021)"), _movie(2, "Heat (1995)")])
    assert browse()["total"] == 2
    # The provider renames a title, then the only numbered version goes away.
    browse.save("b", [_movie(1, "Dune (2021)"), _movie(2, "Dune (2021) FHD")])
    assert _versions(browse()) == {"Dune (2021)": ["a1", "b1", "b2"]}
    browse.save("a", [_movie(5, "Heat (1995)", 949)])
    assert _versions(browse()) == {"Dune (2021)": ["b1", "b2"], "Heat (1995)": ["a5"]}
    # A new number moves the title without any change of name.
    browse.save("a", [_movie(5, "Heat (1995)", 950), _movie(6, "Heat", 950)])
    assert _versions(browse())["Heat"] == ["a5", "a6"]


def test_channels_stay_one_by_one(browse):
    browse.save("a", live=[_movie(1, "News"), _movie(2, "News")], movies=[_movie(1, "News"), _movie(2, "News HD")])
    assert browse("type=live")["total"] == 2
    items = [{"id": str(n), "source_id": "a", "content_type": kind} for n in (1, 2) for kind in ("live", "vod")]
    browse.app.state.category_service.save_categories({"categories": [
        {"id": "all", "name": "All", "mode": "manual", "content_types": ["live", "vod"], "items": items}]})
    for page, count in ((1, 2), (2, 1)):
        answer = browse(f"category_id=all&per_page=2&page={page}")
        assert (answer["total"], len(answer["items"])) == (3, count)


@pytest.mark.parametrize("name, key", [
    ("FR - The Bear (2022) 4K", "the bear|2022"),
    ("The Bear 2022", "the bear|2022"),
    ("Blade Runner 2049 (2017)", "blade runner|2017"),
    ("1917", "1917|"),
    ("Dune - Part Two (2024)", "dune part two|2024"),
    ("(2020)", ""),
    ("", ""),
])
def test_name_key(name, key):
    assert name_key(name) == key


@pytest.mark.parametrize("value, number", [
    (12, "12"), ("012", "12"), ("tmdb:12", "12"), ("", None), (0, None), ("0", None), (None, None), ("tt12", None), ("²", None),
])
def test_tmdb_number(value, number):
    assert tmdb_number(value) == number


# ---------------------------------------------------------------------------
# Filters look at the whole title
# ---------------------------------------------------------------------------


def test_downloaded_title_with_other_versions(browse, tmp_path):
    movies = [_movie(n, f"Movie {n} (2020)", n) for n in range(1, 601)]
    browse.save("a", movies)
    browse.save("b", movies[:2], [_movie(1, "Show", 7)])
    _seed_download_history(str(tmp_path), [
        {"source_id": "a", "stream_id": "1", "content_type": "vod"},
        {"source_id": "b", "stream_id": "ep", "content_type": "series", "series_id": "1", "season": "1", "episode_num": 1},
        {"source_id": "b", "stream_id": "ep2", "content_type": "series", "series_id": None},
    ])
    done = browse("type=vod&download_status=downloaded")
    assert (done["total"], done["items"][0]["count"], done["items"][0]["downloaded"]) == (1, 2, True)
    # The version of the other source is not proposed again.
    rest = browse("type=vod&download_status=not_downloaded&per_page=0")
    assert rest["total"] == len(rest["items"]) == 599
    assert "Movie 1 (2020)" not in _names(rest)
    # Nobody knows yet how many episodes this series has.
    assert browse("type=series&download_status=downloaded")["total"] == 0
    assert browse("type=series&download_status=partial")["total"] == 1
    assert browse("type=series&download_status=not_downloaded")["total"] == 0


def test_newest_version_comes_first_then_the_first_source(browse):
    old, new = str(NOW - 9 * DAY), str(NOW)
    browse.save("b", [_movie(1, "One", 11, added=new), _movie(2, "Two", 12, added=old)])
    browse.save("a", [_movie(1, "One", 11, added=new), _movie(2, "Two", 12, added=new)])
    sources = browse.app.state.config_service.config["sources"]
    for first, second in (("a", "b"), ("b", "a")):
        sources.sort(key=lambda source: source["id"] != first)
        order = {item["name"]: [v["source_id"] for v in item["items"]] for item in browse()["items"]}
        assert order == {"One": [first, second], "Two": ["a", "b"]}


def test_source_rating_and_date_filters(browse):
    browse.save("a", [_movie(1, "One", 11, rating=9), _movie(400, "Two", 12, rating=3)])
    browse.save("b", [_movie(2, "One 4K", 11, rating=5), _movie(3, "Two 4K", 12, rating=8)])
    assert _versions(browse("type=vod&source=b")) == {"One 4K": ["b2"], "Two 4K": ["b3"]}
    assert _versions(browse("type=vod&min_rating=8")) == {"One": ["a1"], "Two 4K": ["b3"]}
    assert _versions(browse("type=vod&max_added_days=30")) == {"One": ["a1", "b2"], "Two 4K": ["b3"]}
    assert _names(browse("type=vod&search=two")) == ["Two"]


# ---------------------------------------------------------------------------
# Database of an older version
# ---------------------------------------------------------------------------


def test_older_database_is_upgraded(browse):
    browse.save("a", [_movie(1, "Dune (2021)", 438631)])
    browse.save("b", [_movie(1, "Dune (2021)")], live=[_movie(1, "News")])
    conn = db_connect(browse.path)
    before = conn.execute("SELECT rowid, name_key, title_key FROM streams ORDER BY rowid").fetchall()
    conn.executescript(
        "DROP INDEX idx_streams_title; DROP INDEX idx_streams_unfilled; ALTER TABLE streams DROP COLUMN title_key; ALTER TABLE streams DROP COLUMN name_key;"
    )
    init_db(browse.path)
    after = conn.execute("SELECT rowid, name_key, title_key FROM streams ORDER BY rowid").fetchall()
    conn.close()
    assert [tuple(row) for row in after] == [tuple(row) for row in before]
    assert [row["title_key"] for row in after if row["title_key"]] == ["438631", "438631"]


def test_browse_reads_only_the_index(browse):
    """Grouping 150 000 versions is only quick when the table itself is left alone."""
    browse.save("a", [_movie(n, f"Movie {n}", n) for n in range(1, 50)])
    cache = browse.app.state.cache_service
    seen = []
    conn = db_connect(browse.path)
    original = conn.execute
    from app.services import cache_service

    class _Spy:
        def execute(self, sql, params=()):
            if "FROM streams s" in sql:
                seen.extend(row[3] for row in original(f"EXPLAIN QUERY PLAN {sql}", params))
            return original(sql, params)

        def __getattr__(self, name):
            return getattr(conn, name)

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(cache_service, "db_connect", lambda _path: _Spy())
        result = cache.browse_titles_db(["vod"], sort_by="added", per_page=10)
    assert result["total"] == 49
    reads = [step for step in seen if "streams" in step or " s " in step]
    assert any("USING COVERING INDEX idx_streams_title" in step for step in reads), reads
    # The titles on the page are the only ones read from the table.
    assert {step for step in reads if "COVERING" not in step} == {
        "SEARCH s USING INDEX idx_streams_title (content_type=? AND title_key=?)"
    }


# ---------------------------------------------------------------------------
# Search
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(("typed", "found"), [
    ("bat", ["Batman (1989)"]),
    ("batm 198", ["Batman (1989)"]),
    ("atman", []),
    ("spiderman", ["Spider-Man (2002)"]),
    ("spider-m", ["Spider-Man (2002)"]),
    ("xmen", ["X-Men (2000)"]),
    ("fast & fur", ["Fast & Furious (2009)"]),
    ("meurt", ["L'Été meurtrier (1983)"]),
    ("ete", ["L'Été meurtrier (1983)"]),
    ("s.w.a", ["S.W.A.T (2003)"]),
    ("it", ["It (2017)", "Take It Easy (2020)", "Italian Job (2003)"]),
    ('"bat" OR (', []),
    ("&", []),
])
def test_search(browse, typed, found):
    names = [
        "Batman (1989)", "Spider-Man (2002)", "X-Men (2000)", "Fast & Furious (2009)", "L'Été meurtrier (1983)",
        "S.W.A.T (2003)", "Italian Job (2003)", "Take It Easy (2020)", "It (2017)",
    ]
    # From the newest to the oldest: the order of "it" does not come from the dates.
    browse.save("a", [_movie(n, name, n) for n, name in enumerate(names, 1)])
    answer = browse(f"type=vod&sort_by=added&search={quote(typed)}")
    assert _names(answer) == found
    assert answer["total"] == len(found)


def test_channels_and_the_bot_are_searched_in_the_same_way(browse):
    browse.save("a", [_movie(5, "It (2017)", 5), _movie(6, "Italian Job (2003)", 6)],
                live=[_movie(1, "beIN Sports 10"), _movie(2, "beIN Sports 1"), _movie(3, "Arte")])
    assert _names(browse("type=live&search=bei+1")) == ["beIN Sports 1", "beIN Sports 10"]
    assert _names(browse("type=live&search=1&per_page=1&page=2")) == ["beIN Sports 10"]
    found = browse.app.state.cache_service.browse_streams_db(["live", "vod", "series"], search="it", per_page=1)
    assert ([item["name"] for item in found["items"]], found["total"]) == (["It (2017)"], 2)
