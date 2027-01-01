"""What TMDB answers, for the titles of `fake_xtream`. The provider serves it under /3."""

from __future__ import annotations

KEY = "0123456789abcdef0123456789abcdef"
TOKEN = "eyJ." + "token" * 20

_VIDEOS = {
    "results": [
        {"site": "YouTube", "type": "Teaser", "key": "teaser-fr-1", "iso_639_1": "fr", "official": True},
        {"site": "Vimeo", "type": "Trailer", "key": "123456789", "iso_639_1": "fr", "official": True},
        {"site": "YouTube", "type": "Trailer", "key": "trailer-en1", "iso_639_1": "en", "official": True},
        {"site": "YouTube", "type": "Trailer", "key": "trailer-fr1", "iso_639_1": "fr", "official": False},
    ]
}
# The Salt Road, told in two languages.
_MOVIE = {
    "overview": {
        "en": "A salt trader crosses the desert one last time, with a daughter who wants none of it.",
        "fr": "Un marchand de sel traverse une dernière fois le désert, avec une fille qui n’en veut pas.",
    },
    "tagline": {"en": "Every grain has a price.", "fr": "Chaque grain a un prix."},
    "genres": [{"id": 18, "name": "Drama"}, {"id": 12, "name": "Adventure"}],
    "runtime": 118,
    "release_date": "2025-03-14",
    "backdrop_path": "/saltroad.jpg",
    "credits": {
        "cast": [
            {"name": "Mara Voss", "character": "Ines", "profile_path": "/mara.jpg", "order": 0},
            {"name": "Tomas Reyl", "character": "The trader", "profile_path": None, "order": 1},
        ],
        "crew": [{"name": "Ada Lind", "job": "Director"}, {"name": "Someone Else", "job": "Producer"}],
    },
    "videos": _VIDEOS,
}
# Station Nord. Nobody wrote its plot in Galician.
_SERIES = {
    "overview": {"en": "Nine people winter in a station that nobody answers any more.", "fr": "Neuf hivernants."},
    "tagline": {},
    "genres": [{"id": 9648, "name": "Mystery"}],
    "episode_run_time": [48],
    "first_air_date": "2024-01-10",
    "created_by": [{"name": "Noor Haddad"}],
    "backdrop_path": None,
    "aggregate_credits": {
        "cast": [{"name": "Elin Falk", "profile_path": None, "roles": [{"character": "Doctor Berg"}]}],
        "crew": [],
    },
    "videos": {"results": []},
}
TITLES = {"/3/movie/900004": _MOVIE, "/3/tv/800001": _SERIES}


def answer(path: str, query: dict[str, list[str]], authorization: str) -> tuple[int, dict]:
    """The status and the body for a call to TMDB."""
    if query.get("api_key") != [KEY] and authorization != f"Bearer {TOKEN}":
        return 401, {"success": False, "status_code": 7, "status_message": "Invalid API key"}
    if path == "/3/authentication":
        return 200, {"success": True, "status_code": 1, "status_message": "Success."}
    language = query.get("language", ["en-US"])[0].split("-")[0]
    if path == "/3/tv/800001/season/1":
        texts = {"en": "The radio stops on the first night.", "fr": "La radio se tait dès la première nuit."}
        episodes = [
            {"episode_number": n, "overview": texts.get(language, "") if n == 1 else "", "air_date": f"2024-01-{9 + n:02d}",
             "runtime": 48}
            for n in range(1, 7)
        ]
        return 200, {"season_number": 1, "episodes": episodes}
    title = TITLES.get(path)
    if title is None:
        return 404, {"success": False, "status_code": 34, "status_message": "Not found"}
    return 200, {**title, "overview": title["overview"].get(language, ""), "tagline": title["tagline"].get(language, "")}
