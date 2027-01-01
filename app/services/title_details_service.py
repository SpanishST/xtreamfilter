"""What a movie or a series is about: plot, cast, trailer…

The source sends a sheet for each title, more or less complete. With an API key
of the user, TMDB comes first, in the language of the page, and the sheet of
the source fills what is missing.
"""

from __future__ import annotations

import asyncio
import re
import time
from collections import OrderedDict
from typing import TYPE_CHECKING, Any

from app.services.tmdb_service import TmdbError
from app.title_keys import tmdb_number

if TYPE_CHECKING:
    from app.services.tmdb_service import TmdbService
    from app.services.xtream_service import XtreamService

_IMAGES = "https://image.tmdb.org/t/p"
_MAX_CAST = 15
_MAX_COPIES = 3
_SOURCE_SECONDS = 20.0
_KEPT = 500
_KEPT_SECONDS = 24 * 3600

_NOTHING = {"n/a", "null", "none", "0"}
_YOUTUBE_ID = re.compile(r"[\w-]{11}")
_YOUTUBE_LINK = re.compile(r"(?:[?&]v=|youtu\.be/|/embed/|/shorts/)([\w-]{11})(?![\w-])")


def str_val(value: Any) -> str:
    """Safely coerce an API value to a string.

    Xtream APIs sometimes return lists where a string is expected.
    """
    if value is None:
        return ""
    if isinstance(value, list):
        return ", ".join(str(v) for v in value if v)
    return str(value)


# -- Reading the sheets ----------------------------------------------------


def _text(info: dict, *fields: str) -> str:
    """The first of the fields that says something."""
    for field in fields:
        text = str_val(info.get(field)).strip()
        if text and text.lower() not in _NOTHING:
            return text
    return ""


def _names(text: str, separators: str) -> list[str]:
    return list(dict.fromkeys(name for part in re.split(separators, text) if (name := part.strip())))


def _day(text: Any) -> str:
    match = re.match(r"\d{4}-\d{2}-\d{2}", str(text or ""))
    return match[0] if match and match[0] > "0001" else ""


def _whole(value: Any) -> int:
    try:
        return max(0, round(float(value)))
    except (TypeError, ValueError, OverflowError):
        return 0


def _minutes(info: dict) -> int | None:
    """From seconds, "01:45:00", "105", "105 min" or [45]."""
    if seconds := _whole(info.get("duration_secs")):
        return round(seconds / 60) or None
    for field in ("duration", "runtime", "episode_run_time"):
        text = _text(info, field)
        if clock := re.fullmatch(r"(\d+):(\d{2}):(\d{2})", text):
            minutes = int(clock[1]) * 60 + int(clock[2]) + round(int(clock[3]) / 60)
        else:
            number = re.match(r"\d+", text)
            minutes = int(number[0]) if number else 0
        if minutes:
            return minutes
    return None


def _youtube(text: str) -> str:
    """The id of a video, from this id or from an address."""
    if _YOUTUBE_ID.fullmatch(text):
        return text
    link = _YOUTUBE_LINK.search(text)
    return link[1] if link else ""


def _image(info: dict, *fields: str) -> str:
    for field in fields:
        value = info.get(field)
        for address in value if isinstance(value, list) else [value]:
            if isinstance(address, str) and address.startswith(("http://", "https://")):
                return address
    return ""


def from_source(info: Any) -> dict[str, Any]:
    """The sheet of a source. Panels send [] for "nothing"."""
    info = info if isinstance(info, dict) else {}
    cast = _names(_text(info, "cast", "actors"), r",")
    return {
        "plot": _text(info, "plot", "description"),
        "tagline": _text(info, "tagline"),
        "genres": _names(_text(info, "genre"), r"[,/|]"),
        "directors": _names(_text(info, "director"), r"[,/]"),
        "cast": [{"name": name, "role": "", "photo": ""} for name in cast[:_MAX_CAST]],
        "minutes": _minutes(info),
        "released": _day(_text(info, "releasedate", "releaseDate", "release_date")),
        "trailer": _youtube(_text(info, "youtube_trailer", "trailer")),
        "backdrop": _image(info, "backdrop_path", "backdrop"),
    }


def about_episode(info: Any) -> dict[str, Any]:
    """The same for one episode, which has less to tell."""
    info = info if isinstance(info, dict) else {}
    return {
        "plot": _text(info, "plot", "description", "overview"),
        "released": _day(_text(info, "air_date", "releasedate", "releaseDate")),
        "minutes": _minutes(info),
    }


def _entries(value: Any) -> list[dict]:
    return [entry for entry in value if isinstance(entry, dict)] if isinstance(value, list) else []


def _picture(path: Any, size: str) -> str:
    return f"{_IMAGES}/{size}{path}" if isinstance(path, str) and path.startswith("/") else ""


def _tmdb_trailer(videos: list[dict], language: str) -> str:
    kinds = ("Trailer", "Teaser")
    found = [
        video
        for video in videos
        if video.get("site") == "YouTube" and video.get("type") in kinds and _youtube(str(video.get("key") or ""))
    ]
    found.sort(
        key=lambda video: (
            kinds.index(video["type"]),
            video.get("iso_639_1") != language,
            not video.get("official"),
        )
    )
    return found[0]["key"] if found else ""


def from_tmdb(data: dict | None, language: str) -> dict[str, Any]:
    """A movie or a series of TMDB, with its cast and videos."""
    data = data or {}
    credits = data.get("aggregate_credits") or data.get("credits") or {}
    makers = _entries(data.get("created_by")) or [
        person for person in _entries(credits.get("crew")) if person.get("job") == "Director"
    ]
    cast = []
    for person in _entries(credits.get("cast"))[:_MAX_CAST]:
        # In a series, one actor can play several parts.
        role = person.get("character") or next((r.get("character") for r in _entries(person.get("roles"))), "")
        if person.get("name"):
            photo = _picture(person.get("profile_path"), "w185")
            cast.append({"name": person["name"], "role": role or "", "photo": photo})
    return {
        "plot": _text(data, "overview"),
        "tagline": _text(data, "tagline"),
        "genres": [genre["name"] for genre in _entries(data.get("genres")) if genre.get("name")],
        "directors": list(dict.fromkeys(person["name"] for person in makers if person.get("name"))),
        "cast": cast,
        "minutes": _minutes(data),
        "released": _day(data.get("release_date") or data.get("first_air_date")),
        "trailer": _tmdb_trailer(_entries((data.get("videos") or {}).get("results")), language),
        "backdrop": _picture(data.get("backdrop_path"), "w1280"),
    }


# -- Service ---------------------------------------------------------------


class TitleDetailsService:
    def __init__(self, xtream_service: XtreamService, tmdb_service: TmdbService):
        self.xtream_service = xtream_service
        self.tmdb_service = tmdb_service
        self._kept: OrderedDict[tuple, tuple[float, dict]] = OrderedDict()
        self._settings: dict = {}

    def _find(self, key: tuple) -> dict | None:
        settings = self.tmdb_service.get_config()
        if settings != self._settings:
            self._kept.clear()
            self._settings = settings
        written, answer = self._kept.get(key, (0.0, None))
        if answer is None or time.monotonic() - written > _KEPT_SECONDS:
            return None
        self._kept.move_to_end(key)
        return answer

    def _keep(self, key: tuple, answer: dict) -> None:
        self._kept[key] = (time.monotonic(), answer)
        self._kept.move_to_end(key)
        while len(self._kept) > _KEPT:
            self._kept.popitem(last=False)

    async def _ask_source(self, content_type: str, source_id: str, item_id: str) -> dict | None:
        """The sheet of one copy, None when the source did not answer."""
        fetch = self.xtream_service.fetch_vod_info if content_type == "vod" else self.xtream_service.fetch_series_info
        try:
            return await asyncio.wait_for(fetch(source_id, item_id), _SOURCE_SECONDS)
        except TimeoutError:
            return None

    async def details(
        self, content_type: str, copies: list[tuple[str, str]], tmdb_id: str | None, language: str
    ) -> dict[str, Any]:
        """What is known of a title, from any of its *copies*: (source, id on this source)."""
        key = (content_type, tuple(copies), tmdb_id, language)
        if (kept := self._find(key)) is not None:
            return kept

        settings = self._settings
        number = tmdb_number(tmdb_id)
        known: dict[str, Any] = {}
        tmdb_failed = source_failed = False

        async def ask_tmdb(in_language: str) -> dict[str, Any]:
            nonlocal tmdb_failed
            try:
                data = await self.tmdb_service.title(content_type, number, in_language)
            except TmdbError:
                tmdb_failed = True
                return {}
            return from_tmdb(data, in_language) if data else {}

        asked = bool(number and self.tmdb_service.enabled)
        if asked:
            known = await ask_tmdb(language)
        sheet: dict[str, Any] = {}
        if not (known.get("plot") and known.get("cast")):
            for source_id, item_id in copies[:_MAX_COPIES]:
                info = await self._ask_source(content_type, source_id, item_id)
                if info is None:
                    source_failed = True
                    continue
                found = from_source(info)
                sheet = {field: sheet.get(field) or value for field, value in found.items()}
                if not number and isinstance(info, dict):
                    number = tmdb_number(info.get("tmdb_id")) or tmdb_number(info.get("tmdb"))
                if sheet["plot"]:
                    break
            if number and not asked and self.tmdb_service.enabled:
                known = await ask_tmdb(language)
        if known and not known["plot"] and not sheet.get("plot") and language != "en":
            known["plot"] = (await ask_tmdb("en")).get("plot", "")

        answer = {field: known.get(field) or sheet.get(field) or empty for field, empty in from_source({}).items()}
        answer |= {"from_tmdb": bool(known), "tmdb_id": number}
        # Ask again next time for what a failure may have hidden.
        whole = not tmdb_failed and (answer["plot"] or not source_failed)
        if whole and settings == self.tmdb_service.get_config():
            self._keep(key, answer)
        return answer

    async def season(self, tmdb_id: str | None, season: int, language: str) -> dict[str, dict]:
        """Plot, date and length of the episodes of a season, by number. Empty without TMDB."""
        number = tmdb_number(tmdb_id)
        if not number or not self.tmdb_service.enabled:
            return {}
        key = ("season", number, season, language)
        if (kept := self._find(key)) is not None:
            return kept
        try:
            data = await self.tmdb_service.season(number, season, language)
        except TmdbError:
            return {}
        episodes = {
            str(episode["episode_number"]): about_episode(episode)
            for episode in _entries((data or {}).get("episodes"))
            if isinstance(episode.get("episode_number"), int)
        }
        self._keep(key, episodes)
        return episodes
