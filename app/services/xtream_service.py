"""Xtream service — virtual ID encoding, source resolution, provider info."""
from __future__ import annotations

import asyncio
import logging
import re
from typing import TYPE_CHECKING, Any

import httpx
from fastapi.responses import JSONResponse, Response

from app.services.http_client import ONE_CALL_HEADERS, network_problem

if TYPE_CHECKING:
    from app.services.cache_service import CacheService
    from app.services.config_service import ConfigService
    from app.services.http_client import HttpClientService

logger = logging.getLogger(__name__)

VIRTUAL_ID_OFFSET = 10_000_000

# Episode-number normalization — some upstream sources return bogus episode_num
# values (e.g. 52 for S01E02). When the upstream value exceeds this threshold
# we attempt to parse a real SxxExx pattern out of the episode title.
EPISODE_NUM_SANITY_THRESHOLD = 15

_EPISODE_TITLE_RE = re.compile(r"S(\d{1,2})\s*E(\d{1,3})", re.IGNORECASE)

# Only these scalar fields are needed by the NFO/container metadata writers.
# Provider episode payloads may contain large nested objects that must not be
# retained by every cart item for the lifetime of the process.
_EPISODE_INFO_FIELDS = (
    "plot",
    "description",
    "air_date",
    "releasedate",
    "releaseDate",
    "rating",
    "duration",
    "runtime",
    "movie_image",
    "cover_big",
    "cover",
    "tmdb_id",
    "tmdb",
)


def compact_episode_info(info) -> dict:
    """Keep only small scalar episode metadata needed after API parsing."""
    if not isinstance(info, dict):
        return {}
    return {
        key: value
        for key in _EPISODE_INFO_FIELDS
        if (value := info.get(key)) is not None
        and value != ""
        and isinstance(value, (str, int, float, bool))
    }


def _normalize_episode_num(
    raw_num,
    title: str,
    season_size: int,
    threshold: int = EPISODE_NUM_SANITY_THRESHOLD,
) -> tuple[int, str | None]:
    """Return ``(episode_num, parsed_season_or_None)`` for a fetched episode.

    The episode number is overridden only when **all** of the following hold:

    * ``raw_num`` exceeds ``threshold`` (some sources return implausibly large
      numbers like 52 for S01E02 — very few series have >15 episodes per
      season, so anything above the threshold is suspicious).
    * ``title`` contains a ``SxxExx`` pattern.
    * The parsed episode number is plausible: ``1 <= parsed_ep <= season_size``.

    The parsed season is returned alongside (as ``str | None``) so callers can
    also override the upstream ``season`` field when it disagrees.
    """
    try:
        num = int(raw_num)
    except (ValueError, TypeError):
        return 0, None

    if num <= threshold or not title:
        return num, None

    m = _EPISODE_TITLE_RE.search(title)
    if not m:
        return num, None

    try:
        parsed_season = str(int(m.group(1)))
        parsed_ep = int(m.group(2))
    except (ValueError, TypeError):
        return num, None

    if parsed_ep < 1:
        return num, None
    if season_size and parsed_ep > season_size:
        return num, None

    return parsed_ep, parsed_season


#: The questions of a player that list a whole type, and that type.
LIST_ACTIONS = {
    "get_live_categories": "live",
    "get_live_streams": "live",
    "get_vod_categories": "vod",
    "get_vod_streams": "vod",
    "get_series_categories": "series",
    "get_series": "series",
}


def login_answer(data: Any, query, url: str) -> Any:
    """The answer of a provider to a login, made ours before it goes to a player.

    It repeats the account of the provider: the player gets back what it sent.
    """
    if not isinstance(data, dict):
        return data
    if isinstance(data.get("server_info"), dict):
        data["server_info"].update(url=url, port="80", https_port="443", rtmp_port="80")
    if isinstance(data.get("user_info"), dict):
        data["user_info"].update(username=query.get("username", ""), password=query.get("password", ""))
    return data


def relayed_answer(response: httpx.Response, query, url: str) -> Response:
    """Pass on the answer of a provider to an action that is only relayed.

    Providers answer an action they do not know as if it were a login.
    """
    try:
        data = response.json()
    except ValueError:
        data = None
    if isinstance(data, dict) and "user_info" in data:
        return JSONResponse(login_answer(data, query, url), status_code=response.status_code)
    return Response(content=response.content, status_code=response.status_code, media_type="application/json")


def encode_virtual_id(source_number: int, original_id) -> int:
    """Encode the permanent number of a source and an original ID into a virtual ID."""
    try:
        return source_number * VIRTUAL_ID_OFFSET + int(original_id)
    except (ValueError, TypeError):
        return original_id


def decode_virtual_id(virtual_id) -> tuple[int, int]:
    """Decode a virtual ID back to (source_number, original_id)."""
    try:
        vid = int(virtual_id)
        return vid // VIRTUAL_ID_OFFSET, vid % VIRTUAL_ID_OFFSET
    except (ValueError, TypeError):
        return 0, virtual_id


class XtreamService:
    """Xtream Codes API helper — provider info, episode fetching, etc."""

    def __init__(
        self,
        config_service: "ConfigService",
        cache_service: "CacheService",
        http_client: "HttpClientService",
    ):
        self.config_service = config_service
        self.cache_service = cache_service
        self.http_client = http_client
        self._series_calls: dict[tuple[str, str], asyncio.Task[httpx.Response]] = {}

    async def get_provider_info(self, source: dict) -> dict:
        """Fetch provider info including connection slots and allowed output formats."""
        result: dict = {"has_free_slot": True, "allowed_output_formats": []}
        try:
            host = source["host"].rstrip("/")
            params = {"username": source["username"], "password": source["password"]}
            async with httpx.AsyncClient(
                timeout=httpx.Timeout(10.0),
                follow_redirects=True,
                headers=ONE_CALL_HEADERS,
            ) as client:
                resp = await client.get(f"{host}/player_api.php", params=params)
                if resp.status_code == 200:
                    data = resp.json()
                    ui = data.get("user_info", {})
                    active = int(ui.get("active_cons", 0))
                    max_cons = int(ui.get("max_connections", 1))
                    allowed = ui.get("allowed_output_formats", [])
                    if isinstance(allowed, str):
                        allowed = [allowed]
                    result["has_free_slot"] = active < max_cons
                    result["allowed_output_formats"] = allowed
        except Exception as e:
            logger.warning(f"Could not check provider info: {network_problem(e)}")
        return result

    async def check_provider_connections(self, source: dict) -> bool:
        info = await self.get_provider_info(source)
        return info["has_free_slot"]

    async def fetch_vod_info(self, source_id: str, vod_id: str) -> dict | None:
        """Fetch VOD (movie) metadata from upstream Xtream API.

        Returns the raw ``info`` dict with fields like name, plot, cast,
        director, genre, rating, tmdb_id, releasedate, cover_big, etc.
        Returns *None* on failure.
        """
        source = self.config_service.get_source_by_id(source_id)
        if not source:
            return None
        host = source["host"].rstrip("/")
        params = {
            "username": source["username"],
            "password": source["password"],
            "action": "get_vod_info",
            "vod_id": vod_id,
        }
        try:
            client = await self.http_client.get_client()
            response = await client.get(f"{host}/player_api.php", params=params, timeout=60.0)
            if response.status_code != 200:
                return None
            data = response.json()
            return data.get("info") or data.get("movie_data") or {}
        except Exception as e:
            logger.error(f"Error fetching VOD info for {vod_id}: {e}")
            return None

    async def _ask_series(self, source: dict, series_id: str) -> httpx.Response:
        """The answer of a source about a series: its sheet and its episodes.

        Who asks while the same call is running gets its answer. Nothing is
        kept after that: the monitoring always reads the present list.
        """
        key = (str(source.get("id")), str(series_id))
        call = self._series_calls.get(key)
        if call is None:

            async def ask() -> httpx.Response:
                params = {
                    "username": source["username"],
                    "password": source["password"],
                    "action": "get_series_info",
                    "series_id": series_id,
                }
                client = await self.http_client.get_client()
                return await client.get(f"{source['host'].rstrip('/')}/player_api.php", params=params, timeout=60.0)

            def forget(done: asyncio.Task) -> None:
                self._series_calls.pop(key, None)
                if not done.cancelled():
                    done.exception()  # read, even when nobody waits any more

            call = self._series_calls[key] = asyncio.create_task(ask())
            call.add_done_callback(forget)
        # One who leaves does not stop the call for the others.
        return await asyncio.shield(call)

    async def fetch_series_info(self, source_id: str, series_id: str) -> dict | None:
        """Fetch series-level metadata from upstream Xtream API.

        Returns the raw ``info`` dict with fields like name, plot, cast,
        director, genre, rating, tmdb_id, cover, releaseDate, etc.
        Returns *None* on failure.
        """
        source = self.config_service.get_source_by_id(source_id)
        if not source:
            return None
        try:
            response = await self._ask_series(source, series_id)
            if response.status_code != 200:
                return None
            data = response.json()
            return data.get("info", {})
        except Exception as e:
            logger.error(f"Error fetching series info for {series_id}: {e}")
            return None

    async def fetch_series_episodes(self, source_id: str, series_id: str) -> list | None:
        """Fetch all episodes for a series from upstream.

        Returns *None* when the provider gave no usable answer, which is not
        the same as a series without episodes.
        """
        source = self.config_service.get_source_by_id(source_id)
        if not source:
            return None
        try:
            response = await self._ask_series(source, series_id)
            if response.status_code != 200:
                return None
            data = response.json()
            if not isinstance(data, dict) or "episodes" not in data:
                logger.warning(f"No episode list in the answer for series {series_id}")
                return None
            episodes: list[dict] = []
            series_info = data.get("info")
            if not isinstance(series_info, dict):
                series_info = {}  # panels send [] for "nothing"
            series_name = series_info.get("name") or series_info.get("title") or ""
            seasons = data.get("episodes") or {}
            if isinstance(seasons, list):
                seasons = dict(enumerate(seasons))
            for season_num, season_episodes in seasons.items():
                season_size = len(season_episodes) if isinstance(season_episodes, list) else 0
                for ep in season_episodes:
                    raw_ep_num = ep.get("episode_num", 0)
                    raw_title = ep.get("title", "") or ""
                    norm_ep_num, parsed_season = _normalize_episode_num(
                        raw_ep_num, raw_title, season_size,
                    )
                    episodes.append(
                        {
                            "stream_id": str(ep.get("id", "")),
                            "season": parsed_season or str(season_num),
                            "episode_num": norm_ep_num,
                            "title": raw_title,
                            "container_extension": ep.get("container_extension") or "mp4",
                            "info": compact_episode_info(ep.get("info", {})),
                            "series_name": series_name,
                        }
                    )
            if episodes:
                numbers = {(episode["season"], str(episode["episode_num"])) for episode in episodes}
                await asyncio.to_thread(self.cache_service.save_episode_total, source_id, series_id, len(numbers))
            return episodes
        except Exception as e:
            logger.error(f"Error fetching series episodes: {e}")
            return None
