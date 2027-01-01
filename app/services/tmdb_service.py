"""The Movie Database: details of a title in the language of the page. Off until the user enters an API key."""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Any

import httpx

from app.journal import journal
from app.services.http_client import network_problem

if TYPE_CHECKING:
    from app.services.config_service import ConfigService
    from app.services.http_client import HttpClientService

logger = logging.getLogger(__name__)

#: The languages of the interface, as TMDB names them.
_LOCALES = {
    "en": "en-US",
    "fr": "fr-FR",
    "es": "es-ES",
    "gl": "gl-ES",
    "de": "de-DE",
    "it": "it-IT",
    "pt": "pt-PT",
}
#: A key is a short one, or a "read access token", which is sent in another way.
_SHORT_KEY = 32


class TmdbError(Exception):
    """TMDB gave no usable answer. A later try may work."""


def tmdb_language(language: str) -> str:
    return _LOCALES.get(language, _LOCALES["en"])


class TmdbService:
    """The calls to TMDB. The key never leaves the server."""

    URL = "https://api.themoviedb.org/3"
    TIMEOUT = 8.0

    def __init__(self, config_service: ConfigService, http_client: HttpClientService):
        self.config_service = config_service
        self.http_client = http_client

    # -- Settings ----------------------------------------------------------

    def get_config(self) -> dict:
        return self.config_service.get_tmdb_config()

    def get_masked_config(self) -> dict:
        config = self.get_config()
        key = self._key()
        masked = f"***{key[-4:]}" if len(key) > 4 else "***"
        return {"enabled": bool(config.get("enabled")), "api_key_masked": masked if key else ""}

    def _key(self) -> str:
        return str(self.get_config().get("api_key") or "").strip()

    @property
    def enabled(self) -> bool:
        return bool(self.get_config().get("enabled") and self._key())

    # -- Calls -------------------------------------------------------------

    async def _ask(self, path: str, params: dict[str, str], key: str) -> httpx.Response:
        headers = {"Accept": "application/json"}
        if len(key) > _SHORT_KEY:
            headers["Authorization"] = f"Bearer {key}"
        else:
            params = {**params, "api_key": key}
        client = await self.http_client.get_client()
        return await client.get(f"{self.URL}{path}", params=params, headers=headers, timeout=self.TIMEOUT)

    async def _read(self, path: str, params: dict[str, str]) -> dict | None:
        """The answer of TMDB, None when it does not know the title."""
        try:
            response = await self._ask(path, params, self._key())
            if response.status_code == 404:
                return None
            if response.status_code == 200 and isinstance(data := response.json(), dict):
                return data
            reason = "it rejected the API key" if response.status_code == 401 else f"HTTP {response.status_code}"
        except httpx.HTTPError as exc:
            reason = network_problem(exc)
        except ValueError:
            reason = "the answer could not be read"
        journal(
            "integrations",
            "TMDB gave no details: those of the source are shown",
            {"reason": reason},
            "warning",
            quiet=(("tmdb", reason), 3600),
        )
        raise TmdbError(reason)

    async def title(self, content_type: str, tmdb_id: str, language: str) -> dict | None:
        """A movie or a series with its cast and videos."""
        kind, cast = ("movie", "credits") if content_type == "vod" else ("tv", "aggregate_credits")
        params = {
            "language": tmdb_language(language),
            "append_to_response": f"{cast},videos",
            # Many trailers exist in English only.
            "include_video_language": ",".join(dict.fromkeys((language, "en"))),
        }
        return await self._read(f"/{kind}/{tmdb_id}", params)

    async def season(self, tmdb_id: str, season: int, language: str) -> dict | None:
        return await self._read(f"/tv/{tmdb_id}/season/{season}", {"language": tmdb_language(language)})

    async def test_connection(self, api_key: str | None = None) -> dict[str, Any]:
        """Try the key given, or the saved one."""
        key = (api_key or "").strip() or self._key()
        if not key:
            return {"ok": False, "message": "TMDB needs an API key", "status_code": 400}
        try:
            response = await self._ask("/authentication", {}, key)
        except httpx.HTTPError as exc:
            return {"ok": False, "message": f"Failed to reach TMDB: {network_problem(exc)}", "status_code": 502}
        if response.status_code == 200:
            return {"ok": True, "message": "Connected to TMDB", "status_code": 200}
        if response.status_code in (401, 403):
            return {"ok": False, "message": "TMDB rejected the API key", "status_code": 400}
        return {"ok": False, "message": f"TMDB returned HTTP {response.status_code}", "status_code": 502}
