"""Stream proxy routes — streams of the merged catalogue."""
from __future__ import annotations

from fastapi import APIRouter, Depends, Request
from fastapi.responses import RedirectResponse, Response

from app.dependencies import get_config_service
from app.player_log import note_stream
from app.services.config_service import ConfigService
from app.services.stream_service import proxy_stream
from app.services.xtream_service import decode_virtual_id

router = APIRouter(tags=["stream-proxy"])

# Content type -> folder of the provider's stream addresses.
_FOLDERS = {"live": "", "vod": "/movie", "series": "/series"}


async def send_stream(request: Request, cfg: ConfigService, source: dict | None, content_type: str, original_id, ext: str):
    """Relay a stream of *source*, or redirect to it when the proxy is off."""
    if not source:
        return Response(content="Source not found", status_code=404)
    note_stream(request, source, content_type, original_id)
    host = source["host"].rstrip("/")
    upstream_url = f"{host}{_FOLDERS[content_type]}/{source['username']}/{source['password']}/{original_id}.{ext}"
    if cfg.get_proxy_enabled():
        return await proxy_stream(upstream_url, request, stream_type=content_type)
    return RedirectResponse(url=upstream_url, status_code=302)


async def _send_merged(request: Request, cfg: ConfigService, content_type: str, stream_id: str, ext: str):
    number, original_id = decode_virtual_id(stream_id)
    return await send_stream(request, cfg, cfg.get_source_by_number(number), content_type, original_id, ext)


# ------------------------------------------------------------------
# The same IDs whatever the address given to the player: /merged, the server
# alone, or /full for a list without the filters.
# ------------------------------------------------------------------


@router.get("/merged/live/{username}/{password}/{stream_id}")
@router.get("/merged/live/{username}/{password}/{stream_id}.{ext}")
@router.get("/merged/{username}/{password}/{stream_id}")
@router.get("/merged/{username}/{password}/{stream_id}.{ext}")
@router.get("/full/live/{username}/{password}/{stream_id}")
@router.get("/full/live/{username}/{password}/{stream_id}.{ext}")
@router.get("/full/{username}/{password}/{stream_id}")
@router.get("/full/{username}/{password}/{stream_id}.{ext}")
@router.get("/live/{username}/{password}/{stream_id}")
@router.get("/live/{username}/{password}/{stream_id}.{ext}")
async def proxy_live_stream(
    request: Request, username: str, password: str, stream_id: str, ext: str = "ts",
    cfg: ConfigService = Depends(get_config_service),
):
    return await _send_merged(request, cfg, "live", stream_id, ext)


@router.get("/merged/movie/{username}/{password}/{stream_id}")
@router.get("/merged/movie/{username}/{password}/{stream_id}.{ext}")
@router.get("/full/movie/{username}/{password}/{stream_id}")
@router.get("/full/movie/{username}/{password}/{stream_id}.{ext}")
@router.get("/movie/{username}/{password}/{stream_id}")
@router.get("/movie/{username}/{password}/{stream_id}.{ext}")
async def proxy_movie_stream(
    request: Request, username: str, password: str, stream_id: str, ext: str = "mp4",
    cfg: ConfigService = Depends(get_config_service),
):
    return await _send_merged(request, cfg, "vod", stream_id, ext)


@router.get("/merged/series/{username}/{password}/{stream_id}")
@router.get("/merged/series/{username}/{password}/{stream_id}.{ext}")
@router.get("/full/series/{username}/{password}/{stream_id}")
@router.get("/full/series/{username}/{password}/{stream_id}.{ext}")
@router.get("/series/{username}/{password}/{stream_id}")
@router.get("/series/{username}/{password}/{stream_id}.{ext}")
async def proxy_series_stream(
    request: Request, username: str, password: str, stream_id: str, ext: str = "mp4",
    cfg: ConfigService = Depends(get_config_service),
):
    return await _send_merged(request, cfg, "series", stream_id, ext)


@router.get("/{username}/{password}/{stream_id:int}")
@router.get("/{username}/{password}/{stream_id:int}.{ext}")
async def proxy_short_live_stream(
    request: Request, username: str, password: str, stream_id: int, ext: str = "ts",
    cfg: ConfigService = Depends(get_config_service),
):
    """Short live address, on the server alone. Only numbers: the rest is not a stream."""
    if username == "api":
        return Response(content="Not found", status_code=404)
    return await _send_merged(request, cfg, "live", str(stream_id), ext)
