"""UI page routes.

All UI pages are served by the React SPA (built to ``frontend/dist``) and
routed client-side. When no build is available a helpful 503 explains how to
build the frontend instead of crashing with a missing template.

The SPA routes are explicit on purpose: the ``xtream_source`` router
registers catch-all ``/{source_route}/…`` patterns, so a generic catch-all
here would shadow API and source routes.
"""
from __future__ import annotations

import os

from fastapi import APIRouter
from fastapi.responses import FileResponse, HTMLResponse

router = APIRouter(tags=["ui"])

_APP_DIR = os.path.dirname(os.path.dirname(__file__))  # …/app
_REPO_ROOT = os.path.dirname(_APP_DIR)

#: Built React frontend (Vite output). Override with FRONTEND_DIST_DIR.
FRONTEND_DIST = os.environ.get("FRONTEND_DIST_DIR", os.path.join(_REPO_ROOT, "frontend", "dist"))
_SPA_INDEX = os.path.join(FRONTEND_DIST, "index.html")
#: True when a built SPA is available to serve.
SPA_AVAILABLE = os.path.isfile(_SPA_INDEX)

#: Returned when the frontend has not been built yet.
_SPA_UNAVAILABLE = HTMLResponse(
    "<!doctype html><html><head><title>XtreamFilter</title></head>"
    "<body style=\"font-family:sans-serif;padding:2rem;\">"
    "<h1>Frontend not built</h1>"
    "<p>The React UI has not been built yet. Run "
    "<code>cd frontend &amp;&amp; npm install &amp;&amp; npm run build</code>,"
    " then restart the server.</p>"
    "</body></html>",
    status_code=503,
)


def _serve_spa() -> FileResponse | HTMLResponse:
    """Serve the SPA index, or a helpful 503 when no build exists."""
    if SPA_AVAILABLE:
        # Always revalidate: the page references hashed assets that disappear
        # with the next build.
        return FileResponse(_SPA_INDEX, media_type="text/html", headers={"Cache-Control": "no-cache"})
    return _SPA_UNAVAILABLE


@router.get("/", response_class=HTMLResponse)
async def index():
    return _serve_spa()


@router.get("/browse", response_class=HTMLResponse)
async def browse_page():
    return _serve_spa()


@router.get("/cart", response_class=HTMLResponse)
async def cart_page():
    return _serve_spa()


@router.get("/downloads", response_class=HTMLResponse)
@router.get("/history", response_class=HTMLResponse)
async def downloads_page():
    return _serve_spa()


@router.get("/monitor", response_class=HTMLResponse)
async def monitor_page():
    return _serve_spa()


@router.get("/logs", response_class=HTMLResponse)
async def logs_page():
    return _serve_spa()


@router.get("/filters", response_class=HTMLResponse)
async def filters_page():
    return _serve_spa()


@router.get("/settings", response_class=HTMLResponse)
@router.get("/settings/downloads", response_class=HTMLResponse)
@router.get("/settings/integrations", response_class=HTMLResponse)
async def settings_pages():
    return _serve_spa()


@router.get("/more", response_class=HTMLResponse)
async def more_page():
    return _serve_spa()


if SPA_AVAILABLE:
    _favicon = os.path.join(FRONTEND_DIST, "favicon.svg")
    if os.path.isfile(_favicon):

        @router.get("/favicon.svg", include_in_schema=False)
        async def favicon():
            return FileResponse(_favicon)
