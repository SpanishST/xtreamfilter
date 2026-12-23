"""Keeps the web UI's API for the person signed in.

The addresses for players stay open: a player cannot answer a sign-in page. So
do the pages themselves, which hold no data and show the sign-in form.
"""
from __future__ import annotations

import asyncio

from fastapi import Request
from fastapi.responses import JSONResponse
from starlette.types import ASGIApp, Receive, Scope, Send

SESSION_COOKIE = "xtreamfilter_session"

#: What a browser needs before it is signed in. Any other address below /api/ is closed.
OPEN_API = frozenset(("/api/auth", "/api/auth/setup", "/api/auth/login", "/api/auth/logout"))
#: Closed too, although they are not below /api/.
_CLOSED = frozenset(("/groups", "/channels"))


def needs_account(path: str) -> bool:
    return path in _CLOSED or (path.startswith("/api/") and path not in OPEN_API)


class AccountMiddleware:
    """Answers 401 to the requests that need an account and come without a session."""

    def __init__(self, app: ASGIApp):
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] == "http" and needs_account(scope["path"].removeprefix(scope.get("root_path", ""))):
            request = Request(scope)
            auth = request.app.state.auth_service
            if await asyncio.to_thread(auth.session, request.cookies.get(SESSION_COOKIE)) is None:
                await JSONResponse({"detail": "Sign in first"}, status_code=401)(scope, receive, send)
                return
        await self.app(scope, receive, send)
