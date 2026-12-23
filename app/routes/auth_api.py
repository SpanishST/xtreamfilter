"""Creation of the account on the first visit, sign-in and sign-out."""
from __future__ import annotations

import asyncio
import re

from fastapi import APIRouter, Depends, HTTPException, Request, Response

from app.access import SESSION_COOKIE
from app.dependencies import get_auth_service
from app.journal import journal
from app.models.account import Credentials
from app.services.auth_service import SESSION_SECONDS, AuthService

router = APIRouter(prefix="/api/auth", tags=["auth"])

MIN_PASSWORD_LENGTH = 8
_EMAIL = re.compile(r"[^@\s]+@[^@\s]+")


def _address(request: Request) -> str:
    return request.client.host if request.client else ""


def _keep_signed_in(request: Request, response: Response, token: str) -> None:
    response.set_cookie(
        SESSION_COOKIE,
        token,
        max_age=SESSION_SECONDS,
        httponly=True,
        samesite="strict",
        # Most installations are reached over plain HTTP, where a secure cookie is dropped.
        secure=request.url.scheme == "https",
    )


async def _sign_in(request: Request, response: Response, auth: AuthService, email: str) -> dict:
    token = await asyncio.to_thread(auth.open_session, email)
    session = await asyncio.to_thread(auth.session, token)
    if session is None:  # the account was reset in between
        raise HTTPException(409, "The account no longer exists")
    _keep_signed_in(request, response, token)
    return {"account": True, "email": session.email}


@router.get("")
def get_auth(request: Request, response: Response, auth: AuthService = Depends(get_auth_service)):
    """Whether the account exists, and the email of whoever is signed in."""
    response.headers["Cache-Control"] = "no-store"
    token = request.cookies.get(SESSION_COOKIE)
    session = auth.session(token)
    if session is None:
        return {"account": auth.has_account(), "email": None}
    if auth.renew_session(token, session):
        _keep_signed_in(request, response, token)
    return {"account": True, "email": session.email}


@router.post("/setup")
async def create_account(
    payload: Credentials, request: Request, response: Response, auth: AuthService = Depends(get_auth_service)
):
    """Create the account and sign in. Only possible while there is none."""
    if not _EMAIL.fullmatch(payload.email.strip()):
        raise HTTPException(422, "Enter a valid email address")
    if len(payload.password) < MIN_PASSWORD_LENGTH:
        raise HTTPException(422, f"The password needs at least {MIN_PASSWORD_LENGTH} characters")
    async with auth.checking:
        # Asked first too: once the account exists, nobody makes the server hash passwords here.
        created = not await asyncio.to_thread(auth.has_account) and await asyncio.to_thread(
            auth.create_account, payload.email, payload.password
        )
    if not created:
        raise HTTPException(409, "The account already exists: sign in instead")
    journal("system", "Account created", {"address": _address(request)})
    return await _sign_in(request, response, auth, payload.email)


@router.post("/login")
async def login(
    payload: Credentials, request: Request, response: Response, auth: AuthService = Depends(get_auth_service)
):
    address = _address(request)
    async with auth.checking:
        wait = auth.seconds_to_wait(address)
        if wait:
            raise HTTPException(
                429, f"Too many wrong passwords. Try again in {wait} seconds", headers={"Retry-After": str(wait)}
            )
        right = await asyncio.to_thread(auth.password_is_right, payload.email, payload.password)
        if right:
            auth.forget_failures(address)
        else:
            auth.note_failure(address)
    if not right:
        journal("system", "Sign-in refused", {"address": address}, "warning", quiet=(("sign-in", address), 60))
        raise HTTPException(401, "Wrong email or password")
    journal("system", "Signed in", {"address": address})
    return await _sign_in(request, response, auth, payload.email)


@router.post("/logout")
def logout(request: Request, response: Response, auth: AuthService = Depends(get_auth_service)):
    token = request.cookies.get(SESSION_COOKIE)
    if token:
        auth.close_session(token)
    response.delete_cookie(SESSION_COOKIE, httponly=True, samesite="strict")
    return {"status": "ok"}
