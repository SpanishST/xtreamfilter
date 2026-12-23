"""HTTP client service — managed httpx.AsyncClient with connection pooling."""
from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable
from typing import Optional

import httpx

logger = logging.getLogger(__name__)

# Headers to mimic a browser request
HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                  "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
    "Accept": "*/*",
    "Accept-Language": "en-US,en;q=0.9",
    "Connection": "keep-alive",
}
# For a single question to a source. It must look like the other calls: some
# panels hang up on what is not a browser or a player.
ONE_CALL_HEADERS = {**HEADERS, "Connection": "close"}


def network_problem(exc: Exception) -> str:
    """Why a call failed, in words. Several httpx errors have no text of their own."""
    if isinstance(exc, httpx.TimeoutException):
        return "the source did not answer in time"
    if isinstance(exc, (httpx.ReadError, httpx.RemoteProtocolError)):
        return "the source closed the connection without answering"
    return str(exc) or type(exc).__name__


class HttpClientService:
    """Manages a global httpx.AsyncClient with connection pooling."""

    def __init__(self):
        self._client: Optional[httpx.AsyncClient] = None

    async def get_client(self) -> httpx.AsyncClient:
        if self._client is None or self._client.is_closed:
            self._client = httpx.AsyncClient(
                headers=HEADERS,
                timeout=httpx.Timeout(connect=30.0, read=600.0, write=30.0, pool=30.0),
                limits=httpx.Limits(max_connections=100, max_keepalive_connections=20),
                follow_redirects=True,
            )
        return self._client

    async def close(self):
        if self._client is not None and not self._client.is_closed:
            await self._client.aclose()
            self._client = None
            logger.info("Global HTTP client closed")


async def save_body(response: httpx.Response, path: str, on_received: Callable[[int], None] | None = None) -> int:
    """Write a streamed answer to *path* as it arrives, and return its size.

    A slow disk only holds up a thread. ``on_received(bytes so far)`` is called along the way.
    """
    received, waiting = 0, bytearray()
    with open(path, "wb") as file:
        async for part in response.aiter_bytes():
            waiting += part
            received += len(part)
            if on_received is not None:
                on_received(received)
            if len(waiting) >= 1024 * 1024:
                await asyncio.to_thread(file.write, waiting)
                waiting = bytearray()
        await asyncio.to_thread(file.write, waiting)
    return received
