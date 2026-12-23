"""Gzip for text answers, without compressing video or holding up other requests.

Written on its own rather than on top of Starlette's middleware, whose inner
workings change between versions.
"""
from __future__ import annotations

import asyncio
import gzip
import zlib

from starlette.datastructures import Headers, MutableHeaders
from starlette.types import ASGIApp, Message, Receive, Scope, Send

_COMPRESSIBLE = (
    "text/",
    "application/json",
    "application/javascript",
    "application/manifest+json",
    "application/xml",
    "application/vnd.apple.mpegurl",
    "application/x-mpegurl",
    "audio/x-mpegurl",
    "image/svg+xml",
)
_LEVEL = 6
# Compressing more than this at once would hold up the event loop.
_LARGE_BODY = 64 * 1024


def _is_text(start: Message) -> bool:
    headers = Headers(raw=start["headers"])
    content_type = headers.get("content-type", "")
    return (
        content_type.startswith(_COMPRESSIBLE)
        and not content_type.startswith("text/event-stream")
        and "content-encoding" not in headers
        and start["status"] != 206  # a part of a file: its positions are those of the file as it is
    )


class _TextResponder:
    """Sends one answer, compressed when it is text of some length."""

    def __init__(self, send: Send, minimum_size: int):
        self._send = send
        self._minimum_size = minimum_size
        #: The headers, kept until the size of the text is known.
        self._start: Message | None = None
        self._stream: zlib._Compress | None = None

    async def __call__(self, message: Message) -> None:
        if message["type"] == "http.response.start" and _is_text(message):
            self._start = message
            return
        if message["type"] == "http.response.body":
            message = await self._compressed(message)
        if self._start is not None:
            start, self._start = self._start, None
            await self._send(start)
        await self._send(message)

    async def _compressed(self, message: Message) -> Message:
        body, more = message.get("body", b""), message.get("more_body", False)
        if self._start is not None and (more or len(body) >= self._minimum_size):
            headers = MutableHeaders(raw=self._start["headers"])
            headers["Content-Encoding"] = "gzip"
            if not more:
                if len(body) > _LARGE_BODY:
                    body = await asyncio.to_thread(gzip.compress, body, _LEVEL)
                else:
                    body = gzip.compress(body, _LEVEL)
                headers["Content-Length"] = str(len(body))
                return {**message, "body": body}
            del headers["Content-Length"]
            self._stream = zlib.compressobj(_LEVEL, zlib.DEFLATED, 16 + zlib.MAX_WBITS)
        if self._stream is None:
            return message
        # Each piece can be read as soon as it arrives.
        flush = zlib.Z_SYNC_FLUSH if more else zlib.Z_FINISH
        return {**message, "body": self._stream.compress(body) + self._stream.flush(flush)}


class TextGZipMiddleware:
    def __init__(self, app: ASGIApp, minimum_size: int = 500):
        self.app = app
        self.minimum_size = minimum_size

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        async def send_with_vary(message: Message) -> None:
            if message["type"] == "http.response.start":
                message.setdefault("headers", [])
                if _is_text(message):
                    MutableHeaders(raw=message["headers"]).add_vary_header("Accept-Encoding")
            await answer(message)

        accepted = "gzip" in Headers(scope=scope).get("Accept-Encoding", "")
        answer = _TextResponder(send, self.minimum_size) if accepted else send
        await self.app(scope, receive, send_with_vary)
