"""Gzip for text answers, without compressing video or holding up other requests."""
from __future__ import annotations

import asyncio
import gzip

from starlette.datastructures import Headers, MutableHeaders
from starlette.middleware.gzip import GZipMiddleware, GZipResponder
from starlette.types import Message, Receive, Scope, Send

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


class _TextResponder(GZipResponder):
    async def send_with_compression(self, message: Message) -> None:
        if message["type"] == "http.response.start":
            await super().send_with_compression(message)
            content_type = Headers(raw=message["headers"]).get("content-type", "")
            if not content_type.startswith(_COMPRESSIBLE):
                self.content_encoding_set = True  # passed on untouched
            return
        body = message.get("body", b"")
        if (
            message["type"] == "http.response.body"
            and not self.started
            and not self.content_encoding_set
            and not message.get("more_body", False)
            and len(body) > _LARGE_BODY
        ):
            message["body"] = await asyncio.to_thread(gzip.compress, body, _LEVEL)
            headers = MutableHeaders(raw=self.initial_message["headers"])
            headers.add_vary_header("Accept-Encoding")
            headers["Content-Encoding"] = self.content_encoding
            headers["Content-Length"] = str(len(message["body"]))
            self.content_encoding_set = True
        await super().send_with_compression(message)


class TextGZipMiddleware(GZipMiddleware):
    """:class:`GZipMiddleware` limited to text, with large bodies compressed in a thread."""

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] == "http" and "gzip" in Headers(scope=scope).get("Accept-Encoding", ""):
            await _TextResponder(self.app, self.minimum_size, compresslevel=_LEVEL)(scope, receive, send)
        else:
            await super().__call__(scope, receive, send)
