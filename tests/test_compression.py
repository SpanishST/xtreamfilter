"""Text is compressed, the rest is passed on, and every answer is complete."""

from __future__ import annotations

import pytest
from fastapi import FastAPI, Request
from fastapi.responses import FileResponse, Response, StreamingResponse
from starlette.testclient import TestClient

from app.compression import TextGZipMiddleware


@pytest.fixture()
def client(tmp_path):
    (tmp_path / "font.bin").write_bytes(b"f" * 30_000)
    app = FastAPI()
    app.add_middleware(TextGZipMiddleware, minimum_size=1024)

    # As in app.main: it refuses a body that comes before its headers.
    @app.middleware("http")
    async def outer(request: Request, call_next):
        return await call_next(request)

    @app.get("/whole")
    def whole(kind: str, size: int):
        return Response(b"x" * size, headers={"content-type": kind})

    @app.get("/pieces")
    def pieces(kind: str):
        return StreamingResponse(iter([b"x" * 40_000] * 3), headers={"content-type": kind})

    @app.get("/file")
    def file(kind: str):
        return FileResponse(tmp_path / "font.bin", media_type=kind)

    return TestClient(app)


@pytest.mark.parametrize("size", [0, 10, 2_000, 200_000])
@pytest.mark.parametrize(
    ("kind", "text"),
    [
        ("application/json", True), ("text/html; charset=utf-8", True), ("application/xml", True),
        ("audio/x-mpegurl", True), ("application/octet-stream", False), ("font/woff2", False),
        ("video/mp2t", False), ("image/x-icon", False), ("", False),
    ],
)
def test_whole_answers(client, kind, text, size):
    answer = client.get("/whole", params={"kind": kind, "size": size}, headers={"Accept-Encoding": "gzip"})
    assert answer.status_code == 200 and answer.content == b"x" * size
    assert ("content-encoding" in answer.headers) == (text and size > 1024)
    assert ("vary" in answer.headers) == text
    assert int(answer.headers["content-length"]) <= size


@pytest.mark.parametrize("kind", ["application/json", "application/octet-stream", "video/mp2t", "text/event-stream"])
def test_answers_in_pieces(client, kind):
    answer = client.get("/pieces", params={"kind": kind}, headers={"Accept-Encoding": "gzip"})
    assert answer.status_code == 200 and answer.content == b"x" * 120_000
    assert ("content-encoding" in answer.headers) == (kind == "application/json")


@pytest.mark.parametrize("kind", ["application/octet-stream", "font/woff2", "text/css"])
def test_files_and_parts_of_files(client, kind):
    ask = {"Accept-Encoding": "gzip"}
    assert client.get("/file", params={"kind": kind}, headers=ask).content == b"f" * 30_000
    part = client.get("/file", params={"kind": kind}, headers={**ask, "Range": "bytes=0-9999"})
    assert part.status_code == 206 and part.content == b"f" * 10_000 and "content-encoding" not in part.headers


def test_nothing_is_compressed_unasked(client):
    answer = client.get("/whole", params={"kind": "application/json", "size": 200_000}, headers={"Accept-Encoding": "identity"})
    assert answer.content == b"x" * 200_000 and "content-encoding" not in answer.headers
    assert answer.headers["vary"] == "Accept-Encoding"
