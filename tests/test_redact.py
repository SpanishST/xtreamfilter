"""Accounts and tokens never reach the logs."""

from __future__ import annotations

import asyncio
import io
import logging

import pytest

from app.database import DB_NAME, init_db
from app.redact import hide_secrets, hide_secrets_in_logs
from app.services.log_service import LogService


@pytest.mark.parametrize("text", [
    'HTTP Request: GET http://p.test/player_api.php?username=j-user&password=s3cret&action=get_live "HTTP/1.1 200 OK"',
    "GET http://p.test:8080/xmltv.php?password=s3cret&username=j-user",
    "Client error for url 'http://p.test/live/j-user/s3cret/12.ts'",
    "http://p.test/movie/j-user/s3cret/12.mkv", "http://p.test/j-user/s3cret/12",
    '127.0.0.1:5000 - "GET /merged/series/j-user/s3cret/12.mkv HTTP/1.1" 200',
    "http://j-user:s3cret@p.test/playlist.m3u",
    '{"username": "j-user", "password": "s3cret"}', "{'password': 's3cret'}",
    "https://api.telegram.org/bot123456:s3cret-j-user/sendMessage",
])
def test_secrets_are_hidden(text):
    hidden = hide_secrets(text)
    assert "s3cret" not in hidden and "j-user" not in hidden
    assert "***" in hidden


@pytest.mark.parametrize("text", [
    "Cache refreshed: 12 movies / 3 series / 4 channels",
    "GET http://p.test/player_api.php?action=get_live_streams",
    "Saved to /data/downloads/movies/Dune (2021)/Dune (2021).mkv",
    "Wrong username or password",
])
def test_the_rest_is_left_alone(text):
    assert hide_secrets(text) == text


def test_log_lines_and_tracebacks_are_covered():
    out = io.StringIO()
    handler = logging.StreamHandler(out)
    handler.setFormatter(logging.Formatter("%(name)s: %(message)s"))
    logger = logging.getLogger("tests.redact")
    logger.addHandler(handler)
    try:
        hide_secrets_in_logs()
        hide_secrets_in_logs()
        logger.warning("GET %s", "http://p.test/get.php?username=j-user&password=s3cret")
        try:
            raise ValueError("http://p.test/live/j-user/s3cret/12.ts")
        except ValueError:
            logger.exception("Failed")
    finally:
        logger.removeHandler(handler)
    text = out.getvalue()
    assert text.startswith("tests.redact: GET http://p.test/get.php?username=***&password=***")
    assert "ValueError" in text and "s3cret" not in text and "j-user" not in text


def test_activity_log_is_covered(tmp_path):
    path = str(tmp_path / DB_NAME)
    init_db(path)
    service = LogService(path, None)

    async def write():
        await service.log("cache", "error", "Failed: http://p.test/x?password=s3cret", {"url": "http://p.test/movie/j-user/s3cret/1.mkv"})
        return await service.get_logs()

    [entry] = asyncio.run(write())
    assert "s3cret" not in str(entry) and "Failed" in str(entry)
