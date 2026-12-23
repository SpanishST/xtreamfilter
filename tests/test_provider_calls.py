"""Every call to a source looks like the others: some panels hang up on scripts."""

from __future__ import annotations

import asyncio
import json

import httpx
import pytest
from fastapi.testclient import TestClient

from tests.fake_xtream import PASSWORD, FakeXtream
from tests.test_routes import _build_app


@pytest.fixture()
def panel(tmp_path):
    with FakeXtream() as fake:
        source = {"id": "a", "name": "A", "host": fake.url, "username": "strong", "password": PASSWORD, "enabled": True,
                  "route": "a", "filters": {}}
        (tmp_path / "config.json").write_text(json.dumps({"sources": [source], "options": {}}))
        yield TestClient(_build_app(str(tmp_path))), source


def test_the_panel_hangs_up_on_a_script(panel):
    _client, source = panel
    with pytest.raises(httpx.HTTPError):
        httpx.get(f"{source['host']}/player_api.php")


def test_the_account_can_be_read(panel):
    client, source = panel
    info = client.get("/api/sources/a/info")
    assert (info.status_code, info.json().get("user_info", {}).get("status")) == (200, "Active")
    account = {key: source[key] for key in ("host", "username", "password")}
    assert client.post("/api/sources/test", json=account).status_code == 200
    provider = asyncio.run(client.app.state.xtream_service.get_provider_info(source))
    assert provider["allowed_output_formats"]


@pytest.mark.parametrize(
    ("error", "text"),
    [
        (httpx.ReadError(""), "Connection failed: the source closed the connection without answering"),
        (httpx.ReadTimeout(""), "Connection failed: the source did not answer in time"),
        (httpx.ConnectError("No such host"), "Connection failed: No such host"),
    ],
)
def test_a_failed_call_says_why(panel, monkeypatch, error, text):
    client, source = panel

    async def fail(*_args, **_options):
        raise error

    monkeypatch.setattr(httpx.AsyncClient, "get", fail)
    account = {key: source[key] for key in ("host", "username", "password")}
    for answer in (client.get("/api/sources/a/info"), client.post("/api/sources/test", json=account)):
        assert (answer.status_code, answer.json()["message"]) == (502, text)
