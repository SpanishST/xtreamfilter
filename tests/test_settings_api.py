"""Settings change only what is sent, and testing a folder leaves nothing behind."""

import pytest

from tests.test_routes import client, data_dir  # noqa: F401

THROTTLE = {
    "bandwidth_limit": 5000, "pause_interval": 30, "pause_duration": 5, "player_profile": "vlc", "burst_reconnect": 60,
}
MESSAGES = {"notify_file": True, "notify_queue": True, "clear_on_queue_complete": True}


@pytest.mark.parametrize(("path", "full", "change"), [
    ("download_throttle", THROTTLE, {"pause_interval": 0}),
    ("download_throttle", THROTTLE, {"player_profile": "tivimate"}),
    ("download_notifications", MESSAGES, {"notify_queue": False}),
])
def test_fields_left_out_keep_their_value(client, path, full, change):  # noqa: F811
    url = f"/api/options/{path}"
    assert client.post(url, json=full).status_code == 200
    answer = client.post(url, json=change).json()
    saved = client.get(url).json()
    assert {key: saved[key] for key in full} == {**full, **change}
    assert {key: answer[key] for key in full} == {**full, **change}


def test_downloads_look_like_a_player_until_told_otherwise(client):  # noqa: F811
    url = "/api/options/download_throttle"
    assert client.get(url).json() == {
        "bandwidth_limit": 0, "pause_interval": 10, "pause_duration": 1, "player_profile": "tivimate", "burst_reconnect": 20,
    }
    off = {"pause_interval": 0, "pause_duration": 0, "burst_reconnect": 0}
    client.post(url, json=off)
    saved = client.get(url).json()
    assert {key: saved[key] for key in off} == off


def test_wrong_numbers_change_nothing(client):  # noqa: F811
    client.post("/api/options/download_throttle", json=THROTTLE)
    bad = {"bandwidth_limit": 1, "pause_interval": "often"}
    assert client.post("/api/options/download_throttle", json=bad).status_code == 400
    assert client.get("/api/options/download_throttle").json() == THROTTLE


def test_setup_keeps_the_account_and_the_other_types(client):  # noqa: F811
    account = {"host": "http://setup.example", "username": "someone", "password": "secret"}
    client.put("/api/setup", json={**account, "content_types": {"live": False, "vod": True, "series": True}})
    client.put("/api/setup", json={"content_types": {"vod": False}})
    types = {"live": False, "vod": False, "series": True}
    shown = {"host": account["host"], "username": account["username"], "has_password": True}
    assert client.get("/api/setup").json() == {**shown, "content_types": types}
    assert client.app.state.config_service.config["xtream"]["password"] == "secret"


def test_one_hour_of_the_schedule_can_change_alone(client):  # noqa: F811
    url = "/api/options/download_schedule"
    client.post(url, json={"monday": {"start": "02:00"}})
    client.post(url, json={"monday": {"end": "05:00"}})
    client.post(url, json={"monday": {"enabled": True}})
    assert client.get(url).json()["monday"] == {"enabled": True, "start": "02:00", "end": "05:00"}


def test_empty_requests_do_not_reset_a_setting(client):  # noqa: F811
    client.post("/api/options/proxy", json={"enabled": False})
    client.post("/api/options/proxy", json={})
    assert client.get("/api/options/proxy").json()["proxy_enabled"] is False
    client.post("/api/options/refresh_interval", json={"refresh_interval": 7200})
    client.post("/api/options/refresh_interval", json={})
    assert client.get("/api/options/refresh_interval").json()["refresh_interval"] == 7200
    assert client.post("/api/options/download_path", json={}).status_code == 400
    assert client.post("/api/options/download_temp_path", json={}).status_code == 400


def test_testing_a_new_folder_leaves_nothing_behind(client, tmp_path):  # noqa: F811
    answer = client.post("/api/options/test_path", json={"path": str(tmp_path / "typo" / "movies")}).json()
    assert answer["writable"] is True and answer["exists"] is False
    assert not (tmp_path / "typo").exists()
    (tmp_path / "films").mkdir()
    assert client.post("/api/options/test_path", json={"path": str(tmp_path / "films")}).json()["exists"] is True
    assert (tmp_path / "films").is_dir() and not list((tmp_path / "films").iterdir())
    (tmp_path / "file").write_text("x")
    assert client.post("/api/options/test_path", json={"path": str(tmp_path / "file")}).status_code == 400
