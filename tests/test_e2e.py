"""End-to-end browser tests using Playwright.

These tests start the real FastAPI server (with a temp data dir) in a
background thread, connected to a small fake Xtream provider, then use
Playwright to exercise the UI the way a person does.
"""

from __future__ import annotations

import json
import os
import re
import threading
import time
from collections.abc import Callable
from pathlib import Path

import pytest
import uvicorn
from playwright.sync_api import Locator, Page, expect, sync_playwright

from tests.fake_xtream import PASSWORD, FakeXtream

pytestmark = pytest.mark.e2e


def _playwright_chromium_available() -> bool:
    """Avoid poisoning the test process when Playwright browsers are absent."""
    try:
        with sync_playwright() as playwright:
            executable = (
                Path(os.environ["PLAYWRIGHT_EXECUTABLE_PATH"])
                if os.environ.get("PLAYWRIGHT_EXECUTABLE_PATH")
                else Path(playwright.chromium.executable_path)
            )
            return executable.exists()
    except Exception:
        return False


if not _playwright_chromium_available():
    pytestmark = [
        pytest.mark.e2e,
        pytest.mark.skip(reason="Playwright Chromium is not installed; run 'playwright install chromium'"),
    ]


_SPA_INDEX = Path(__file__).resolve().parent.parent / "frontend" / "dist" / "index.html"
requires_spa = pytest.mark.skipif(
    not _SPA_INDEX.exists(),
    reason="frontend SPA not built; run 'npm --prefix frontend run build'",
)

DESKTOP = {"width": 1360, "height": 900}
PHONE = {"width": 390, "height": 844}


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


def _source(source_id: str, name: str, username: str, host: str, **extra) -> dict:
    empty = {kind: {"groups": [], "channels": []} for kind in ("live", "vod", "series")}
    return {
        "id": source_id,
        "name": name,
        "host": host,
        "username": username,
        "password": PASSWORD,
        "enabled": True,
        "prefix": "",
        "route": source_id,
        "max_connections": 1,
        "filters": empty,
        **extra,
    }


@pytest.fixture(scope="session")
def provider():
    with FakeXtream() as fake:
        yield fake


@pytest.fixture(scope="session")
def _server(tmp_path_factory, provider):
    """Start uvicorn in a daemon thread with a temp data dir."""
    data_dir = tmp_path_factory.mktemp("e2e_data")
    trex = _source("trex", "Trex 2", "trex", provider.url)
    trex["filters"]["vod"]["groups"] = [
        {"type": "exclude", "match": "contains", "value": "ADULTS", "case_sensitive": False}
    ]
    config = {
        "sources": [
            # Turned off, and first on purpose: it must not shift the others.
            _source("off", "Old account", "gone", provider.url, enabled=False),
            _source("strong", "Strong", "strong", provider.url, max_connections=2),
            _source("smarters", "Smarters", "smarters", provider.url),
            trex,
        ],
        "content_types": {"live": True, "vod": True, "series": True},
        "options": {
            "download_path": str(data_dir / "downloads"),
            "download_temp_path": str(data_dir / "tmp"),
        },
    }
    (data_dir / "downloads").mkdir()
    (data_dir / "config.json").write_text(json.dumps(config))

    os.environ["DATA_DIR"] = str(data_dir)

    # Force reimport with our DATA_DIR
    from app.main import app  # noqa: E402

    host, port = "127.0.0.1", 5199
    cfg = uvicorn.Config(app, host=host, port=port, log_level="warning")
    server = uvicorn.Server(cfg)

    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()

    # Wait for server
    import httpx

    base = f"http://{host}:{port}"
    for _ in range(40):
        try:
            r = httpx.get(f"{base}/health", timeout=2)
            if r.status_code == 200:
                break
        except Exception:
            time.sleep(0.25)
    else:
        pytest.fail("Server did not start in time")

    httpx.post(f"{base}/api/cache/refresh", timeout=10)
    _wait(lambda: httpx.get(f"{base}/api/cache/status", timeout=10).json()["counts"]["vod_streams"] > 100)

    yield base

    server.should_exit = True
    thread.join(timeout=5)


@pytest.fixture(scope="session")
def base_url(_server):
    return _server


@pytest.fixture(scope="session")
def browser_context_args(browser_context_args):
    return {**browser_context_args, "viewport": DESKTOP}


@pytest.fixture(autouse=True)
def _empty_cart(request, provider):
    """Every browser test starts with an empty cart and a healthy provider."""
    base = request.getfixturevalue("_server")
    provider.failing.clear()
    yield
    import httpx

    httpx.post(f"{base}/api/cart/cancel", timeout=10)
    _wait(lambda: not httpx.get(f"{base}/api/cart/status", timeout=10).json()["is_running"])
    httpx.post(f"{base}/api/cart/clear", json={"mode": "all"}, timeout=10)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _wait(check: Callable[[], object], seconds: float = 20) -> None:
    end = time.monotonic() + seconds
    while not check():
        # Plain sleeps are fine: nothing here waits for a browser event.
        if time.monotonic() > end:
            pytest.fail("Timed out")
        time.sleep(0.2)


def _get(page: Page, path: str) -> dict:
    return page.request.get(path).json()


def _open_browse(page: Page, kind: str) -> None:
    page.goto("/browse")
    page.get_by_role("button", name=kind, exact=True).click()


def _open_title(page: Page, kind: str, name: str) -> Locator:
    _open_browse(page, kind)
    page.get_by_text(name, exact=True).first.click()
    panel = page.get_by_role("dialog")
    expect(panel.get_by_role("heading", name=name)).to_be_visible()
    return panel


# ---------------------------------------------------------------------------
# Pages
# ---------------------------------------------------------------------------

PAGES = {
    "/": "Your catalogue is up to date",
    "/browse": "Browse",
    "/cart": "Your cart is empty",
    "/monitor": "Monitor",
    "/downloads": re.compile("download"),
    "/filters": "Filters",
    "/settings": "Settings",
    "/settings/downloads": "Download settings",
    "/settings/integrations": "Integrations",
    "/logs": "Logs",
    "/more": "More",
}


@requires_spa
@pytest.mark.parametrize("size", [DESKTOP, PHONE], ids=["desktop", "phone"])
def test_pages_load_cleanly(page: Page, size: dict):
    """Every page renders, without a script error and without scrolling sideways."""
    page.set_viewport_size(size)
    problems: list[str] = []
    page.on("pageerror", lambda error: problems.append(str(error)))
    page.on(
        "response",
        lambda r: problems.append(f"{r.status} {r.url}") if r.status >= 400 and "/posters/" not in r.url else None,
    )
    for path, heading in PAGES.items():
        page.goto(path)
        expect(page.get_by_role("heading", level=1, name=heading)).to_be_visible()
        page.wait_for_load_state("networkidle")
        extra = page.evaluate("() => document.documentElement.scrollWidth - window.innerWidth")
        assert extra <= 0, f"{path} is {extra}px too wide"
    assert problems == []


@requires_spa
def test_menu_moves_between_pages(page: Page):
    """Moving inside the app must work too, not only opening an address."""
    problems: list[str] = []
    page.on("pageerror", lambda error: problems.append(str(error)))
    page.goto("/")
    for name in ("Browse", "Cart", "Monitor", "Downloads", "Filters", "Settings", "Logs", "Overview"):
        page.get_by_role("navigation").get_by_role("link", name=name).click()
        expect(page.get_by_role("heading", level=1)).to_be_visible()
        assert problems == [], name
    page.go_back()
    expect(page.get_by_role("heading", level=1, name="Logs")).to_be_visible()


@requires_spa
def test_old_history_address_opens_downloads(page: Page):
    page.goto("/history")
    expect(page).to_have_url(re.compile("/downloads$"))


@requires_spa
def test_spa_asset_served(page: Page, base_url: str):
    """The SPA shell references hashed assets that the server actually serves."""
    page.goto("/logs")
    href = page.locator("link[rel='stylesheet']").first.get_attribute("href")
    assert href and href.startswith("/assets/")
    response = page.request.get(base_url + href)
    assert response.ok
    assert "text/css" in (response.headers.get("content-type") or "")


# ---------------------------------------------------------------------------
# Browse
# ---------------------------------------------------------------------------


@requires_spa
def test_browse_groups_copies_and_follows_filters(page: Page):
    _open_browse(page, "Movies")
    # 10 titles and 117 fillers: copies count once and the ADULTS group is hidden.
    expect(page.get_by_text("127 movies")).to_be_visible()
    page.get_by_role("switch", name="Follow my filters").click()
    expect(page.get_by_text("140 movies")).to_be_visible()


@requires_spa
def test_browse_keeps_a_group_with_pipes_after_a_reload(page: Page):
    _open_browse(page, "Movies")
    group = page.get_by_label("Group").first
    group.select_option(label="FR| 4K | DOLBY (5)")
    count = page.get_by_text(re.compile(r"^\d+ movies?$"))
    expect(count).to_have_text(re.compile("^[1-5] "))
    before = count.inner_text()
    page.reload()
    expect(count).to_have_text(before)


@requires_spa
@pytest.mark.parametrize(("query", "title"), [("salt", "The Salt Road"), ("tmdb:900001", "Winter Hives")])
def test_search(page: Page, query: str, title: str):
    _open_browse(page, "Movies")
    page.get_by_role("searchbox").fill(query)
    expect(page.get_by_text(title, exact=True)).to_be_visible()
    expect(page.get_by_text("Night Ferry", exact=True)).to_have_count(0)


@requires_spa
def test_add_several_titles_at_once(page: Page):
    _open_browse(page, "Movies")
    page.get_by_role("button", name="Select several").click()
    for name in ("Kilometre Zero", "Low Orbit"):
        page.get_by_text(name, exact=True).click()
    page.get_by_role("button", name="Review and add").click()
    page.get_by_role("dialog").get_by_role("button", name="Add 2 files").click()
    _wait(lambda: len(_get(page, "/api/cart")["items"]) == 2)


@requires_spa
def test_category_filled_by_rules(page: Page):
    page.goto("/browse")
    page.get_by_role("button", name="Edit categories").click()
    panel = page.get_by_role("dialog")
    panel.get_by_role("button", name="New category").click()
    panel.get_by_label("Name", exact=True).fill("Reels")
    panel.get_by_text("Automatically", exact=True).click()
    panel.get_by_role("button", name="Add a rule").click()
    panel.get_by_label("Rule 1, text").fill("Archive Reel 00")
    panel.get_by_role("button", name="Save").click()
    expect(panel.get_by_text("Automatic, 9 titles")).to_be_visible()
    # Deleting asks first, and the question replaces the other buttons.
    panel.get_by_role("button", name="Edit Reels").click()
    panel.get_by_role("button", name="Delete").click()
    expect(panel.get_by_role("button", name="Save")).to_be_hidden()
    panel.get_by_role("button", name=re.compile("^Delete")).click()
    _wait(lambda: "Reels" not in [c["name"] for c in _get(page, "/api/categories")["categories"]])


# ---------------------------------------------------------------------------
# Downloads
# ---------------------------------------------------------------------------


@requires_spa
def test_download_a_movie(page: Page):
    panel = _open_title(page, "Movies", "Orchard Line")
    expect(panel.get_by_text("Orchard Line (2026)/Orchard Line (2026).mkv")).to_be_visible()
    panel.get_by_role("button", name="Add to cart").click()
    expect(panel.get_by_role("button", name="In the cart")).to_be_disabled()
    panel.get_by_role("link", name="Open the cart").click()
    page.get_by_role("button", name="Start downloads").click()
    expect(page.get_by_role("heading", name="Finished")).to_be_visible(timeout=20_000)
    page.goto("/downloads")
    expect(page.get_by_text("Orchard Line (2026)")).to_be_visible()


@requires_spa
def test_a_refused_file_can_be_tried_again(page: Page, provider: FakeXtream):
    provider.failing["/1003.mkv"] = 403
    panel = _open_title(page, "Movies", "The Salt Road")
    panel.get_by_role("button", name="Add to cart").click()
    page.goto("/cart")
    page.get_by_role("button", name="Start downloads").click()
    expect(page.get_by_text("The source refused this file (error 403).")).to_be_visible(timeout=20_000)
    provider.failing.clear()
    page.get_by_role("button", name="Retry").click()
    page.get_by_role("button", name="Start downloads").click()
    expect(page.get_by_role("heading", name="Finished")).to_be_visible(timeout=20_000)


@requires_spa
def test_download_chosen_episodes(page: Page):
    panel = _open_title(page, "Series", "Station Nord")
    panel.get_by_label("Source").select_option(label="Strong, FR| SERIES")
    for title in ("Crevasse", "Thaw"):
        panel.get_by_text(title, exact=True).click()
    panel.get_by_role("button", name="Add 2 episodes").click()
    expect(panel.get_by_text("In the cart")).to_have_count(2)
    items = _get(page, "/api/cart")["items"]
    assert sorted((i["source_id"], i["season"], i["episode_num"]) for i in items) == [
        ("strong", "1", 2),
        ("strong", "1", 4),
    ]


# ---------------------------------------------------------------------------
# Player
# ---------------------------------------------------------------------------


@requires_spa
def test_player_uses_the_right_source(page: Page):
    """Player addresses count enabled sources only; one source here is off."""
    panel = _open_title(page, "Movies", "Low Orbit")
    with page.expect_request(re.compile("/api/player/stream/vod/")) as asked:
        panel.get_by_role("button", name="Play here").click()
    expected = [s["id"] for s in _get(page, "/api/sources")["sources"] if s["enabled"]].index("smarters")
    assert re.search(rf"/vod/{expected}/1005\b", asked.value.url)


# ---------------------------------------------------------------------------
# Monitor
# ---------------------------------------------------------------------------


@requires_spa
def test_monitor_a_series_then_stop(page: Page):
    panel = _open_title(page, "Series", "Breakwater")
    panel.get_by_role("button", name="Monitor series").click()
    page.get_by_role("button", name="Start monitoring").click()
    _wait(lambda: _get(page, "/api/monitor")["series"])
    page.goto("/monitor")
    expect(page.get_by_text("0 of 12 episodes downloaded")).to_be_visible()
    page.get_by_role("button", name="Edit Breakwater").click()
    panel = page.get_by_role("dialog")
    panel.get_by_role("button", name="Stop monitoring").click()
    expect(panel.get_by_role("button", name="Save changes")).to_be_hidden()
    panel.get_by_role("button", name="Stop monitoring").click()
    expect(page.get_by_text("No series yet")).to_be_visible()


@requires_spa
def test_wait_for_a_movie(page: Page):
    page.goto("/monitor")
    page.get_by_role("button", name="Movies", exact=True).click()
    page.get_by_role("button", name="Wait for a movie").first.click()
    panel = page.get_by_role("dialog")
    panel.get_by_label("Title or TMDB ID").fill("The Long Tide")
    expect(panel.get_by_text("Not in your catalogue yet, so it can be monitored.")).to_be_visible()
    panel.get_by_role("button", name="Start monitoring").click()
    expect(page.get_by_text("Watching", exact=True).last).to_be_visible()
    assert [m["movie_name"] for m in _get(page, "/api/monitor/movies")["movies"]] == ["The Long Tide"]
    page.get_by_role("button", name="Edit The Long Tide").click()
    panel.get_by_role("button", name="Stop monitoring").click()
    panel.get_by_role("button", name="Stop monitoring").click()
    expect(page.get_by_text("Not waiting for any movie")).to_be_visible()


# ---------------------------------------------------------------------------
# Filters, sources and settings
# ---------------------------------------------------------------------------


@requires_spa
def test_filter_rules_are_previewed_then_saved(page: Page):
    page.goto("/filters?source=trex&type=vod")
    expect(page.get_by_text("124 movies kept")).to_be_visible()
    page.get_by_label("Text", exact=True).fill("DOLBY")
    page.get_by_role("button", name="Add rule").click()
    expect(page.get_by_text("122 movies kept")).to_be_visible()
    # Nothing is stored before saving.
    rules = lambda: _get(page, "/api/sources/trex/filters")["filters"]["vod"]["groups"]  # noqa: E731
    assert [rule["value"] for rule in rules()] == ["ADULTS"]
    page.get_by_role("button", name="Save changes").click()
    expect(page.get_by_text("Unsaved changes")).to_have_count(0)
    assert [rule["value"] for rule in rules()] == ["ADULTS", "DOLBY"]
    page.get_by_role("button", name=re.compile("^Remove rule.*DOLBY")).click()
    page.get_by_role("button", name="Save changes").click()
    expect(page.get_by_text("Unsaved changes")).to_have_count(0)


@requires_spa
def test_source_connection_is_tested(page: Page, provider: FakeXtream):
    page.goto("/")
    page.get_by_role("button", name="Add source").click()
    panel = page.get_by_role("dialog")
    for label, value in {"Server address": provider.url, "Username": "strong", "Password": "wrong"}.items():
        panel.get_by_label(label).fill(value)
    panel.get_by_role("button", name="Test connection").click()
    expect(panel.get_by_text("Not connected")).to_be_visible()
    panel.get_by_label("Password").fill(PASSWORD)
    panel.get_by_role("button", name="Test connection").click()
    expect(panel.get_by_text("Connected", exact=True)).to_be_visible()


@requires_spa
def test_settings_are_kept(page: Page):
    page.goto("/settings")
    page.get_by_label("Automatic refresh").select_option(label="Every 6 hours")
    _wait(lambda: _get(page, "/api/options")["refresh_interval"] == 21_600)
    page.reload()
    expect(page.get_by_label("Automatic refresh").locator("option:checked")).to_have_text("Every 6 hours")

    page.goto("/settings/downloads")
    page.get_by_role("switch", name="Download at set times").click()
    # A schedule without any day would never download.
    expect(page.get_by_text("7 days a week")).to_be_visible()
    page.get_by_role("switch", name="Download at set times").click()
    _wait(lambda: not _get(page, "/api/options/download_schedule")["enabled"])


@requires_spa
def test_telegram_token_never_comes_back(page: Page):
    page.goto("/settings/integrations")
    page.get_by_label("Token").fill("123456:secret-token")
    page.get_by_label("Chat ID").fill("42")
    page.get_by_role("button", name="Save", exact=True).click()
    _wait(lambda: _get(page, "/api/config/telegram").get("chat_id") == "42")
    page.reload()
    expect(page.get_by_label("Token")).to_have_value("")
    assert "secret-token" not in page.request.get("/api/config/telegram").text()


# ---------------------------------------------------------------------------
# API through the running server
# ---------------------------------------------------------------------------


def test_health_json(page: Page):
    assert _get(page, "/health")["status"] == "ok"


def test_api_version(page: Page, base_url: str):
    """Version endpoint returns current version."""
    page.goto(base_url + "/api/version")
    content = page.text_content("body")
    assert content is not None
    data = json.loads(content)
    assert "current" in data


def test_add_source_via_api(page: Page, base_url: str):
    """Add a source through the API and verify it appears."""
    page.goto(base_url + "/")
    # Use page.evaluate to send a POST request
    result = page.evaluate("""async () => {
        const resp = await fetch('/api/sources', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({
                name: 'E2E Source',
                host: 'http://example.com',
                username: 'testuser',
                password: 'testpass'
            })
        });
        return await resp.json();
    }""")
    assert result["status"] == "ok"
    assert result["source"]["name"] == "E2E Source"
    assert page.request.delete(f"{base_url}/api/sources/{result['source']['id']}").ok


def test_filter_add_and_list(page: Page, base_url: str):
    """Add a filter rule via API and verify it's listed."""
    page.goto(base_url + "/")
    result = page.evaluate("""async () => {
        await fetch('/api/filters/add', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({
                content_type: 'live',
                filter_type: 'groups',
                rule: { type: 'include', match: 'contains', value: 'sports', case_sensitive: false }
            })
        });
        const resp = await fetch('/api/filters');
        return await resp.json();
    }""")
    assert len(result["live"]["groups"]) >= 1


def test_cache_status_api(page: Page, base_url: str):
    """Cache status returns counts structure."""
    page.goto(base_url + "/")
    result = page.evaluate("""async () => {
        const resp = await fetch('/api/cache/status');
        return await resp.json();
    }""")
    assert "counts" in result
    assert "sources" in result


def test_playlist_endpoint(page: Page, base_url: str):
    """Playlist endpoint returns M3U content."""
    # Use page.request.get instead of page.goto since .m3u triggers download
    response = page.request.get(base_url + "/playlist.m3u")
    assert response.ok
    assert "#EXTM3U" in response.text()


def test_setup_api_roundtrip(page: Page, base_url: str):
    """GET/PUT /api/setup replaces the legacy /save form endpoint."""
    page.goto(base_url + "/")
    result = page.evaluate("""async () => {
        const put = await fetch('/api/setup', {
            method: 'PUT',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({
                host: 'http://setup.example',
                username: 'setupuser',
                password: 'setuppass',
                content_types: { live: true, vod: false, series: true }
            })
        });
        const putBody = await put.json();
        const get = await fetch('/api/setup');
        return { putBody, getBody: await get.json() };
    }""")
    assert result["putBody"]["status"] == "ok"
    assert result["getBody"]["host"] == "http://setup.example"
    assert result["getBody"]["username"] == "setupuser"
    assert result["getBody"]["content_types"]["vod"] is False
