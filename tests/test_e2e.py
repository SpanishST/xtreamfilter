"""End-to-end browser tests using Playwright.

These tests start the real FastAPI server (with a temp data dir) in a
background thread, connected to a small fake Xtream provider, then use
Playwright to exercise the UI the way a person does.
"""

from __future__ import annotations

import errno
import json
import os
import re
import threading
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path

import httpx
import pytest
import uvicorn
from playwright.sync_api import Browser, Locator, Page, expect, sync_playwright

from tests import fake_tmdb
from tests.account import ACCOUNT, sign_up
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
    from app.services.tmdb_service import TmdbService  # noqa: E402

    TmdbService.URL = f"{provider.url}/3"
    host, port = "127.0.0.1", int(os.environ.get("E2E_PORT", "5199"))
    cfg = uvicorn.Config(app, host=host, port=port, log_level="warning")
    server = uvicorn.Server(cfg)

    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()

    # Wait for server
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

    with httpx.Client(base_url=base, timeout=10) as api:
        sign_up(api)
        api.post("/api/cache/refresh")
        # Until its end, there is nothing older to show, and another refresh is refused.
        _wait(lambda: api.get("/api/cache/status").json()["titles"]["vod_streams"] > 100)
        _wait(lambda: not api.get("/api/cache/status").json()["refresh_in_progress"])
        yield api

    server.should_exit = True
    thread.join(timeout=5)


@pytest.fixture(scope="session")
def base_url(_server):
    return str(_server.base_url).rstrip("/")


@pytest.fixture(scope="session")
def signed_in(_server) -> dict:
    """What a browser keeps once signed in."""
    cookies = [
        {"name": cookie.name, "value": cookie.value, "domain": "127.0.0.1", "path": "/", "expires": cookie.expires,
         "httpOnly": True, "secure": False, "sameSite": "Strict"}
        for cookie in _server.cookies.jar
    ]
    return {"cookies": cookies, "origins": []}


@pytest.fixture(scope="session")
def browser_context_args(browser_context_args, signed_in):
    # The interface speaks the language of the browser.
    return {**browser_context_args, "viewport": DESKTOP, "storage_state": signed_in, "locale": "en-US"}


@pytest.fixture(autouse=True)
def _empty_cart(request, provider):
    """Every browser test starts with an empty cart and a healthy provider."""
    api = request.getfixturevalue("_server")
    provider.failing.clear()
    yield
    provider.stalled.clear()
    # Cancelling moves on to the next file: empty the queue first.
    api.post("/api/cart/clear", json={"mode": "all"})
    api.post("/api/cart/cancel")
    _wait(lambda: not api.get("/api/cart/status").json()["is_running"])
    api.post("/api/cart/clear", json={"mode": "all"})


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


@contextmanager
def _downloads_held(page: Page) -> Iterator[None]:
    """Files stay in the cart. An empty queue cannot be paused, so close its hours."""
    before = _get(page, "/api/options/download_schedule")
    closed = {day: {"enabled": False} for day in before if day != "enabled"}
    assert page.request.post("/api/options/download_schedule", data={"enabled": True, **closed}).ok
    assert not _get(page, "/api/cart/status")["in_download_window"]
    try:
        yield
    finally:
        page.request.post("/api/options/download_schedule", data=before)


def _watch_requests(page: Page) -> Callable[[], None]:
    """Gives what waits for the end of the requests. "networkidle" never comes: the live stream stays open."""
    pending = set()
    page.on("request", lambda request: None if request.url.endswith("/api/events") else pending.add(request))
    page.on("requestfinished", lambda request: pending.discard(request))
    page.on("requestfailed", lambda request: pending.discard(request))

    def settle() -> None:
        quiet = 0
        for _ in range(300):
            page.wait_for_timeout(100)
            quiet = 0 if pending else quiet + 1
            if quiet == 5:
                return
        pytest.fail(f"Still loading: {[request.url for request in pending]}")

    return settle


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
# Account
# ---------------------------------------------------------------------------


@requires_spa
@pytest.mark.parametrize("size", [DESKTOP, PHONE], ids=["desktop", "phone"])
def test_first_visit_creates_the_account(page: Page, size: dict):
    """The server has its account already: only its answers are those of a new installation."""
    sent = []
    page.set_viewport_size(size)
    page.route("**/api/auth", lambda route: route.fulfill(json={"account": False, "email": None}))
    page.route("**/api/auth/setup", lambda route: (
        sent.append(route.request.post_data_json),
        route.fulfill(json={"account": True, "email": ACCOUNT["email"]}),
    ))
    page.goto("/cart")
    expect(page.get_by_role("heading", name="Create your account")).to_be_visible()
    page.get_by_label("Email").fill(ACCOUNT["email"])
    page.get_by_label("Password", exact=True).fill("short")
    page.get_by_label("Password again").fill("short")
    page.get_by_role("button", name="Create account").click()
    expect(page.get_by_role("alert")).to_have_text("Use at least 8 characters.")
    page.get_by_label("Password", exact=True).fill(ACCOUNT["password"])
    page.get_by_role("button", name="Create account").click()
    expect(page.get_by_role("alert")).to_have_text("The two passwords are different.")
    assert sent == []
    page.get_by_label("Password again").fill(ACCOUNT["password"])
    page.get_by_role("button", name="Create account").click()
    expect(page.get_by_text("Your cart is empty")).to_be_visible()  # the page asked for first
    assert sent == [ACCOUNT]


@requires_spa
def test_an_account_created_meanwhile_asks_to_sign_in(browser: Browser, base_url: str):
    context = browser.new_context(base_url=base_url, locale="en-US")
    page = context.new_page()
    page.route("**/api/auth", lambda route: route.fulfill(json={"account": False, "email": None}), times=1)
    page.goto("/")
    page.get_by_label("Email").fill("you@example.com")
    page.get_by_label("Password", exact=True).fill("long enough")
    page.get_by_label("Password again").fill("long enough")
    page.get_by_role("button", name="Create account").click()
    expect(page.get_by_role("heading", name="Sign in")).to_be_visible()
    context.close()


@requires_spa
def test_sign_in_out_and_lose_the_session(browser: Browser, base_url: str):
    context = browser.new_context(base_url=base_url, viewport=DESKTOP, locale="en-US")
    page = context.new_page()
    asked = []
    page.on("request", lambda request: asked.append(request.url.removeprefix(base_url)))

    def sign_in(password: str) -> None:
        page.get_by_label("Email").fill(ACCOUNT["email"])
        page.get_by_label("Password").fill(password)
        page.get_by_role("button", name="Sign in").click()

    page.goto("/settings")
    sign_in("wrong horse")
    expect(page.get_by_role("alert")).to_have_text("Wrong email or password")
    assert {url for url in asked if url.startswith("/api/")} == {"/api/auth", "/api/auth/login"}
    sign_in(ACCOUNT["password"])
    expect(page.get_by_text(ACCOUNT["email"])).to_be_visible()
    page.get_by_role("button", name="Sign out").click()
    expect(page.get_by_role("heading", name="Sign in")).to_be_visible()
    page.reload()
    sign_in(ACCOUNT["password"])
    expect(page.get_by_role("heading", name="Settings")).to_be_visible()
    # The session ends on the server while the page is open.
    context.clear_cookies()
    page.get_by_role("link", name="Downloads", exact=True).click()
    expect(page.get_by_role("heading", name="Sign in")).to_be_visible()
    sign_in(ACCOUNT["password"])
    expect(page.get_by_role("heading", name=PAGES["/downloads"])).to_be_visible()
    context.close()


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
    settle = _watch_requests(page)
    problems: list[str] = []
    page.on("pageerror", lambda error: problems.append(str(error)))
    page.on(
        "response",
        lambda r: problems.append(f"{r.status} {r.url}") if r.status >= 400 and "/posters/" not in r.url else None,
    )
    for path, heading in PAGES.items():
        page.goto(path)
        expect(page.get_by_role("heading", level=1, name=heading)).to_be_visible()
        settle()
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
@pytest.mark.parametrize("size", [DESKTOP, PHONE], ids=["desktop", "phone"])
def test_logs_tell_what_was_just_done(page: Page, size: dict):
    page.set_viewport_size(size)
    name = f"Evening {size['width']}"
    created = page.request.post("/api/categories", data={"name": name, "content_types": ["vod"]}).json()
    page.request.delete(f"/api/categories/{created['category']['id']}")
    page.goto("/logs")
    line = page.get_by_role("button").filter(has_text=f"Category created: {name}")
    areas = page.get_by_role("group", name="Area")
    expect(areas.get_by_role("button", name="All", exact=True)).to_have_attribute("aria-pressed", "true")
    expect(line).to_contain_text("Settings")
    line.click()
    expect(page.get_by_text("manual", exact=True)).to_be_visible()
    areas.get_by_role("button", name="Settings").click()
    expect(line).to_be_visible()
    areas.get_by_role("button", name="System").click()
    expect(page.get_by_text(re.compile(r"XtreamFilter .* started"))).to_be_visible()
    expect(line).to_have_count(0)


@requires_spa
@pytest.mark.parametrize(("size", "path"), [(DESKTOP, "/"), (PHONE, "/more")], ids=["desktop", "phone"])
def test_support_link_calls_nobody_before_the_click(page: Page, size: dict, path: str):
    page.set_viewport_size(size)
    settle = _watch_requests(page)
    called: list[str] = []
    page.on("request", lambda request: called.append(request.url))
    page.goto(path)
    link = page.get_by_role("link", name="Buy me a coffee").locator("visible=true")
    expect(link).to_have_attribute("href", "https://buymeacoffee.com/spanishst")
    expect(link).to_have_attribute("target", "_blank")
    settle()
    assert not [url for url in called if "buymeacoffee" in url]


@requires_spa
def test_light_mode_is_kept(page: Page):
    def background() -> int:
        return page.evaluate("() => Number(getComputedStyle(document.body).backgroundColor.match(/\\d+/)[0])")

    problems: list[str] = []
    page.on("console", lambda message: problems.append(message.text) if message.type == "error" else None)
    page.goto("/")
    assert background() < 50
    page.get_by_role("button", name="Light mode").click()
    assert background() > 200
    # Before the app starts: the page must not flash dark.
    page.route("**/assets/*.js", lambda route: route.abort())
    page.reload(wait_until="domcontentloaded")
    assert background() > 200
    page.unroute("**/assets/*.js")
    problems.clear()
    page.reload()
    # Another tab follows, and the player stays dark.
    other = page.context.new_page()
    other.goto("/browse")
    other.get_by_text("Night Ferry", exact=True).first.click()
    other.get_by_role("button", name="Play here").click()
    colour = other.get_by_role("dialog", name=re.compile("Night Ferry")).last.evaluate("(node) => getComputedStyle(node).color")
    assert colour == "rgb(243, 241, 246)"
    page.set_viewport_size(PHONE)
    page.goto("/more")
    page.get_by_role("button", name="Dark mode").click()
    assert background() < 50
    other.wait_for_function("() => document.documentElement.className === 'dark'")
    assert problems == []


def _texts(language: str) -> dict:
    path = Path(__file__).resolve().parent.parent / "frontend" / "src" / "i18n" / f"{language}.json"
    return json.loads(path.read_text(encoding="utf-8"))


@requires_spa
@pytest.mark.parametrize("language", ["fr", "es", "gl", "de", "it", "pt"])
def test_a_language_fits_every_page(page: Page, language: str):
    """Longer words must not push a page sideways, nor out of the bar at the bottom of a phone."""
    texts = _texts(language)
    problems: list[str] = []
    page.on("pageerror", lambda error: problems.append(str(error)))
    page.add_init_script(f"localStorage.setItem('language', '{language}')")
    page.set_viewport_size(PHONE)
    for path, heading in PAGES.items():
        page.goto(path)
        if isinstance(heading, str):
            expect(page.get_by_role("heading", level=1, name=texts[heading])).to_be_visible()
        for size in (PHONE, DESKTOP):
            page.set_viewport_size(size)
            extra = page.evaluate("() => document.documentElement.scrollWidth - window.innerWidth")
            assert extra <= 0, f"{path} is {extra}px too wide"
        page.set_viewport_size(PHONE)
        cut = page.evaluate(
            "() => [...document.querySelectorAll('nav a, nav a *')]"
            ".filter((node) => node.scrollWidth > node.clientWidth + 1 && node.clientWidth > 0).map((node) => node.textContent)"
        )
        assert cut == [], path
    assert page.evaluate("() => document.documentElement.lang") == language
    assert problems == []


@requires_spa
@pytest.mark.parametrize(
    ("locale", "text"),
    [("fr-CA", "E-mail ou mot de passe incorrect"), ("pt-BR", "E-mail ou palavra-passe errados"), ("pl-PL", "Wrong email or password")],
)
def test_the_first_visit_speaks_the_language_of_the_browser(browser: Browser, base_url: str, locale: str, text: str):
    """What the server answers is translated too. A language that is not offered gives English."""
    context = browser.new_context(base_url=base_url, locale=locale)
    page = context.new_page()
    page.goto("/")
    page.locator("input[type=email]").fill(ACCOUNT["email"])
    page.locator("input[type=password]").fill("wrong horse")
    page.locator("button[type=submit]").click()
    expect(page.get_by_role("alert")).to_have_text(text)
    context.close()


@requires_spa
def test_another_language_is_chosen_and_kept(page: Page):
    page.goto("/")
    other = page.context.new_page()
    other.goto("/settings")
    page.get_by_role("button", name="Language: English").click()
    page.get_by_role("menuitemradio", name="Galego").click()
    expect(page.get_by_role("heading", level=1, name=_texts("gl")["Your catalogue is up to date"])).to_be_visible()
    # Browsers have no Galician dates: the app writes them itself.
    expect(page.get_by_text(re.compile(r"\d+ (xan|feb|mar|abr|maio|xuño|xul|ago|set|out|nov|dec)\.? 20\d\d")).first).to_be_visible()
    expect(other.get_by_role("heading", level=1, name="Axustes")).to_be_visible()
    page.reload()
    page.get_by_role("button", name="Idioma: Galego").click()
    page.get_by_role("menuitemradio", name="English").click()
    expect(page.get_by_role("heading", level=1, name="Your catalogue is up to date")).to_be_visible()


@requires_spa
def test_texts_that_cannot_be_fetched_leave_the_language_as_it_is(page: Page):
    page.route(re.compile(r"/assets/de-.*\.js"), lambda route: route.abort())
    page.goto("/settings")
    page.get_by_role("button", name="Language: English").click()
    page.get_by_role("menuitemradio", name="Deutsch").click()
    expect(page.get_by_text("Something went wrong. Try again.")).to_be_visible()
    expect(page.get_by_role("heading", level=1, name="Settings")).to_be_visible()
    assert page.evaluate("() => localStorage.getItem('language')") is None


def _add_low_orbit(page: Page) -> None:
    item = {"content_type": "vod", "source_id": "strong", "stream_id": "1", "name": "Low Orbit"}
    assert page.request.post("/api/cart", data=item).ok


@requires_spa
@pytest.mark.parametrize("size", [DESKTOP, PHONE], ids=["desktop", "phone"])
def test_the_copy_into_the_library_has_its_own_progress(page: Page, provider: FakeXtream, monkeypatch, size: dict):
    """The library is on another disk, which writes one more megabyte each time the test releases it."""
    from app.services import cart_service

    written = threading.Semaphore(0)

    def rename(*_args):
        raise OSError(errno.EXDEV, "Invalid cross-device link")

    monkeypatch.setattr(cart_service.os, "rename", rename)
    monkeypatch.setattr(cart_service, "_COPY_SYNC_BYTES", 1024 * 1024)
    monkeypatch.setattr(cart_service, "_write_to_disk", lambda _fd: written.acquire(timeout=30))
    monkeypatch.setattr(provider, "file_size", 4 * 1024 * 1024)
    page.set_viewport_size(size)
    page.goto("/cart")
    _add_low_orbit(page)
    bar = page.get_by_role("progressbar", name="Copy of Low Orbit")
    try:
        expect(bar).to_have_attribute("aria-valuenow", "0", timeout=15_000)
        expect(page.get_by_text("Downloaded. Now copying it into its folder.")).to_be_visible()
        written.release(2)
        expect(bar).to_have_attribute("aria-valuenow", "50")
        expect(page.get_by_text(re.compile(r"[\d.]+ MB of [\d.]+ MB at .+/s"))).to_be_visible()
        assert page.evaluate("document.documentElement.scrollWidth <= innerWidth")
        if shots := os.environ.get("E2E_SHOTS"):
            page.wait_for_timeout(800)
            page.screenshot(path=f"{shots}/copy-{size['width']}.png")
        with page.expect_response("**/api/cart/cancel"):
            page.get_by_role("button", name="Cancel").click()
        written.release(1)
        expect(page.get_by_text("You cancelled this download.")).to_be_visible()
        expect(bar).to_have_count(0)
    finally:
        written.release(100)


@requires_spa
def test_pages_follow_the_server_without_asking(page: Page):
    asked: list[str] = []
    with _downloads_held(page):
        page.goto("/cart")
        expect(page.get_by_role("heading", level=1, name="Your cart is empty")).to_be_visible()
        page.wait_for_timeout(1500)
        page.on("request", lambda request: asked.append(request.url))
        page.wait_for_timeout(5000)
        assert asked == []
        # Done elsewhere: another tab, the Telegram bot, the monitoring.
        _add_low_orbit(page)
        expect(page.get_by_role("heading", level=1, name="1 file waiting")).to_be_visible(timeout=4_000)
        expect(page.get_by_text("Low Orbit").first).to_be_visible()
        expect(page.get_by_label("1 waiting").first).to_be_visible()


@requires_spa
def test_long_tasks_are_followed_to_their_end(page: Page):
    """Their progress is sent by the server: the page asks once they are over, not all along."""
    asked: list[str] = []
    page.on("request", lambda request: asked.append(request.url) if "/status" in request.url else None)
    page.goto("/")
    expect(page.get_by_role("heading", level=1, name="Your catalogue is up to date")).to_be_visible()
    page.get_by_role("button", name="Refresh now").last.click()
    expect(page.get_by_role("heading", level=1, name="Refreshing your catalogue")).to_be_visible()
    # Before the 30 seconds after which the page gives up waiting.
    expect(page.get_by_role("heading", level=1, name="Your catalogue is up to date")).to_be_visible(timeout=20_000)
    expect(page.get_by_text(re.compile("Refreshed just now"))).to_be_visible()
    page.goto("/settings")
    page.get_by_role("button", name="Optimise").click()
    expect(page.get_by_text(re.compile("Last run went from"))).to_be_visible(timeout=20_000)
    assert len([url for url in asked if "cleanup" in url]) <= 4
    assert len([url for url in asked if "cache" in url]) <= 8


@requires_spa
@pytest.mark.parametrize("size", [DESKTOP, PHONE], ids=["desktop", "phone"])
def test_a_refresh_shows_that_it_moves(page: Page, provider: FakeXtream, size: dict):
    page.set_viewport_size(size)
    page.goto("/")
    expect(page.get_by_role("heading", level=1, name="Your catalogue is up to date")).to_be_visible()
    provider.list_seconds, provider.guide_seconds = 1.5, 3
    try:
        page.get_by_role("button", name="Refresh now").locator("visible=true").click()
        section = page.get_by_role("region", name="Refresh progress")
        expect(section.locator(".animate-spin").first).to_be_visible()
        expect(section.get_by_text("Fetching your sources")).to_be_visible(timeout=10_000)
        for name in ("Strong", "Smarters", "Trex 2"):
            expect(section.get_by_role("listitem").filter(has_text=name)).to_be_visible()
        expect(section.get_by_text(re.compile("^Receiving .*B$")).first).to_be_visible(timeout=10_000)
        assert page.evaluate("() => document.documentElement.scrollWidth - window.innerWidth") <= 0
        bar = section.get_by_role("progressbar")
        seen = set()
        while len(seen) < 5:
            seen.add(bar.get_attribute("aria-valuenow"))
            page.wait_for_timeout(300)
            assert bar.is_visible(), f"Only moved through {seen}"
        provider.list_seconds = 0
        expect(page.get_by_role("heading", level=1, name="Updating your TV guide")).to_be_visible(timeout=25_000)
        expect(section.get_by_text(re.compile("^Receiving the guide, .*B$")).first).to_be_visible()
    finally:
        provider.list_seconds = provider.guide_seconds = 0
    expect(page.get_by_role("heading", level=1, name="Your catalogue is up to date")).to_be_visible(timeout=25_000)


@requires_spa
def test_a_hidden_page_catches_up_when_it_comes_back(page: Page):
    def hide(hidden: bool) -> None:
        page.evaluate(
            """(hidden) => {
                Object.defineProperty(document, "hidden", { configurable: true, get: () => hidden });
                document.dispatchEvent(new Event("visibilitychange"));
            }""",
            hidden,
        )

    with _downloads_held(page):
        page.goto("/cart")
        expect(page.get_by_role("heading", level=1, name="Your cart is empty")).to_be_visible()
        page.wait_for_timeout(1500)
        hide(True)
        _add_low_orbit(page)
        page.wait_for_timeout(2500)
        expect(page.get_by_role("heading", level=1, name="Your cart is empty")).to_be_visible()
        hide(False)
        expect(page.get_by_role("heading", level=1, name="1 file waiting")).to_be_visible(timeout=4_000)
        expect(page.get_by_text("Low Orbit").first).to_be_visible()


@requires_spa
def test_a_page_without_the_live_stream_still_follows(page: Page):
    """Some proxies refuse it: the page asks for its data now and then."""
    page.clock.install()
    page.route("**/api/events", lambda route: route.fulfill(status=502))
    with _downloads_held(page):
        page.goto("/cart")
        expect(page.get_by_role("heading", level=1, name="Your cart is empty")).to_be_visible()
        _add_low_orbit(page)
        page.clock.run_for(31_000)
        expect(page.get_by_role("heading", level=1, name="1 file waiting")).to_be_visible()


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
    menu = page.get_by_label("Group").first
    adults = menu.locator("option", has_text="ADULTS")
    expect(adults).to_have_count(0)
    page.get_by_role("switch", name="Apply source filters").click()
    expect(page.get_by_text("140 movies")).to_be_visible()
    expect(adults).to_have_count(1)


@requires_spa
def test_browse_keeps_a_group_with_pipes_after_a_reload(page: Page):
    _open_browse(page, "Movies")
    group = page.get_by_label("Group").first
    group.select_option(label="FR| 4K | DOLBY (3)")
    count = page.get_by_text(re.compile(r"^\d+ movies?$"))
    expect(count).to_have_text("3 movies")
    page.reload()
    expect(count).to_have_text("3 movies")


@requires_spa
@pytest.mark.parametrize(
    ("query", "title"),
    [
        ("salt", "The Salt Road"),
        ("tmdb:900001", "Winter Hives"),
        ("kilom", "Kilometre Zero"),
        ("saltroad", "The Salt Road"),
        ("ardo", "Toits d'Ardoise"),
    ],
)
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


@requires_spa
@pytest.mark.parametrize(("filling", "busy"), [("Automatically", "Finding titles"), ("By hand", "Saving")])
def test_a_new_category_is_there_when_the_wait_ends(page: Page, filling: str, busy: str):
    """Counting titles is slow on a large catalogue: the wait shows, and ends with the category in Browse."""
    page.add_init_script("""const real = window.fetch; window.fetch = async (...args) => {
        const answer = await real(...args);
        const slow = window.slow && String(args[0]).includes('/api/categories/summary');
        if (slow) await new Promise((done) => setTimeout(done, 1500));
        return answer; }""")
    page.goto("/browse")
    page.get_by_role("button", name="Edit categories").click()
    panel = page.get_by_role("dialog")
    panel.get_by_role("button", name="New category").click()
    panel.get_by_label("Name", exact=True).fill("Slow reels")
    panel.get_by_text(filling, exact=True).click()
    if filling == "Automatically":
        panel.get_by_role("button", name="Add a rule").click()
        panel.get_by_label("Rule 1, text").fill("Archive Reel 00")
    page.evaluate("window.slow = true")
    panel.get_by_role("button", name="Save").click()
    expect(panel.get_by_role("button", name=busy)).to_be_disabled()
    expect(panel.get_by_role("button", name="Edit Slow reels")).to_be_visible()
    # At once: the page behind must not need a reload, nor more time.
    chips = page.locator("[aria-label='Your categories'] button")
    assert any(text.startswith("Slow reels") for text in chips.all_inner_texts())
    # A deleted one leaves both lists without waiting for the counts.
    panel.get_by_role("button", name="Edit Slow reels").click()
    panel.get_by_role("button", name="Delete").click()
    panel.get_by_role("button", name=re.compile("^Delete")).click()
    expect(panel.get_by_role("button", name="New category")).to_be_visible()
    assert not any(text.startswith("Slow reels") for text in chips.all_inner_texts())


@requires_spa
def test_search_and_source_narrow_a_category(page: Page):
    rule = {"match": "contains", "value": "a", "case_sensitive": False}
    body = {"name": "With an a", "mode": "automatic", "content_types": ["vod"], "patterns": [rule]}
    made = page.request.post("/api/categories", data=body).json()["category"]
    page.goto("/browse")
    page.get_by_role("button", name=re.compile("^With an a")).click()
    count = page.get_by_text(re.compile(r"^\d+ movies?$"))
    expect(count).to_have_text(re.compile(r"^\d{3} "))
    page.get_by_label("Search the catalogue").fill("salt")
    expect(count).to_have_text("1 movie")
    page.get_by_label("Search the catalogue").fill("")
    expect(count).to_have_text(re.compile(r"^\d{3} "))
    page.get_by_label("Source", exact=True).select_option(label="Strong")
    expect(count).to_have_text(re.compile(r"^\d{1,2} "))
    page.request.delete(f"/api/categories/{made['id']}")


# ---------------------------------------------------------------------------
# Downloads
# ---------------------------------------------------------------------------


@requires_spa
def test_a_movie_tells_its_story(page: Page):
    panel = _open_title(page, "Movies", "Orchard Line")
    story = panel.get_by_role("region", name="Details")
    expect(story.get_by_text("Three sisters keep an orchard alive")).to_be_visible()
    for fact in ("Drama, Family", "1 h 45 min", "Marek Dunn", "Ilse Brandt, Pavel Orsa, June Okafor"):
        expect(story.get_by_text(fact, exact=True)).to_be_visible()
    trailer = panel.get_by_role("link", name="Trailer")
    expect(trailer).to_have_attribute("href", "https://www.youtube.com/watch?v=orchardLine")
    expect(panel.locator("header img[src*='orchard-wide']")).to_have_count(1)
    # Nothing is said of a movie that nobody describes.
    settled = _watch_requests(page)
    _open_title(page, "Movies", "Winter Hives")
    settled()
    expect(panel.get_by_role("region", name="Details")).to_have_count(0)
    expect(panel.get_by_role("link", name="Trailer")).to_have_count(0)
    expect(panel.get_by_role("button", name="Add to cart")).to_be_enabled()


@requires_spa
def test_a_movie_can_be_added_before_its_story_comes(page: Page):
    page.route("**/api/title-details?**", lambda route: None)
    panel = _open_title(page, "Movies", "Winter Hives")
    expect(panel.get_by_role("status", name="Loading the details")).to_be_visible()
    expect(panel.get_by_role("button", name="Add to cart")).to_be_enabled()


@requires_spa
def test_an_episode_unfolds_its_story(page: Page):
    panel = _open_title(page, "Series", "Iron Coast")
    expect(panel.get_by_text("A harbour town finds a ship")).to_be_visible()
    more = panel.get_by_role("button", name="About episode 2, Crevasse")
    more.click()
    expect(panel.get_by_text("The story of episode 2.")).to_be_visible()
    expect(panel.get_by_text("7 Oct 2022, 52 min")).to_be_visible()
    expect(panel.get_by_role("checkbox", checked=True)).to_have_count(0)
    more.click()
    expect(panel.get_by_text("The story of episode 2.")).to_have_count(0)
    # The source tells nothing of the third one.
    expect(panel.get_by_role("button", name=re.compile("^About episode"))).to_have_count(2)


@requires_spa
def test_tmdb_tells_more_with_a_key(page: Page):
    page.route("https://image.tmdb.org/**", lambda route: route.abort())
    page.goto("/settings")
    page.get_by_role("link", name="Set up TMDB").click()
    switch = page.get_by_role("switch", name="Use TMDB")
    page.get_by_label("API key").fill("wrong")
    expect(switch).to_be_checked()
    page.get_by_role("button", name="Test connection").click()
    expect(page.get_by_text("TMDB rejected the API key")).to_be_visible()
    page.get_by_label("API key").fill(fake_tmdb.KEY)
    page.get_by_role("button", name="Test connection").click()
    expect(page.get_by_text("Connected to TMDB. Not saved yet.")).to_be_visible()
    page.get_by_role("button", name="Save", exact=True).click()
    try:
        expect(page.get_by_text("Saved", exact=True)).to_be_visible()
        expect(page.get_by_label("API key")).to_have_value("")
        expect(switch).to_be_checked()
        assert fake_tmdb.KEY not in page.request.get("/api/config/tmdb").text()

        panel = _open_title(page, "Movies", "The Salt Road")
        expect(panel.get_by_text("A salt trader crosses the desert")).to_be_visible()
        expect(panel.get_by_role("list", name="Cast").get_by_text("Ines")).to_be_visible()
        expect(panel.get_by_text("Details from TMDB")).to_be_visible()

        page.evaluate("localStorage.setItem('language', 'fr')")
        page.goto("/browse")
        page.get_by_role("button", name="Séries", exact=True).click()
        page.get_by_text("Station Nord", exact=True).first.click()
        expect(panel.get_by_text("Neuf hivernants.")).to_be_visible()
        panel.get_by_role("button", name="À propos de l’épisode 1, First Light").click()
        expect(panel.get_by_text("La radio se tait dès la première nuit.")).to_be_visible()
    finally:
        page.request.post("/api/config/tmdb", data={"enabled": False})


@requires_spa
def test_a_long_story_is_cut_on_a_phone(page: Page):
    page.set_viewport_size(PHONE)
    story = " ".join(["The road goes on and nobody knows where it ends."] * 12)
    empty = {"tagline": "", "genres": [], "directors": [], "cast": [], "minutes": None, "released": "", "trailer": "",
             "backdrop": "", "from_tmdb": False, "tmdb_id": None}
    cast = [{"name": f"Actor Number{n}", "role": "Someone", "photo": ""} for n in range(14)]
    cast.append({"name": "Last One", "role": "", "photo": "https://image.tmdb.org/none.jpg"})
    page.route("https://image.tmdb.org/**", lambda route: route.abort())
    page.route("**/api/title-details?**", lambda route: route.fulfill(json={**empty, "plot": story, "cast": cast}))
    panel = _open_title(page, "Movies", "Winter Hives")
    text = panel.get_by_text(story)
    height = text.bounding_box()["height"]
    panel.get_by_role("button", name="Read more").click()
    assert text.bounding_box()["height"] > height * 2
    panel.get_by_role("button", name="Show less").click()
    assert text.bounding_box()["height"] == height
    # The faces scroll on their own, not the panel.
    body = panel.get_by_role("region", name="Details")
    assert body.evaluate("e => e.parentElement.scrollWidth <= e.parentElement.clientWidth")


@requires_spa
@pytest.mark.parametrize(("size", "beside"), [({"width": 2530, "height": 1300}, True), (DESKTOP, True), (PHONE, False)])
def test_a_large_screen_gives_more_room_to_a_title(page: Page, size: dict, beside: bool):
    page.set_viewport_size(size)
    panel = _open_title(page, "Movies", "Orchard Line")
    plot = panel.get_by_text("Three sisters keep an orchard alive").bounding_box()
    facts = panel.get_by_text("1 h 45 min", exact=True).bounding_box()
    file_name = panel.get_by_label("File name").bounding_box()
    assert (facts["x"] > plot["x"] + plot["width"]) == beside
    assert (file_name["x"] > plot["x"] + 100) == beside
    assert panel.bounding_box()["width"] == pytest.approx(min(size["width"], max(600, min(size["width"] * 0.56, 880))), abs=2)
    assert panel.evaluate("e => [e, ...e.children].every((part) => part.scrollWidth <= part.clientWidth)")


@requires_spa
def test_download_a_movie(page: Page, provider: FakeXtream):
    panel = _open_title(page, "Movies", "Orchard Line")
    expect(panel.get_by_text("Orchard Line (2026)/Orchard Line (2026).mkv")).to_be_visible()
    provider.stalled.set()  # or the file could be there before the button is looked at
    panel.get_by_role("button", name="Add to cart").click()
    expect(page.get_by_text("1 movie added to the cart")).to_be_visible()
    expect(panel.get_by_role("button", name="In the cart")).to_be_disabled()
    panel.get_by_role("link", name="Open the cart").click()
    provider.stalled.clear()
    expect(page.get_by_role("heading", name="Finished")).to_be_visible(timeout=20_000)
    # The cart is not empty: it lists what was downloaded.
    expect(page.get_by_role("heading", level=1, name="Nothing is waiting")).to_be_visible()
    page.goto("/downloads")
    expect(page.get_by_text("Orchard Line (2026)")).to_be_visible()


@requires_spa
def test_a_message_leaves_the_buttons_free_on_a_phone(page: Page):
    page.set_viewport_size(PHONE)
    panel = _open_title(page, "Movies", "Night Ferry")
    panel.get_by_role("button", name="Add to cart").click()
    message = page.locator("[data-sonner-toast]").filter(has_text="1 movie added to the cart")
    expect(message).to_be_visible()

    def bottom() -> float:
        # Once it has stopped moving.
        seen = []
        while len(seen) < 2 or seen[-1] != seen[-2]:
            page.wait_for_timeout(150)
            box = message.bounding_box()
            seen.append(box["y"] + box["height"])
        return seen[-1]

    low = bottom()
    assert low <= panel.locator("footer").bounding_box()["y"]
    # Measured once: the message may be gone by the time the panel is closed.
    panel.get_by_role("button", name="Close").click()
    assert low <= page.get_by_role("navigation").filter(visible=True).bounding_box()["y"]


@requires_spa
def test_a_refused_file_can_be_tried_again(page: Page, provider: FakeXtream):
    provider.failing["/1003.mkv"] = 403
    panel = _open_title(page, "Movies", "The Salt Road")
    panel.get_by_role("button", name="Add to cart").click()
    expect(page.get_by_text("1 movie added to the cart")).to_be_visible()
    page.goto("/cart")
    expect(page.get_by_text("The source refused this file (error 403).")).to_be_visible(timeout=20_000)
    provider.failing.clear()
    page.get_by_role("button", name="Retry").click()
    expect(page.get_by_role("heading", name="Finished")).to_be_visible(timeout=20_000)


@requires_spa
def test_download_chosen_episodes(page: Page):
    panel = _open_title(page, "Series", "Station Nord")
    panel.get_by_label("Source").select_option(label="Strong, FR| SERIES")
    for title in ("Crevasse", "Thaw"):
        panel.get_by_text(title, exact=True).click()
    # Otherwise they may be downloaded before anyone sees them in the cart.
    with _downloads_held(page):
        panel.get_by_role("button", name="Add 2 episodes").click()
        expect(panel.get_by_text("In the cart")).to_have_count(2)
        items = _get(page, "/api/cart")["items"]
    assert sorted((i["source_id"], i["season"], i["episode_num"]) for i in items) == [
        ("strong", "1", 2),
        ("strong", "1", 4),
    ]


@requires_spa
def test_a_series_keeps_its_folder(page: Page):
    panel = _open_title(page, "Series", "Iron Coast")
    folder = panel.get_by_label("Folder name")
    expect(folder).to_have_value("Iron Coast (2022)")
    folder.fill("My Iron")
    panel.get_by_text("Crevasse", exact=True).click()
    panel.get_by_role("button", name="Add 1 episode").click()
    items = lambda: [item for item in _get(page, "/api/cart")["items"] if item["series_id"] == "503"]  # noqa: E731
    _wait(lambda: len(items()) == 1)
    page.reload()
    panel = _open_title(page, "Series", "Iron Coast")
    expect(panel.get_by_label("Folder name")).to_have_value("My Iron")
    panel.get_by_text("Thaw", exact=True).click()
    panel.get_by_role("button", name="Add 1 episode").click()
    _wait(lambda: len(items()) == 2)
    assert {item["monitor_canonical"] for item in items()} == {"My Iron"}
    panel.get_by_role("button", name="Monitor series").click()
    expect(page.get_by_label("Series name, also used for the folder")).to_have_value("My Iron")


@requires_spa
def test_pages_count_titles_and_not_versions(page: Page):
    titles = _get(page, "/api/cache/status")["titles"]
    assert titles["vod_streams"] == _get(page, "/api/browse?type=vod")["total"]
    page.goto("/settings")
    expect(page.get_by_text(f"{titles['vod_streams']} movies", exact=True)).to_be_visible()
    page.goto("/")
    size = page.get_by_label("Catalogue size")
    expect(size.get_by_text(str(titles["vod_streams"]), exact=True)).to_be_visible()


@requires_spa
@pytest.mark.parametrize("viewport", [DESKTOP, PHONE], ids=["desktop", "phone"])
def test_the_overview_shows_that_titles_are_being_counted(page: Page, viewport: dict):
    page.set_viewport_size(viewport)
    held: list | None = []
    page.route("**/api/cache/status", lambda route: route.continue_() if held is None else held.append(route))
    page.goto("/")
    size = page.get_by_label("Catalogue size")
    sources = page.get_by_role("heading", name="Sources", exact=True)
    expect(size.get_by_text("Counting your titles")).to_be_visible()
    expect(sources).to_be_visible()
    # Nothing is said about the sources before it is known.
    expect(page.get_by_label("Not fetched yet")).to_have_count(0)
    expect(page.get_by_text("0 titles", exact=True)).to_have_count(0)
    height = size.bounding_box()["height"]

    waiting, held = held, None
    for route in waiting:
        route.continue_()
    expect(size.get_by_text(re.compile("titles from"))).to_be_visible()
    expect(page.get_by_text("Counting your titles")).to_have_count(0)
    # The numbers take the place that was kept for them.
    assert size.bounding_box()["height"] == pytest.approx(height, abs=1)


@requires_spa
def test_a_finished_download_shows_without_reloading(page: Page):
    panel = _open_title(page, "Movies", "Low Orbit")
    panel.get_by_role("button", name="Add to cart").click()
    # The panel, then the card behind it, on the page as it was opened.
    expect(panel.get_by_role("button", name="Download again")).to_be_visible(timeout=20_000)
    page.keyboard.press("Escape")
    card = page.get_by_role("button", name="Low Orbit")
    expect(card.get_by_text("Downloaded")).to_be_visible(timeout=15_000)


@requires_spa
def test_several_series_get_their_missing_episodes(page: Page):
    # Two seasons of eight episodes, on two sources.
    panel = _open_title(page, "Series", "Valle Rojo")
    panel.get_by_label("Source").select_option(label="Strong, FR| SERIES")
    panel.get_by_text("Crevasse", exact=True).first.click()
    panel.get_by_role("button", name="Add 1 episode").click()
    expect(panel.get_by_text("1 of 16 episodes downloaded.")).to_be_visible(timeout=20_000)
    page.keyboard.press("Escape")
    card = page.get_by_role("button", name="Valle Rojo")
    expect(card.get_by_text("1 of 16 downloaded")).to_be_visible(timeout=15_000)

    status = page.get_by_label("Download status")
    for value, count in (("Downloaded", 0), ("Not downloaded", 0), ("Partly downloaded", 1)):
        status.select_option(label=value)
        expect(card).to_have_count(count)
    # Movies are never downloaded in part.
    page.get_by_role("button", name="Movies", exact=True).click()
    expect(status).to_have_value("all")
    page.get_by_role("button", name="Series", exact=True).click()
    status.select_option(label="Partly downloaded")

    page.get_by_role("button", name="Select several").click()
    card.click()
    page.get_by_role("button", name="Review and add").click()
    review = page.get_by_role("dialog")
    # The other source: the episode is there already all the same.
    review.get_by_label("Source of Valle Rojo").select_option(label="Smarters, FR| SERIES")
    expect(review.get_by_role("button", name="Add 15 files")).to_be_enabled()
    episodes = review.get_by_label("Episodes of Valle Rojo")
    episodes.select_option(label="Every episode")
    expect(review.get_by_role("button", name="Add 16 files")).to_be_enabled()
    episodes.select_option(label="Some seasons")
    review.get_by_text("Season 1 (7 missing)").click()
    expect(review.get_by_role("button", name="Add 7 files")).to_be_enabled()
    episodes.select_option(label="The 15 missing")
    page.request.post("/api/cart/clear", data={"mode": "all"})
    with _downloads_held(page):
        try:
            review.get_by_role("button", name="Add 15 files").click()
            _wait(lambda: len(_get(page, "/api/cart")["items"]) == 15)
            assert ("1", 2) not in [(item["season"], item["episode_num"]) for item in _get(page, "/api/cart")["items"]]
        finally:
            page.request.post("/api/cart/clear", data={"mode": "all"})


# ---------------------------------------------------------------------------
# Player
# ---------------------------------------------------------------------------


@requires_spa
def test_player_uses_the_right_source(page: Page):
    """Player addresses hold the permanent number of the source, not its position."""
    panel = _open_title(page, "Movies", "Low Orbit")
    with page.expect_request(re.compile("/api/player/stream/vod/")) as asked:
        panel.get_by_role("button", name="Play here").click()
    expected = next(s["number"] for s in _get(page, "/api/sources")["sources"] if s["id"] == "smarters")
    assert re.search(rf"/vod/{expected}/1005\b", asked.value.url)


@requires_spa
def test_player_volume_can_be_seen_and_set(page: Page):
    """A volume left low by an earlier film shows, and can be raised."""
    page.route("**/api/player/info/**", lambda route: route.fulfill(json={"format": "mp4", "duration": 60}))
    page.route("**/api/player/stream/**", lambda route: None)  # keeps loading, with the controls on screen
    page.add_init_script("localStorage.getItem('playerVolume') ?? localStorage.setItem('playerVolume', '0.1')")
    _open_title(page, "Movies", "Low Orbit").get_by_role("button", name="Play here").click()
    slider = page.get_by_role("slider", name="Volume")
    sound = "document.querySelector('video').volume"
    expect(slider).to_have_value("10")

    slider.fill("80")
    assert page.evaluate(sound) == 0.8
    assert page.evaluate("localStorage.getItem('playerVolume')") == "0.8"

    page.get_by_role("button", name="Mute").click()
    expect(slider).to_have_value("0")
    page.get_by_role("dialog").focus()
    page.keyboard.press("ArrowDown")
    page.get_by_role("button", name="Turn sound on").click()
    expect(slider).to_have_value("80")

    # A click on the slider gives the keys back to the film.
    slider.click()
    expect(slider).to_have_value("50")
    page.keyboard.press("ArrowDown")
    expect(slider).to_have_value("40")

    # Silent by volume alone: the button still brings the sound back.
    slider.fill("0")
    page.get_by_role("button", name="Turn sound on").click()
    expect(slider).to_have_value("50")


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
def test_only_a_movie_is_offered_to_be_awaited(page: Page):
    _open_browse(page, "Series")
    page.get_by_label("Search the catalogue").fill("The Long Tide")
    expect(page.get_by_text("Nothing matches")).to_be_visible()
    expect(page.get_by_role("button", name="Monitor it instead")).to_have_count(0)
    page.get_by_role("button", name="Movies", exact=True).click()
    page.get_by_role("button", name="Monitor it instead").click()
    expect(page.get_by_role("dialog").get_by_label("Title or TMDB ID")).to_have_value("The Long Tide")


@requires_spa
def test_alerts_that_are_off_are_not_promised(page: Page):
    note = page.get_by_text("Telegram alerts are off, so no message is sent.")
    panel = _open_title(page, "Series", "Breakwater")
    panel.get_by_role("button", name="Monitor series").click()
    expect(note).to_be_visible()
    page.get_by_role("radio", name="Download only").check()
    expect(note).to_have_count(0)
    page.get_by_role("radio", name="Notify only").check()
    note.get_by_role("link", name="Integrations").click()
    expect(page.get_by_label("Token")).to_be_visible()
    page.route("**/api/options/download_notifications", lambda route: route.fulfill(json={"telegram_configured": True}))
    page.goto("/monitor")
    page.get_by_role("button", name="Movies", exact=True).click()
    page.get_by_role("button", name="Wait for a movie").first.click()
    expect(page.get_by_role("radio", name="Notify only")).to_be_visible()
    expect(note).to_have_count(0)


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


@requires_spa
def test_editing_an_awaited_movie_keeps_a_source_that_is_off(page: Page):
    chosen = [{"source_id": "off", "source_name": "Old account", "category_filter": ["7"]}]
    body = {"movie_name": "The Long Tide", "action": "notify", "monitor_sources": chosen}
    movie = page.request.post("/api/monitor/movies", data=body).json()["entry"]
    page.goto("/monitor")
    page.get_by_role("button", name="Movies", exact=True).click()
    page.get_by_role("button", name="Edit The Long Tide").click()
    panel = page.get_by_role("dialog")
    expect(panel.get_by_text("Turned off or removed: not searched for now")).to_be_visible()
    panel.get_by_label("File name (optional)").fill("Tide")
    panel.get_by_role("button", name="Save changes").click()
    expect(panel).to_be_hidden()
    saved = _get(page, "/api/monitor/movies")["movies"][0]
    assert saved["canonical_name"] == "Tide"
    assert saved["monitor_sources"] == chosen
    page.request.delete(f"/api/monitor/movies/{movie['id']}")


@requires_spa
def test_a_movie_found_today_is_news(page: Page):
    ids = []
    for name in ("Winter Hives", "The Second Tide"):
        body = {"movie_name": name, "action": "notify"}
        ids.append(page.request.post("/api/monitor/movies", data=body).json()["entry"]["id"])
    page.goto("/monitor")
    expect(page.get_by_role("heading", name="Nothing new today")).to_be_visible()
    expect(page.get_by_text("and 2 movies.")).to_be_visible()
    page.get_by_role("button", name="Check now").click()
    expect(page.get_by_role("heading", name="1 movie found today")).to_be_visible(timeout=15_000)
    # The one that was found is not awaited any more.
    expect(page.get_by_text("and 1 movie.")).to_be_visible()
    for entry in ids:
        page.request.delete(f"/api/monitor/movies/{entry}")


@requires_spa
def test_check_now_does_not_wait_for_a_movie_already_found(page: Page):
    movie = page.request.post("/api/monitor/movies", data={"movie_name": "The Long Tide", "action": "notify"}).json()["entry"]
    page.request.put(f"/api/monitor/movies/{movie['id']}", data={"status": "found"})
    page.request.post("/api/monitor/movies", data={"movie_name": "The Second Tide", "action": "notify"})
    page.goto("/monitor")
    page.get_by_role("button", name="Check now").click()
    expect(page.get_by_text(re.compile("Checked just now"))).to_be_visible(timeout=10_000)
    expect(page.get_by_role("button", name="Check now")).to_be_enabled(timeout=10_000)
    for entry in _get(page, "/api/monitor/movies")["movies"]:
        page.request.delete(f"/api/monitor/movies/{entry['id']}")


# ---------------------------------------------------------------------------
# Filters, sources and settings
# ---------------------------------------------------------------------------


def _set_rules(page: Page, source: str, kind: str = "vod", groups=(), channels=()) -> None:
    rules = {name: {"groups": [], "channels": []} for name in ("live", "vod", "series")}
    rules[kind] = {"groups": list(groups), "channels": list(channels)}
    assert page.request.post(f"/api/sources/{source}/filters", data=rules).ok


def _rule(kind: str, match: str, value: str) -> dict:
    return {"type": kind, "match": match, "value": value, "case_sensitive": False}


ADULTS = _rule("exclude", "contains", "ADULTS")


@requires_spa
def test_filter_rules_are_saved_at_once(page: Page):
    page.goto("/filters?source=trex&type=vod")
    expect(page.get_by_text("124 movies kept")).to_be_visible()
    page.get_by_label("Text", exact=True).fill("DOLBY")
    page.get_by_role("button", name="Add rule").click()
    expect(page.get_by_text("122 movies kept")).to_be_visible()
    status = page.get_by_role("status").filter(has_text="Saved")
    expect(status).to_be_visible()
    rules = lambda: _get(page, "/api/sources/trex/filters")["filters"]["vod"]["groups"]  # noqa: E731
    assert [rule["value"] for rule in rules()] == ["ADULTS", "DOLBY"]
    page.get_by_role("button", name=re.compile("^Remove rule.*DOLBY")).click()
    expect(page.get_by_text("124 movies kept")).to_be_visible()
    page.get_by_role("button", name="Undo").click()
    expect(page.get_by_text("122 movies kept")).to_be_visible()
    page.get_by_role("button", name=re.compile("^Remove rule.*DOLBY")).click()
    expect(page.get_by_text("124 movies kept")).to_be_visible()
    expect(status).to_be_visible()
    assert [rule["value"] for rule in rules()] == ["ADULTS"]


@requires_spa
def test_a_rule_changed_while_saving_is_not_lost(page: Page):
    held = []
    page.goto("/filters?source=smarters&type=vod")
    switches = page.get_by_role("region", name="Groups").get_by_role("switch")
    switches.nth(1).wait_for()
    # Only the first save is held back.
    page.route("**/api/sources/smarters/filters", lambda route: route.continue_() if held else held.append(route))
    switches.nth(0).click()
    expect(page.get_by_text("Saving", exact=True)).to_be_visible()
    switches.nth(1).click()
    chosen = [switches.nth(n).get_attribute("aria-checked") for n in (0, 1)]
    held[0].continue_()
    expect(page.get_by_role("status").filter(has_text="Saved")).to_be_visible()
    page.reload()
    for n in (0, 1):
        expect(switches.nth(n)).to_have_attribute("aria-checked", chosen[n])
    _set_rules(page, "smarters")


@requires_spa
@pytest.mark.parametrize("size", [DESKTOP, PHONE], ids=["desktop", "phone"])
def test_the_categories_are_updated_once_the_rules_are_chosen(page: Page, monkeypatch, size: dict):
    from app.services.category_service import CategoryService

    real, go = CategoryService._refresh_single_pattern_category, threading.Semaphore(0)

    def held(*args):
        assert go.acquire(timeout=30)
        return real(*args)

    page.set_viewport_size(size)
    rule = {"match": "contains", "value": "a", "case_sensitive": False}
    made = [
        page.request.post("/api/categories", data={
            "name": name, "mode": "automatic", "content_types": ["vod"], "patterns": [rule], "use_source_filters": True,
        }).json()["category"]["id"]
        for name in ("Follows one", "Follows two")
    ]
    chip = page.locator("[aria-label='Your categories'] button").filter(has_text="Follows one")
    try:
        page.goto("/filters?source=smarters&type=vod")
        page.get_by_role("region", name="Groups").get_by_role("switch").first.wait_for()
        monkeypatch.setattr(CategoryService, "_refresh_single_pattern_category", held)
        notice = page.get_by_role("status").filter(has_text="Updating your categories")
        waiting = page.get_by_role("status").filter(has_text="2 categories need an update")
        update = page.get_by_role("button", name="Update the categories")
        expect(update).to_have_count(0)
        page.get_by_role("button", name="Hide everything, then pick groups").click()
        # Each rule is saved at once, and the categories wait.
        for _ in range(2):
            expect(page.get_by_role("status").filter(has_text="Saved.")).to_be_visible()
            expect(waiting).to_be_visible()
            expect(notice).to_have_count(0)
            page.get_by_role("region", name="Groups").get_by_role("switch").first.click()
        expect(page.get_by_role("status").filter(has_text="Saved.")).to_be_visible()
        expect(update).to_be_in_viewport()
        assert page.evaluate("() => document.documentElement.scrollWidth - window.innerWidth") <= 0
        update.click()
        expect(notice).to_contain_text("0 of 2 done")
        expect(notice).to_be_in_viewport()
        expect(waiting).to_have_count(0)
        assert page.evaluate("() => document.documentElement.scrollWidth - window.innerWidth") <= 0
        go.release()
        expect(notice).to_contain_text("1 of 2 done")

        # Another page says it too, and shows the new titles by itself.
        page.goto("/browse")
        expect(notice).to_contain_text("1 of 2 done")
        if size == PHONE:
            page.get_by_role("button", name=re.compile("^Filters")).click()
        go.release()
        expect(page.get_by_text("Your categories follow your filters again.")).to_be_visible()
        expect(notice).to_have_count(0)
        summary = _get(page, "/api/categories/summary?use_source_filters=true")["categories"]
        count = next(item["title_count"] for item in summary if item["id"] == made[0])
        expect(chip).to_have_text(f"Follows one {count}")
    finally:
        go.release(100)
        monkeypatch.undo()
        _set_rules(page, "smarters")
        for category in made:
            page.request.delete(f"/api/categories/{category}")


@requires_spa
def test_a_rule_that_cannot_be_saved_is_sent_again(page: Page):
    page.goto("/filters?source=smarters&type=vod")
    switch = page.get_by_role("region", name="Groups").get_by_role("switch").first
    switch.wait_for()
    page.route("**/api/sources/smarters/filters", lambda route: route.fulfill(status=500, json={"error": "Disk full"}))
    switch.click()
    expect(page.get_by_text("Not saved")).to_be_visible()
    page.unroute("**/api/sources/smarters/filters")
    page.get_by_role("button", name="Try again").click()
    expect(page.get_by_role("status").filter(has_text="Saved")).to_be_visible()
    assert _get(page, "/api/sources/smarters/filters")["filters"]["vod"]["groups"]
    _set_rules(page, "smarters")


@requires_spa
def test_hiding_everything_then_keeping_groups(page: Page):
    """The number on the page is the one that players get, whatever the rules."""
    kept = page.get_by_role("region", name="Groups").locator("strong")
    total = lambda: _get(page, "/api/browse?type=vod&source=smarters&use_source_filters=true")["total"]  # noqa: E731
    try:
        page.goto("/filters?source=smarters&type=vod")
        groups = page.get_by_role("region", name="Groups").get_by_role("switch")
        groups.first.wait_for()
        page.get_by_role("button", name="Hide everything, then pick groups").click()
        expect(page.get_by_text("Your rules hide everything")).to_be_visible()
        assert total() == 0
        groups.first.click()
        expect(page.get_by_text("Your rules hide everything")).to_have_count(0)
        expect(kept).not_to_have_text(re.compile("^0 "))
        expect(kept).to_have_attribute("aria-busy", "false")
        assert kept.inner_text().split()[0] == str(total())
        rules = _get(page, "/api/sources/smarters/filters")["filters"]["vod"]["groups"]
        assert [(rule["type"], rule["match"]) for rule in rules] == [("exclude", "all"), ("include", "exact")]

        # A rule on titles counts too.
        _set_rules(page, "smarters", channels=[_rule("exclude", "contains", "a")])
        page.reload()
        expect(kept).to_have_attribute("aria-busy", "false")
        assert kept.inner_text().split()[0] == str(total())
    finally:
        _set_rules(page, "smarters")


@requires_spa
def test_browse_without_any_rule_links_to_filters(page: Page):
    _set_rules(page, "trex")
    try:
        _open_browse(page, "Movies")
        switch = page.get_by_role("switch", name="Apply source filters")
        expect(switch).to_be_disabled()
        expect(switch).not_to_be_checked()
        page.get_by_role("link", name="Add one").click()
        expect(page.get_by_role("heading", name="Filters", level=1)).to_be_visible()
    finally:
        _set_rules(page, "trex", groups=[ADULTS])


@requires_spa
def test_an_awaited_movie_keeps_following_the_filters(page: Page):
    page.goto("/monitor")
    body = {"movie_name": "The Long Tide", "action": "notify", "use_source_filters": True}
    movie = page.request.post("/api/monitor/movies", data=body).json()["entry"]
    try:
        page.reload()
        page.get_by_role("button", name="Movies", exact=True).click()
        page.get_by_role("button", name="Edit The Long Tide").click()
        panel = page.get_by_role("dialog")
        follow = panel.get_by_role("switch", name="Apply source filters")
        expect(follow).to_be_checked()
        panel.get_by_role("button", name="Save changes").click()
        expect(panel).to_be_hidden()
        saved = _get(page, "/api/monitor/movies")["movies"][0]
        assert saved["use_source_filters"] is True
        assert saved["monitor_sources"] == []
    finally:
        page.request.delete(f"/api/monitor/movies/{movie['id']}")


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
def test_source_is_edited_without_its_password(page: Page):
    """The page never receives the password, and saving does not erase it."""
    page.goto("/")
    page.get_by_role("button", name="Edit Smarters").click()
    panel = page.get_by_role("dialog")
    expect(panel.get_by_label("Password")).to_have_attribute("placeholder", "Saved. Type to replace it.")
    panel.get_by_role("button", name="Test connection").click()
    expect(panel.get_by_text("Connected", exact=True)).to_be_visible()
    panel.get_by_label("Prefix added to group names").fill("S ")
    panel.get_by_role("button", name="Save", exact=True).click()
    expect(panel).to_have_count(0)
    source = _get(page, "/api/sources/smarters")["source"]
    assert (source["prefix"], source["has_password"], "password" in source) == ("S ", True, False)
    assert _get(page, "/api/sources/smarters/info")["user_info"]["status"] == "Active"
    page.request.put("/api/sources/smarters", data={"prefix": ""})


@requires_spa
def test_a_renamed_source_is_renamed_in_browse(page: Page):
    copy = {"name": "Orchard Line", "source": "Trex 2"}
    panel = _open_title(page, "Movies", copy["name"])
    expect(panel.get_by_text(copy["source"], exact=True)).to_be_visible()
    page.keyboard.press("Escape")
    try:
        page.get_by_role("link", name="Overview").first.click()
        page.get_by_role("button", name="Edit Trex 2").click()
        panel.get_by_label("Name", exact=True).fill("Attic")
        panel.get_by_role("button", name="Save", exact=True).click()
        expect(page.get_by_text("Attic saved", exact=True)).to_be_visible()
        # The list seen before must not come back while the new one is on its way.
        page.route("**/api/browse?**", lambda route: (time.sleep(0.5), route.continue_()))
        page.get_by_role("link", name="Browse").first.click()
        page.get_by_text(copy["name"], exact=True).first.click()
        expect(panel.get_by_text("Attic", exact=True)).to_be_visible()
    finally:
        page.request.put("/api/sources/trex", data={"name": "Trex 2"})


@requires_spa
def test_browse_says_why_a_first_view_takes_time(page: Page):
    held = []
    page.route("**/api/browse?**", lambda route: held.append(route))
    page.goto("/browse?type=vod")
    results = page.get_by_role("region", name="Results")
    expect(results.get_by_text("Sorting your titles")).to_be_visible()
    expect(results.get_by_text("The first time takes a moment.")).to_be_visible()
    held.pop().continue_()
    expect(results.get_by_text(re.compile(r"^\d+ movies"))).to_be_visible()
    expect(results.get_by_text("Sorting your titles")).to_have_count(0)

    # Another order: the titles on screen stay there meanwhile.
    page.get_by_label("Order").select_option(label="Name, A to Z")
    expect(results.get_by_text("Sorting your titles")).to_be_visible()
    expect(results.get_by_role("button").first).to_be_visible()
    held.pop().continue_()
    expect(results.get_by_text("from A to Z")).to_be_visible()
    expect(results.get_by_text("Sorting your titles")).to_have_count(0)


@requires_spa
def test_browse_stays_open_during_a_refresh_and_shows_what_it_brings(page: Page, provider: FakeXtream):
    page.goto("/browse?type=vod")
    results = page.get_by_role("region", name="Results")
    expect(results.get_by_text(re.compile(r"^\d+ movies"))).to_be_visible()
    expect(page.get_by_text("A refresh is running.")).to_have_count(0)
    provider.released.append(("Brand New Arrival", 990_001))
    provider.list_seconds = 2
    try:
        assert page.request.post("/api/cache/refresh").ok
        expect(page.get_by_text("A refresh is running. You can keep browsing")).to_be_visible()
        # Another page of the same view, asked for in the middle.
        page.reload()
        expect(page.get_by_text("A refresh is running.")).to_be_visible()
        expect(results.get_by_text(re.compile(r"^\d+ movies"))).to_be_visible()
        expect(results.get_by_role("button").first).to_be_visible()
        expect(results.get_by_text("Brand New Arrival")).to_have_count(0)
        # Nobody touches the page: it comes by itself.
        expect(results.get_by_text("Brand New Arrival").first).to_be_visible(timeout=40_000)
        expect(page.get_by_text("A refresh is running.")).to_have_count(0)
    finally:
        provider.list_seconds = 0
        provider.released.pop()
        _wait(lambda: not _get(page, "/api/cache/status")["refresh_in_progress"], seconds=60)
        page.request.post("/api/cache/refresh")
        _wait(lambda: not _get(page, "/api/cache/status")["refresh_in_progress"], seconds=60)


@requires_spa
@pytest.mark.parametrize("size", [DESKTOP, PHONE], ids=["desktop", "phone"])
def test_browse_says_that_the_first_catalogue_is_on_its_way(page: Page, size: dict):
    page.set_viewport_size(size)

    def first_refresh(route) -> None:
        status = route.fetch().json()
        status["titles"] = dict.fromkeys(status["titles"], 0)
        status["refresh_in_progress"] = True
        status["refresh_progress"].update(in_progress=True, phase="saving")
        route.fulfill(json=status)

    page.route("**/api/cache/status", first_refresh)
    page.goto("/browse")
    expect(page.get_by_role("heading", name="Your catalogue is on its way")).to_be_visible()
    expect(page.get_by_role("region", name="Results")).to_be_hidden()
    assert page.evaluate("() => document.documentElement.scrollWidth - window.innerWidth") <= 0
    page.get_by_role("link", name="See its progress").click()
    expect(page).to_have_url(re.compile("/$"))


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
def test_two_quick_changes_are_both_kept(page: Page):
    """The page still shows the old values when the second change is made."""
    page.add_init_script("""const real = window.fetch; window.fetch = async (...args) => {
        const answer = await real(...args);
        const slow = window.slow && (args[1]?.method ?? 'GET') === 'GET' && /options|setup/.test(String(args[0]));
        if (slow) await new Promise((done) => setTimeout(done, 1500));
        return answer; }""")
    page.goto("/settings/downloads")
    limit, pause = page.get_by_label("Speed limit, in KB/s"), page.get_by_label("Pause every, in seconds")
    limit.wait_for()
    page.evaluate("window.slow = true")
    limit.fill("5000")
    limit.press("Tab")
    pause.fill("30")
    pause.press("Tab")
    throttle = lambda: _get(page, "/api/options/download_throttle")  # noqa: E731
    _wait(lambda: throttle()["pause_interval"] == 30)
    assert throttle()["bandwidth_limit"] == 5000
    page.request.post("/api/options/download_throttle", data={"bandwidth_limit": 0, "pause_interval": 10})


@requires_spa
def test_testing_a_folder_does_not_save_it(page: Page, tmp_path: Path):
    used = _get(page, "/api/options/download_path")["download_path"]
    page.goto("/settings/downloads")
    field = page.get_by_label("Download folder", exact=True)
    field.fill(str(tmp_path / "typo"))
    page.get_by_role("button", name="Test").first.click()
    expect(page.get_by_text(re.compile("New folder, it can be created.*Not saved yet"))).to_be_visible()
    assert _get(page, "/api/options/download_path")["download_path"] == used
    assert not (tmp_path / "typo").exists()
    page.get_by_role("button", name="Save download folder").click()
    _wait(lambda: _get(page, "/api/options/download_path")["download_path"] == str(tmp_path / "typo"))
    expect(page.get_by_role("button", name="Save download folder")).to_have_count(0)
    field.fill(used)
    field.press("Enter")
    _wait(lambda: _get(page, "/api/options/download_path")["download_path"] == used)


@requires_spa
def test_a_refresh_that_fails_at_once_is_shown_as_failed(page: Page):
    _wait(lambda: not _get(page, "/api/cache/status")["refresh_in_progress"], seconds=60)
    status = _get(page, "/api/cache/status")

    def fail(route):
        status["last_refresh_outcome"] = "failed"
        status["refresh_progress"].update(
            status="failed", in_progress=False, source_results=[], last_error="No valid sources configured",
            finished_at="2099-01-01T00:00:00+00:00",
        )
        route.fulfill(json={"status": "refresh_started"})

    page.route("**/api/cache/status", lambda route: route.fulfill(json=status))
    page.route("**/api/cache/refresh", fail)
    page.goto("/")
    page.get_by_role("button", name="Refresh now").last.click()
    expect(page.get_by_role("heading", name="The last refresh failed")).to_be_visible(timeout=8_000)
    expect(page.get_by_text("No valid sources configured.")).to_be_visible()


@requires_spa
def test_hours_that_never_open_are_not_counted(page: Page):
    before = _get(page, "/api/options/download_schedule")
    days = ("monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday")
    closed = {day: {"enabled": True, "start": "00:00", "end": "00:00"} for day in days}
    page.request.post("/api/options/download_schedule", data={"enabled": True, **closed})
    try:
        page.goto("/settings")
        expect(page.get_by_text(re.compile("on a schedule that never opens"))).to_be_visible()
        page.goto("/settings/downloads")
        expect(page.get_by_text("Never opens: nothing downloads on its own")).to_be_visible()
        expect(page.get_by_text(re.compile("These hours never open"))).to_have_count(7)
        until = page.get_by_label("Monday, to")
        until.fill("06:00")
        until.blur()
        expect(page.get_by_text("1 day a week")).to_be_visible()
        expect(page.get_by_text(re.compile("These hours never open"))).to_have_count(6)
    finally:
        page.request.post("/api/options/download_schedule", data=before)


@requires_spa
def test_opening_time_is_the_one_of_the_server(browser: Browser, _server: httpx.Client, base_url: str, signed_in: dict):
    """From Tokyo, a schedule that opens today on the server must not say tomorrow."""
    status = _server.get("/api/cart/status").json()
    status |= {
        "queued": 1, "total": 1, "schedule_enabled": True, "in_download_window": False, "utc_offset": 60,
        "next_opening": {"in_days": 0, "day": "wednesday", "time": "23:00"},
    }
    item = {"id": "x", "status": "queued", "name": "Low Orbit", "content_type": "vod", "source_id": "strong", "stream_id": "1"}
    for zone, text in (("Asia/Tokyo", "today at 23:00, server time."), ("Africa/Lagos", "today at 23:00.")):
        context = browser.new_context(
            timezone_id=zone, base_url=base_url, storage_state=signed_in, locale="en-US"
        )
        page = context.new_page()
        page.route("**/api/events", lambda route: route.abort())  # it would tell the real status
        page.route("**/api/cart/status", lambda route: route.fulfill(json=status))
        page.route("**/api/cart", lambda route: route.fulfill(json={"items": [item]}))
        page.route(
            "**/api/options/download_schedule",
            lambda route: route.fulfill(json={"enabled": True, "monday": {"enabled": True, "start": "01:00", "end": "07:00"}}),
        )
        page.goto("/cart")
        expect(page.get_by_text(f"Downloads start {text}")).to_be_visible()
        page.goto("/settings/downloads")
        expect(page.get_by_text("1 day a week")).to_be_visible()
        behind = page.get_by_text("These are the server's hours: its clock is 8 h behind yours.")
        expect(behind).to_have_count(1 if zone == "Asia/Tokyo" else 0)
        context.close()


@requires_spa
def test_filters_say_when_a_source_is_off(page: Page):
    page.goto("/filters?source=off")
    expect(page.get_by_role("button", name="Old account (off)")).to_have_attribute("aria-pressed", "true")
    expect(page.get_by_role("note")).to_contain_text("This source is turned off")
    expect(page.get_by_text("once it is turned on and refreshed")).to_be_visible()
    expect(page.get_by_text(re.compile("This source sent no|Everything is sent to your players"))).to_have_count(0)
    page.get_by_role("button", name="Strong", exact=True).click()
    expect(page.get_by_role("region", name="Groups")).to_be_visible()
    expect(page.get_by_role("note")).to_have_count(0)


@requires_spa
def test_filters_say_when_a_type_is_not_sent(page: Page):
    page.goto("/settings")
    try:
        page.get_by_role("switch", name="Live TV").click()
        expect(page.get_by_text("Not sent to your players")).to_be_visible()
        assert _get(page, "/strong/player_api.php?action=get_live_streams") == []
        page.goto("/filters?source=strong&type=live")
        expect(page.get_by_role("note")).to_contain_text("Live TV is turned off in Settings")
        page.goto("/filters?source=strong&type=vod")
        expect(page.get_by_role("region", name="Groups")).to_be_visible()
        expect(page.get_by_role("note")).to_have_count(0)
    finally:
        assert page.request.put("/api/setup", data={"content_types": {"live": True}}).ok


@requires_spa
def test_a_new_account_is_fetched_at_once(page: Page):
    """Its titles replace those of the account before."""
    asked = []
    # The catalogue is shared with the other tests: the requests are enough.
    page.route("**/api/cache/refresh**", lambda route: (asked.append(route.request.url), route.fulfill(json={"status": "refresh_queued"})))
    page.route("**/api/sources/smarters", lambda route: route.fulfill(json={"status": "ok"}))
    page.goto("/")
    page.get_by_role("button", name="Edit Smarters").click()
    panel = page.get_by_role("dialog")
    panel.get_by_label("Prefix added to group names").fill("S ")
    panel.get_by_role("button", name="Save", exact=True).click()
    expect(page.get_by_text("Smarters saved", exact=True)).to_be_visible()
    assert asked == []
    page.get_by_role("button", name="Edit Smarters").click()
    panel.get_by_label("Username").fill("someone-else")
    panel.get_by_role("button", name="Save", exact=True).click()
    expect(page.get_by_text("Smarters saved. Fetching its titles.")).to_be_visible()
    _wait(lambda: asked)
    assert [url.split("/api/")[1] for url in asked] == ["cache/refresh?after_change=true"]


@requires_spa
def test_integrations_keep_what_is_not_saved(page: Page):
    page.goto("/settings/integrations?tab=jellyfin")
    tab = lambda name: page.get_by_role("group", name="Integration", exact=True).get_by_role("button", name=name)  # noqa: E731
    page.get_by_label("Server address").fill("http://media.test:8096")
    page.get_by_label("API key").fill("typed-key")
    expect(page.get_by_text("Unsaved changes", exact=True)).to_be_visible()
    tab("Webhooks").click()
    expect(page.get_by_text("Unsaved changes in Jellyfin")).to_be_visible()
    page.get_by_label("Name").fill("Home server")
    # Through another page and back.
    page.get_by_role("link", name="Settings", exact=True).first.click()
    page.get_by_role("link", name="Set up Jellyfin").click()
    expect(page.get_by_label("Server address")).to_have_value("http://media.test:8096")
    expect(page.get_by_text("Unsaved changes in Webhooks")).to_be_visible()
    page.get_by_role("button", name="Save", exact=True).click()
    expect(page.get_by_text("Saved", exact=True)).to_be_visible()
    expect(page.get_by_label("Server address")).to_have_value("http://media.test:8096")
    expect(page.get_by_label("API key")).to_have_value("")
    expect(page.get_by_role("button", name="Discard")).to_have_count(0)
    assert _get(page, "/api/config/jellyfin")["base_url"] == "http://media.test:8096"

    tab("Webhooks").click()
    expect(page.get_by_label("Name")).to_have_value("Home server")
    page.get_by_role("button", name="Discard").click()
    expect(page.get_by_label("Name")).to_have_value("")
    expect(page.get_by_text("Unsaved changes")).to_have_count(0)
    # Typed, then put back as it was: nothing to save.
    page.get_by_label("Name").fill("x")
    page.get_by_label("Name").fill("")
    expect(page.get_by_text("Unsaved changes")).to_have_count(0)


@requires_spa
def test_a_test_uses_what_is_typed(page: Page):
    sent = []
    for path in ("telegram/test", "webhooks/**", "jellyfin/test"):
        page.route(
            f"**/api/config/{path}",
            lambda route: (sent.append((route.request.url.split("/config/")[1], route.request.post_data_json)),
                           route.fulfill(json={"status": "ok"}))
            if route.request.url.endswith("/test") else route.continue_(),
        )
    page.goto("/settings/integrations")
    page.get_by_label("Token").fill("123:typed")
    page.get_by_label("Chat ID").fill("7")
    page.get_by_role("button", name="Send a test").click()
    expect(page.get_by_text("Test sent. Check your chat. Not saved yet.")).to_be_visible()
    page.goto("/settings/integrations?tab=webhooks")
    expect(page.get_by_role("button", name="Send a test")).to_be_disabled()
    page.get_by_label("Address", exact=True).fill("https://typed.test/hook")
    page.get_by_role("button", name="Send a test").click()
    expect(page.get_by_text("Test sent. Not saved yet.")).to_be_visible()
    assert sent == [
        ("telegram/test", {"bot_token": "123:typed", "chat_id": "7"}),
        ("webhooks/test", {"url": "https://typed.test/hook"}),
    ]


@requires_spa
def test_a_webhook_that_is_off_is_not_called_on(page: Page):
    hook = {"name": "Home", "url": "https://home.test/hook", "events": ["cart.item.added"], "enabled": False}
    made = [page.request.post("/api/config/webhooks", data=hook).json()["endpoint"]["id"]]
    try:
        page.goto("/settings")
        expect(page.get_by_text("Off. 1 address saved")).to_be_visible()
        expect(page.get_by_role("link", name="Change Webhooks")).to_be_visible()
        made.append(page.request.post("/api/config/webhooks", data={**hook, "enabled": True}).json()["endpoint"]["id"])
        page.reload()
        expect(page.get_by_text("On. Sends events to 1 address", exact=True)).to_be_visible()
    finally:
        for endpoint in made:
            page.request.delete(f"/api/config/webhooks/{endpoint}")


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
    """Add a filter rule to a source via API and verify it's listed."""
    page.goto(base_url + "/")
    source = page.request.post(f"{base_url}/api/sources", data={"name": "Rules", "enabled": False}).json()["source"]
    result = page.evaluate("""async (id) => {
        await fetch(`/api/sources/${id}/filters/add`, {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({
                category: 'live', target: 'groups',
                type: 'include', match: 'contains', value: 'sports', case_sensitive: false
            })
        });
        const resp = await fetch(`/api/sources/${id}/filters`);
        return await resp.json();
    }""", source["id"])
    page.request.delete(f"{base_url}/api/sources/{source['id']}")
    assert [rule["value"] for rule in result["filters"]["live"]["groups"]] == ["sports"]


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
    assert result["getBody"]["has_password"] is True
    assert "setuppass" not in str(result["getBody"])
    assert result["getBody"]["content_types"]["vod"] is False
