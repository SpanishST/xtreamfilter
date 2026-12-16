"""Interactive Telegram bot service tests."""

from __future__ import annotations

import asyncio
import time
from types import SimpleNamespace

import pytest

from app.routes.config_api import _parse_chat_id_list
from app.services.config_service import ConfigService
from app.services.telegram_bot_service import TelegramBotService, _is_search_filter_flag

# ---------------------------------------------------------------------------
# Fakes
# ---------------------------------------------------------------------------


class FakeMessage:
    def __init__(self, text: str = "") -> None:
        self.text = text
        self.replies: list[tuple[str, dict]] = []

    async def reply_text(self, text, **kwargs):
        self.replies.append((text, kwargs))
        return SimpleNamespace(message_id=len(self.replies))


class FakeUpdate:
    def __init__(self, chat_id: str, text: str = "") -> None:
        self.effective_chat = SimpleNamespace(id=chat_id)
        self.effective_message = FakeMessage(text)
        self.callback_query = None


class FakeCallbackQuery:
    def __init__(self, user_id: str, data: str) -> None:
        self.from_user = SimpleNamespace(id=user_id)
        self.data = data
        self.answers: list[str] = []
        self.edits: list[tuple[str, dict]] = []

    async def answer(self, text: str | None = None, **kwargs):
        self.answers.append(text or "")

    async def edit_message_text(self, text, **kwargs):
        self.edits.append((text, kwargs))


class FakeCallbackUpdate:
    def __init__(self, user_id: str, data: str) -> None:
        self.effective_chat = SimpleNamespace(id=user_id)
        self.effective_message = None
        self.callback_query = FakeCallbackQuery(user_id, data)


class FakeConfigService:
    def __init__(self, telegram: dict, config: dict | None = None) -> None:
        self._telegram = telegram
        self.download_path = "/tmp/xtreamfilter-test-downloads"
        self.config = config if config is not None else {}

    def get_telegram_config(self) -> dict:
        return dict(self._telegram)


class FakeCacheService:
    def __init__(
        self,
        items: list[dict] | None = None,
        group_counts: list[dict] | None = None,
    ) -> None:
        self.items = items or []
        self.group_counts = group_counts or []
        self.refresh_started = False
        self.refresh_callback = None
        self.last_search_content_types: list[str] | None = None
        self.last_browse_kwargs: dict = {}
        self.hydrate_calls: list[list] = []
        self._cache_lock = asyncio.Lock()
        self._api_cache = {
            "sources": {
                "src1": {"live_streams": [], "vod_streams": [{"id": 1}], "series": []},
            }
        }

    def browse_streams_db(self, content_types, search=None, page=1, per_page=10, **kwargs):
        self.last_search_content_types = list(content_types)
        self.last_browse_kwargs = dict(kwargs)
        self.last_browse_kwargs["search"] = search
        self.last_browse_kwargs["page"] = page
        self.last_browse_kwargs["per_page"] = per_page
        items = self.items
        if kwargs.get("group"):
            items = [item for item in items if item.get("group") == kwargs["group"]]
        if kwargs.get("_slim"):
            slim = [
                {
                    "id": item.get("id"),
                    "name": item.get("name"),
                    "group": item.get("group"),
                    "source_id": item.get("source_id"),
                    "content_type": item.get("content_type"),
                    "added": 0,
                }
                for item in items
            ]
            return {"items": slim, "total": len(slim)}
        return {"items": items, "total": len(items)}

    def browse_group_counts_db(self, content_type, source=""):
        return list(self.group_counts)

    def hydrate_browse_items(self, keys):
        self.hydrate_calls.append(keys)
        by_key = {
            (str(item.get("id")), item.get("source_id"), item.get("content_type")): item
            for item in self.items
        }
        return [by_key[key] for key in keys if key in by_key]

    def load_refresh_progress(self) -> dict:
        return {"in_progress": False}

    def is_maintenance_active(self) -> bool:
        return False

    def is_cache_valid(self) -> bool:
        return True

    def get_cache_age(self) -> float:
        return 60.0

    def start_refresh(self, on_cache_refreshed=None) -> bool:
        self.refresh_started = True
        self.refresh_callback = on_cache_refreshed
        return True


class FakeCartService:
    def __init__(self, items: list[dict] | None = None) -> None:
        self._download_cart = items or []
        self._download_task = None
        self._queue_paused = False
        self._force_started = False
        self.added_payloads: list[dict] = []
        self.worker_started = False

    @property
    def queue_paused(self) -> bool:
        return self._queue_paused

    async def add_to_cart(self, payload: dict) -> dict:
        self.added_payloads.append(payload)
        return {"added": 1, "skipped": 0, "error": None}

    def get_status(self) -> dict:
        statuses = [item.get("status") for item in self._download_cart]
        return {
            "total": len(self._download_cart),
            "queued": statuses.count("queued"),
            "downloading": statuses.count("downloading"),
            "completed": statuses.count("completed"),
            "failed": statuses.count("failed") + statuses.count("cancelled") + statuses.count("move_failed"),
            "is_running": False,
            "queue_paused": self._queue_paused,
            "current": None,
        }

    def save_cart(self) -> None:
        pass

    def pause_downloads(self) -> None:
        self._queue_paused = True

    def resume_downloads(self) -> None:
        self._queue_paused = False

    def cancel_download(self) -> bool:
        return False

    def _try_start_worker(self) -> None:
        self.worker_started = True


class FakeMonitorService:
    def __init__(self) -> None:
        self._monitored_series: list[dict] = []
        self._monitored_movies: list[dict] = []
        self.saved = 0

    async def build_known_episodes_snapshot(self, entry, scope, season_filter):
        return []

    def save_monitored(self) -> None:
        self.saved += 1

    def save_monitored_movies(self) -> None:
        self.saved += 1


class FakeCategoryService:
    def __init__(self, categories: list[dict] | None = None) -> None:
        self.categories = categories if categories is not None else []
        self.summary_calls = 0

    async def refresh_pattern_categories_async(self) -> None:
        pass

    def load_categories_summary(self) -> list[dict]:
        self.summary_calls += 1
        return list(self.categories)


def make_service(
    telegram: dict,
    cache: FakeCacheService | None = None,
    cart: FakeCartService | None = None,
    config: dict | None = None,
    categories: list[dict] | None = None,
):
    cache = cache if cache is not None else FakeCacheService()
    cart = cart if cart is not None else FakeCartService()
    service = TelegramBotService(
        FakeConfigService(telegram, config=config),
        cache,
        cart,
        FakeMonitorService(),
        FakeCategoryService(categories),
    )
    return service, cache, cart


INTERACTIVE_TELEGRAM = {
    "enabled": True,
    "bot_token": "123:abc",
    "chat_id": "111",
    "interactive_enabled": True,
    "allowed_chat_ids": ["222"],
    "admin_chat_ids": ["333"],
}


# ---------------------------------------------------------------------------
# Authorization
# ---------------------------------------------------------------------------


def test_interactive_disabled_blocks_everyone():
    telegram = dict(INTERACTIVE_TELEGRAM, interactive_enabled=False)
    service, _, _ = make_service(telegram)
    assert not service._is_authorized("222")
    assert not service._is_authorized("111")


def test_allowlist_and_default_admin_implicit_access():
    service, _, _ = make_service(INTERACTIVE_TELEGRAM)
    assert service._is_authorized("222")  # explicit allowlist entry
    assert service._is_authorized("111")  # notification chat_id is default admin
    assert service._is_admin("111")
    assert service._is_admin("333")
    assert not service._is_admin("222")
    assert not service._is_authorized("999")


def test_unauthorized_user_receives_chat_id_reply():
    service, _, _ = make_service(INTERACTIVE_TELEGRAM)
    update = FakeUpdate("999", "/help")

    asyncio.run(service._cmd_help(update, SimpleNamespace(args=[])))

    assert len(update.effective_message.replies) == 1
    text = update.effective_message.replies[0][0]
    assert "not authorized" in text
    assert "999" in text


# ---------------------------------------------------------------------------
# Short-ID store
# ---------------------------------------------------------------------------


def test_short_id_store_roundtrip_and_expiry():
    service, _, _ = make_service(INTERACTIVE_TELEGRAM)
    short_id = service._remember({"action": "cart_add", "name": "Test"})
    assert service._recall(short_id) == {"action": "cart_add", "name": "Test"}
    assert service._recall("nope") is None

    # Expire the entry manually
    expires_at, payload = service._short_store[short_id]
    service._short_store[short_id] = (time.time() - 1, payload)
    assert service._recall(short_id) is None


def test_short_id_store_prunes_oldest_when_capped(monkeypatch):
    service, _, _ = make_service(INTERACTIVE_TELEGRAM)
    monkeypatch.setattr("app.services.telegram_bot_service._SHORT_ID_MAX_ENTRIES", 5)
    ids = [service._remember({"i": index}) for index in range(7)]
    assert len(service._short_store) <= 5
    assert service._recall(ids[-1]) == {"i": 6}


# ---------------------------------------------------------------------------
# Command routing
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_search_command_replies_with_keyboard():
    items = [
        {
            "name": "Breaking <Bad>",
            "id": "s1",
            "source_id": "src1",
            "source_name": "Main",
            "content_type": "series",
            "icon": "",
            "group": "Drama",
        },
        {
            "name": "Movie One",
            "id": "v1",
            "source_id": "src1",
            "source_name": "Main",
            "content_type": "vod",
            "icon": "",
            "group": "Movies",
            "container_extension": "mp4",
        },
    ]
    service, _, _ = make_service(INTERACTIVE_TELEGRAM, cache=FakeCacheService(items))
    update = FakeUpdate("222")
    context = SimpleNamespace(args=["breaking", "bad"])

    await service._cmd_search(update, context)

    assert len(update.effective_message.replies) == 1
    text, kwargs = update.effective_message.replies[0]
    assert "Breaking &lt;Bad&gt;" in text  # HTML-escaped
    assert kwargs.get("reply_markup") is not None
    buttons = [button for row in kwargs["reply_markup"].inline_keyboard for button in row]
    # Series gets both add-to-cart and monitor buttons; VOD only add-to-cart
    assert len(buttons) == 3
    prefixes = {button.callback_data.split("|")[0] for button in buttons}
    assert prefixes == {"a", "m"}


@pytest.mark.asyncio
async def test_search_command_type_filter():
    service, cache, _ = make_service(INTERACTIVE_TELEGRAM)
    update = FakeUpdate("222")
    context = SimpleNamespace(args=["star", "vod"])

    await service._cmd_search(update, context)

    assert cache.last_search_content_types == ["vod"]
    text, _ = update.effective_message.replies[0]
    assert "No results" in text


@pytest.mark.asyncio
async def test_free_text_search_uses_all_content_types():
    service, cache, _ = make_service(INTERACTIVE_TELEGRAM)
    update = FakeUpdate("222", "some query")

    await service._on_free_text(update, SimpleNamespace())

    assert cache.last_search_content_types == ["live", "vod", "series"]


@pytest.mark.asyncio
async def test_refresh_requires_admin():
    service, cache, _ = make_service(INTERACTIVE_TELEGRAM)

    update = FakeUpdate("222")
    await service._cmd_refresh(update, SimpleNamespace(args=[]))
    assert not cache.refresh_started
    assert "administrators" in update.effective_message.replies[0][0]

    admin_update = FakeUpdate("333")
    await service._cmd_refresh(admin_update, SimpleNamespace(args=[]))
    assert cache.refresh_started
    assert cache.refresh_callback is not None
    assert "started" in admin_update.effective_message.replies[0][0]


@pytest.mark.asyncio
async def test_downloads_view_shows_retry_button_for_failed_item():
    cart = FakeCartService(
        [
            {
                "id": "item-1",
                "name": "Broken Movie",
                "content_type": "vod",
                "status": "failed",
                "error": "timeout",
                "progress": 42,
            }
        ]
    )
    service, _, _ = make_service(INTERACTIVE_TELEGRAM, cart=cart)
    text, markup = await service._build_downloads_view()
    assert "Broken Movie" in text
    assert "timeout" in text
    buttons = [button for row in markup.inline_keyboard for button in row]
    assert any("Retry" in button.text for button in buttons)


@pytest.mark.asyncio
async def test_queue_start_action_starts_worker(tmp_path):
    cart = FakeCartService([{"id": "item-1", "name": "Queued Movie", "content_type": "vod", "status": "queued"}])
    service, _, _ = make_service(INTERACTIVE_TELEGRAM, cart=cart)
    service.config_service.download_path = str(tmp_path / "downloads")
    query = FakeCallbackQuery("222", "q|start")

    await service._handle_queue_action(query, "start")

    assert cart.worker_started
    assert cart._force_started is True
    assert (tmp_path / "downloads").is_dir()
    assert any("Started downloads" in edit[0] for edit in query.edits)


def _make_cart_items(count: int, status: str = "completed") -> list[dict]:
    return [
        {"id": f"item-{i}", "name": f"Movie {i}", "content_type": "vod", "status": status}
        for i in range(count)
    ]


def _find_button(markup, text_fragment: str):
    for row in markup.inline_keyboard:
        for button in row:
            if text_fragment in button.text:
                return button
    return None


@pytest.mark.asyncio
async def test_downloads_view_paginates_large_cart():
    cart = FakeCartService(_make_cart_items(15, "completed"))
    service, _, _ = make_service(INTERACTIVE_TELEGRAM, cart=cart)

    text, markup = await service._build_downloads_view()
    assert "Page 1/2" in text
    next_button = _find_button(markup, "Next")
    assert next_button is not None
    assert next_button.callback_data.startswith("w|")

    query = FakeCallbackQuery("222", next_button.callback_data)
    await service._handle_downloads_page(query, next_button.callback_data.split("|", 1)[1])
    assert "Page 2/2" in query.edits[-1][0]


@pytest.mark.asyncio
async def test_downloads_view_out_of_range_page_clamped():
    cart = FakeCartService(_make_cart_items(3, "completed"))
    service, _, _ = make_service(INTERACTIVE_TELEGRAM, cart=cart)
    text, _ = await service._build_downloads_view(page=99)
    assert "Page 1/1" in text


@pytest.mark.asyncio
async def test_downloads_view_shows_clear_buttons_with_counts():
    cart = FakeCartService(
        [
            {"id": "a", "name": "Done", "content_type": "vod", "status": "completed"},
            {"id": "b", "name": "Broken", "content_type": "vod", "status": "failed", "error": "x"},
            {"id": "c", "name": "Active", "content_type": "vod", "status": "downloading", "progress": 10},
        ]
    )
    service, _, _ = make_service(INTERACTIVE_TELEGRAM, cart=cart)
    text, markup = await service._build_downloads_view()
    finished_button = _find_button(markup, "Clear finished")
    all_button = _find_button(markup, "Clear all")
    assert finished_button is not None and "(2)" in finished_button.text
    assert all_button is not None and "(2)" in all_button.text  # everything except the downloading item
    assert finished_button.callback_data.startswith("c|")
    assert all_button.callback_data.startswith("c|")


@pytest.mark.asyncio
async def test_cart_clear_finished_requires_confirmation_then_clears():
    cart = FakeCartService(
        [
            {"id": "a", "name": "Done", "content_type": "vod", "status": "completed"},
            {"id": "b", "name": "Broken", "content_type": "vod", "status": "failed", "error": "x"},
            {"id": "c", "name": "Active", "content_type": "vod", "status": "queued"},
        ]
    )
    service, _, _ = make_service(INTERACTIVE_TELEGRAM, cart=cart)
    _, markup = await service._build_downloads_view()
    clear_button = _find_button(markup, "Clear finished")

    # Step 1: confirmation prompt, nothing removed yet.
    query = FakeCallbackQuery("222", clear_button.callback_data)
    await service._handle_cart_clear(query, clear_button.callback_data.split("|", 1)[1])
    assert "Clear" in query.edits[-1][0] and "cannot be undone" in query.edits[-1][0]
    assert len(cart._download_cart) == 3

    # Step 2: confirm — finished items removed, queued item kept.
    confirm_button = _find_button(query.edits[-1][1]["reply_markup"], "Yes, clear")
    confirm_query = FakeCallbackQuery("222", confirm_button.callback_data)
    await service._handle_cart_clear(confirm_query, confirm_button.callback_data.split("|", 1)[1])
    assert [item["id"] for item in cart._download_cart] == ["c"]
    assert any("Cleared 2 item(s)" in edit[0] for edit in confirm_query.edits)


@pytest.mark.asyncio
async def test_cart_clear_all_keeps_only_downloading():
    cart = FakeCartService(
        [
            {"id": "a", "name": "Done", "content_type": "vod", "status": "completed"},
            {"id": "b", "name": "Queued", "content_type": "vod", "status": "queued"},
            {"id": "c", "name": "Active", "content_type": "vod", "status": "downloading", "progress": 10},
        ]
    )
    service, _, _ = make_service(INTERACTIVE_TELEGRAM, cart=cart)
    _, markup = await service._build_downloads_view()
    clear_button = _find_button(markup, "Clear all")

    query = FakeCallbackQuery("222", clear_button.callback_data)
    await service._handle_cart_clear(query, clear_button.callback_data.split("|", 1)[1])
    confirm_button = _find_button(query.edits[-1][1]["reply_markup"], "Yes, clear")
    confirm_query = FakeCallbackQuery("222", confirm_button.callback_data)
    await service._handle_cart_clear(confirm_query, confirm_button.callback_data.split("|", 1)[1])
    assert [item["id"] for item in cart._download_cart] == ["c"]


@pytest.mark.asyncio
async def test_cart_clear_with_nothing_to_clear_reports_note():
    cart = FakeCartService(
        [{"id": "a", "name": "Active", "content_type": "vod", "status": "downloading", "progress": 10}]
    )
    service, _, _ = make_service(INTERACTIVE_TELEGRAM, cart=cart)
    sid = service._remember({"action": "clear", "mode": "finished", "page": 1})
    query = FakeCallbackQuery("222", f"c|{sid}")
    await service._handle_cart_clear(query, sid)
    assert any("Nothing to clear" in edit[0] for edit in query.edits)
    assert len(cart._download_cart) == 1


@pytest.mark.asyncio
async def test_cart_clear_expired_button():
    service, _, cart = make_service(INTERACTIVE_TELEGRAM)
    query = FakeCallbackQuery("222", "c|deadbeef")
    await service._handle_cart_clear(query, "deadbeef")
    assert any("expired" in edit[0] for edit in query.edits)
    assert cart._download_cart == []


@pytest.mark.asyncio
async def test_cart_add_callback_uses_cart_service():
    service, _, cart = make_service(INTERACTIVE_TELEGRAM)
    short_id = service._remember(
        {
            "action": "cart_add",
            "content_type": "vod",
            "source_id": "src1",
            "stream_id": "v1",
            "name": "Movie One",
            "icon": "",
            "group": "Movies",
            "container_extension": "mp4",
        }
    )
    update = FakeCallbackUpdate("222", f"a|{short_id}")

    await service._on_callback(update, SimpleNamespace())

    assert update.callback_query.answers == [""]  # acknowledged immediately
    assert len(cart.added_payloads) == 1
    assert cart.added_payloads[0]["name"] == "Movie One"
    assert any("Added to cart" in edit[0] for edit in update.callback_query.edits)


@pytest.mark.asyncio
async def test_cart_add_callback_expired_button():
    service, _, cart = make_service(INTERACTIVE_TELEGRAM)
    update = FakeCallbackUpdate("222", "a|deadbeef")

    await service._on_callback(update, SimpleNamespace())

    assert cart.added_payloads == []
    assert any("expired" in edit[0] for edit in update.callback_query.edits)


@pytest.mark.asyncio
async def test_callback_from_unauthorized_user_is_ignored():
    service, _, cart = make_service(INTERACTIVE_TELEGRAM)
    short_id = service._remember({"action": "cart_add", "content_type": "vod", "name": "X"})
    update = FakeCallbackUpdate("999", f"a|{short_id}")

    await service._on_callback(update, SimpleNamespace())

    assert cart.added_payloads == []
    assert update.callback_query.answers == ["Not authorized"]
    assert update.callback_query.edits == []


@pytest.mark.asyncio
async def test_status_command_includes_catalogue_and_cart():
    cart = FakeCartService([{"id": "i1", "name": "Done", "content_type": "vod", "status": "completed"}])
    service, _, _ = make_service(INTERACTIVE_TELEGRAM, cart=cart)
    service._bot_username = "xtreamfilter_bot"
    update = FakeUpdate("222")

    await service._cmd_status(update, SimpleNamespace())

    text = update.effective_message.replies[0][0]
    assert "XtreamFilter status" in text
    assert "Completed: 1" in text
    assert "@xtreamfilter_bot" in text


# ---------------------------------------------------------------------------
# Search with source filter rules (--filtered)
# ---------------------------------------------------------------------------

FILTERED_SOURCES_CONFIG = {
    "sources": [
        {
            "id": "src1",
            "filters": {
                "series": {
                    "groups": [{"type": "include", "match": "contains", "value": "drama"}]
                }
            },
        }
    ]
}

REGEX_SOURCES_CONFIG = {
    "sources": [
        {
            "id": "src1",
            "filters": {
                "series": {
                    "groups": [{"type": "include", "match": "regex", "value": "^Drama"}]
                }
            },
        }
    ]
}


@pytest.mark.asyncio
async def test_search_filtered_flag_pushes_rules_to_sql():
    items = [
        {
            "name": "Breaking Bad",
            "id": "s1",
            "source_id": "src1",
            "source_name": "Main",
            "content_type": "series",
            "icon": "",
            "group": "Drama",
        }
    ]
    service, cache, _ = make_service(INTERACTIVE_TELEGRAM, cache=FakeCacheService(items), config=FILTERED_SOURCES_CONFIG)
    update = FakeUpdate("222")
    context = SimpleNamespace(args=["breaking", "--filtered", "series"])

    await service._cmd_search(update, context)

    assert cache.last_search_content_types == ["series"]
    assert cache.last_browse_kwargs.get("search") == "breaking"
    rules_sql = cache.last_browse_kwargs.get("extra_where_sql")
    assert rules_sql and "xf_filter_norm" in rules_sql
    assert cache.last_browse_kwargs.get("extra_where_params") == ["src1", "series", "drama"]
    text, _ = update.effective_message.replies[0]
    assert "source filters applied" in text


@pytest.mark.asyncio
async def test_search_filtered_short_flag_alias():
    service, cache, _ = make_service(INTERACTIVE_TELEGRAM, config=FILTERED_SOURCES_CONFIG)
    update = FakeUpdate("222")

    await service._cmd_search(update, SimpleNamespace(args=["x", "--sf"]))

    assert cache.last_browse_kwargs.get("extra_where_sql")


@pytest.mark.asyncio
async def test_search_filtered_python_fallback_for_regex_rules():
    items = [
        {
            "name": "Keep Show",
            "id": "s1",
            "source_id": "src1",
            "source_name": "Main",
            "content_type": "series",
            "icon": "",
            "group": "Drama",
        },
        {
            "name": "Drop Show",
            "id": "s2",
            "source_id": "src1",
            "source_name": "Main",
            "content_type": "series",
            "icon": "",
            "group": "Comedy",
        },
    ]
    cache = FakeCacheService(items)
    service, _, _ = make_service(INTERACTIVE_TELEGRAM, cache=cache, config=REGEX_SOURCES_CONFIG)
    update = FakeUpdate("222")

    await service._cmd_search(update, SimpleNamespace(args=["show", "--filtered"]))

    # Untranslatable (regex) rule → bounded slim scan + hydration of the window
    assert cache.last_browse_kwargs.get("_slim") is True
    assert cache.hydrate_calls and cache.hydrate_calls[0] == [("s1", "src1", "series")]
    text, _ = update.effective_message.replies[0]
    assert "Keep Show" in text
    assert "Drop Show" not in text


def test_search_filter_flag_detection_is_dash_tolerant():
    # ASCII hyphens and the short alias
    assert _is_search_filter_flag("--filtered")
    assert _is_search_filter_flag("--sf")
    # Unicode dashes autocorrected by messaging clients (em, en, minus, ...)
    assert _is_search_filter_flag("\u2014filtered")  # em dash
    assert _is_search_filter_flag("\u2013filtered")  # en dash
    assert _is_search_filter_flag("\u2212filtered")  # minus sign
    assert _is_search_filter_flag("-filtered")  # single hyphen
    assert _is_search_filter_flag("\u2014SF")  # em dash + upper case
    # Bare words are never flags
    assert not _is_search_filter_flag("filtered")
    assert not _is_search_filter_flag("sf")
    assert not _is_search_filter_flag("vod")
    assert not _is_search_filter_flag("--")
    assert not _is_search_filter_flag("")


@pytest.mark.asyncio
async def test_search_em_dash_flag_applies_source_filters():
    """The exact user input '/search <query> —filtered' (em dash) must filter."""
    items = [
        {
            "name": "Breaking Bad",
            "id": "s1",
            "source_id": "src1",
            "source_name": "Main",
            "content_type": "series",
            "icon": "",
            "group": "Drama",
        }
    ]
    service, cache, _ = make_service(INTERACTIVE_TELEGRAM, cache=FakeCacheService(items), config=FILTERED_SOURCES_CONFIG)
    update = FakeUpdate("222")
    context = SimpleNamespace(args=["breaking", "\u2014filtered"])

    await service._cmd_search(update, context)

    rules_sql = cache.last_browse_kwargs.get("extra_where_sql")
    assert rules_sql and "xf_filter_norm" in rules_sql
    assert cache.last_browse_kwargs.get("search") == "breaking"
    text, _ = update.effective_message.replies[0]
    assert "source filters applied" in text


@pytest.mark.asyncio
async def test_search_bare_filtered_word_stays_in_query():
    """A query containing the word 'filtered' (no dash) is not treated as a flag."""
    items = [
        {
            "name": "The Filtered World",
            "id": "v1",
            "source_id": "src1",
            "source_name": "Main",
            "content_type": "vod",
            "icon": "",
            "group": "",
        }
    ]
    service, cache, _ = make_service(INTERACTIVE_TELEGRAM, cache=FakeCacheService(items), config=FILTERED_SOURCES_CONFIG)
    update = FakeUpdate("222")

    await service._cmd_search(update, SimpleNamespace(args=["filtered", "world"]))

    assert cache.last_browse_kwargs.get("extra_where_sql") is None
    assert cache.last_browse_kwargs.get("search") == "filtered world"
    text, _ = update.effective_message.replies[0]
    assert "source filters applied" not in text


# ---------------------------------------------------------------------------
# Category browsing (/categories)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_categories_command_shows_content_type_buttons():
    service, _, _ = make_service(INTERACTIVE_TELEGRAM)
    update = FakeUpdate("222")

    await service._cmd_categories(update, SimpleNamespace(args=[]))

    text, kwargs = update.effective_message.replies[0]
    assert "Browse the catalogue" in text
    buttons = [button for row in kwargs["reply_markup"].inline_keyboard for button in row]
    labels = {button.text for button in buttons}
    assert labels == {"📡 Live", "🎬 VOD", "📺 Series", "⭐ Custom"}
    assert all(button.callback_data.startswith("p|") for button in buttons)


@pytest.mark.asyncio
async def test_groups_view_pagination_and_group_open():
    groups = [{"name": f"Group {i:02d}", "count": i * 10} for i in range(1, 31)]
    items = [
        {
            "name": "Channel One",
            "id": "l1",
            "source_id": "src1",
            "source_name": "Main",
            "content_type": "live",
            "icon": "",
            "group": "Group 01",
        }
    ]
    cache = FakeCacheService(items, group_counts=groups)
    service, _, _ = make_service(INTERACTIVE_TELEGRAM, cache=cache)

    update = FakeUpdate("222")
    await service._cmd_categories(update, SimpleNamespace(args=["live"]))

    text, kwargs = update.effective_message.replies[0]
    assert "30 group(s)" in text
    assert "page 1/3" in text
    rows = kwargs["reply_markup"].inline_keyboard
    assert len(rows) == 13  # 12 group buttons (one per row) + navigation row
    assert len(rows[0]) == 1
    nav_button = next(button for button in rows[-1] if "Next" in button.text)

    # Clicking Next renders page 2 of the group list
    nav_update = FakeCallbackUpdate("222", nav_button.callback_data)
    await service._on_callback(nav_update, SimpleNamespace())
    text_page2 = nav_update.callback_query.edits[-1][0]
    assert "page 2/3" in text_page2

    # Clicking a group button renders its items with add-to-cart buttons
    group_button = rows[0][0]
    items_update = FakeCallbackUpdate("222", group_button.callback_data)
    await service._on_callback(items_update, SimpleNamespace())
    text_items, kwargs_items = items_update.callback_query.edits[-1]
    assert "Group 01" in text_items
    assert "Channel One" in text_items
    item_buttons = [button for row in kwargs_items["reply_markup"].inline_keyboard for button in row]
    assert any(button.text.startswith("➕") for button in item_buttons)
    assert cache.last_browse_kwargs.get("group") == "Group 01"


@pytest.mark.asyncio
async def test_custom_categories_list_and_browse_applies_source_filters():
    cats = [
        {
            "id": "cat-1",
            "name": "My Movies",
            "icon": "",
            "mode": "manual",
            "content_types": ["vod"],
            "use_source_filters": True,
            "item_count": 2,
        },
        {
            "id": "cat-2",
            "name": "Kids Auto",
            "icon": "",
            "mode": "automatic",
            "content_types": ["series"],
            "use_source_filters": False,
            "item_count": 5,
        },
    ]
    items = [
        {
            "name": "Movie A",
            "id": "v1",
            "source_id": "src1",
            "source_name": "Main",
            "content_type": "vod",
            "icon": "",
            "group": "Movies",
        }
    ]
    config = {
        "sources": [
            {
                "id": "src1",
                "filters": {
                    "vod": {"channels": [{"type": "exclude", "match": "contains", "value": "xxx"}]}
                },
            }
        ]
    }
    cache = FakeCacheService(items)
    service, _, _ = make_service(INTERACTIVE_TELEGRAM, cache=cache, config=config, categories=cats)

    update = FakeUpdate("222")
    await service._cmd_categories(update, SimpleNamespace(args=["custom"]))

    text, kwargs = update.effective_message.replies[0]
    assert "My Movies" in text
    assert "Kids Auto" in text
    assert "2 item(s)" in text

    # Opening a category with use_source_filters pushes the rules down to SQL
    category_button = kwargs["reply_markup"].inline_keyboard[0][0]
    items_update = FakeCallbackUpdate("222", category_button.callback_data)
    await service._on_callback(items_update, SimpleNamespace())
    text_items, _ = items_update.callback_query.edits[-1]
    assert "My Movies" in text_items
    assert "Movie A" in text_items
    assert cache.last_browse_kwargs.get("category_id") == "cat-1"
    assert cache.last_browse_kwargs.get("category_mode") == "manual"
    assert cache.last_browse_kwargs.get("extra_where_sql")


@pytest.mark.asyncio
async def test_custom_categories_without_category_service():
    service, _, _ = make_service(INTERACTIVE_TELEGRAM)
    service.category_service = None

    text, markup = await service._build_custom_categories_view()

    assert "unavailable" in text
    assert markup is None


@pytest.mark.asyncio
async def test_browse_nav_expired_button():
    service, _, _ = make_service(INTERACTIVE_TELEGRAM)
    update = FakeCallbackUpdate("222", "p|deadbeef")

    await service._on_callback(update, SimpleNamespace())

    assert any("expired" in edit[0] for edit in update.callback_query.edits)


# ---------------------------------------------------------------------------
# Config plumbing
# ---------------------------------------------------------------------------


def test_parse_chat_id_list_variants():
    assert _parse_chat_id_list("111, 222\n333") == ["111", "222", "333"]
    assert _parse_chat_id_list(["111", " 111 ", "222"]) == ["111", "222"]
    assert _parse_chat_id_list(None) == []
    assert _parse_chat_id_list("") == []


def test_default_telegram_config_includes_interactive_fields(tmp_path):
    cfg = ConfigService(str(tmp_path))
    cfg.load()
    telegram = cfg.get_telegram_config()
    assert telegram["interactive_enabled"] is False
    assert telegram["allowed_chat_ids"] == []
    assert telegram["admin_chat_ids"] == []


def test_bot_status_snapshot():
    service, _, _ = make_service(INTERACTIVE_TELEGRAM)
    status = service.get_status()
    assert status["interactive_enabled"] is True
    assert status["configured"] is True
    assert status["running"] is False
    assert status["allowed_chat_count"] == 1
    assert status["admin_chat_count"] == 2  # explicit admin + default chat_id admin
