"""Interactive Telegram bot — commands and inline buttons on top of the existing services.

Runs python-telegram-bot in long-polling mode inside the FastAPI event loop so no
public URL/webhook is required. Access is controlled through an allowlist of chat
IDs stored in the Telegram config; the notification ``chat_id`` is always treated
as a default admin.

Callback data is limited to 64 bytes by Telegram, so dynamic payloads (search
results, cart/download/monitor actions) are stored in a short-lived in-memory
map and referenced through short IDs (e.g. ``a|3f2ab91c``).
"""
from __future__ import annotations

import asyncio
import html
import itertools
import logging
import os
import re
import time
import uuid
from typing import TYPE_CHECKING, Any

from telegram import InlineKeyboardButton, InlineKeyboardMarkup, Update
from telegram.constants import ParseMode
from telegram.error import BadRequest, Forbidden, InvalidToken, TelegramError
from telegram.ext import (
    Application,
    CallbackQueryHandler,
    CommandHandler,
    ContextTypes,
    MessageHandler,
    filters,
)

from app.clock import now_iso
from app.services.filter_service import normalize_name, should_include, source_rules_predicate

if TYPE_CHECKING:
    from app.services.cache_service import CacheService
    from app.services.cart_service import CartService
    from app.services.category_service import CategoryService
    from app.services.config_service import ConfigService
    from app.services.monitor_service import MonitorService

logger = logging.getLogger(__name__)

_SHORT_ID_TTL_SECONDS = 3600
_SHORT_ID_MAX_ENTRIES = 2000
_SEARCH_PAGE_SIZE = 10
_BROWSE_PAGE_SIZE = 10
_GROUPS_PAGE_SIZE = 12
_CUSTOM_CATEGORIES_LIMIT = 30
_DOWNLOADS_LIST_LIMIT = 12
_ALLOWED_UPDATES = ["message", "callback_query"]
# Seconds before each new try to start the bot; the last one repeats.
_START_RETRY_WAITS = (5, 15, 30, 60, 120, 300)

# Words accepted after /search (behind any dash) to apply the configured
# source filter rules, e.g. "--filtered" or "--sf".
_SEARCH_FILTER_FLAG_WORDS = {"filtered", "sf"}

# Dash-like characters messaging clients may substitute for the ASCII hyphen,
# so an autocorrected em dash ("—filtered") still works as a filter flag.
_DASH_CHARS = "‐‑‒–—―−﹣－"


def _is_search_filter_flag(token: str) -> bool:
    """True for /search filter flags such as --filtered, —filtered or --sf.

    Any dash-like character may stand in for the ASCII hyphen; a bare word
    without a leading dash (e.g. "filtered") is not treated as a flag.
    """
    text = token.strip().lower().translate(str.maketrans(_DASH_CHARS, "-" * len(_DASH_CHARS)))
    if not text.startswith("-"):
        return False
    return text.lstrip("-") in _SEARCH_FILTER_FLAG_WORDS

# Bounded Python-scan fallback for source rules SQL cannot express
# (mirrors the web browse route fallback semantics).
_FILTERED_SCAN_BATCH = 500
_FILTERED_SCAN_CAP = 20000

_CONTENT_TYPE_ICONS = {"live": "📡", "vod": "🎬", "series": "📺"}
_STATUS_ICONS = {
    "queued": "⏳",
    "downloading": "⬇️",
    "completed": "✅",
    "failed": "❌",
    "cancelled": "🚫",
    "move_failed": "📁",
}

# Maps the optional trailing type keyword of /search to browse content types.
_SEARCH_TYPE_KEYWORDS: dict[str, list[str]] = {
    "all": ["live", "vod", "series"],
    "vod": ["vod"],
    "movies": ["vod"],
    "films": ["vod"],
    "series": ["series"],
    "live": ["live"],
    "tv": ["series"],
}


def _esc(value: Any) -> str:
    """HTML-escape a value for safe use in Telegram HTML messages."""
    return html.escape(str(value if value is not None else ""), quote=True)


def _trunc(value: str, limit: int) -> str:
    value = str(value or "")
    return value if len(value) <= limit else value[: limit - 1] + "…"


def _format_bytes(size: Any) -> str:
    try:
        value = float(size or 0)
    except (TypeError, ValueError):
        return "0 B"
    if value <= 0:
        return "0 B"
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if abs(value) < 1024:
            return f"{value:.1f} {unit}"
        value /= 1024
    return f"{value:.1f} PB"


def _format_duration(seconds: float) -> str:
    if seconds == float("inf"):
        return "never"
    seconds = int(seconds)
    if seconds < 60:
        return f"{seconds}s"
    if seconds < 3600:
        return f"{seconds // 60}m"
    if seconds < 86400:
        return f"{seconds // 3600}h {(seconds % 3600) // 60}m"
    return f"{seconds // 86400}d {(seconds % 86400) // 3600}h"


def _item_display_name(item: dict) -> str:
    """Human-readable name for a cart item (series episodes include SxxExx)."""
    if item.get("content_type") == "series" and item.get("series_name"):
        name = item["series_name"]
        season = str(item.get("season", 1) or 1).zfill(2)
        episode = str(item.get("episode_num", 0) or 0).zfill(2)
        name += f" S{season}E{episode}"
        if item.get("episode_title"):
            name += f" - {item['episode_title']}"
        return name
    return item.get("name") or "Unknown"


def _passes_source_filters(item: dict, sources_config: dict) -> bool:
    """Python-side source filter check (mirrors the web browse route fallback).

    Items from sources without configured rules always pass through; configured
    sources apply their include/exclude group and channel rules.
    """
    src_id = item.get("source_id", "")
    if src_id not in sources_config:
        return True
    source_cfg = sources_config[src_id]
    content_filters = source_cfg.get("filters", {}).get(item.get("content_type", ""), {})
    if content_filters.get("groups") and not should_include(item.get("group", ""), content_filters["groups"]):
        return False
    if content_filters.get("channels") and not should_include(item.get("name", ""), content_filters["channels"]):
        return False
    return True


class TelegramBotService:
    """Runs the interactive Telegram bot (long polling) alongside the web app."""

    def __init__(
        self,
        config_service: ConfigService,
        cache_service: CacheService,
        cart_service: CartService,
        monitor_service: MonitorService,
        category_service: CategoryService | None = None,
    ):
        self.config_service = config_service
        self.cache_service = cache_service
        self.cart_service = cart_service
        self.monitor_service = monitor_service
        self.category_service = category_service

        self._application: Application | None = None
        self._bot_username: str | None = None
        self._init_error: str | None = None
        self._poll_error: str | None = None
        self._worth_retrying = False
        self._retry_task: asyncio.Task | None = None
        # The start of the app and a change of settings can overlap: two bots
        # on one token make Telegram refuse both.
        self._lifecycle_lock = asyncio.Lock()
        self._short_store: dict[str, tuple[float, dict]] = {}
        self._short_counter = 0

    # ------------------------------------------------------------------
    # Config / access control
    # ------------------------------------------------------------------

    def _telegram_config(self) -> dict:
        return self.config_service.get_telegram_config()

    @staticmethod
    def _clean_chat_ids(values: Any) -> set[str]:
        if not isinstance(values, list):
            return set()
        return {str(value).strip() for value in values if str(value).strip()}

    def _admin_chat_ids(self) -> set[str]:
        cfg = self._telegram_config()
        admins = self._clean_chat_ids(cfg.get("admin_chat_ids"))
        default_admin = str(cfg.get("chat_id", "")).strip()
        if default_admin:
            admins.add(default_admin)
        return admins

    def _is_authorized(self, chat_id: str) -> bool:
        cfg = self._telegram_config()
        if not cfg.get("interactive_enabled"):
            return False
        allowed = self._clean_chat_ids(cfg.get("allowed_chat_ids"))
        return chat_id in allowed or chat_id in self._admin_chat_ids()

    def _is_admin(self, chat_id: str) -> bool:
        return chat_id in self._admin_chat_ids()

    # ------------------------------------------------------------------
    # Short-ID store (callback_data payload indirection)
    # ------------------------------------------------------------------

    def _remember(self, payload: dict) -> str:
        self._short_counter += 1
        short_id = f"{self._short_counter:x}{uuid.uuid4().hex[:8]}"
        now = time.time()
        self._prune_store(now)
        self._short_store[short_id] = (now + _SHORT_ID_TTL_SECONDS, payload)
        return short_id

    def _recall(self, short_id: str) -> dict | None:
        entry = self._short_store.get(short_id)
        if entry is None:
            return None
        expires_at, payload = entry
        if expires_at < time.time():
            self._short_store.pop(short_id, None)
            return None
        return payload

    def _prune_store(self, now: float) -> None:
        if len(self._short_store) < _SHORT_ID_MAX_ENTRIES:
            return
        for key in [key for key, (expires_at, _) in self._short_store.items() if expires_at < now]:
            self._short_store.pop(key, None)
        while len(self._short_store) >= _SHORT_ID_MAX_ENTRIES:
            oldest_key = min(self._short_store, key=lambda key: self._short_store[key][0])
            self._short_store.pop(oldest_key, None)

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    async def initialize(self) -> bool:
        """(Re)build the PTB application from the current config.

        Returns True when the bot is enabled and ready, False otherwise (also
        when disabled — not an error).
        """
        cfg = self._telegram_config()
        token = str(cfg.get("bot_token", "")).strip()
        self._application = None
        self._bot_username = None
        self._init_error = None
        self._worth_retrying = False
        if not cfg.get("interactive_enabled") or not token:
            return False
        application = None
        try:
            application = Application.builder().token(token).concurrent_updates(True).build()
            self._register_handlers(application)
            await application.initialize()
            me = await application.bot.get_me()
        except Exception as exc:
            self._note_failure("initialization failed", exc)
            await self._release(application)
            return False
        except asyncio.CancelledError:
            await self._release(application)
            raise
        self._bot_username = me.username
        self._application = application
        logger.info(f"Interactive Telegram bot initialized as @{me.username}")
        return True

    def _note_failure(self, what: str, exc: Exception) -> None:
        """Remember why the bot is off. A refused token is not tried again."""
        reason = str(exc)
        token = str(self._telegram_config().get("bot_token", "")).strip()
        if token:
            # Telegram's answer repeats the token, which must stay on the server.
            reason = reason.replace(token, "***")
        self._init_error = reason
        self._worth_retrying = not isinstance(exc, (InvalidToken, Forbidden, BadRequest))
        logger.error(f"Interactive Telegram bot {what}: {reason}")

    @staticmethod
    async def _release(application: Application | None) -> None:
        """Close the connections of an application that did not start."""
        if application is None:
            return
        for close in (application.shutdown, application.bot.shutdown):
            try:
                await close()
            except Exception as exc:
                logger.debug(f"Could not release the Telegram bot: {exc}")

    def _is_running(self) -> bool:
        application = self._application
        return bool(application is not None and application.updater is not None and application.updater.running)

    async def start(self) -> None:
        """Start long polling. No-op when the interactive bot is disabled.

        Without network at that moment, new tries follow on their own.
        """
        async with self._lifecycle_lock:
            await self._start()

    async def _start(self) -> None:
        if self._is_running():
            return
        if not await self._try_to_start() and self._worth_retrying:
            if self._retry_task is None or self._retry_task.done():
                self._retry_task = asyncio.create_task(self._keep_trying())

    async def _try_to_start(self) -> bool:
        if not await self.initialize():
            return False
        application = self._application
        try:
            await application.start()
            await application.updater.start_polling(
                drop_pending_updates=True,
                allowed_updates=_ALLOWED_UPDATES,
                error_callback=self._on_poll_error,
            )
        except Exception as exc:
            await self._stop_application()
            self._note_failure("failed to start polling", exc)
            return False
        self._poll_error = None
        logger.info("Interactive Telegram bot polling started")
        return True

    async def _keep_trying(self) -> None:
        for tries in itertools.count():
            await asyncio.sleep(_START_RETRY_WAITS[min(tries, len(_START_RETRY_WAITS) - 1)])
            async with self._lifecycle_lock:
                if self._is_running() or await self._try_to_start() or not self._worth_retrying:
                    return

    async def stop(self) -> None:
        """Stop polling and release the PTB application (graceful shutdown)."""
        await self._stop_trying()
        async with self._lifecycle_lock:
            # A start that was under way may have planned new tries since.
            await self._stop_trying()
            await self._stop_application()

    async def _stop_trying(self) -> None:
        task, self._retry_task = self._retry_task, None
        if task is not None:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    async def _stop_application(self) -> None:
        application = self._application
        self._application = None
        if application is None:
            return
        try:
            if application.updater is not None and application.updater.running:
                await application.updater.stop()
            if application.running:
                await application.stop()
            await application.shutdown()
            logger.info("Interactive Telegram bot stopped")
        except Exception as exc:
            logger.error(f"Error while stopping the interactive Telegram bot: {exc}")

    async def reload(self) -> None:
        """Restart the bot from the current config (used after config changes)."""
        await self._stop_trying()
        async with self._lifecycle_lock:
            await self._stop_trying()
            await self._stop_application()
            await self._start()

    def get_status(self) -> dict:
        """Snapshot of the bot runtime state, for the web UI status endpoint."""
        cfg = self._telegram_config()
        running = self._is_running()
        return {
            "interactive_enabled": bool(cfg.get("interactive_enabled", False)),
            "configured": bool(str(cfg.get("bot_token", "")).strip()),
            "running": running,
            "bot_username": self._bot_username,
            "allowed_chat_count": len(self._clean_chat_ids(cfg.get("allowed_chat_ids"))),
            "admin_chat_count": len(self._admin_chat_ids()),
            "error": self._init_error or self._poll_error,
            "retrying": bool(self._retry_task is not None and not self._retry_task.done()),
        }

    def _on_poll_error(self, error: TelegramError) -> None:
        self._poll_error = str(error)
        logger.error(f"Interactive Telegram bot polling error: {error}")

    def _register_handlers(self, application: Application) -> None:
        application.add_handler(CommandHandler("start", self._cmd_start))
        application.add_handler(CommandHandler("help", self._cmd_help))
        application.add_handler(CommandHandler("search", self._cmd_search))
        application.add_handler(CommandHandler("categories", self._cmd_categories))
        application.add_handler(CommandHandler("cat", self._cmd_categories))
        application.add_handler(CommandHandler("downloads", self._cmd_downloads))
        application.add_handler(CommandHandler("dl", self._cmd_downloads))
        application.add_handler(CommandHandler("monitors", self._cmd_monitors))
        application.add_handler(CommandHandler("status", self._cmd_status))
        application.add_handler(CommandHandler("refresh", self._cmd_refresh))
        application.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, self._on_free_text))
        application.add_handler(CallbackQueryHandler(self._on_callback))

    # ------------------------------------------------------------------
    # Reply helpers
    # ------------------------------------------------------------------

    async def _guard(self, update: Update) -> str | None:
        """Check chat authorization. Returns the chat ID when allowed, else None.

        Unauthorized chats receive a reply containing their own chat ID so an
        administrator can add it to the allowlist.
        """
        chat = update.effective_chat
        message = update.effective_message
        if chat is None or message is None:
            return None
        chat_id = str(chat.id)
        if self._is_authorized(chat_id):
            return chat_id
        try:
            await message.reply_text(
                "⛔ You are not authorized to use this bot.\n\n"
                f"Your chat ID: <code>{_esc(chat_id)}</code>\n"
                "Ask an administrator to add this ID to the allowed chat IDs.",
                parse_mode=ParseMode.HTML,
            )
        except TelegramError as exc:
            logger.error(f"Failed to send Telegram unauthorized reply: {exc}")
        return None

    async def _reply(self, update: Update, text: str, reply_markup: InlineKeyboardMarkup | None = None) -> None:
        message = update.effective_message
        if message is None:
            return
        try:
            await message.reply_text(text, parse_mode=ParseMode.HTML, reply_markup=reply_markup)
        except TelegramError as exc:
            logger.error(f"Failed to send Telegram reply: {exc}")

    async def _edit(self, query, text: str, reply_markup: InlineKeyboardMarkup | None = None) -> None:
        """Edit the callback's message, falling back to stripped plain text on HTML errors."""
        try:
            await query.edit_message_text(text, parse_mode=ParseMode.HTML, reply_markup=reply_markup)
        except TelegramError as exc:
            logger.warning(f"Telegram message edit failed ({exc}); retrying without formatting")
            try:
                plain = html.unescape(re.sub(r"<[^>]+>", "", text))
                await query.edit_message_text(plain, reply_markup=reply_markup)
            except TelegramError as inner_exc:
                logger.error(f"Telegram message edit failed twice: {inner_exc}")

    # ------------------------------------------------------------------
    # Commands
    # ------------------------------------------------------------------

    async def _cmd_start(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if await self._guard(update) is None:
            return
        await self._reply(
            update,
            "👋 <b>XtreamFilter bot</b>\n\n"
            "Browse your catalogue, add titles to the download cart and manage "
            "downloads and monitors from Telegram.\n\n"
            "Send /help to see all available commands.",
        )

    async def _cmd_help(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        chat_id = await self._guard(update)
        if chat_id is None:
            return
        admin_line = "\n/refresh — trigger a catalogue cache refresh (admin)" if self._is_admin(chat_id) else ""
        await self._reply(
            update,
            "🤖 <b>XtreamFilter bot commands</b>\n\n"
            "/search &lt;query&gt; [type] [--filtered] — search the catalogue\n"
            "   type: all (default), vod, series, live\n"
            "   --filtered: apply the configured source filter rules\n"
            "   example: /search breaking bad series --filtered\n"
            "You can also send a plain text message to search.\n\n"
            "/categories [live|vod|series|custom] — browse catalogue categories\n"
            "/downloads — download queue: status, pagination, retry, clear\n"
            "/monitors — list and remove series/movie monitors\n"
            "/status — system status overview\n"
            f"{admin_line}",
        )

    async def _cmd_search(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if await self._guard(update) is None:
            return
        raw_text = getattr(update.effective_message, "text", "") or ""
        chat = update.effective_chat
        logger.info(f"Telegram /search from chat {chat.id if chat else '?'}: {_trunc(raw_text, 120)!r}")
        args = list(context.args or [])
        use_source_filters = False
        kept_args: list[str] = []
        for arg in args:
            if _is_search_filter_flag(arg):
                use_source_filters = True
            else:
                kept_args.append(arg)
        args = kept_args
        content_types = ["live", "vod", "series"]
        if len(args) > 1 and args[-1].lower() in _SEARCH_TYPE_KEYWORDS:
            content_types = _SEARCH_TYPE_KEYWORDS[args[-1].lower()]
            args = args[:-1]
        query_text = " ".join(args).strip()
        if not query_text:
            await self._reply(update, "Usage: /search &lt;query&gt; [all|vod|series|live] [--filtered]")
            return
        await self._run_search(update, query_text, content_types, use_source_filters)

    async def _on_free_text(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if await self._guard(update) is None:
            return
        message = update.effective_message
        if message is None or not message.text:
            return
        chat = update.effective_chat
        logger.info(f"Telegram free text from chat {chat.id if chat else '?'}: {_trunc(message.text, 120)!r}")
        await self._run_search(update, message.text.strip(), ["live", "vod", "series"])

    async def _run_search(
        self, update: Update, query_text: str, content_types: list[str], use_source_filters: bool = False
    ) -> None:
        sources_config = self._sources_config() if use_source_filters else {}
        try:
            items, total, _capped = await self._query_browse(
                content_types, sources_config, 1, _SEARCH_PAGE_SIZE, search=query_text
            )
        except Exception as exc:
            logger.error(f"Telegram bot search failed: {exc}")
            await self._reply(update, "❌ Search failed. Is the catalogue cache populated?")
            return

        if not items:
            await self._reply(update, f"🔎 No results for <b>{_esc(_trunc(query_text, 100))}</b>.")
            return

        filter_note = " (source filters applied)" if sources_config else ""
        lines = [
            f"🔎 <b>{_esc(_trunc(query_text, 80))}</b> — {total} result(s), showing {len(items)}{filter_note}",
            "",
        ]
        item_lines, rows = self._build_item_entries(items)
        lines += item_lines

        markup = InlineKeyboardMarkup(rows) if rows else None
        await self._reply(update, "\n".join(lines), reply_markup=markup)

    def _build_item_entries(self, items: list[dict]) -> tuple[list[str], list[list[InlineKeyboardButton]]]:
        """Render browse/search items into display lines and ➕/📡 button rows."""
        lines: list[str] = []
        rows: list[list[InlineKeyboardButton]] = []
        for index, item in enumerate(items, start=1):
            content_type = item.get("content_type", "vod")
            icon = _CONTENT_TYPE_ICONS.get(content_type, "•")
            name = item.get("name") or "Unknown"
            source = item.get("source_name") or item.get("source_id") or "?"
            lines.append(f"{index}. {icon} <b>{_esc(_trunc(name, 90))}</b> — {_esc(source)}")

            add_payload = {
                "action": "cart_add",
                "content_type": content_type,
                "source_id": item.get("source_id", ""),
                "stream_id": item.get("id", ""),
                "name": name,
                "icon": item.get("icon", ""),
                "group": item.get("group", ""),
                "container_extension": item.get("container_extension", "mp4"),
            }
            if content_type == "series":
                add_payload["add_mode"] = "series"
                add_payload["series_id"] = item.get("id", "")
                add_payload["series_name"] = name
            add_id = self._remember(add_payload)
            row = [InlineKeyboardButton(f"➕ {index}. {_trunc(name, 24)}", callback_data=f"a|{add_id}")]
            if content_type == "series":
                monitor_id = self._remember(
                    {
                        "action": "monitor_add_series",
                        "source_id": item.get("source_id", ""),
                        "series_id": item.get("id", ""),
                        "series_name": name,
                        "source_name": item.get("source_name", ""),
                        "icon": item.get("icon", ""),
                        "tmdb_id": item.get("tmdb_id"),
                    }
                )
                row.append(InlineKeyboardButton(f"📡 {index}", callback_data=f"m|{monitor_id}"))
            rows.append(row)
        return lines, rows

    # ------------------------------------------------------------------
    # Category browsing (/categories)
    # ------------------------------------------------------------------

    def _sources_config(self) -> dict:
        """Configured sources keyed by id (same shape the browse route uses)."""
        return {s.get("id"): s for s in self.config_service.config.get("sources", [])}

    async def _query_browse(
        self,
        content_types: list[str],
        sources_config: dict,
        page: int,
        per_page: int,
        **browse_kwargs: Any,
    ) -> tuple[list[dict], int, bool]:
        """Query browse items, applying source filter rules when requested.

        Returns ``(items, total, capped)``. Uses SQL pushdown when every rule
        is translatable, otherwise falls back to a bounded Python scan — the
        same two strategies as the web browse route.
        """
        if not sources_config:
            result = await asyncio.to_thread(
                self.cache_service.browse_streams_db,
                content_types,
                page=page,
                per_page=per_page,
                **browse_kwargs,
            )
            return result.get("items") or [], int(result.get("total", 0)), False

        predicate = source_rules_predicate(sources_config, list(content_types))
        if predicate is not None:
            rules_sql, rules_params = predicate
            result = await asyncio.to_thread(
                self.cache_service.browse_streams_db,
                content_types,
                page=page,
                per_page=per_page,
                extra_where_sql=rules_sql,
                extra_where_params=rules_params,
                **browse_kwargs,
            )
            return result.get("items") or [], int(result.get("total", 0)), False

        return await self._scan_filtered_items(content_types, sources_config, browse_kwargs, page, per_page)

    async def _scan_filtered_items(
        self,
        content_types: list[str],
        sources_config: dict,
        browse_kwargs: dict,
        page: int,
        per_page: int,
    ) -> tuple[list[dict], int, bool]:
        """Bounded Python scan for source rules SQL cannot express (regex,
        case-sensitive, …). Scans slim rows in batches, keeps matching keys and
        hydrates only the requested page window."""
        matched_keys: list[tuple[str, str, str]] = []
        raw_page = 1
        raw_total: int | None = None
        scanned = 0
        capped = False
        requested_start = max(0, (page - 1) * per_page)

        while raw_total is None or (raw_page - 1) * _FILTERED_SCAN_BATCH < raw_total:
            result = await asyncio.to_thread(
                self.cache_service.browse_streams_db,
                content_types,
                page=raw_page,
                per_page=_FILTERED_SCAN_BATCH,
                _slim=True,
                **browse_kwargs,
            )
            if raw_total is None:
                raw_total = int(result.get("total", 0))
            rows = result.get("items") or []
            if not rows:
                break
            for item in rows:
                scanned += 1
                if not _passes_source_filters(item, sources_config):
                    continue
                matched_keys.append(
                    (str(item.get("id", "")), item.get("source_id", ""), item.get("content_type", ""))
                )
            if scanned >= _FILTERED_SCAN_CAP:
                capped = True
                break
            raw_page += 1

        window = matched_keys[requested_start : requested_start + per_page]
        items = await asyncio.to_thread(self.cache_service.hydrate_browse_items, window)
        return items, len(matched_keys), capped

    async def _cmd_categories(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if await self._guard(update) is None:
            return
        args = list(context.args or [])
        keyword = args[0].lower() if args else ""
        if keyword in ("live", "vod", "series"):
            page = 1
            if len(args) > 1 and args[1].isdigit():
                page = max(1, int(args[1]))
            try:
                text, markup = await self._build_groups_view(keyword, page)
            except Exception as exc:
                logger.error(f"Telegram bot groups view failed: {exc}")
                await self._reply(update, "❌ Could not load groups. Is the catalogue cache populated?")
                return
        elif keyword in ("custom", "cats", "mine"):
            text, markup = await self._build_custom_categories_view()
        else:
            rows = [
                [
                    InlineKeyboardButton(
                        "📡 Live",
                        callback_data=f"p|{self._remember({'action': 'groups_page', 'content_type': 'live', 'page': 1})}",
                    ),
                    InlineKeyboardButton(
                        "🎬 VOD",
                        callback_data=f"p|{self._remember({'action': 'groups_page', 'content_type': 'vod', 'page': 1})}",
                    ),
                ],
                [
                    InlineKeyboardButton(
                        "📺 Series",
                        callback_data=f"p|{self._remember({'action': 'groups_page', 'content_type': 'series', 'page': 1})}",
                    ),
                    InlineKeyboardButton(
                        "⭐ Custom",
                        callback_data=f"p|{self._remember({'action': 'custom_categories', 'page': 1})}",
                    ),
                ],
            ]
            text = (
                "🗂 <b>Browse the catalogue</b>\n\n"
                "Pick a content type to browse its groups, or explore your custom categories.\n"
                "Tip: /search supports --filtered to apply source filter rules."
            )
            markup = InlineKeyboardMarkup(rows)
        await self._reply(update, text, reply_markup=markup)

    async def _build_groups_view(self, content_type: str, page: int = 1) -> tuple[str, InlineKeyboardMarkup | None]:
        """Paginated list of catalogue groups for one content type."""
        groups = await asyncio.to_thread(self.cache_service.browse_group_counts_db, content_type)
        total = len(groups)
        total_pages = max(1, (total + _GROUPS_PAGE_SIZE - 1) // _GROUPS_PAGE_SIZE)
        page = min(max(1, page), total_pages)
        icon = _CONTENT_TYPE_ICONS.get(content_type, "•")
        chunk = groups[(page - 1) * _GROUPS_PAGE_SIZE : page * _GROUPS_PAGE_SIZE]

        header = f"🗂 <b>{icon} {content_type.capitalize()} groups</b> — {total} group(s)"
        if total_pages > 1:
            header += f", page {page}/{total_pages}"
        lines = [header, ""]

        rows: list[list[InlineKeyboardButton]] = []
        if not chunk:
            lines.append("No groups found.")
        for group_entry in chunk:
            name = group_entry.get("name") or "?"
            count = group_entry.get("count", 0)
            payload = {"action": "items_page", "content_type": content_type, "group": name, "page": 1}
            rows.append(
                [
                    InlineKeyboardButton(
                        _trunc(f"{name} ({count})", 56), callback_data=f"p|{self._remember(payload)}"
                    )
                ]
            )
        nav = self._nav_buttons(page, total_pages, lambda p: {"action": "groups_page", "content_type": content_type, "page": p})
        if nav:
            rows.append(nav)
        markup = InlineKeyboardMarkup(rows) if rows else None
        return "\n".join(lines), markup

    async def _build_custom_categories_view(self) -> tuple[str, InlineKeyboardMarkup | None]:
        """List user-defined custom categories with item counts."""
        if self.category_service is None:
            return "⛔ Category service unavailable.", None
        try:
            cats = await asyncio.to_thread(self.category_service.load_categories_summary)
        except Exception as exc:
            logger.error(f"Telegram bot failed to load category summary: {exc}")
            return "❌ Could not load categories.", None

        lines = ["⭐ <b>Custom categories</b>", ""]
        rows: list[list[InlineKeyboardButton]] = []
        shown = cats[:_CUSTOM_CATEGORIES_LIMIT]
        if not shown:
            lines.append("No custom categories configured.")
            return "\n".join(lines), None
        for cat in shown:
            name = cat.get("name") or "?"
            count = cat.get("item_count", 0)
            mode_label = "auto" if cat.get("mode") == "automatic" else "manual"
            lines.append(f"🗂 <b>{_esc(_trunc(name, 60))}</b> — {count} item(s), {mode_label}")
            payload = {
                "action": "items_page",
                "category_id": cat.get("id", ""),
                "category_mode": cat.get("mode", "manual"),
                "content_types": cat.get("content_types") or ["live", "vod", "series"],
                "apply_source_filters": bool(cat.get("use_source_filters")),
                "title": name,
                "page": 1,
            }
            rows.append(
                [
                    InlineKeyboardButton(
                        _trunc(f"📂 {name} ({count})", 56), callback_data=f"p|{self._remember(payload)}"
                    )
                ]
            )
        if len(cats) > len(shown):
            lines.append("")
            lines.append(f"… and {len(cats) - len(shown)} more (use the web UI).")
        markup = InlineKeyboardMarkup(rows) if rows else None
        return "\n".join(lines), markup

    async def _build_items_view(self, payload: dict) -> tuple[str, InlineKeyboardMarkup | None]:
        """Browse view for one group or custom category (paginated)."""
        page = max(1, int(payload.get("page", 1)))
        sources_config: dict = {}
        if payload.get("category_id"):
            content_types = list(payload.get("content_types") or ["live", "vod", "series"])
            browse_kwargs = {
                "category_id": payload.get("category_id", ""),
                "category_mode": payload.get("category_mode", "manual"),
            }
            title = _esc(_trunc(payload.get("title") or "Category", 60))
            if payload.get("apply_source_filters"):
                sources_config = self._sources_config()
        else:
            content_type = payload.get("content_type", "live")
            content_types = [content_type]
            group_name = payload.get("group", "")
            browse_kwargs = {"group": group_name}
            icon = _CONTENT_TYPE_ICONS.get(content_type, "•")
            title = f"{icon} {_esc(_trunc(group_name, 60))}"

        try:
            items, total, capped = await self._query_browse(content_types, sources_config, page, _BROWSE_PAGE_SIZE, **browse_kwargs)
        except Exception as exc:
            logger.error(f"Telegram bot browse failed: {exc}")
            return "❌ Browse failed. Is the catalogue cache populated?", None

        total_pages = (total + _BROWSE_PAGE_SIZE - 1) // _BROWSE_PAGE_SIZE if total > 0 else 0
        total_label = f"~{total}" if capped else str(total)
        header = f"📂 <b>{title}</b> — {total_label} item(s)"
        if total_pages > 1:
            header += f", page {page}/{total_pages}"
        if capped:
            header += " (partial scan)"
        lines = [header, ""]
        if not items:
            lines.append("No items found.")
        item_lines, rows = self._build_item_entries(items)
        lines += item_lines

        nav = self._nav_buttons(page, total_pages, lambda p: {**payload, "page": p})
        if nav:
            rows.append(nav)
        markup = InlineKeyboardMarkup(rows) if rows else None
        return "\n".join(lines), markup

    def _nav_buttons(self, page: int, total_pages: int, make_payload) -> list[InlineKeyboardButton]:
        """Prev/Next pagination buttons (empty list when single-page)."""
        buttons: list[InlineKeyboardButton] = []
        if page > 1:
            buttons.append(InlineKeyboardButton("◀️ Prev", callback_data=f"p|{self._remember(make_payload(page - 1))}"))
        if page < total_pages:
            buttons.append(InlineKeyboardButton("Next ▶️", callback_data=f"p|{self._remember(make_payload(page + 1))}"))
        return buttons

    async def _cmd_downloads(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if await self._guard(update) is None:
            return
        text, markup = await self._build_downloads_view()
        await self._reply(update, text, reply_markup=markup)

    async def _cmd_monitors(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if await self._guard(update) is None:
            return
        text, markup = self._build_monitors_view()
        await self._reply(update, text, reply_markup=markup)

    async def _cmd_status(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if await self._guard(update) is None:
            return
        text = await self._build_status_text()
        await self._reply(update, text)

    async def _cmd_refresh(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        chat_id = await self._guard(update)
        if chat_id is None:
            return
        if not self._is_admin(chat_id):
            await self._reply(update, "⛔ /refresh is restricted to administrators.")
            return
        cache = self.cache_service
        try:
            progress = await asyncio.to_thread(cache.load_refresh_progress)
        except Exception:
            progress = {}
        if progress.get("in_progress"):
            await self._reply(update, "⏳ A cache refresh is already in progress.")
            return
        if cache.is_maintenance_active():
            await self._reply(update, "⛔ Database maintenance is running; refresh not allowed.")
            return
        on_refreshed = None
        if self.category_service is not None:
            on_refreshed = self.category_service.refresh_pattern_categories_async
        started = cache.start_refresh(on_cache_refreshed=on_refreshed)
        if not started:
            await self._reply(update, "⛔ Could not start the refresh (already running or busy).")
            return
        await self._reply(update, "🔄 Cache refresh started in the background.")

    # ------------------------------------------------------------------
    # Callback routing
    # ------------------------------------------------------------------

    async def _on_callback(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        query = update.callback_query
        if query is None:
            return
        user = query.from_user
        chat = update.effective_chat
        chat_id = str(user.id) if user is not None else (str(chat.id) if chat is not None else "")
        if not self._is_authorized(chat_id):
            try:
                await query.answer("Not authorized", show_alert=False)
            except TelegramError:
                pass
            return
        try:
            await query.answer()
        except TelegramError:
            pass

        data = query.data or ""
        prefix, _, rest = data.partition("|")
        try:
            if prefix == "a":
                await self._handle_cart_add(query, rest)
            elif prefix == "m":
                await self._handle_monitor_add(query, rest)
            elif prefix == "d":
                await self._handle_download_item_action(query, rest)
            elif prefix == "x":
                await self._handle_monitor_remove(query, rest)
            elif prefix == "q":
                await self._handle_queue_action(query, rest)
            elif prefix == "w":
                await self._handle_downloads_page(query, rest)
            elif prefix == "c":
                await self._handle_cart_clear(query, rest)
            elif prefix == "p":
                await self._handle_browse_nav(query, rest)
            else:
                await self._edit(query, "❓ Unknown action.")
        except Exception as exc:
            logger.exception(f"Telegram bot callback failed: {exc}")
            try:
                await self._edit(query, "❌ Something went wrong. Check the XtreamFilter logs.")
            except TelegramError:
                pass

    # ------------------------------------------------------------------
    # Browse navigation (categories / groups / pagination)
    # ------------------------------------------------------------------

    async def _handle_browse_nav(self, query, short_id: str) -> None:
        payload = self._recall(short_id)
        if payload is None:
            await self._edit(query, "⌛ This button has expired. Run /categories or /search again.")
            return
        action = payload.get("action")
        try:
            if action == "groups_page":
                text, markup = await self._build_groups_view(payload.get("content_type", "live"), int(payload.get("page", 1)))
            elif action == "items_page":
                text, markup = await self._build_items_view(payload)
            elif action == "custom_categories":
                text, markup = await self._build_custom_categories_view()
            else:
                await self._edit(query, "❓ Unknown browse action.")
                return
        except Exception as exc:
            logger.exception(f"Telegram bot browse navigation failed: {exc}")
            await self._edit(query, "❌ Something went wrong. Check the XtreamFilter logs.")
            return
        await self._edit(query, text, reply_markup=markup)

    # ------------------------------------------------------------------
    # Cart actions
    # ------------------------------------------------------------------

    async def _handle_cart_add(self, query, short_id: str) -> None:
        payload = self._recall(short_id)
        if payload is None:
            await self._edit(query, "⌛ This button has expired. Run /search again.")
            return
        is_series = payload.get("content_type") == "series"
        if is_series:
            await self._edit(query, f"⏳ Adding <b>{_esc(_trunc(payload.get('name', ''), 60))}</b> series to cart…")
        result = await self.cart_service.add_to_cart(dict(payload))
        if result.get("error"):
            await self._edit(query, f"❌ {_esc(result['error'])}")
            return
        added = result.get("added", 0)
        skipped = result.get("skipped", 0)
        if is_series:
            message = f"✅ Series added to cart: {added} episode(s)"
            if skipped:
                message += f" ({skipped} already in cart)"
        else:
            message = f"✅ Added to cart: <b>{_esc(_trunc(payload.get('name', ''), 80))}</b>"
        message += "\n\nUse /downloads to manage the queue."
        await self._edit(query, message)

    # ------------------------------------------------------------------
    # Monitor actions
    # ------------------------------------------------------------------

    async def _handle_monitor_add(self, query, short_id: str) -> None:
        payload = self._recall(short_id)
        if payload is None:
            await self._edit(query, "⌛ This button has expired. Run /search again.")
            return
        series_name = (payload.get("series_name") or "").strip()
        source_id = payload.get("source_id") or None
        series_id = str(payload.get("series_id") or "")
        if not series_name or not series_id:
            await self._edit(query, "❌ Incomplete search result; cannot monitor this series.")
            return
        await self._edit(query, f"⏳ Monitoring <b>{_esc(_trunc(series_name, 60))}</b>…")

        monitor = self.monitor_service
        for entry in monitor._monitored_series:
            if source_id and entry.get("source_id") == source_id and entry.get("series_id") == series_id:
                await self._edit(query, "ℹ️ This series is already being monitored from this source.")
                return
            if not entry.get("source_id") and normalize_name(entry.get("series_name", "")) == normalize_name(series_name):
                await self._edit(query, "ℹ️ This series is already being monitored.")
                return

        entry = {
            "id": str(uuid.uuid4()),
            "series_name": series_name,
            "canonical_name": None,
            "series_id": series_id,
            "source_id": source_id,
            "source_name": payload.get("source_name") or None,
            "source_category": None,
            "monitor_sources": [],
            "custom_category_ids": [],
            "cover": payload.get("icon", "") or "",
            "tmdb_id": payload.get("tmdb_id") or None,
            "imdb_id": None,
            "scope": "new_only",
            "season_filter": None,
            "action": "both",
            "enabled": True,
            "known_episodes": [],
            "downloaded_episodes": [],
            "created_at": now_iso(),
            "last_checked": None,
            "last_new_count": 0,
        }
        try:
            entry["known_episodes"] = await monitor.build_known_episodes_snapshot(entry, "new_only", None)
        except Exception as exc:
            logger.warning(f"Telegram bot: failed to build known-episodes snapshot for '{series_name}': {exc}")
            entry["known_episodes"] = []
        monitor._monitored_series.append(entry)
        monitor.save_monitored()
        await self._edit(
            query,
            f"📡 Now monitoring <b>{_esc(_trunc(series_name, 80))}</b>.\n"
            "You will be notified when new episodes appear.\n\n"
            "Use /monitors to list or remove monitors.",
        )

    def _build_monitors_view(self) -> tuple[str, InlineKeyboardMarkup | None]:
        monitor = self.monitor_service
        series_entries = list(monitor._monitored_series)
        movie_entries = list(getattr(monitor, "_monitored_movies", []) or [])
        lines = ["📡 <b>Monitors</b>", ""]
        rows: list[list[InlineKeyboardButton]] = []

        if not series_entries and not movie_entries:
            lines.append("No monitors configured.")
            lines.append("")
            lines.append("Search a series (/search &lt;name&gt; series) and tap 📡 to monitor it.")
            return "\n".join(lines), None

        if series_entries:
            lines.append(f"📺 <b>Series ({len(series_entries)})</b>")
            for index, entry in enumerate(series_entries, start=1):
                state = "enabled" if entry.get("enabled", True) else "disabled"
                status = entry.get("status") or "watching"
                lines.append(
                    f"{index}. {_esc(_trunc(entry.get('series_name', 'Unknown'), 70))} — {state}, {status}"
                )
                rows.append(
                    [
                        InlineKeyboardButton(
                            f"🗑 {index}", callback_data=f"x|{self._remember({'kind': 'series', 'entry_id': entry.get('id', '')})}"
                        )
                    ]
                )
            lines.append("")

        if movie_entries:
            lines.append(f"🎬 <b>Movies ({len(movie_entries)})</b>")
            offset = len(series_entries)
            for index, entry in enumerate(movie_entries, start=1):
                state = "enabled" if entry.get("enabled", True) else "disabled"
                status = entry.get("status") or "watching"
                lines.append(
                    f"{offset + index}. {_esc(_trunc(entry.get('movie_name', 'Unknown'), 70))} — {state}, {status}"
                )
                rows.append(
                    [
                        InlineKeyboardButton(
                            f"🗑 {offset + index}",
                            callback_data=f"x|{self._remember({'kind': 'movie', 'entry_id': entry.get('id', '')})}",
                        )
                    ]
                )

        markup = InlineKeyboardMarkup(rows) if rows else None
        return "\n".join(lines), markup

    async def _handle_monitor_remove(self, query, short_id: str) -> None:
        payload = self._recall(short_id)
        if payload is None:
            await self._edit(query, "⌛ This button has expired. Run /monitors again.")
            return
        kind = payload.get("kind")
        entry_id = payload.get("entry_id")
        monitor = self.monitor_service
        removed_name = "Unknown"
        if kind == "series":
            entries = monitor._monitored_series
        elif kind == "movie":
            entries = getattr(monitor, "_monitored_movies", None)
            if entries is None:
                await self._edit(query, "❌ Movie monitors are not available.")
                return
        else:
            await self._edit(query, "❓ Unknown monitor kind.")
            return
        original_len = len(entries)
        for entry in entries:
            if entry.get("id") == entry_id:
                removed_name = entry.get("series_name") or entry.get("movie_name") or "Unknown"
                entry["enabled"] = False  # a check under way must not go on with it
                break
        entries[:] = [entry for entry in entries if entry.get("id") != entry_id]
        if len(entries) == original_len:
            await self._edit(query, "ℹ️ This monitor no longer exists.")
            return
        if kind == "series":
            monitor.save_monitored()
        else:
            monitor.save_monitored_movies()
        await self._edit(query, f"🗑 Removed monitor: <b>{_esc(_trunc(removed_name, 80))}</b>")

    # ------------------------------------------------------------------
    # Download actions
    # ------------------------------------------------------------------

    async def _build_downloads_view(
        self, note: str = "", page: int = 1
    ) -> tuple[str, InlineKeyboardMarkup | None]:
        cart = self.cart_service
        status = cart.get_status()
        rows: list[list[InlineKeyboardButton]] = []

        queue_buttons: list[InlineKeyboardButton] = []
        if status.get("queue_paused"):
            queue_buttons.append(InlineKeyboardButton("▶️ Resume", callback_data="q|resume"))
        else:
            if status.get("is_running"):
                queue_buttons.append(InlineKeyboardButton("⏸ Pause", callback_data="q|pause"))
                queue_buttons.append(InlineKeyboardButton("🛑 Cancel", callback_data="q|cancel"))
            elif status.get("queued", 0) > 0:
                queue_buttons.append(InlineKeyboardButton("▶️ Start", callback_data="q|start"))
        if queue_buttons:
            rows.append(queue_buttons)

        header = "📥 <b>Downloads</b>\n"
        if note:
            header += f"{note}\n"
        if status.get("queue_paused"):
            header += "⏸ Queue paused\n\n"
        elif status.get("is_running"):
            header += "▶️ Running\n\n"
        else:
            header += "⏹ Idle\n\n"
        header += (
            f"⏳ Queued: {status.get('queued', 0)}   "
            f"⬇️ Downloading: {status.get('downloading', 0)}   "
            f"✅ Completed: {status.get('completed', 0)}   "
            f"❌ Failed: {status.get('failed', 0)}\n"
        )

        current = status.get("current")
        if current:
            name = _item_display_name(current)
            progress = current.get("progress", 0) or 0
            speed = current.get("speed", 0) or 0
            detail = f"{progress:.0f}%"
            if speed:
                detail += f" ({_format_bytes(speed)}/s)"
            header += f"\nNow: <b>{_esc(_trunc(name, 70))}</b> — {detail}\n"

        cart_items = list(cart._download_cart)
        if not cart_items:
            header += "\nCart is empty. Search the catalogue (/search) to add titles."
            markup = InlineKeyboardMarkup(rows) if rows else None
            return header, markup

        # Display order: active/problem items first, then completed ones.
        actionable = [
            item
            for item in cart_items
            if item.get("status") in ("downloading", "queued", "failed", "cancelled", "move_failed")
        ]
        completed = [item for item in cart_items if item.get("status") == "completed"]
        ordered = actionable + completed
        total_pages = max(1, (len(ordered) + _DOWNLOADS_LIST_LIMIT - 1) // _DOWNLOADS_LIST_LIMIT)
        page = min(max(1, page), total_pages)
        start = (page - 1) * _DOWNLOADS_LIST_LIMIT
        shown = ordered[start : start + _DOWNLOADS_LIST_LIMIT]

        header += f"\nPage {page}/{total_pages} — {len(ordered)} item(s)\n\n"
        for item in shown:
            item_status = item.get("status", "unknown")
            icon = _STATUS_ICONS.get(item_status, "•")
            name = _item_display_name(item)
            line = f"{icon} {_esc(_trunc(name, 70))}"
            if item_status == "downloading":
                line += f" — {item.get('progress', 0) or 0:.0f}%"
            elif item_status in ("failed", "cancelled", "move_failed") and item.get("error"):
                line += f" — {_esc(_trunc(item['error'], 50))}"
            header += line + "\n"

            item_id = item.get("id", "")
            if item_status in ("failed", "cancelled", "move_failed"):
                callback_id = self._remember({"action": "retry", "item_id": item_id})
                rows.append([InlineKeyboardButton(f"🔄 Retry {_trunc(name, 20)}", callback_data=f"d|{callback_id}")])
            elif item_status == "queued":
                callback_id = self._remember({"action": "remove", "item_id": item_id})
                rows.append([InlineKeyboardButton(f"🗑 Remove {_trunc(name, 20)}", callback_data=f"d|{callback_id}")])

        # Pagination row (direct page number — no state needed).
        nav_buttons: list[InlineKeyboardButton] = []
        if page > 1:
            nav_buttons.append(InlineKeyboardButton("◀️ Prev", callback_data=f"w|{page - 1}"))
        if page < total_pages:
            nav_buttons.append(InlineKeyboardButton("Next ▶️", callback_data=f"w|{page + 1}"))
        if nav_buttons:
            rows.append(nav_buttons)

        # Clear buttons (same semantics as the web UI /api/cart/clear).
        finished_statuses = ("completed", "failed", "cancelled", "move_failed")
        finished_count = sum(1 for i in cart_items if i.get("status") in finished_statuses)
        removable_count = sum(1 for i in cart_items if i.get("status") != "downloading")
        clear_buttons: list[InlineKeyboardButton] = []
        if finished_count > 0:
            clear_buttons.append(
                InlineKeyboardButton(
                    f"🧹 Clear finished ({finished_count})",
                    callback_data=f"c|{self._remember({'action': 'clear', 'mode': 'finished', 'page': page})}",
                )
            )
        if removable_count > 0:
            clear_buttons.append(
                InlineKeyboardButton(
                    f"🧹 Clear all ({removable_count})",
                    callback_data=f"c|{self._remember({'action': 'clear', 'mode': 'all', 'page': page})}",
                )
            )
        if clear_buttons:
            rows.append(clear_buttons)

        markup = InlineKeyboardMarkup(rows) if rows else None
        return header, markup

    async def _handle_download_item_action(self, query, short_id: str) -> None:
        payload = self._recall(short_id)
        if payload is None:
            await self._edit(query, "⌛ This button has expired. Run /downloads again.")
            return
        action = payload.get("action")
        item_id = payload.get("item_id")
        cart = self.cart_service
        item = next((i for i in cart._download_cart if i.get("id") == item_id), None)
        if item is None:
            await self._edit(query, "ℹ️ This item is no longer in the cart.")
            return
        if action == "retry":
            if item.get("status") not in ("failed", "cancelled", "move_failed"):
                await self._edit(query, "❌ Item is not in a retryable state.")
                return
            result = await cart.retry_item(item)
            verb = {"queued": "🔄 Re-queued", "moved": "📁 Moved into place"}.get(result, "❌ Could not be moved")
            note = f"{verb}: <b>{_esc(_trunc(_item_display_name(item), 70))}</b>"
        elif action == "remove":
            cart.remove_item(item_id)
            note = f"🗑 Removed from cart: <b>{_esc(_trunc(_item_display_name(item), 70))}</b>"
        else:
            await self._edit(query, "❓ Unknown download action.")
            return
        text, markup = await self._build_downloads_view(note=note)
        await self._edit(query, text, reply_markup=markup)

    async def _handle_queue_action(self, query, action: str) -> None:
        cart = self.cart_service
        note = ""
        if action == "start":
            queued = [i for i in cart._download_cart if i.get("status") == "queued"]
            if not queued:
                await self._edit(query, "❌ No queued items to download.")
                return
            if cart.queue_paused:
                await self._edit(query, "❌ Download queue is paused; resume it first.")
                return
            if cart._download_task and not cart._download_task.done():
                await self._edit(query, "❌ Downloads already in progress.")
                return
            download_path = self.config_service.download_path
            try:
                os.makedirs(download_path, exist_ok=True)
            except OSError as exc:
                await self._edit(query, f"❌ Cannot create download directory: {_esc(exc)}")
                return
            cart._force_started = True
            cart._try_start_worker()
            note = f"▶️ Started downloads ({len(queued)} queued item(s))."
        elif action == "pause":
            has_work = any(i.get("status") in ("queued", "downloading") for i in cart._download_cart)
            if not has_work:
                await self._edit(query, "❌ No queued or active downloads.")
                return
            cart.pause_downloads()
            note = "⏸ Download queue paused."
        elif action == "resume":
            cart.resume_downloads()
            note = "▶️ Download queue resumed."
        elif action == "cancel":
            if cart.cancel_download():
                note = "🛑 Download cancellation requested."
            else:
                await self._edit(query, "❌ No active download.")
                return
        else:
            await self._edit(query, "❓ Unknown queue action.")
            return
        text, markup = await self._build_downloads_view(note=note)
        await self._edit(query, text, reply_markup=markup)

    async def _handle_downloads_page(self, query, page_str: str) -> None:
        """Paginate the /downloads list (callback data 'w|<page>')."""
        try:
            page = int(page_str)
        except (TypeError, ValueError):
            page = 1
        text, markup = await self._build_downloads_view(page=page)
        await self._edit(query, text, reply_markup=markup)

    async def _handle_cart_clear(self, query, short_id: str) -> None:
        """Two-step cart cleanup: confirmation prompt, then clear.

        Mirrors the web UI semantics (POST /api/cart/clear):
        - finished: removes completed/failed/cancelled/move_failed items
        - all: keeps only items currently downloading
        """
        payload = self._recall(short_id)
        if payload is None:
            await self._edit(query, "⌛ This button has expired. Run /downloads again.")
            return
        action = payload.get("action")
        cart = self.cart_service
        finished_statuses = ("completed", "failed", "cancelled", "move_failed")

        if action == "clear":
            mode = payload.get("mode")
            if mode == "all":
                removable = [i for i in cart._download_cart if i.get("status") != "downloading"]
            elif mode == "finished":
                removable = [i for i in cart._download_cart if i.get("status") in finished_statuses]
            else:
                await self._edit(query, "❓ Unknown clear action.")
                return
            if not removable:
                text, markup = await self._build_downloads_view(note="ℹ️ Nothing to clear.")
                await self._edit(query, text, reply_markup=markup)
                return
            confirm_id = self._remember({"action": "clear_confirm", "mode": mode})
            label = "all items except active downloads" if mode == "all" else "finished items"
            confirm_text = (
                f"⚠️ Clear <b>{len(removable)}</b> {label} from the cart?\n"
                "This cannot be undone."
            )
            confirm_markup = InlineKeyboardMarkup(
                [
                    [
                        InlineKeyboardButton(f"✅ Yes, clear {len(removable)}", callback_data=f"c|{confirm_id}"),
                        InlineKeyboardButton("↩️ Cancel", callback_data=f"w|{payload.get('page', 1)}"),
                    ]
                ]
            )
            await self._edit(query, confirm_text, reply_markup=confirm_markup)
            return

        if action == "clear_confirm":
            mode = payload.get("mode")
            if mode == "all":
                kept = [i for i in cart._download_cart if i.get("status") == "downloading"]
            elif mode == "finished":
                kept = [i for i in cart._download_cart if i.get("status") not in finished_statuses]
            else:
                await self._edit(query, "❓ Unknown clear action.")
                return
            removed = len(cart._download_cart) - len(kept)
            cart._download_cart[:] = kept
            cart.save_cart()
            logger.info(f"Cart cleared via Telegram bot (mode={mode}, removed={removed})")
            log_service = getattr(cart, "log_service", None)
            if log_service is not None:
                try:
                    await log_service.log(
                        "cart", "info", f"Cart cleared via Telegram bot (mode={mode})", {"mode": mode, "remaining": len(kept)}
                    )
                except Exception as exc:  # logging must never break the bot
                    logger.warning(f"Failed to log cart clear: {exc}")
            note = f"🧹 Cleared {removed} item(s)." if removed else "ℹ️ Nothing to clear."
            text, markup = await self._build_downloads_view(note=note)
            await self._edit(query, text, reply_markup=markup)
            return

        await self._edit(query, "❓ Unknown clear action.")

    # ------------------------------------------------------------------
    # Status
    # ------------------------------------------------------------------

    async def _build_status_text(self) -> str:
        cache = self.cache_service
        cart_status = self.cart_service.get_status()
        monitor = self.monitor_service

        try:
            progress = await asyncio.to_thread(cache.load_refresh_progress)
        except Exception:
            progress = {}

        async with cache._cache_lock:
            sources_cache = dict(cache._api_cache.get("sources", {}))
        live_streams = sum(len(s.get("live_streams", [])) for s in sources_cache.values())
        vod_streams = sum(len(s.get("vod_streams", [])) for s in sources_cache.values())
        series_count = sum(len(s.get("series", [])) for s in sources_cache.values())

        cache_valid = cache.is_cache_valid()
        age = cache.get_cache_age()
        cache_icon = "✅" if cache_valid else "⚠️"
        if age == float("inf"):
            cache_line = f"{cache_icon} Cache: never refreshed"
        else:
            cache_line = f"{cache_icon} Cache: {cache_valid and 'valid' or 'stale'} (refreshed {_format_duration(age)} ago)"

        refreshing = "yes" if progress.get("in_progress") else "no"
        if cache.is_maintenance_active():
            refreshing = "database maintenance running"

        lines = [
            "🖥 <b>XtreamFilter status</b>",
            "",
            "📚 <b>Catalogue</b>",
            f"  {cache_line}",
            f"  Sources: {len(sources_cache)} | VOD: {vod_streams} | Series: {series_count} | Live: {live_streams}",
            f"  Refresh in progress: {refreshing}",
            "",
            "📥 <b>Downloads</b>",
        ]
        state = "paused" if cart_status.get("queue_paused") else ("running" if cart_status.get("is_running") else "idle")
        lines.append(f"  Queue {state} — queued: {cart_status.get('queued', 0)}, downloading: {cart_status.get('downloading', 0)}")
        lines.append(
            f"  Completed: {cart_status.get('completed', 0)}, failed: {cart_status.get('failed', 0)}, total items: {cart_status.get('total', 0)}"
        )
        current = cart_status.get("current")
        if current:
            lines.append(f"  Now: {_esc(_trunc(_item_display_name(current), 60))} — {current.get('progress', 0) or 0:.0f}%")

        series_monitors = len(monitor._monitored_series)
        movie_monitors = len(getattr(monitor, "_monitored_movies", []) or [])
        lines += [
            "",
            "📡 <b>Monitors</b>",
            f"  Series: {series_monitors} | Movies: {movie_monitors}",
        ]

        if self._bot_username:
            lines += ["", f"🤖 Bot: @{_esc(self._bot_username)}"]
        return "\n".join(lines)
