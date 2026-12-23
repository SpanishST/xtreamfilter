"""Notification service — all Telegram messaging logic."""
from __future__ import annotations

import asyncio
import hashlib
import html
import json
import logging
import time
from collections import deque
from dataclasses import dataclass, field
from typing import TYPE_CHECKING

import httpx
from rapidfuzz import fuzz

from app.journal import CONSOLE_ONLY, journal
from app.services.filter_service import normalize_name
from app.services.title_match import titles_conflict

if TYPE_CHECKING:
    from app.services.config_service import ConfigService
    from app.services.http_client import HttpClientService
    from app.services.log_service import LogService

logger = logging.getLogger(__name__)

# Waits before each new try of an alert that Telegram could not take, then
# hourly. An alert is given up after a day.
_RETRY_WAITS = (5, 15, 60, 300, 900, 1800)
_LAST_WAIT = 3600
_GIVE_UP_AFTER = 86400
_MAX_WAITING = 200


class _TryLater(Exception):
    """Telegram cannot be reached or asks to wait."""

    def __init__(self, reason: str, wait: float | None = None):
        super().__init__(reason)
        self.wait = wait


class _Refused(Exception):
    """Telegram will never accept this message."""


@dataclass
class _Alert:
    """An alert on its way. What Telegram accepted is taken out of it."""

    title: str
    log_area: str
    texts: list[str]
    # (method, payload) with pictures. The texts replace it when it is refused.
    picture: tuple[str, dict] | None = None
    # The picture message has no room for everything: the texts follow it.
    texts_too: bool = False
    dedupe_key: str | None = None
    created: float = field(default_factory=time.time)
    tries: int = 0


class NotificationService:
    """Sends Telegram notifications for categories and downloads."""

    def __init__(self, config_service: "ConfigService", http_client: "HttpClientService"):
        self.config_service = config_service
        self.http_client = http_client
        self._recent_notifications: dict[str, float] = {}
        self._recent_notifications_lock = asyncio.Lock()
        self.log_service: LogService | None = None
        self._waiting: deque[_Alert] = deque()
        self._retry_task: asyncio.Task | None = None

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------

    def _get_telegram_credentials(self) -> tuple[str, str] | None:
        cfg = self.config_service.get_telegram_config()
        if not cfg.get("enabled"):
            return None
        bot_token = cfg.get("bot_token", "")
        chat_id = cfg.get("chat_id", "")
        if not bot_token or not chat_id:
            return None
        return bot_token, chat_id

    @staticmethod
    def _format_bytes(b: float) -> str:
        if not b or b == 0:
            return "0 B"
        for unit in ("B", "KB", "MB", "GB", "TB"):
            if abs(b) < 1024:
                return f"{b:.1f} {unit}"
            b /= 1024
        return f"{b:.1f} PB"

    @staticmethod
    def _get_download_item_display_name(item: dict) -> str:
        if item.get("content_type") == "series" and item.get("series_name"):
            name = item["series_name"]
            name += f" S{str(item.get('season', 1)).zfill(2)}E{str(item.get('episode_num', 0)).zfill(2)}"
            if item.get("episode_title"):
                name += f" - {item['episode_title']}"
            return name
        return item.get("name", "Unknown")

    @staticmethod
    def _normalize_tmdb_id(value) -> str | None:
        if value is None:
            return None
        raw = str(value).strip().lower()
        if raw.startswith("tmdb:"):
            raw = raw[5:].strip()
        if raw.isdigit():
            return raw
        return None

    @staticmethod
    def _normalize_imdb_id(value) -> str | None:
        if value is None:
            return None
        raw = str(value).strip().lower()
        if raw.startswith("imdb:"):
            raw = raw[5:].strip()
        if raw.startswith("tt") and raw[2:].isdigit():
            return raw
        if raw.isdigit():
            return f"tt{raw}"
        return None

    def _external_key(self, item: dict) -> str | None:
        tmdb_id = self._normalize_tmdb_id(item.get("tmdb_id") or item.get("tmdb"))
        if tmdb_id:
            return f"tmdb:{tmdb_id}"
        imdb_id = self._normalize_imdb_id(item.get("imdb_id") or item.get("imdb"))
        if imdb_id:
            return f"imdb:{imdb_id}"
        return None

    async def _claim(self, kind: str, payload: dict, ttl_seconds: int = 120) -> str | None:
        """Key of an alert to send, or None when the same one left recently."""
        digest = hashlib.sha1(
            json.dumps(payload, ensure_ascii=False, sort_keys=True, default=str).encode("utf-8")
        ).hexdigest()
        key = f"{kind}:{digest}"
        now = time.time()

        async with self._recent_notifications_lock:
            cutoff = now - max(ttl_seconds * 5, 600)
            stale = [k for k, ts in self._recent_notifications.items() if ts < cutoff]
            for k in stale:
                self._recent_notifications.pop(k, None)

            last_seen = self._recent_notifications.get(key)
            if last_seen is not None and (now - last_seen) < ttl_seconds:
                return None

            self._recent_notifications[key] = now
            return key

    # ------------------------------------------------------------------
    # Delivery
    # ------------------------------------------------------------------

    async def _post(self, method: str, payload: dict) -> None:
        """Send one message. Raises when Telegram did not accept it."""
        creds = self._get_telegram_credentials()
        if not creds:
            raise _Refused("Alerts are turned off")
        bot_token, chat_id = creds
        try:
            client = await self.http_client.get_client()
            response = await client.post(
                f"https://api.telegram.org/bot{bot_token}/{method}",
                json={"chat_id": chat_id, **payload},
                timeout=30.0,
            )
        except httpx.HTTPError as exc:
            # The message of the exception may hold the address, so the token.
            raise _TryLater(f"Telegram cannot be reached ({type(exc).__name__})") from None
        if response.status_code == 200:
            return
        try:
            answer = response.json()
        except ValueError:
            answer = {}
        if not isinstance(answer, dict):
            answer = {}
        reason = str(answer.get("description") or f"HTTP {response.status_code}")
        if response.status_code == 429:
            raise _TryLater(reason, (answer.get("parameters") or {}).get("retry_after"))
        if response.status_code >= 500:
            raise _TryLater(reason)
        raise _Refused(reason)

    async def _send_parts(self, alert: _Alert) -> None:
        """Send what is left of an alert, in order."""
        if alert.picture:
            method, payload = alert.picture
            try:
                await self._post(method, payload)
            except _Refused as exc:
                logger.info(f"Telegram refused the pictures of '{alert.title}' ({exc}), sending text")
            else:
                if not alert.texts_too:
                    alert.texts.clear()
            alert.picture = None
        while alert.texts:
            await self._post("sendMessage", {"text": alert.texts[0], "parse_mode": "HTML"})
            alert.texts.pop(0)

    async def _deliver(self, alert: _Alert) -> bool:
        """Send an alert now, or keep it for later when Telegram cannot take it."""
        if self._waiting:
            # Behind the ones already waiting: they stay in order.
            await self._keep(alert, "Telegram is not answering")
            return False
        try:
            await self._send_parts(alert)
        except _TryLater as exc:
            await self._keep(alert, str(exc), exc.wait)
        except Exception as exc:
            await self._lose(alert, str(exc))
        else:
            journal(alert.log_area, f"Telegram alert sent: {alert.title}")
            return True
        return False

    async def _keep(self, alert: _Alert, reason: str, wait: float | None = None) -> None:
        if len(self._waiting) >= _MAX_WAITING:
            await self._lose(self._waiting.popleft(), "Too many alerts are waiting")
        self._waiting.append(alert)
        journal(alert.log_area, f"Telegram alert will leave later: {alert.title}", {"reason": reason}, "warning")
        if self._retry_task is None or self._retry_task.done():
            self._retry_task = asyncio.create_task(self._send_waiting(wait))

    async def _lose(self, alert: _Alert, reason: str) -> None:
        """Leave a trace of an alert that will not be delivered."""
        if alert.dedupe_key:
            self._recent_notifications.pop(alert.dedupe_key, None)
        logger.error(f"Telegram alert '{alert.title}' was not delivered: {reason}", extra=CONSOLE_ONLY)
        if self.log_service is not None:
            try:
                await self.log_service.log(
                    alert.log_area, "error", f"Telegram alert not delivered: {alert.title}", {"reason": reason}
                )
            except Exception as exc:  # the journal must never stop the alerts
                logger.warning(f"Could not log the lost alert: {exc}")

    async def _send_waiting(self, wait: float | None) -> None:
        """Send the alerts kept, oldest first, with longer and longer waits."""
        while self._waiting:
            alert = self._waiting[0]
            await asyncio.sleep(self._next_wait(alert, wait))
            wait = None
            alert.tries += 1
            # A full queue may have dropped it during the wait.
            if not self._waiting or self._waiting[0] is not alert:
                continue
            problem = None
            try:
                await self._send_parts(alert)
            except _TryLater as exc:
                if time.time() - alert.created < _GIVE_UP_AFTER:
                    wait = exc.wait
                    continue
                problem = str(exc)
            except Exception as exc:
                problem = str(exc)
            if self._waiting and self._waiting[0] is alert:
                self._waiting.popleft()
            if problem is None:
                journal(alert.log_area, f"Telegram alert sent after {alert.tries} new tries: {alert.title}")
            else:
                await self._lose(alert, problem)

    @staticmethod
    def _next_wait(alert: _Alert, asked: float | None) -> float:
        wait = _RETRY_WAITS[alert.tries] if alert.tries < len(_RETRY_WAITS) else _LAST_WAIT
        return max(wait, float(asked or 0))

    async def close(self) -> None:
        """Stop the new tries. What still waits is written to the log."""
        if self._retry_task is not None:
            self._retry_task.cancel()
            await asyncio.gather(self._retry_task, return_exceptions=True)
            self._retry_task = None
        while self._waiting:
            await self._lose(self._waiting.popleft(), "XtreamFilter stopped before Telegram answered")

    @staticmethod
    def _are_different(external_key: str | None, name: str, group: dict) -> bool:
        """Whether a title that looks like those of *group* is another one, such as a sequel."""
        other_key = group.get("external_key")
        if external_key and other_key and external_key.split(":")[0] == other_key.split(":")[0]:
            return external_key != other_key
        return titles_conflict(name, group["name"])

    def _group_new_items_for_notification(self, new_items: list) -> list:
        if not new_items:
            return []
        groups: list[dict] = []
        config = self.config_service.config
        sources_by_id = {s.get("id"): s.get("name", s.get("id", "?")) for s in config.get("sources", [])}
        for item in new_items:
            item_name = item.get("name", "")
            item_normalized = normalize_name(item_name)
            source_name = sources_by_id.get(item.get("source_id", ""), "")
            external_key = self._external_key(item)
            best_group = None
            best_score = 0
            if external_key:
                for group in groups:
                    if group.get("external_key") == external_key:
                        best_group = group
                        break
            if best_group is None:
                for group in groups:
                    if self._are_different(external_key, item_name, group):
                        continue
                    score = fuzz.token_sort_ratio(item_normalized, group["normalized"])
                    if score >= 85 and score > best_score:
                        best_score = score
                        best_group = group
            if best_group is not None:
                if source_name and source_name not in best_group["sources"]:
                    best_group["sources"].append(source_name)
                if not best_group["cover"] and item.get("cover"):
                    best_group["cover"] = item["cover"]
                if len(item_name) < len(best_group["name"]):
                    best_group["name"] = item_name
            else:
                groups.append(
                    {
                        "normalized": item_normalized,
                        "external_key": external_key,
                        "name": item_name,
                        "cover": item.get("cover", ""),
                        "sources": [source_name] if source_name else [],
                    }
                )
        return [
            {"name": g["name"], "cover": g["cover"], "sources": g["sources"], "count": len(g["sources"])}
            for g in groups
        ]

    @staticmethod
    def _escape_html(value) -> str:
        return html.escape(str(value or ""), quote=True)

    @staticmethod
    def _cut(text: str) -> str:
        """Shorten a message at the end of a line, so that no tag is cut in two."""
        return text if len(text) <= 4000 else text[: text.rfind("\n", 0, 3990)] + "\n..."

    @staticmethod
    def _cache_refresh_error_reason(error: dict) -> str:
        status_code = error.get("status_code")
        if status_code:
            return f"HTTP {status_code}"
        return str(error.get("message") or error.get("type") or "Unknown error")

    @classmethod
    def _format_grouped_item_line(cls, grouped_item: dict) -> str:
        name = cls._escape_html(grouped_item.get("name", ""))
        sources = [cls._escape_html(source) for source in grouped_item.get("sources", [])]
        if len(sources) > 1:
            return f"• {name} ({', '.join(sources)})\n"
        elif len(sources) == 1:
            return f"• {name} ({sources[0]})\n"
        return f"• {name}\n"

    # ------------------------------------------------------------------
    # Category notification
    # ------------------------------------------------------------------

    async def send_category_notification(self, category_name: str, new_items: list) -> bool:
        """True when Telegram accepted the alert."""
        if not self._get_telegram_credentials() or not new_items:
            return False
        grouped = self._group_new_items_for_notification(new_items)
        dedupe_payload = {
            "category": category_name,
            "items": [
                {
                    "name": g.get("name", ""),
                    "sources": sorted(g.get("sources", [])),
                }
                for g in grouped
            ],
        }
        key = await self._claim("category", dedupe_payload, ttl_seconds=120)
        if key is None:
            logger.info(f"Skipped duplicate category notification for '{category_name}'")
            return False
        picture, complete = self._category_picture(category_name, grouped)
        return await self._deliver(_Alert(
            title=f"{category_name}, {len(grouped)} new title(s)",
            log_area="cache",
            texts=self._category_texts(category_name, grouped),
            picture=picture,
            texts_too=not complete,
            dedupe_key=key,
        ))

    def _category_picture(self, category_name: str, grouped: list) -> tuple[tuple[str, dict] | None, bool]:
        """The message with covers, and whether its caption names every title."""
        name = self._escape_html(category_name)
        with_covers = [
            g for g in grouped
            if g.get("cover") and str(g["cover"]).startswith(("http://", "https://"))
        ]
        if not with_covers:
            return None, False
        if len(grouped) == 1:
            caption = f"🆕 <b>{name}</b>\n\n" + self._format_grouped_item_line(grouped[0]).rstrip()
            return ("sendPhoto", {"photo": with_covers[0]["cover"], "caption": caption, "parse_mode": "HTML"}), True
        caption = f"🆕 <b>{name}</b> - {len(grouped)} new unique title(s)\n\n"
        named = 0
        for group in grouped:
            line = self._format_grouped_item_line(group)
            if len(caption) + len(line) >= 1024:
                break
            caption += line
            named += 1
        caption = caption.rstrip()
        if len(with_covers) == 1:
            payload = {"photo": with_covers[0]["cover"], "caption": caption, "parse_mode": "HTML"}
            return ("sendPhoto", payload), named == len(grouped)
        media: list[dict] = [{"type": "photo", "media": g["cover"]} for g in with_covers[:10]]
        media[0].update(caption=caption, parse_mode="HTML")
        return ("sendMediaGroup", {"media": media}), named == len(grouped)

    def _category_texts(self, category_name: str, grouped_items: list) -> list[str]:
        MAX_MESSAGE_LENGTH = 4096
        name = self._escape_html(category_name)
        header = f"🆕 <b>{name}</b> - {len(grouped_items)} new unique title(s)\n\n"
        messages: list[str] = []
        current_message = header
        for item_line in (self._format_grouped_item_line(g) for g in grouped_items):
            if len(current_message) + len(item_line) > MAX_MESSAGE_LENGTH - 50:
                messages.append(current_message.rstrip())
                part_num = len(messages) + 1
                current_message = f"📋 <b>{name}</b> (continued - part {part_num})\n\n{item_line}"
            else:
                current_message += item_line
        if current_message.strip():
            messages.append(current_message.rstrip())
        return messages

    # ------------------------------------------------------------------
    # Download notifications
    # ------------------------------------------------------------------

    async def send_download_file_notification(self, item: dict) -> None:
        config = self.config_service.config
        opts = config.get("options", {})
        if not opts.get("download_notify_file", False):
            return
        if not self._get_telegram_credentials():
            return
        title = self._get_download_item_display_name(item)
        name = self._escape_html(title)
        status = item.get("status", "unknown")
        icon = "✅" if status == "completed" else "❌"
        file_size = self._format_bytes(item.get("file_size", 0)) if status == "completed" else ""
        error_msg = f"\n⚠️ Error: {self._escape_html(item['error'])}" if item.get("error") else ""
        size_line = f"\n💾 Size: {file_size}" if file_size else ""
        text = f"{icon} <b>Download {status}</b>\n\n🎬 {name}{size_line}{error_msg}"
        await self._deliver(_Alert(title=f"{title} ({status})", log_area="cart", texts=[text]))

    async def send_download_queue_complete_notification(self, cart_items: list) -> None:
        config = self.config_service.config
        opts = config.get("options", {})
        if not opts.get("download_notify_queue", False):
            return
        if not self._get_telegram_credentials():
            return
        completed = [i for i in cart_items if i.get("status") == "completed"]
        failed = [i for i in cart_items if i.get("status") in ("failed", "cancelled")]
        total = len(completed) + len(failed)
        if total == 0:
            return
        text = "🏁 <b>Download queue finished</b>\n\n"
        text += f"✅ Completed: {len(completed)}\n"
        if failed:
            text += f"❌ Failed: {len(failed)}\n"
        text += "\n"
        if completed:
            text += "<b>Completed:</b>\n"
            for item in completed[:20]:
                name = self._escape_html(self._get_download_item_display_name(item))
                size = self._format_bytes(item.get("file_size", 0))
                text += f"  • {name} ({size})\n"
            if len(completed) > 20:
                text += f"  ... and {len(completed) - 20} more\n"
        if failed:
            text += "\n<b>Failed:</b>\n"
            for item in failed[:10]:
                name = self._escape_html(self._get_download_item_display_name(item))
                err = self._escape_html(item.get("error") or "Unknown error")
                text += f"  • {name} — {err}\n"
            if len(failed) > 10:
                text += f"  ... and {len(failed) - 10} more\n"
        await self._deliver(_Alert(title="Download queue finished", log_area="cart", texts=[self._cut(text)]))

    # ------------------------------------------------------------------
    # Monitor notification
    # ------------------------------------------------------------------

    async def send_monitor_notification(self, series_name: str, new_episodes: list, cover: str, action: str = "both") -> None:
        if not self._get_telegram_credentials():
            return
        count = len(new_episodes)
        dedupe_payload = {
            "series": series_name,
            "action": action,
            "episodes": sorted(
                [
                    (
                        str(ep.get("season", "")),
                        int(ep.get("episode_num", 0) or 0),
                        ep.get("stream_id", ""),
                    )
                    for ep in new_episodes
                ]
            ),
        }
        key = await self._claim("monitor", dedupe_payload, ttl_seconds=120)
        if key is None:
            logger.info(f"Skipped duplicate monitor notification for '{series_name}'")
            return
        ep_lines: list[str] = []
        for ep in new_episodes[:15]:
            season = ep.get("season", "?")
            ep_num = ep.get("episode_num", "?")
            title = self._escape_html(ep.get("episode_title") or ep.get("name", ""))
            ep_lines.append(f"  • S{int(season):02d}E{int(ep_num):02d} — {title}")
        text = f"📡 <b>Series Monitor</b> — <b>{self._escape_html(series_name)}</b>\n"
        if action in ("download", "both"):
            text += f"{count} new episode(s) detected and queued for download:\n\n"
        else:
            text += f"{count} new episode(s) detected:\n\n"
        text += "\n".join(ep_lines)
        if count > 15:
            text += f"\n  ... and {count - 15} more"
        await self._deliver(_Alert(
            title=f"{series_name}, {count} new episode(s)",
            log_area="monitor",
            texts=[text],
            picture=("sendPhoto", {"photo": cover, "caption": text, "parse_mode": "HTML"}) if cover else None,
            dedupe_key=key,
        ))

    async def send_movie_monitor_notification(self, movie_name: str, item: dict, cover: str, action: str = "both") -> None:
        """Send a Telegram notification when a monitored movie becomes available."""
        if not self._get_telegram_credentials():
            return
        dedupe_payload = {
            "movie": movie_name,
            "action": action,
            "stream_id": item.get("stream_id", ""),
            "source_id": item.get("source_id", ""),
        }
        key = await self._claim("movie_monitor", dedupe_payload, ttl_seconds=3600)
        if key is None:
            logger.info(f"Skipped duplicate movie monitor notification for '{movie_name}'")
            return
        if action in ("download", "both"):
            text = f"🎬 <b>Movie Monitor</b> — <b>{self._escape_html(movie_name)}</b>\n\nThe movie is now available and has been queued for download!"
        else:
            text = f"🎬 <b>Movie Monitor</b> — <b>{self._escape_html(movie_name)}</b>\n\nThe movie is now available in your catalogue."
        await self._deliver(_Alert(
            title=f"{movie_name} is available",
            log_area="monitor",
            texts=[text],
            picture=("sendPhoto", {"photo": cover, "caption": text, "parse_mode": "HTML"}) if cover else None,
            dedupe_key=key,
        ))

    # ------------------------------------------------------------------
    # Cache refresh notifications
    # ------------------------------------------------------------------

    async def send_cache_refresh_failure_notification(self, refresh_progress: dict) -> None:
        if not self._get_telegram_credentials():
            return

        status = refresh_progress.get("status")
        if status not in {"partial", "failed"}:
            return

        source_results = refresh_progress.get("source_results") or []
        affected_sources = [
            source
            for source in source_results
            if source.get("status") in {"partial", "failed"} or source.get("errors")
        ]
        if not affected_sources:
            return

        summary = refresh_progress.get("summary") or {}
        dedupe_payload = {
            "status": status,
            "sources": [
                {
                    "source_id": source.get("source_id", ""),
                    "status": source.get("status", "failed"),
                    "errors": [
                        {
                            "key": error.get("key", ""),
                            "status_code": error.get("status_code"),
                            "message": error.get("message", ""),
                            "type": error.get("type", ""),
                            "preserved_existing": bool(error.get("preserved_existing", False)),
                        }
                        for error in (source.get("errors") or [])
                    ],
                }
                for source in affected_sources
            ],
        }
        key = await self._claim("cache_refresh_failure", dedupe_payload, ttl_seconds=900)
        if key is None:
            logger.info("Skipped duplicate cache refresh failure notification")
            return

        headline = "⚠️ <b>Cache refresh completed with warnings</b>" if status == "partial" else "❌ <b>Cache refresh failed</b>"
        total_sources = summary.get("total_sources") or refresh_progress.get("total_sources") or len(source_results)
        successful_sources = summary.get("successful_sources", 0)
        partial_sources = summary.get("partial_sources", 0)
        failed_sources = summary.get("failed_sources", 0)
        preserved_steps = summary.get("preserved_steps", 0)

        text = headline + "\n\n"
        text += f"Sources processed: {total_sources}\n"
        text += f"✅ Successful: {successful_sources}\n"
        if partial_sources:
            text += f"⚠️ Partial: {partial_sources}\n"
        if failed_sources:
            text += f"❌ Failed: {failed_sources}\n"
        if preserved_steps:
            text += f"🛟 Preserved stale steps: {preserved_steps}\n"

        if refresh_progress.get("last_error"):
            text += f"\nLast error: {self._escape_html(refresh_progress['last_error'])}\n"

        text += "\n<b>Affected sources:</b>\n"
        for source in affected_sources[:8]:
            source_name = self._escape_html(source.get("source_name") or source.get("source_id") or "Unknown source")
            source_status = source.get("status", "failed")
            source_icon = "⚠️" if source_status == "partial" else "❌"
            text += f"{source_icon} <b>{source_name}</b>\n"
            errors = source.get("errors") or []
            if not errors:
                text += "  • No detailed step errors available\n"
            for error in errors[:3]:
                label = self._escape_html(error.get("label") or error.get("key") or "Step")
                reason = self._escape_html(self._cache_refresh_error_reason(error))
                stale_note = " (kept previous data)" if error.get("preserved_existing") else ""
                text += f"  • {label}: {reason}{stale_note}\n"
            if len(errors) > 3:
                text += f"  • ... and {len(errors) - 3} more issue(s)\n"
            text += "\n"

        if len(affected_sources) > 8:
            text += f"... and {len(affected_sources) - 8} more source(s)\n"

        await self._deliver(_Alert(title="Refresh problem", log_area="cache", texts=[self._cut(text)], dedupe_key=key))

    # ------------------------------------------------------------------
    # Test notification
    # ------------------------------------------------------------------

    async def send_test_notification(self) -> dict:
        config = self.config_service.config
        telegram_config = config.get("options", {}).get("telegram", {})
        bot_token = telegram_config.get("bot_token", "")
        chat_id = telegram_config.get("chat_id", "")
        if not bot_token or not chat_id:
            return {"status": "error", "message": "Bot token and chat ID are required"}
        try:
            client = await self.http_client.get_client()
            url = f"https://api.telegram.org/bot{bot_token}/sendMessage"
            payload = {
                "chat_id": chat_id,
                "text": "🔔 <b>Test Notification</b>\n\nYour Telegram integration is working correctly!",
                "parse_mode": "HTML",
            }
            response = await client.post(url, json=payload)
            result = response.json()
            if response.status_code == 200 and result.get("ok"):
                return {"status": "ok", "message": "Test notification sent successfully"}
            return {"status": "error", "message": f"Telegram API error: {result.get('description', 'Unknown error')}"}
        except Exception as e:
            return {"status": "error", "message": f"Failed to send test: {str(e)}"}
