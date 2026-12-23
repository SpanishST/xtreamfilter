"""Activity log service — records significant app events to SQLite."""
from __future__ import annotations

import asyncio
import json
import logging
import sqlite3
import time
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import closing
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING

from app.database import adb_connect, db_connect
from app.journal import AREAS, CONSOLE_ONLY
from app.redact import hide_secrets

if TYPE_CHECKING:
    from app.services.config_service import ConfigService

logger = logging.getLogger(__name__)

# Each try waits 30 seconds for a database held by a cleanup.
_WRITE_TRIES = 4
_PRUNE_EVERY_SECONDS = 24 * 3600


class LogService:
    """Persists and queries activity logs for the UI."""

    def __init__(self, db_path: str, config_service: ConfigService):
        self.db_path = db_path
        self.config_service = config_service
        # One thread writes everything: the entries stay in order.
        self._writer = ThreadPoolExecutor(max_workers=1, thread_name_prefix="journal")
        self._next_prune = time.monotonic() + _PRUNE_EVERY_SECONDS

    # ------------------------------------------------------------------
    # Write
    # ------------------------------------------------------------------

    async def log(
        self,
        category: str,
        level: str,
        message: str,
        details: dict | list | str | None = None,
    ) -> None:
        """Insert a single activity log entry, and wait until it is saved."""
        written = self.write_later(category, level, message, details)
        if written is not None:
            # Shielded: an entry already accepted is saved even if the caller is cancelled.
            await asyncio.shield(asyncio.wrap_future(written))

    def write_later(
        self,
        category: str,
        level: str,
        message: str,
        details: dict | list | str | None = None,
        moment: float | None = None,
    ) -> Future | None:
        """Save an entry without waiting for it. Can be called from any thread."""
        ts = datetime.fromtimestamp(time.time() if moment is None else moment, UTC).isoformat()
        if isinstance(details, (dict, list)):
            details = json.dumps(details, ensure_ascii=False, default=str) if details else None
        elif details is not None:
            details = str(details)
        entry = (ts, category, level, hide_secrets(message), hide_secrets(details) if details else details)
        try:
            return self._writer.submit(self._write, entry)
        except RuntimeError:
            logger.warning(f"The journal is closed, not saved: {message}")
            return None

    def _write(self, entry: tuple) -> None:
        for tries_left in reversed(range(_WRITE_TRIES)):
            try:
                with closing(db_connect(self.db_path)) as conn:
                    conn.execute(
                        "INSERT INTO activity_logs (timestamp, category, level, message, details) VALUES (?, ?, ?, ?, ?)",
                        entry,
                    )
                    conn.commit()
                break
            except Exception as exc:
                locked = isinstance(exc, sqlite3.OperationalError) and "locked" in str(exc)
                if not locked or not tries_left:
                    logger.error(f"Failed to write activity log: {exc}", extra=CONSOLE_ONLY)
                    return
        if time.monotonic() >= self._next_prune:
            self._prune()

    def close(self) -> None:
        """Save what is still waiting, then stop. Slow: call it in a thread."""
        self._writer.shutdown(wait=True)

    # ------------------------------------------------------------------
    # Read
    # ------------------------------------------------------------------

    async def get_logs(
        self,
        category: str | None = None,
        level: str | None = None,
        limit: int = 100,
        offset: int = 0,
    ) -> list[dict]:
        """Return log entries, newest first, with optional filters."""
        clauses: list[str] = []
        params: list[object] = []
        if category:
            clauses.append("category = ?")
            params.append(category)
        if level:
            clauses.append("level = ?")
            params.append(level)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        params.extend([limit, offset])

        db = await adb_connect(self.db_path)
        try:
            db.row_factory = _dict_row_factory
            rows = await db.execute_fetchall(
                f"SELECT id, timestamp, category, level, message, details "
                f"FROM activity_logs {where} ORDER BY id DESC LIMIT ? OFFSET ?",
                params,
            )
        finally:
            await db.close()
        return rows

    async def get_log_counts(self) -> dict[str, int]:
        """Return log counts per category."""
        db = await adb_connect(self.db_path)
        try:
            rows = await db.execute_fetchall(
                "SELECT category, COUNT(*) as cnt FROM activity_logs GROUP BY category"
            )
        finally:
            await db.close()
        counts: dict[str, int] = dict.fromkeys(AREAS, 0)
        for row in rows:
            counts[row[0]] = row[1]
        return counts

    # ------------------------------------------------------------------
    # Delete / Prune
    # ------------------------------------------------------------------

    async def clear_logs(self, category: str | None = None) -> int:
        """Delete logs. Returns number of rows deleted."""
        db = await adb_connect(self.db_path)
        try:
            if category:
                cursor = await db.execute("DELETE FROM activity_logs WHERE category = ?", (category,))
            else:
                cursor = await db.execute("DELETE FROM activity_logs")
            await db.commit()
            return cursor.rowcount
        finally:
            await db.close()

    async def prune_old_logs(self) -> int:
        """Delete entries older than the configured retention period. Then done daily."""
        return await asyncio.wrap_future(self._writer.submit(self._prune))

    def _prune(self) -> int:
        self._next_prune = time.monotonic() + _PRUNE_EVERY_SECONDS
        days = self.config_service.log_retention_days
        cutoff = (datetime.now(UTC) - timedelta(days=days)).isoformat()
        try:
            with closing(db_connect(self.db_path)) as conn:
                deleted = conn.execute("DELETE FROM activity_logs WHERE timestamp < ?", (cutoff,)).rowcount
                conn.commit()
        except Exception as exc:
            logger.error(f"Failed to prune activity logs: {exc}")
            return 0
        if deleted:
            logger.info(f"Pruned {deleted} activity log(s) older than {days} days")
        return deleted


def _dict_row_factory(cursor, row):
    """Row factory that returns dicts keyed by column name."""
    return {col[0]: row[idx] for idx, col in enumerate(cursor.description)}
