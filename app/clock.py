"""Dates saved and sent by the application: always UTC, always with the offset."""
from __future__ import annotations

import logging
from datetime import UTC, datetime

from app.database import db_connect

logger = logging.getLogger(__name__)

# Columns that held the local time of the server, without saying so.
_LOCAL_COLUMNS = (
    ("cart_items", "added_at"),
    ("download_history", "completed_at"),
    ("monitored_series", "created_at"),
    ("monitored_series", "last_checked"),
    ("monitored_movies", "created_at"),
    ("monitored_movies", "last_checked"),
    ("custom_categories", "last_refresh"),
    ("category_manual_items", "added_at"),
    ("epg_meta", "last_refresh"),
)


def now_iso() -> str:
    return datetime.now(UTC).isoformat()


def to_utc_iso(value: str) -> str:
    """Add the offset missing from an older date. Others come back unchanged."""
    try:
        date = datetime.fromisoformat(value)
    except (TypeError, ValueError):
        return value
    if date.tzinfo is not None:
        return value
    # SQLite writes "2026-01-31 12:00:00" in UTC, Python wrote "…T…" in local time.
    date = date.replace(tzinfo=UTC) if " " in value else date.astimezone(UTC)
    return date.isoformat()


def convert_local_dates(db_path: str) -> None:
    """Convert the dates saved by older versions. Does nothing the next times."""
    conn = db_connect(db_path)
    try:
        for table, column in _LOCAL_COLUMNS:
            rows = conn.execute(
                f"SELECT DISTINCT {column} FROM {table} "
                f"WHERE {column} IS NOT NULL AND {column} NOT LIKE '%+__:__' AND {column} NOT LIKE '%Z'"
            ).fetchall()
            changes = [(to_utc_iso(row[0]), row[0]) for row in rows]
            changes = [change for change in changes if change[0] != change[1]]
            if changes:
                conn.executemany(f"UPDATE {table} SET {column} = ? WHERE {column} = ?", changes)
                logger.info(f"Converted {len(changes)} date(s) of {table}.{column} to UTC")
        conn.commit()
    finally:
        conn.close()
