"""Recognise the versions of one movie or series, so that Browse shows it once.

Each version gets a ``title_key``, saved with the catalogue:

- its TMDB number when the provider sends one;
- else the number of the only title with the same name and year;
- else that name and year.

Channels have none: each one stands for itself.
"""
from __future__ import annotations

import json
import logging
import re
import sqlite3

from app.services.filter_service import normalize_name

logger = logging.getLogger(__name__)

# Key of a row, whatever its type. Used as such in every query.
TITLE_KEY = "COALESCE(s.title_key, s.source_id || ':' || s.stream_id)"

# Takes a JSON list of [rowid, name_key, title_key].
SAVE_KEYS_SQL = (
    "UPDATE main.streams SET name_key = json_extract(j.value, '$[1]'), title_key = json_extract(j.value, '$[2]') "
    "FROM json_each(?) j WHERE streams.rowid = json_extract(j.value, '$[0]')"
)

_YEAR = re.compile(r"[(\[]\s*((?:19|20)\d\d)\s*[)\]]|(?<=\s)((?:19|20)\d\d)\s*$")
_FIRST_WORD = re.compile(r"\s*(\S{1,4})\s*(?:-|:)\s")


def tmdb_number(value: object) -> str | None:
    """Digits of a TMDB number, or None. Providers send "", 0 and "tmdb:12" too."""
    digits = str(value or "").strip().lower().removeprefix("tmdb:").strip()
    return digits.lstrip("0") or None if digits.isascii() and digits.isdigit() else None


def name_key(name: str) -> str:
    """Cleaned name and year. Empty when nothing is left of the name."""
    core = normalize_name(name)
    if not core:
        return ""
    # normalize_name() takes "Dune - Part Two" for a title of the channel "Dune".
    first = _FIRST_WORD.match(name)
    if first and first[1].isalpha() and first[1] != first[1].upper():
        core = f"{first[1].lower()} {core}"
    years = _YEAR.findall(name)
    return f"{core}|{years[-1][0] or years[-1][1] if years else ''}"


def first_keys(name: str, tmdb_id: object) -> tuple[str, str | None]:
    """The (name_key, title_key) of a title, before looking at the other ones."""
    key = name_key(name or "")
    return key, tmdb_number(tmdb_id) or (f"n:{key}" if key else None)


def title_key_changes(conn: sqlite3.Connection) -> list[tuple[int, str, str | None]]:
    """The (rowid, name_key, title_key) to write. A saved name_key is not computed again."""
    query = "SELECT rowid, content_type, name, tmdb_id, name_key, title_key FROM main.streams WHERE content_type IN ('vod', 'series')"
    names: dict[int, str] = {}
    # (type, name key) -> the TMDB number that goes with it, or None when there are several.
    numbers: dict[tuple[str, str], str | None] = {}
    for rowid, content_type, name, tmdb_id, saved_name, _ in conn.execute(query):
        if saved_name is None:
            saved_name = names[rowid] = name_key(name or "")
        number = tmdb_number(tmdb_id)
        if number and saved_name and numbers.setdefault((content_type, saved_name), number) != number:
            numbers[content_type, saved_name] = None

    changes = []
    for rowid, content_type, _, tmdb_id, saved_name, saved_title in conn.execute(query):
        key = names.get(rowid, saved_name)
        if key is None:
            continue  # Added since the first reading: the next save takes care of it.
        title = tmdb_number(tmdb_id) or numbers.get((content_type, key)) or (f"n:{key}" if key else None)
        if rowid in names or title != saved_title:
            changes.append((rowid, key, title))
    return changes


def fill_title_keys(conn: sqlite3.Connection) -> None:
    """Give a key to the titles saved by an older version. The caller commits."""
    missing = conn.execute(
        "SELECT EXISTS(SELECT 1 FROM streams WHERE name_key IS NULL AND content_type IN ('vod', 'series'))"
    ).fetchone()[0]
    if missing:
        changes = title_key_changes(conn)
        conn.execute(SAVE_KEYS_SQL, (json.dumps(changes),))
        logger.info(f"Versions of the same title recognised: {len(changes)} title(s) updated")
