"""Category service — CRUD and pattern-refresh for custom categories.

Persistence is backed entirely by SQLite (app.db).  The public API is
identical to the original JSON-file version so that routes and tests need
no changes.

Performance hot-path
--------------------
``_refresh_pattern_categories_internal()`` was previously O(categories ×
streams × patterns) in Python.  It is now a SQL INSERT … SELECT on the
``streams`` table, which has proper indexes on (source_id, content_type)
and lower(name).  Typical speedup for categories with 1 000+ matches is
10–100×.
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import threading
import time
from collections.abc import Callable
from contextlib import closing
from datetime import datetime
from typing import TYPE_CHECKING

from app.background import in_background
from app.browse_views import PREPARE_DELAY
from app.clock import now_iso
from app.database import DB_NAME, db_connect, db_write
from app.live import announce
from app.models.xtream import CUSTOM_CAT_ID_BASE, ICON_EMOJI_MAP
from app.services.filter_service import has_rules, register_filter_functions, rule_to_sql, source_rules_predicate

if TYPE_CHECKING:
    from app.services.cache_service import CacheService
    from app.services.config_service import ConfigService
    from app.services.notification_service import NotificationService

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# SQL pattern builder
# ---------------------------------------------------------------------------

def _build_pattern_where(patterns: list[dict], pattern_logic: str) -> tuple[str, list]:
    if not patterns:
        return "", []
    parts: list[str] = []
    params: list = []
    for p in patterns:
        frag, p_params = rule_to_sql("name", p)
        parts.append(frag)
        params.extend(p_params)
    if not parts:
        return "", []
    joiner = " AND " if pattern_logic == "and" else " OR "
    combined = joiner.join(f"({p})" for p in parts)
    return f"({combined})", params


# ---------------------------------------------------------------------------
# Service
# ---------------------------------------------------------------------------

class CategoryService:
    """Manages custom categories (manual + automatic/pattern-based)."""

    def __init__(
        self,
        config_service: "ConfigService",
        cache_service: "CacheService",
        notification_service: "NotificationService",
    ):
        self.config_service = config_service
        self.cache_service = cache_service
        self.notification_service = notification_service
        self.db_path = os.path.join(config_service.data_dir, DB_NAME)
        self._refresh_lock = threading.Lock()
        # The same rule between the background process and a thread: the last to start ends last.
        self._refresh_in_turn = asyncio.Lock()
        # The update of the categories after a change of rules: see rules_progress.
        self._rules_update = {"in_progress": False, "done": 0, "total": 0, "failed": False}
        self._rules_version = 0
        self._updating: asyncio.Task | None = None

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _row_to_category(self, conn, row, cached: bool = True) -> dict:
        """Reconstruct the legacy category dict from DB row + related tables."""
        cat_id = row["id"]
        try:
            content_types = json.loads(row["content_types"])
        except (json.JSONDecodeError, TypeError):
            content_types = ["live", "vod", "series"]

        pat_rows = conn.execute(
            "SELECT match_type, value, case_sensitive FROM category_patterns "
            "WHERE category_id = ? ORDER BY id",
            (cat_id,),
        ).fetchall()
        patterns = [
            {"match": pr["match_type"], "value": pr["value"], "case_sensitive": bool(pr["case_sensitive"])}
            for pr in pat_rows
        ]

        item_rows = conn.execute(
            "SELECT stream_id, source_id, content_type, added_at "
            "FROM category_manual_items WHERE category_id = ? ORDER BY id",
            (cat_id,),
        ).fetchall()
        items = [
            {"id": r["stream_id"], "source_id": r["source_id"],
             "content_type": r["content_type"], "added_at": r["added_at"]}
            for r in item_rows
        ]

        cached_rows = conn.execute(
            "SELECT stream_id, source_id, content_type FROM category_cached_items "
            "WHERE category_id = ? ORDER BY rowid",
            (cat_id,),
        ) if cached else ()
        cached_items = [
            {"id": r["stream_id"], "source_id": r["source_id"], "content_type": r["content_type"]}
            for r in cached_rows
        ]

        return {
            "id": cat_id,
            "name": row["name"],
            "icon": row["icon"],
            "mode": row["mode"],
            "content_types": content_types,
            "items": items,
            "patterns": patterns,
            "pattern_logic": row["pattern_logic"],
            "use_source_filters": bool(row["use_source_filters"]),
            "notify_telegram": bool(row["notify_telegram"]),
            "recently_added_days": row["recently_added_days"],
            **({"cached_items": cached_items} if cached else {}),
            "last_refresh": row["last_refresh"],
        }

    def _upsert_category(self, conn, cat: dict, idx: int | None = None) -> None:
        """Without *idx*, the category keeps its place, or goes last. Without "cached_items", it keeps its titles."""
        cat_id = cat.get("id")
        if not cat_id:
            return
        conn.execute(
            # Not REPLACE, which would delete its titles with it.
            "INSERT INTO custom_categories "
            "(id, name, icon, mode, content_types, pattern_logic, "
            "use_source_filters, notify_telegram, recently_added_days, last_refresh, sort_order) "
            "VALUES (?,?,?,?,?,?,?,?,?,?,COALESCE(?, (SELECT MAX(sort_order) + 1 FROM custom_categories), 0)) "
            "ON CONFLICT (id) DO UPDATE SET name=excluded.name, icon=excluded.icon, mode=excluded.mode, "
            "content_types=excluded.content_types, pattern_logic=excluded.pattern_logic, "
            "use_source_filters=excluded.use_source_filters, notify_telegram=excluded.notify_telegram, "
            "recently_added_days=excluded.recently_added_days, last_refresh=excluded.last_refresh, "
            "sort_order=COALESCE(?, sort_order)",
            (
                cat_id, cat.get("name", ""), cat.get("icon", "📁"),
                cat.get("mode", "manual"),
                json.dumps(cat.get("content_types", ["live", "vod", "series"])),
                cat.get("pattern_logic", "and"),
                int(cat.get("use_source_filters", False)),
                int(cat.get("notify_telegram", False)),
                int(cat.get("recently_added_days", 0)),
                cat.get("last_refresh"), idx, idx,
            ),
        )
        conn.execute("DELETE FROM category_patterns WHERE category_id = ?", (cat_id,))
        for p in cat.get("patterns", []):
            conn.execute(
                "INSERT INTO category_patterns (category_id, match_type, value, case_sensitive) VALUES (?,?,?,?)",
                (cat_id, p.get("match", "contains"), p.get("value", ""), int(p.get("case_sensitive", False))),
            )
        conn.execute("DELETE FROM category_manual_items WHERE category_id = ?", (cat_id,))
        for item in cat.get("items", []):
            item_id = str(item.get("id", ""))
            if not item_id:
                continue
            conn.execute(
                "INSERT OR IGNORE INTO category_manual_items "
                "(category_id, stream_id, source_id, content_type, added_at) VALUES (?,?,?,?,?)",
                (cat_id, item_id, item.get("source_id", ""), item.get("content_type", ""),
                 item.get("added_at", now_iso())),
            )
        if "cached_items" not in cat:
            return
        conn.execute("DELETE FROM category_cached_items WHERE category_id = ?", (cat_id,))
        cached_rows = [
            (cat_id, str(i.get("id", "")), i.get("source_id", ""), i.get("content_type", ""))
            for i in cat.get("cached_items", []) if i.get("id")
        ]
        if cached_rows:
            conn.executemany(
                "INSERT OR IGNORE INTO category_cached_items "
                "(category_id, stream_id, source_id, content_type) VALUES (?,?,?,?)",
                cached_rows,
            )

    # ------------------------------------------------------------------
    # Persistence
    # ------------------------------------------------------------------

    def load_categories(self, cached: bool = True) -> dict:
        """Return the full categories dict from SQLite (same shape as old JSON).

        Without *cached*, the titles of the automatic categories are left out: there can be a great many.

        Uses batch queries to avoid the N+1 pattern: 3 queries total for
        patterns, manual items, and cached items instead of 3 per category.
        """
        conn = db_connect(self.db_path)
        try:
            cat_rows = conn.execute(
                "SELECT id, name, icon, mode, content_types, pattern_logic, "
                "use_source_filters, notify_telegram, recently_added_days, last_refresh "
                "FROM custom_categories ORDER BY sort_order, id"
            ).fetchall()

            if not cat_rows:
                # Bootstrap the favorites category on a fresh install
                conn.execute(
                    "INSERT OR IGNORE INTO custom_categories "
                    "(id, name, icon, mode, content_types, pattern_logic, "
                    "use_source_filters, notify_telegram, recently_added_days, last_refresh, sort_order) "
                    "VALUES ('favorites','Favorite streams','❤️','manual',"
                    "'[\"live\",\"vod\",\"series\"]','or',0,0,0,NULL,0)"
                )
                conn.commit()
                return {
                    "categories": [{
                        "id": "favorites", "name": "Favorite streams", "icon": "❤️",
                        "mode": "manual", "content_types": ["live", "vod", "series"],
                        "items": [], "patterns": [], "pattern_logic": "and",
                        "use_source_filters": False, "notify_telegram": False,
                        "recently_added_days": 0, "cached_items": [], "last_refresh": None,
                    }]
                }

            # --- Batch-load related data (3 queries instead of 3×N) ---
            all_patterns: dict[str, list] = {}
            for pr in conn.execute(
                "SELECT category_id, match_type, value, case_sensitive "
                "FROM category_patterns ORDER BY id"
            ).fetchall():
                all_patterns.setdefault(pr["category_id"], []).append(
                    {"match": pr["match_type"], "value": pr["value"],
                     "case_sensitive": bool(pr["case_sensitive"])}
                )

            all_manual: dict[str, list] = {}
            for r in conn.execute(
                "SELECT category_id, stream_id, source_id, content_type, added_at "
                "FROM category_manual_items ORDER BY id"
            ).fetchall():
                all_manual.setdefault(r["category_id"], []).append(
                    {"id": r["stream_id"], "source_id": r["source_id"],
                     "content_type": r["content_type"], "added_at": r["added_at"]}
                )

            all_cached: dict[str, list] = {}
            for r in conn.execute(
                "SELECT category_id, stream_id, source_id, content_type "
                "FROM category_cached_items ORDER BY rowid"
            ) if cached else ():
                all_cached.setdefault(r["category_id"], []).append(
                    {"id": r["stream_id"], "source_id": r["source_id"],
                     "content_type": r["content_type"]}
                )

            categories = []
            for row in cat_rows:
                cat_id = row["id"]
                try:
                    content_types = json.loads(row["content_types"])
                except (json.JSONDecodeError, TypeError):
                    content_types = ["live", "vod", "series"]
                categories.append({
                    "id": cat_id,
                    "name": row["name"],
                    "icon": row["icon"],
                    "mode": row["mode"],
                    "content_types": content_types,
                    "items": all_manual.get(cat_id, []),
                    "patterns": all_patterns.get(cat_id, []),
                    "pattern_logic": row["pattern_logic"],
                    "use_source_filters": bool(row["use_source_filters"]),
                    "notify_telegram": bool(row["notify_telegram"]),
                    "recently_added_days": row["recently_added_days"],
                    **({"cached_items": all_cached.get(cat_id, [])} if cached else {}),
                    "last_refresh": row["last_refresh"],
                })

            return {"categories": categories}
        except Exception as e:
            logger.error(f"Error loading categories from DB: {e}")
            return {"categories": []}
        finally:
            conn.close()

    def load_categories_summary(self, use_source_filters: bool = False) -> list[dict]:
        """Return a lightweight list of categories with item counts only.

        ``item_count`` counts versions, ``title_count`` movies, series and channels:
        with *use_source_filters*, those that the rules of the sources keep.
        Uses ``COUNT(*)`` aggregation instead of loading all items — much
        cheaper than ``load_categories()`` for rendering nav pills.
        """
        conn = db_connect(self.db_path)
        try:
            cat_rows = conn.execute(
                "SELECT id, name, icon, mode, content_types, pattern_logic, "
                "use_source_filters, notify_telegram, recently_added_days "
                "FROM custom_categories ORDER BY sort_order, id"
            ).fetchall()
            if not cat_rows:
                return []

            # Load patterns (lightweight, needed for frontend edit modal)
            all_patterns: dict[str, list] = {}
            for pr in conn.execute(
                "SELECT category_id, match_type, value, case_sensitive "
                "FROM category_patterns ORDER BY id"
            ).fetchall():
                all_patterns.setdefault(pr["category_id"], []).append(
                    {"match": pr["match_type"], "value": pr["value"],
                     "case_sensitive": bool(pr["case_sensitive"])}
                )

            # Actual items for manual categories (needed by the frontend to detect membership)
            all_manual_items: dict[str, list] = {}
            for r in conn.execute(
                "SELECT category_id, stream_id, source_id, content_type, added_at "
                "FROM category_manual_items ORDER BY id"
            ).fetchall():
                all_manual_items.setdefault(r["category_id"], []).append(
                    {"id": r["stream_id"], "source_id": r["source_id"],
                     "content_type": r["content_type"], "added_at": r["added_at"]}
                )

            # Counts for cached items (automatic categories)
            cached_counts: dict[str, int] = {}
            for r in conn.execute(
                "SELECT category_id, COUNT(*) AS cnt FROM category_cached_items GROUP BY category_id"
            ).fetchall():
                cached_counts[r["category_id"]] = r["cnt"]

            kinds = ["live", "vod", "series"]
            sources = self.config_service.config.get("sources", []) if use_source_filters else []
            rules = source_rules_predicate({s.get("id"): s for s in sources}, kinds) if has_rules(sources, kinds) else None
            title_counts = self.cache_service.category_title_counts(rules)

            result = []
            for row in cat_rows:
                cat_id = row["id"]
                try:
                    content_types = json.loads(row["content_types"])
                except (json.JSONDecodeError, TypeError):
                    content_types = ["live", "vod", "series"]
                if row["mode"] == "manual":
                    items = all_manual_items.get(cat_id, [])
                    count = len(items)
                else:
                    items = []
                    count = cached_counts.get(cat_id, 0)
                result.append({
                    "id": cat_id,
                    "name": row["name"],
                    "icon": row["icon"],
                    "mode": row["mode"],
                    "content_types": content_types,
                    "pattern_logic": row["pattern_logic"],
                    "use_source_filters": bool(row["use_source_filters"]),
                    "notify_telegram": bool(row["notify_telegram"]),
                    "recently_added_days": row["recently_added_days"],
                    "patterns": all_patterns.get(cat_id, []),
                    "items": items,
                    "item_count": count,
                    "title_count": title_counts.get(cat_id, 0),
                })
            return result
        except Exception as e:
            logger.error(f"Error loading categories summary: {e}")
            return []
        finally:
            conn.close()

    def save_category(self, category: dict) -> None:
        """Write one category, and leave the others alone."""
        self.load_categories(cached=False)  # On a fresh install, the favorites come first.
        self._change_category(category["id"], lambda conn: self._upsert_category(conn, category))

    def delete_category(self, category_id: str) -> None:
        self._change_category(
            category_id, lambda conn: conn.execute("DELETE FROM custom_categories WHERE id = ?", (category_id,))
        )

    def _change_category(self, category_id: str, change: Callable) -> None:
        conn = db_connect(self.db_path)
        try:
            change(conn)
            conn.commit()
        finally:
            conn.close()
        if self.cache_service is not None:
            self.cache_service.invalidate_group_counts_cache(titles_changed=False, category_id=category_id)

    def save_categories(self, data: dict) -> None:
        """Write the full categories dict to SQLite (replaces JSON file write)."""
        categories = data.get("categories", [])
        conn = db_connect(self.db_path)
        try:
            new_ids = [c.get("id") for c in categories if c.get("id")]
            if new_ids:
                placeholders = ",".join("?" * len(new_ids))
                conn.execute(
                    f"DELETE FROM custom_categories WHERE id NOT IN ({placeholders})", new_ids
                )
            else:
                conn.execute("DELETE FROM custom_categories")

            for idx, cat in enumerate(categories):
                self._upsert_category(conn, cat, idx)

            conn.commit()
            # Membership changes alter browse totals/facets for category scopes.
            if self.cache_service is not None:
                self.cache_service.invalidate_group_counts_cache(titles_changed=False)
        except Exception as e:
            logger.error(f"Error saving categories to DB: {e}")
            raise
        finally:
            conn.close()

    # ------------------------------------------------------------------
    # Lookups
    # ------------------------------------------------------------------

    def get_category_by_id(self, category_id: str, cached: bool = True) -> dict | None:
        """See load_categories() for *cached*."""
        conn = db_connect(self.db_path)
        try:
            row = conn.execute(
                "SELECT id, name, icon, mode, content_types, pattern_logic, "
                "use_source_filters, notify_telegram, recently_added_days, last_refresh "
                "FROM custom_categories WHERE id = ?",
                (category_id,),
            ).fetchone()
            if not row:
                return None
            return self._row_to_category(conn, row, cached)
        except Exception as e:
            logger.error(f"Error fetching category {category_id}: {e}")
            return None
        finally:
            conn.close()

    def get_category_definition_by_id(self, category_id: str) -> dict | None:
        """Return category metadata without loading its potentially large item set."""
        conn = db_connect(self.db_path)
        try:
            row = conn.execute(
                "SELECT id, name, icon, mode, content_types, pattern_logic, "
                "use_source_filters, notify_telegram, recently_added_days, last_refresh "
                "FROM custom_categories WHERE id = ?",
                (category_id,),
            ).fetchone()
            if not row:
                return None
            try:
                content_types = json.loads(row["content_types"])
            except (json.JSONDecodeError, TypeError):
                content_types = ["live", "vod", "series"]
            return {
                "id": row["id"],
                "name": row["name"],
                "icon": row["icon"],
                "mode": row["mode"],
                "content_types": content_types,
                "pattern_logic": row["pattern_logic"],
                "use_source_filters": bool(row["use_source_filters"]),
                "notify_telegram": bool(row["notify_telegram"]),
                "recently_added_days": row["recently_added_days"],
                "last_refresh": row["last_refresh"],
            }
        except Exception as e:
            logger.error(f"Error fetching category definition {category_id}: {e}")
            return None
        finally:
            conn.close()

    def is_in_category(self, category_id: str, content_type: str, item_id: str, source_id: str) -> bool:
        conn = db_connect(self.db_path)
        try:
            row = conn.execute(
                "SELECT 1 FROM category_manual_items "
                "WHERE category_id=? AND stream_id=? AND source_id=? AND content_type=?",
                (category_id, item_id, source_id, content_type),
            ).fetchone()
            return row is not None
        except Exception:
            return False
        finally:
            conn.close()

    def get_item_categories(self, content_type: str, item_id: str, source_id: str) -> list[str]:
        conn = db_connect(self.db_path)
        try:
            rows = conn.execute(
                "SELECT category_id FROM category_manual_items "
                "WHERE stream_id=? AND source_id=? AND content_type=?",
                (item_id, source_id, content_type),
            ).fetchall()
            return [r["category_id"] for r in rows]
        except Exception:
            return []
        finally:
            conn.close()

    def get_item_details_from_cache(self, item_id: str, source_id: str, content_type: str) -> dict:
        """Look up a stream's name and cover via the pre-built index (O(1))."""
        item = self.cache_service._stream_index.get((content_type, source_id, item_id))
        if item:
            return {"name": item.get("name", "Unknown"),
                    "cover": item.get("stream_icon", "") or item.get("cover", "")}
        return {}

    # ------------------------------------------------------------------
    # Xtream virtual category helpers
    # ------------------------------------------------------------------

    def get_custom_cat_id_map(self) -> dict[str, int]:
        conn = db_connect(self.db_path)
        try:
            rows = conn.execute(
                "SELECT id FROM custom_categories ORDER BY sort_order, id"
            ).fetchall()
            return {r["id"]: CUSTOM_CAT_ID_BASE + idx for idx, r in enumerate(rows)}
        except Exception:
            return {}
        finally:
            conn.close()

    def custom_cat_id_to_numeric(self, cat_id: str) -> str:
        return str(self.get_custom_cat_id_map().get(cat_id, CUSTOM_CAT_ID_BASE))

    def get_custom_categories_for_content_type(self, content_type: str) -> list[dict]:
        conn = db_connect(self.db_path)
        try:
            rows = conn.execute(
                "SELECT id, name, icon, mode, content_types FROM custom_categories ORDER BY sort_order, id"
            ).fetchall()
            result: list[dict] = []
            for row in rows:
                try:
                    cts = json.loads(row["content_types"])
                except (json.JSONDecodeError, TypeError):
                    cts = []
                if content_type not in cts:
                    continue
                if row["mode"] == "manual":
                    items = conn.execute(
                        "SELECT stream_id, source_id, content_type FROM category_manual_items "
                        "WHERE category_id=? AND content_type=?",
                        (row["id"], content_type),
                    ).fetchall()
                else:
                    items = conn.execute(
                        "SELECT stream_id, source_id, content_type FROM category_cached_items "
                        "WHERE category_id=? AND content_type=?",
                        (row["id"], content_type),
                    ).fetchall()
                if items:
                    result.append({
                        "id": row["id"], "name": row["name"], "icon": row["icon"] or "📁",
                        "items": [{"id": i["stream_id"], "source_id": i["source_id"],
                                   "content_type": i["content_type"]} for i in items],
                    })
            return result
        except Exception as e:
            logger.error(f"Error in get_custom_categories_for_content_type: {e}")
            return []
        finally:
            conn.close()

    def get_custom_category_streams(self, content_type: str, custom_cat_id: str) -> list[tuple[str, str]]:
        conn = db_connect(self.db_path)
        try:
            mode_row = conn.execute(
                "SELECT mode FROM custom_categories WHERE id=?", (custom_cat_id,)
            ).fetchone()
            if not mode_row:
                return []
            if mode_row["mode"] == "manual":
                rows = conn.execute(
                    "SELECT source_id, stream_id FROM category_manual_items "
                    "WHERE category_id=? AND content_type=?",
                    (custom_cat_id, content_type),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT source_id, stream_id FROM category_cached_items "
                    "WHERE category_id=? AND content_type=?",
                    (custom_cat_id, content_type),
                ).fetchall()
            return [(r["source_id"], r["stream_id"]) for r in rows]
        except Exception as e:
            logger.error(f"Error in get_custom_category_streams: {e}")
            return []
        finally:
            conn.close()

    @staticmethod
    def get_icon_emoji(icon_name: str) -> str:
        return ICON_EMOJI_MAP.get(icon_name, "")

    # ------------------------------------------------------------------
    # Pattern refresh — SQL hot-path
    # ------------------------------------------------------------------

    def _refresh_single_pattern_category(self, conn, cat_row, sources_config: dict, current_time: int) -> tuple[list[tuple[str, list]], int]:
        """Refresh a single automatic category. Returns (notifications, matched_count)."""
        register_filter_functions(conn)
        cat_id = cat_row["id"]
        recently_added_days = cat_row["recently_added_days"] or 0

        pat_rows = conn.execute(
            "SELECT match_type, value, case_sensitive FROM category_patterns "
            "WHERE category_id=? ORDER BY id",
            (cat_id,),
        ).fetchall()
        patterns = [
            {"match": r["match_type"], "value": r["value"], "case_sensitive": bool(r["case_sensitive"])}
            for r in pat_rows
            # An empty line of the form is not a condition.
            if r["match_type"] == "all" or (r["value"] or "").strip()
        ]

        if not patterns and recently_added_days <= 0:
            return [], 0

        try:
            content_types: list[str] = json.loads(cat_row["content_types"])
        except (json.JSONDecodeError, TypeError):
            content_types = ["live", "vod", "series"]

        pattern_logic = cat_row["pattern_logic"] or "and"
        use_source_filters = bool(cat_row["use_source_filters"])

        # Build WHERE clause from patterns
        pat_where, pat_params = _build_pattern_where(patterns, pattern_logic)

        ct_placeholders = ",".join("?" * len(content_types))
        conditions = [f"content_type IN ({ct_placeholders})"]
        params: list = list(content_types)

        if pat_where:
            conditions.append(pat_where)
            params.extend(pat_params)

        if recently_added_days > 0:
            conditions.append("added > ?")
            params.append(current_time - recently_added_days * 86400)

        where_sql = " AND ".join(conditions)

        notify = bool(cat_row["notify_telegram"])
        old_keys = {
            tuple(row)
            for row in conn.execute(
                "SELECT stream_id, source_id, content_type FROM category_cached_items WHERE category_id=?",
                (cat_id,),
            )
        }

        # Searching the catalogue is the slow part: it is done before writing,
        # so that the database is only locked for the differences.
        if use_source_filters:
            if self.cache_service is not None:
                # The rules look at the group names kept beside each title.
                self.cache_service._ensure_denormalized(conn)
            rules_sql, rules_params = source_rules_predicate(sources_config, content_types) or ("0", [])
            where_sql += f" AND {rules_sql}"
            params = [*params, *rules_params]
        new_keys = {
            tuple(row)
            for row in conn.execute(
                f"SELECT stream_id, source_id, content_type FROM streams s WHERE {where_sql}", params
            )
        }
        matched_count = len(new_keys)
        added_keys = new_keys - old_keys

        conn.executemany(
            "DELETE FROM category_cached_items "
            "WHERE category_id=? AND stream_id=? AND source_id=? AND content_type=?",
            [(cat_id, *key) for key in old_keys - new_keys],
        )
        conn.executemany(
            "INSERT OR IGNORE INTO category_cached_items "
            "(category_id, stream_id, source_id, content_type) VALUES (?,?,?,?)",
            [(cat_id, *key) for key in added_keys],
        )
        conn.execute(
            "UPDATE custom_categories SET last_refresh=? WHERE id=?",
            (now_iso(), cat_id),
        )
        conn.commit()

        # Telegram notifications
        notifications: list[tuple[str, list]] = []
        if notify:
            truly_new = sorted(added_keys)
            if cat_row["outdated"]:
                truly_new = self._added_since(conn, truly_new, cat_row["last_refresh"])
            if truly_new:
                new_items_for_notif = []
                for stream_id, source_id, content_type in truly_new[:50]:
                    sr = conn.execute(
                        # A film and a channel of one source can have the same ID.
                        "SELECT name, data FROM streams WHERE source_id=? AND content_type=? AND stream_id=?",
                        (source_id, content_type, stream_id),
                    ).fetchone()
                    if sr:
                        try:
                            d = json.loads(sr["data"])
                        except (json.JSONDecodeError, TypeError):
                            d = {}
                        new_items_for_notif.append({
                            "name": sr["name"] or "",
                            "cover": d.get("stream_icon", "") or d.get("cover", ""),
                            "source_id": source_id,
                            "tmdb_id": d.get("tmdb_id") or d.get("tmdb"),
                            "imdb_id": d.get("imdb_id") or d.get("imdb"),
                        })
                if new_items_for_notif:
                    cat_name = conn.execute(
                        "SELECT name FROM custom_categories WHERE id=?", (cat_id,)
                    ).fetchone()
                    notifications.append((
                        cat_name["name"] if cat_name else "Unknown",
                        new_items_for_notif,
                    ))

        logger.info(
            f"Category '{cat_row['name']}' refreshed via SQL: {matched_count} items"
        )

        return notifications, matched_count

    @staticmethod
    def _added_since(conn, keys: list[tuple], last_refresh: str | None) -> list[tuple]:
        """The titles that the provider added after *last_refresh*: a change of rules only brought the others back."""
        since = datetime.fromisoformat(last_refresh).timestamp() if last_refresh else 0
        return [
            key for key in keys
            if conn.execute(
                "SELECT 1 FROM streams WHERE stream_id=? AND source_id=? AND content_type=? AND added > ?", (*key, since)
            ).fetchone()
        ]

    def _refresh_pattern_categories_internal(
        self,
        outdated_only: bool = False,
        go_on: Callable[[int, int], bool] | None = None,
        outdated: dict[str, int] | None = None,
    ) -> list[tuple[str, list]]:
        """Refresh all automatic categories using indexed SQL queries.

        ``go_on(categories done, total)`` is called before each one and at the
        end. The rest is left as it is when it says no. *outdated* is what
        :meth:`_outdated` told before the rules were read, when they come from elsewhere.
        """
        # One at a time: the last one to start has seen the latest rules, so it must end last.
        with self._refresh_lock:
            return self._refresh_pattern_categories_locked(
                outdated_only, go_on or (lambda *_: True), self._outdated() if outdated is None else outdated
            )

    def _refresh_pattern_categories_locked(
        self, outdated_only: bool, go_on: Callable[[int, int], bool], outdated: dict[str, int]
    ) -> list[tuple[str, list]]:
        conn = db_connect(self.db_path)
        notifications_to_send: list[tuple[str, list]] = []
        config = self.config_service.config
        sources_config = {s.get("id"): s for s in config.get("sources", [])}
        current_time = int(time.time())

        try:
            auto_cats = conn.execute(
                "SELECT id, name, content_types, pattern_logic, use_source_filters, "
                "notify_telegram, recently_added_days, last_refresh, outdated "
                "FROM custom_categories WHERE mode='automatic'"
            ).fetchall()
            if outdated_only:
                auto_cats = [cat_row for cat_row in auto_cats if cat_row["id"] in outdated]

            for done, cat_row in enumerate(auto_cats):
                if not go_on(done, len(auto_cats)):
                    break
                try:
                    notifs, _ = self._refresh_single_pattern_category(conn, cat_row, sources_config, current_time)
                    self._follows_rules(conn, cat_row["id"], outdated)
                except Exception as e:
                    # One category deleted meanwhile must not stop the others.
                    conn.rollback()
                    logger.error(f"Error refreshing category {cat_row['id']}: {e}")
                    continue
                notifications_to_send.extend(notifs)
            else:
                go_on(len(auto_cats), len(auto_cats))
        except Exception as e:
            logger.error(f"Error in pattern category refresh: {e}", exc_info=True)
        finally:
            conn.close()
        if self.cache_service is not None:
            self.cache_service.invalidate_group_counts_cache(titles_changed=False)

        return notifications_to_send

    def _refresh_single_pattern_category_by_id(self, category_id: str) -> list[tuple[str, list]]:
        """Refresh a single automatic category by ID."""
        conn = db_connect(self.db_path)
        notifications: list[tuple[str, list]] = []
        outdated = self._outdated()  # before the rules are read
        config = self.config_service.config
        sources_config = {s.get("id"): s for s in config.get("sources", [])}
        current_time = int(time.time())

        try:
            cat_row = conn.execute(
                "SELECT id, name, content_types, pattern_logic, use_source_filters, "
                "notify_telegram, recently_added_days, last_refresh, outdated "
                "FROM custom_categories WHERE id=? AND mode='automatic'",
                (category_id,),
            ).fetchone()

            if cat_row:
                notifications, _ = self._refresh_single_pattern_category(conn, cat_row, sources_config, current_time)
                conn.commit()
                self._follows_rules(conn, category_id, outdated)
        except Exception as e:
            logger.error(f"Error refreshing category {category_id}: {e}", exc_info=True)
        finally:
            conn.close()
        if self.cache_service is not None:
            self.cache_service.invalidate_group_counts_cache(titles_changed=False, category_id=category_id)

        return notifications

    def prepare_views(self) -> None:
        """A category or a rule has changed: have it ready in Browse, also after a restart. The rest is kept."""
        if self.cache_service is not None:
            self.cache_service.prepare_browse_soon(delay=PREPARE_DELAY)

    async def refresh_pattern_categories_async(self, notify: bool = True) -> None:
        """Fill the automatic categories in the background: the rules look at every title."""
        async with self._refresh_in_turn:
            outdated = await asyncio.to_thread(self._outdated)  # before the rules are read
            notifications = await in_background(
                self.config_service.data_dir, "refresh_categories",
                config=self.config_service.config, outdated=outdated,
            )
        if self.cache_service is not None:
            self.cache_service.invalidate_group_counts_cache(titles_changed=False)
        if outdated:
            announce("categories")  # the other process has no page to tell
        if not notify:
            return
        for category_name, new_items in notifications:
            await self.notification_service.send_category_notification(category_name, new_items)

    # ------------------------------------------------------------------
    # Rules of the sources: the categories that apply them are updated when asked for
    # ------------------------------------------------------------------

    @property
    def rules_progress(self) -> dict:
        """Whether the categories follow the rules of the sources, and how far their update is.

        ``outdated`` counts those that still have to. ``failed`` tells that the last update left them behind.
        """
        outdated = len(self._outdated())
        return {**self._rules_update, "failed": self._rules_update["failed"] and outdated > 0, "outdated": outdated}

    def _show_rules_update(self, **changes) -> None:
        """Only on the event loop, so that two changes never undo each other."""
        self._rules_update.update(changes)
        announce("categories")

    def _outdated(self) -> dict[str, int]:
        """The categories that do not follow the last rules, with how many times these changed since."""
        with closing(db_connect(self.db_path)) as conn:
            return {
                row["id"]: row["outdated"]
                for row in conn.execute(
                    "SELECT id, outdated FROM custom_categories "
                    "WHERE mode='automatic' AND use_source_filters = 1 AND outdated > 0"
                )
            }

    def _follows_rules(self, conn, category_id: str, outdated: dict[str, int]) -> None:
        """The category was filled with the rules of when *outdated* was read: it stays so if they changed since."""
        if category_id not in outdated:
            return
        conn.execute(
            "UPDATE custom_categories SET outdated = 0 WHERE id = ? AND outdated = ?",
            (category_id, outdated[category_id]),
        )
        conn.commit()
        announce("categories")

    async def rules_changed(self) -> None:
        """To call once new rules are saved. The categories that apply them wait for :meth:`update_outdated`.

        Filling them can take minutes, and changes often come one after the other.
        An update that is running stops: it follows the old rules.
        """
        marked = await db_write(
            self.db_path,
            "UPDATE custom_categories SET outdated = outdated + 1 WHERE mode='automatic' AND use_source_filters = 1",
        )
        if self.cache_service is not None:
            # What is being counted right now follows the old rules.
            self.cache_service.invalidate_group_counts_cache(titles_changed=False)
        self.prepare_views()
        if marked:
            self._rules_version += 1
            self._show_rules_update(in_progress=False, failed=False)

    def update_outdated(self) -> None:
        """Bring the categories in line with the rules, without waiting for it: see ``rules_progress``."""
        if self._rules_update["in_progress"]:
            return
        total = len(self._outdated())
        if not total:
            return
        self._show_rules_update(in_progress=True, done=0, total=total, failed=False)
        # One that was stopped may still be on its last category: it starts over by itself.
        if self._updating is None or self._updating.done():
            self._updating = asyncio.create_task(self._update_outdated())

    async def _update_outdated(self) -> None:
        loop = asyncio.get_running_loop()
        while self._rules_update["in_progress"]:
            version = self._rules_version

            def show(done: int, total: int, version: int = version) -> None:
                if version == self._rules_version:
                    self._show_rules_update(done=done, total=total)

            def go_on(done: int, total: int, version: int = version, show: Callable = show) -> bool:
                if version != self._rules_version:
                    return False
                loop.call_soon_threadsafe(show, done, total)
                return True

            async with self._refresh_in_turn:
                try:
                    # Nobody is notified: what a rule brings back is not new in the catalogue.
                    await asyncio.to_thread(self._refresh_pattern_categories_internal, True, go_on)
                except Exception as e:
                    logger.error(f"Error updating the categories: {e}", exc_info=True)
            if version == self._rules_version:
                # Those that are still outdated, if any, could not be updated.
                self._show_rules_update(in_progress=False, failed=True)
        self.prepare_views()  # with the new rules

    async def stop_updating(self, seconds: float) -> None:
        """Stop after the current category, in *seconds* at most. The others stay outdated."""
        self._rules_version += 1
        self._rules_update["in_progress"] = False
        if self._updating is not None and not self._updating.done():
            await asyncio.wait([self._updating], timeout=seconds)

    async def refresh_single_pattern_category_async(self, category_id: str) -> None:
        notifications = await asyncio.to_thread(self._refresh_single_pattern_category_by_id, category_id)
        for category_name, new_items in notifications:
            await self.notification_service.send_category_notification(category_name, new_items)

    def refresh_single_pattern_category(self, category_id: str) -> None:
        self._refresh_single_pattern_category_by_id(category_id)
