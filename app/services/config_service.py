"""Configuration service — loads, saves, migrates, and provides access to AppConfig."""
from __future__ import annotations

import copy
import json
import logging
import os
import re
import shutil
import threading
import time
import uuid

from app.config_changes import config_changes
from app.journal import journal

logger = logging.getLogger(__name__)


# First path segments that belong to the application.
RESERVED_ROUTES = frozenset(("full", "live", "movie", "series", "api", "static", "assets", "merged"))


def public_source(source: dict) -> dict:
    """A source as the API shows it: the password never leaves the server."""
    public = {key: value for key, value in source.items() if key != "password"}
    public["has_password"] = bool(source.get("password"))
    return public


def route_problem(route: str, sources: list[dict], source_id: str | None = None) -> str | None:
    """Why the address of a source cannot be used, or None when it can.

    An empty one is accepted: the source then only appears in the merged catalogue.
    """
    if not route:
        return None
    if not re.fullmatch(r"[A-Za-z0-9._-]+", route):
        return "Use letters, digits, dashes and underscores only."
    if route.lower() in RESERVED_ROUTES:
        return f"“{route}” is reserved. Choose another address."
    if any(source.get("id") != source_id and source.get("route") == route for source in sources):
        return "Another source already uses this address."
    return None


def normalize_download_destination(value: str | None, *, allow_root: bool = True) -> str:
    """Normalize a destination relative to the configured download root.

    Destinations intentionally cannot be absolute or escape the library root.
    Slash normalization also makes values copied from Windows clients safe for
    the Linux container filesystem.
    """
    if value is not None and not isinstance(value, str):
        raise ValueError("Destination must be a string")
    text = str(value or "").strip().replace("\\", "/")
    if not text or text == ".":
        if allow_root:
            return ""
        raise ValueError("Destination cannot be empty")
    if "\x00" in text or text.startswith("/") or re.match(r"^[A-Za-z]:($|/)", text):
        raise ValueError("Destination must be relative to the download root")

    parts = [part for part in text.split("/") if part and part != "."]
    if not parts or any(part == ".." for part in parts):
        raise ValueError("Destination cannot contain parent-directory segments")
    return "/".join(parts)


def resolve_download_destination(root: str, destination: str | None) -> tuple[str, str]:
    """Return ``(normalized_relative_path, absolute_path)`` under *root*."""
    normalized = normalize_download_destination(destination, allow_root=True)
    root_real = os.path.realpath(root)
    target = os.path.realpath(os.path.join(root_real, *normalized.split("/"))) if normalized else root_real
    try:
        inside_root = os.path.commonpath((root_real, target)) == root_real
    except ValueError:
        inside_root = False
    if not inside_root:
        raise ValueError("Destination resolves outside the download root")
    return normalized, target


class ConfigService:
    """Manages application configuration with file persistence.

    The config is kept in-memory after first load and re-read on explicit
    ``load()`` or ``reload()`` calls.  Every route that needs the config
    should depend on this service rather than reading the JSON directly.
    """

    def __init__(self, data_dir: str):
        self.data_dir = data_dir
        self.config_file = os.path.join(data_dir, "config.json")
        self._config: dict = self._default_config()
        self._save_lock = threading.Lock()
        #: The configuration as last read or saved, to tell what a save changes.
        self._known_text = ""

    # ------------------------------------------------------------------
    # Defaults
    # ------------------------------------------------------------------

    @staticmethod
    def _default_filters() -> dict:
        return {
            "live": {"groups": [], "channels": []},
            "vod": {"groups": [], "channels": []},
            "series": {"groups": [], "channels": []},
        }

    @staticmethod
    def _default_telegram_config() -> dict:
        return {
            "enabled": False,
            "bot_token": "",
            "chat_id": "",
            "interactive_enabled": False,
            "allowed_chat_ids": [],
            "admin_chat_ids": [],
        }

    @staticmethod
    def _default_jellyfin_config() -> dict:
        return {
            "enabled": False,
            "base_url": "",
            "api_key": "",
            "trigger_file": False,
            "trigger_queue": False,
        }

    @staticmethod
    def _default_tmdb_config() -> dict:
        return {"enabled": False, "api_key": ""}

    @classmethod
    def _merge_defaults(cls, target: dict, defaults: dict) -> dict:
        for key, default_value in defaults.items():
            if key not in target:
                target[key] = copy.deepcopy(default_value)
            elif isinstance(default_value, dict) and isinstance(target.get(key), dict):
                cls._merge_defaults(target[key], default_value)
        return target

    @classmethod
    def _default_config(cls) -> dict:
        return {
            "sources": [],
            "xtream": {"host": "", "username": "", "password": ""},
            "filters": cls._default_filters(),
            "content_types": {"live": True, "vod": True, "series": True},
            "options": {
                "cache_enabled": True,
                "cache_ttl": 3600,
                "refresh_interval": 3600,
                "proxy_streams": True,
                "telegram": cls._default_telegram_config(),
                "jellyfin": cls._default_jellyfin_config(),
                "tmdb": cls._default_tmdb_config(),
                "webhooks": [],
                "download_movie_destination": "Films",
                "download_series_destination": "Series",
            },
            "database": {
                "use_async": True,
            },
        }

    # ------------------------------------------------------------------
    # Load / Save
    # ------------------------------------------------------------------

    def load(self) -> dict:
        """Load configuration from disk, applying defaults and migrations."""
        default = self._default_config()

        if os.path.exists(self.config_file):
            try:
                with open(self.config_file) as f:
                    config = json.load(f)

                # Ensure top-level and nested default keys exist
                config = self._merge_defaults(config, default)

                # Migrate old single-source → multi-source
                if not config.get("sources") and config.get("xtream", {}).get("host"):
                    filters = config.get("filters", {})
                    if "groups" in filters and isinstance(filters["groups"], list):
                        old_groups = filters.get("groups", [])
                        old_channels = filters.get("channels", [])
                        filters = {
                            "live": {"groups": list(old_groups), "channels": list(old_channels)},
                            "vod": {"groups": list(old_groups), "channels": list(old_channels)},
                            "series": {"groups": list(old_groups), "channels": list(old_channels)},
                        }

                    config["sources"] = [
                        {
                            "id": str(uuid.uuid4())[:8],
                            "name": "Default",
                            "host": config["xtream"]["host"],
                            "username": config["xtream"]["username"],
                            "password": config["xtream"]["password"],
                            "enabled": True,
                            "prefix": "",
                            "filters": filters,
                        }
                    ]
                    logger.info("Migrated legacy single-source config to multi-source format")

                # Ensure every source has required fields
                default_filters = self._default_filters()
                for source in config.get("sources", []):
                    source.setdefault("filters", dict(default_filters))
                    source.setdefault("enabled", True)
                    source.setdefault("prefix", "")
                    for cat in ("live", "vod", "series"):
                        source["filters"].setdefault(cat, {"groups": [], "channels": []})
                        source["filters"][cat].setdefault("groups", [])
                        source["filters"][cat].setdefault("channels", [])

                config.setdefault("content_types", {"live": True, "vod": True, "series": True})

                self._config = config
                self._known_text = ""  # what loading fills in is not a change
                if self._number_sources(config):
                    try:
                        self.save()
                    except OSError as exc:
                        logger.warning(f"Could not save the numbers given to the sources: {exc}")
                self._known_text = json.dumps(self._config, indent=2)
                return self._config

            except (OSError, json.JSONDecodeError, KeyError) as e:
                logger.error(f"Error loading config: {e}")
                self._keep_unreadable_config()

        self._config = default
        self._known_text = json.dumps(self._config, indent=2)
        return self._config

    def reload(self) -> dict:
        """Alias for ``load()``."""
        return self.load()

    def _keep_unreadable_config(self) -> None:
        """Copy a config that cannot be read, before the next save replaces it."""
        try:
            shutil.copy2(self.config_file, f"{self.config_file}.unreadable")
        except OSError as exc:
            logger.warning(f"Could not keep a copy of the unreadable config: {exc}")

    @staticmethod
    def _number_sources(config: dict) -> bool:
        """Give each source without one its permanent number. True when some did.

        The numbers are part of the IDs saved by the players. They never follow
        the position of a source, and the number of a deleted source is not
        given again: a saved channel must not start to play another provider.
        """
        sources = config.get("sources") or []
        taken: set[int] = set()
        waiting = []
        for source in sources:
            number = source.get("number")
            if type(number) is int and number >= 0 and number not in taken:
                taken.add(number)
            else:
                waiting.append(source)
        following = config.get("next_source_number")
        following = max(following if type(following) is int else 0, max(taken, default=-1) + 1)
        # IDs used to be built from the position among the enabled sources:
        # numbered in that order, the channels already saved keep working.
        waiting.sort(key=lambda source: not source.get("enabled", True))
        for source in waiting:
            source["number"] = following
            following += 1
        if sources or following:
            config["next_source_number"] = following
        return bool(waiting)

    @staticmethod
    def _replace_file(source: str, target: str) -> None:
        """``os.replace``, with new tries while Windows says the file is in use."""
        for delay in (0.01, 0.02, 0.05, 0.1, 0.2):
            try:
                os.replace(source, target)
                return
            except PermissionError:
                time.sleep(delay)
        os.replace(source, target)

    def save(self, config: dict | None = None) -> None:
        """Persist the config to disk.

        The file is written beside the current one and then takes its place, so
        a crash or a full disk never leaves half a config behind.
        """
        if config is not None:
            self._config = config
        self._number_sources(self._config)
        text = json.dumps(self._config, indent=2)
        target = os.path.realpath(self.config_file)
        os.makedirs(os.path.dirname(target), exist_ok=True)
        temp_file = f"{target}.tmp"
        with self._save_lock:
            try:
                with open(temp_file, "w") as f:
                    f.write(text)
                    f.flush()
                    os.fsync(f.fileno())
                if os.path.exists(target):
                    shutil.copymode(target, temp_file)
                self._replace_file(temp_file, target)
            except OSError:
                try:
                    os.remove(temp_file)
                except OSError:
                    pass
                raise
            before, self._known_text = self._known_text, text
        if before and before != text:
            self._tell_changes(json.loads(before), json.loads(text))

    @staticmethod
    def _tell_changes(before: dict, after: dict) -> None:
        try:
            for message, details in config_changes(before, after):
                journal("settings", message, details)
        except Exception:  # the settings are saved: the journal must not say otherwise
            logger.exception("Could not tell what changed in the settings")

    @property
    def config(self) -> dict:
        return self._config

    # ------------------------------------------------------------------
    # Convenience accessors
    # ------------------------------------------------------------------

    def get_sources(self) -> list[dict]:
        return self._config.get("sources", [])

    def sends(self, content_type: str) -> bool:
        """Whether players receive this type: "live", "vod" or "series"."""
        return bool((self.config.get("content_types") or {}).get(content_type, True))

    def source_names(self) -> dict[str, str]:
        """The name every source has now, by source id."""
        return {source.get("id", ""): source.get("name") or "Unknown" for source in self.get_sources()}

    def get_enabled_sources(self) -> list[dict]:
        return [s for s in self.get_sources() if s.get("enabled", True)]

    def get_source_by_id(self, source_id: str) -> dict | None:
        for source in self.get_sources():
            if source.get("id") == source_id:
                return source
        # Legacy fallback
        xtream = self._config.get("xtream", {})
        if xtream.get("host"):
            return {
                "id": "default",
                "host": xtream["host"],
                "username": xtream["username"],
                "password": xtream["password"],
            }
        return None

    def get_source_by_number(self, number: int) -> dict | None:
        """The enabled source that carries this permanent number."""
        for source in self.get_enabled_sources():
            if source.get("number") == number:
                return source
        return None

    def get_source_by_route(self, route_name: str) -> dict | None:
        for source in self.get_sources():
            if source.get("route") == route_name and source.get("enabled", True):
                return source
        return None

    def get_proxy_enabled(self) -> bool:
        return self._config.get("options", {}).get("proxy_streams", True)

    proxy_enabled = property(get_proxy_enabled)

    def get_cache_ttl(self) -> int:
        return self._config.get("options", {}).get("cache_ttl", 3600)

    def get_epg_cache_ttl(self) -> int:
        return self._config.get("options", {}).get("epg_cache_ttl", 21600)

    def get_refresh_interval(self) -> int:
        interval = self._config.get("options", {}).get("refresh_interval", 3600)
        return max(interval, 300)

    refresh_interval = property(get_refresh_interval)

    def get_telegram_config(self) -> dict:
        telegram = self._config.get("options", {}).get("telegram", {})
        merged = self._default_telegram_config()
        if isinstance(telegram, dict):
            merged.update(telegram)
        return merged

    def get_jellyfin_config(self) -> dict:
        jellyfin = self._config.get("options", {}).get("jellyfin", {})
        merged = self._default_jellyfin_config()
        if isinstance(jellyfin, dict):
            merged.update(jellyfin)
        return merged

    def get_tmdb_config(self) -> dict:
        tmdb = self._config.get("options", {}).get("tmdb", {})
        merged = self._default_tmdb_config()
        if isinstance(tmdb, dict):
            merged.update(tmdb)
        return merged

    def get_download_path(self) -> str:
        return self._config.get("options", {}).get("download_path", "/downloads")

    download_path = property(get_download_path)

    def get_download_temp_path(self) -> str:
        return self._config.get("options", {}).get("download_temp_path", "/downloads/.tmp")

    download_temp_path = property(get_download_temp_path)

    def get_download_destination(self, content_type: str) -> str:
        """Return the configured relative destination for a content type."""
        key = (
            "download_series_destination"
            if content_type == "series"
            else "download_movie_destination"
        )
        default = "Series" if content_type == "series" else "Films"
        try:
            normalized, _ = resolve_download_destination(
                self.get_download_path(),
                self._config.get("options", {}).get(key, default),
            )
            return normalized
        except ValueError:
            logger.warning("Invalid %s setting; using %s", key, default)
            return default

    def get_download_destinations(self) -> dict[str, str]:
        return {
            "movie": self.get_download_destination("vod"),
            "series": self.get_download_destination("series"),
        }

    def get_download_throttle_settings(self) -> dict:
        opts = self._config.get("options", {})
        return {
            "bandwidth_limit": opts.get("download_bandwidth_limit", 0),
            "pause_interval": opts.get("download_pause_interval", 10),
            "pause_duration": opts.get("download_pause_duration", 1),
            "player_profile": opts.get("download_player_profile", "tivimate"),
            "burst_reconnect": opts.get("download_burst_reconnect", 20),
        }

    download_throttle = property(get_download_throttle_settings)

    def get_download_schedule(self) -> dict:
        default = {
            "enabled": False,
            "monday": {"enabled": False, "start": "01:00", "end": "07:00"},
            "tuesday": {"enabled": False, "start": "01:00", "end": "07:00"},
            "wednesday": {"enabled": False, "start": "01:00", "end": "07:00"},
            "thursday": {"enabled": False, "start": "01:00", "end": "07:00"},
            "friday": {"enabled": False, "start": "01:00", "end": "07:00"},
            "saturday": {"enabled": False, "start": "01:00", "end": "07:00"},
            "sunday": {"enabled": False, "start": "01:00", "end": "07:00"},
        }
        schedule = self._config.get("options", {}).get("download_schedule", default)
        # Ensure all days present
        for day in ("monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday"):
            if day not in schedule:
                schedule[day] = {"enabled": False, "start": "01:00", "end": "07:00"}
        return schedule

    download_schedule = property(get_download_schedule)

    def get_log_retention_days(self) -> int:
        return max(1, int(self._config.get("options", {}).get("log_retention_days", 30)))

    log_retention_days = property(get_log_retention_days)
