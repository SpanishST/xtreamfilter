"""Tells in words what changed between two versions of the configuration."""
from __future__ import annotations

from typing import Any

# Never shown, not even in part: only that they changed. The address of a
# webhook is one of them, it often holds a key.
_SECRETS = frozenset(("username", "password", "bot_token", "api_key", "secret", "url"))
_SOURCE_FIELDS = ("name", "host", "username", "password", "enabled", "prefix", "route", "max_connections")
_WEBHOOK_FIELDS = ("name", "url", "secret", "enabled", "events")
_MAX_RULES = 20

Change = tuple[str, dict[str, Any]]


def config_changes(before: dict, after: dict) -> list[Change]:
    """One (message, details) for each thing that changed, in plain words."""
    return [
        *_source_changes(before.get("sources") or [], after.get("sources") or []),
        *_option_changes(before, after),
    ]


def _text(value: Any) -> str:
    if isinstance(value, bool):
        return "on" if value else "off"
    if isinstance(value, (list, tuple)):
        return ", ".join(_text(item) for item in value) or "none"
    if isinstance(value, dict):
        name = value.get("source_name") or value.get("name")
        return name or " ".join(_text(item) for item in value.values() if item)
    return "none" if value is None or value == "" else str(value)


def differences(before: dict, after: dict, fields=None) -> dict[str, str]:
    """``{field: "old → new"}`` for what differs, nested settings included."""
    found: dict[str, str] = {}
    for field in fields or [*before, *(key for key in after if key not in before)]:
        old, new = before.get(field), after.get(field)
        if old == new:
            continue
        if isinstance(new, dict) and isinstance(old, (dict, type(None))):
            found.update({f"{field}_{key}": text for key, text in differences(old or {}, new).items()})
        elif field in _SECRETS:
            # Under a name of its own: the journal masks the value of "password".
            found[f"account_{field}" if field in ("username", "password") else field] = "changed"
        elif field not in before:
            found[field] = _text(new)
        else:
            found[field] = f"{_text(old)} → {_text(new)}"
    return found


def _by_id(entries: list) -> dict[str, dict]:
    return {str(entry.get("id")): entry for entry in entries if isinstance(entry, dict)}


def _source_changes(before: list, after: list) -> list[Change]:
    old, new = _by_id(before), _by_id(after)
    changes: list[Change] = [
        (f"Source deleted: {source.get('name') or key}", {}) for key, source in old.items() if key not in new
    ]
    for key, source in new.items():
        name = source.get("name") or key
        if key not in old:
            shown = {field: source.get(field) for field in ("host", "route", "enabled", "max_connections")}
            changes.append((f"Source added: {name}", shown))
            continue
        fields = differences(old[key], source, _SOURCE_FIELDS)
        if fields:
            changes.append((f"Source changed: {name}", fields))
        rules = _rule_changes(old[key].get("filters") or {}, source.get("filters") or {})
        if rules:
            changes.append((f"Filters changed: {name}", rules))
    if not changes and list(old) != list(new):
        changes.append(("Sources put in another order", {}))
    return changes


def _rules(filters: dict) -> list[str]:
    """Every rule of a source, in words."""
    found = []
    for kind, targets in filters.items():
        if not isinstance(targets, dict):
            continue
        for target, rules in targets.items():
            for rule in rules or []:
                words = (kind, target, rule.get("type"), rule.get("match"), rule.get("value"))
                case = "(case sensitive)" if rule.get("case_sensitive") else ""
                found.append(" ".join(str(word) for word in (*words, case) if word))
    return found


def _rule_changes(before: dict, after: dict) -> dict[str, Any]:
    old, new = _rules(before), _rules(after)
    if old == new:
        return {}
    changes: dict[str, Any] = {}
    for label, some, others in (("added", new, old), ("removed", old, new)):
        left = list(others)
        rules = []
        for rule in some:
            if rule in left:
                left.remove(rule)
            else:
                rules.append(rule)
        if rules:
            more = [f"+{len(rules) - _MAX_RULES} more"] if len(rules) > _MAX_RULES else []
            changes[label] = rules[:_MAX_RULES] + more
    changes["rules"] = len(new)
    return changes


def _webhook_changes(before: Any, after: Any) -> list[Change]:
    old, new = (_by_id(entries if isinstance(entries, list) else []) for entries in (before, after))
    changes: list[Change] = [
        (f"Webhook deleted: {hook.get('name') or key}", {}) for key, hook in old.items() if key not in new
    ]
    for key, hook in new.items():
        name = hook.get("name") or key
        if key not in old:
            changes.append((f"Webhook added: {name}", {"events": hook.get("events") or []}))
        elif fields := differences(old[key], hook, _WEBHOOK_FIELDS):
            changes.append((f"Webhook changed: {name}", fields))
    return changes


def _schedule(schedule: Any) -> dict[str, Any]:
    """The download hours, one short text a day."""
    schedule = schedule if isinstance(schedule, dict) else {}
    days = ("monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday")
    hours = {}
    for day in days:
        window = schedule.get(day) or {}
        hours[day] = f"{window.get('start')}–{window.get('end')}" if window.get("enabled") else "closed"
    return {"enabled": bool(schedule.get("enabled")), **hours}


def _take_downloads(options: dict) -> dict:
    """Take the download settings out of the options."""
    prefix = "download_"
    return {key.removeprefix(prefix): options.pop(key) for key in list(options) if key.startswith(prefix)}


def _option_changes(before: dict, after: dict) -> list[Change]:
    old, new = dict(before.get("options") or {}), dict(after.get("options") or {})
    changes = _webhook_changes(old.pop("webhooks", None), new.pop("webhooks", None))
    for options in (old, new):
        options.pop("download_queue_paused", None)  # the cart tells it
        options["download_schedule"] = _schedule(options.get("download_schedule"))
    if old.get("refresh_interval") != new.get("refresh_interval"):
        for options in (old, new):
            options.pop("cache_ttl", None)  # follows the interval
    old["content"], new["content"] = before.get("content_types") or {}, after.get("content_types") or {}
    old["xtream"], new["xtream"] = before.get("xtream") or {}, after.get("xtream") or {}

    parts = {
        "Telegram settings": (old.pop("telegram", None) or {}, new.pop("telegram", None) or {}),
        "Jellyfin settings": (old.pop("jellyfin", None) or {}, new.pop("jellyfin", None) or {}),
        "TMDB settings": (old.pop("tmdb", None) or {}, new.pop("tmdb", None) or {}),
        "Download settings": (_take_downloads(old), _take_downloads(new)),
        "Settings": (old, new),
    }
    for label, versions in parts.items():
        if fields := differences(*versions):
            changes.append((f"{label} changed", fields))
    return changes
