"""What Browse shows first, kept in a file so that a restart does not compute it again."""
from __future__ import annotations

import base64
import contextlib
import json
import logging
import os
from array import array
from typing import Any

logger = logging.getLogger(__name__)

# Seconds before preparing Browse again: changes often come one after the other.
PREPARE_DELAY = 1.0

_NAME = "browse_views.json"
# To change when what is inside no longer means the same.
_FORMAT = 1


def _path(data_dir: str, old: bool = False) -> str:
    return os.path.join(data_dir, f"{_NAME}.old" if old else _NAME)


def _as_key(value: Any) -> Any:
    """JSON turns the tuples of a key into lists."""
    return tuple(map(_as_key, value)) if isinstance(value, list) else value


def save_views(data_dir: str, stamps: dict[str, str], views: dict[str, Any]) -> None:
    """Replace the file. *stamps* tell what the views were made from: see CacheService._views_stamps()."""
    content = {
        name: [
            [key, base64.b64encode(value.tobytes()).decode() if isinstance(value, array) else value]
            for key, value in content.items()
        ]
        if isinstance(content, dict)
        else content
        for name, content in views.items()
    }
    path = _path(data_dir)
    with open(f"{path}.tmp", "w", encoding="utf-8") as file:
        json.dump({"format": _FORMAT, "stamps": stamps, "views": content}, file)
    os.replace(f"{path}.tmp", path)
    with contextlib.suppress(FileNotFoundError):
        os.remove(_path(data_dir, old=True))


def load_views(data_dir: str, lists: str) -> tuple[dict[str, str], dict[str, Any]] | None:
    """The stamps and the views, or None. *lists* is the name of those that are lists of titles.

    There are no stamps when the catalogue has begun to change since.
    """
    for old in (False, True):
        try:
            with open(_path(data_dir, old), encoding="utf-8") as file:
                saved = json.load(file)
            if saved["format"] != _FORMAT:
                continue
            views = {
                name: {_as_key(key): value for key, value in content} if isinstance(content, list) else content
                for name, content in saved["views"].items()
            }
            views[lists] = {key: array("q", base64.b64decode(value)) for key, value in views[lists].items()}
            return {} if old else dict(saved["stamps"]), views
        except FileNotFoundError:
            continue
        except (OSError, ValueError, KeyError, TypeError) as exc:
            logger.warning(f"The saved views of Browse cannot be read: {exc}")
    return None


def views_are_old(data_dir: str) -> None:
    """The catalogue is about to change: the views only serve until the next ones."""
    with contextlib.suppress(FileNotFoundError):
        os.replace(_path(data_dir), _path(data_dir, old=True))


def forget_views(data_dir: str) -> None:
    """The titles are about to go, or to be numbered again."""
    for old in (False, True):
        with contextlib.suppress(FileNotFoundError):
            os.remove(_path(data_dir, old))
