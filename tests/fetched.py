"""Turns lists written in a test into what ``fetch_from_upstream()`` returns."""

import json

from app.background import BackgroundWorker, SavedList
from app.background_jobs import read_list
from app.services.cache_service import REFRESH_STEP_DEFINITIONS

_KEYS = {action: key for key, _, action in REFRESH_STEP_DEFINITIONS}


def fetched(worker: BackgroundWorker, result: dict, action: str) -> dict:
    """*result* with its ``data`` in the files of *worker*, as after a real answer."""
    if not result["ok"]:
        return result
    path = worker.new_file()
    with open(path, "w", encoding="utf-8") as file:
        json.dump(result["data"], file)
    read = read_list("", None, path, _KEYS[action])
    return {**result, "full": SavedList(read["full"], read["count"]), "slim": SavedList(read["slim"], read["count"])}
