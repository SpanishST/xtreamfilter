"""A write made in the background must not wait for the event loop while it holds the database.

Routes save synchronously, on the event loop. When a background task had opened
a transaction and still needed the loop to commit it, each waited for the other
until SQLite gave up: 30 frozen seconds, then "database is locked".
"""

from __future__ import annotations

import asyncio
import sqlite3
import time
from contextlib import closing

import pytest

from app.database import DB_NAME, db_write, init_db
from app.services.cache_service import CacheService
from app.services.config_service import ConfigService
from app.services.http_client import HttpClientService
from app.services.log_service import LogService
from app.services.webhook_service import WebhookService

pytestmark = pytest.mark.asyncio

HOOK = {"id": "w", "name": "Hook", "url": "http://127.0.0.1:9", "enabled": True, "events": ["cart.item.added"]}


@pytest.fixture()
def services(tmp_path):
    init_db(str(tmp_path / DB_NAME))
    config = ConfigService(str(tmp_path))
    config.load()
    config.config["options"]["webhooks"] = [HOOK]
    http = HttpClientService()
    return {
        "webhooks": WebhookService(config, http, str(tmp_path / DB_NAME)),
        "cache": CacheService(config, http),
        "logs": LogService(str(tmp_path / DB_NAME), config),
    }


WRITES = {
    "event": lambda s: s["webhooks"].publish_event("cart.item.added", {}),
    "delivery": lambda s: s["webhooks"]._update_delivery("x", status="delivered"),
    "old deliveries": lambda s: s["webhooks"].prune_old_deliveries(),
    "refresh progress": lambda s: s["cache"].save_refresh_progress_async({"in_progress": True}, force=True),
    "logs": lambda s: s["logs"].clear_logs(),
}


@pytest.mark.parametrize("write", WRITES.values(), ids=WRITES.keys())
async def test_a_save_on_the_event_loop_never_waits_for_a_background_write(services, tmp_path, write):
    with closing(sqlite3.connect(tmp_path / DB_NAME, timeout=1, isolation_level=None)) as route:
        task = asyncio.create_task(write(services))
        while not task.done():
            # What a route does, tried each time the background write gives the hand back.
            time.sleep(0.02)  # its thread goes as far as it can without the loop
            route.execute("BEGIN IMMEDIATE")
            route.execute("COMMIT")
            await asyncio.sleep(0)
        await task


async def test_a_cancelled_write_ends_before_its_caller_goes_on(tmp_path):
    """Left alone in its thread, it could overwrite what the caller saves next."""
    path = str(tmp_path / DB_NAME)
    init_db(path)
    with closing(sqlite3.connect(path, isolation_level=None)) as other:
        other.execute("BEGIN IMMEDIATE")
        task = asyncio.create_task(db_write(path, "INSERT INTO cache_meta (id, last_refresh) VALUES (1, 'late')"))
        await asyncio.sleep(0.1)
        task.cancel()
        await asyncio.sleep(0.1)
        assert not task.done()
        other.execute("COMMIT")
        with pytest.raises(asyncio.CancelledError):
            await task
        assert other.execute("SELECT last_refresh FROM cache_meta").fetchone() == ("late",)
