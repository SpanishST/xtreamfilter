"""The stream that tells the open pages what changed."""
from __future__ import annotations

import asyncio
import json
import time
from collections.abc import AsyncIterator, Callable

from fastapi import APIRouter, Depends
from fastapi.responses import StreamingResponse

from app.dependencies import (
    get_cache_service,
    get_cart_service,
    get_category_service,
    get_database_maintenance_service,
)
from app.live import listening
from app.services.cache_service import CacheService
from app.services.cart_service import CartService
from app.services.category_service import CategoryService
from app.services.database_maintenance_service import DatabaseMaintenanceService

router = APIRouter(tags=["live"])

#: A page gets one batch of messages in this time, however much changes.
PACE_SECONDS = 1.0
#: Something is sent at least this often: proxies close silent connections, and
#: a page that hears nothing knows that its connection is dead.
HEARTBEAT_SECONDS = 20.0


def _message(event: str, data: str = "{}") -> str:
    return f"event: {event}\ndata: {data}\n\n"


async def live_messages(
    cart_status: Callable[[], dict], snapshots: dict[str, Callable[[], dict]]
) -> AsyncIterator[str]:
    """What one page is sent.

    The progress of a running task comes with its message. For the rest, the
    page is told what changed and asks for it if it shows it.
    """
    with listening() as listener:
        # From here on nothing is missed: the page can read what it shows.
        yield _message("ready")
        last_status = ""
        last_sent = time.monotonic()
        topics: set[str] = set()
        while True:
            messages = []
            # Read every time: it also changes with the clock, and with each byte received.
            status = cart_status()
            text = json.dumps(status)
            if text != last_status:
                last_status = text
                messages.append(_message("cart-status", text))
            for topic, snapshot in snapshots.items():
                if topic in topics:
                    messages.append(_message(topic, json.dumps(snapshot())))
            changed = sorted(topics - snapshots.keys())
            if changed:
                messages.append(_message("changed", json.dumps(changed)))
            if not messages and time.monotonic() - last_sent >= HEARTBEAT_SECONDS:
                messages.append(_message("ping"))
            if messages:
                last_sent = time.monotonic()
                yield "".join(messages)
            await asyncio.sleep(PACE_SECONDS)
            busy = status["is_running"] or status["moves"]
            topics = await listener.changes(0 if busy else HEARTBEAT_SECONDS)


@router.get("/api/events", response_class=StreamingResponse)
async def live_events(
    cart: CartService = Depends(get_cart_service),
    cache: CacheService = Depends(get_cache_service),
    maintenance: DatabaseMaintenanceService = Depends(get_database_maintenance_service),
    categories: CategoryService = Depends(get_category_service),
):
    """Server-Sent Events, for as long as the page is open."""
    snapshots = {
        "refresh": cache.load_refresh_progress,
        "maintenance": maintenance.get_status,
        "categories": lambda: categories.rules_progress,
    }
    return StreamingResponse(
        live_messages(cart.get_status, snapshots),
        media_type="text/event-stream",
        # The second one keeps nginx from holding the messages back.
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )
