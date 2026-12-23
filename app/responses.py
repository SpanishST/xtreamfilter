"""Helpers for large responses."""
from __future__ import annotations

import asyncio
import json
from collections.abc import Callable

from fastapi.responses import Response


def _render_list(build: Callable[..., list], args: tuple) -> Response:
    # One item at a time: a single json.dumps() of a whole catalogue would keep
    # every other thread waiting, the event loop included.
    items = (json.dumps(item, ensure_ascii=False, separators=(",", ":")) for item in build(*args))
    return Response(f"[{','.join(items)}]".encode(), media_type="application/json")


async def json_list_response(build: Callable[..., list], *args) -> Response:
    """Answer with the list that ``build(*args)`` returns, prepared in a thread."""
    return await asyncio.to_thread(_render_list, build, args)
