"""What the players do, for the Logs page: who connects, what plays, what fails."""
from __future__ import annotations

from fastapi import Request

from app.journal import journal

# Players ask for the same things again and again: a film is read in many
# pieces, a list is loaded several times a day.
_CONNECTION_QUIET_SECONDS = 6 * 3600
_STREAM_QUIET_SECONDS = 1800
_PROBLEM_QUIET_SECONDS = 600


def _player(request: Request) -> dict[str, str]:
    return {
        "address": request.client.host if request.client else "",
        "player": request.headers.get("user-agent", "")[:120],
    }


def note_player(request: Request) -> None:
    """Dependency of the addresses that players load their lists and guide from."""
    player = _player(request)
    route = request.path_params.get("source_route")
    if route is not None and request.app.state.config_service.get_source_by_route(route) is None:
        journal(
            "players",
            f"A player asks for a source that does not exist or is turned off: /{route}",
            player,
            "warning",
            quiet=(("unknown source", route, *player.values()), _CONNECTION_QUIET_SECONDS),
        )
        return
    journal(
        "players",
        f"Player connected: {player['player'] or 'unknown player'}",
        {**player, "path": request.url.path},
        quiet=(("player", *player.values()), _CONNECTION_QUIET_SECONDS),
    )


def note_stream(request: Request, source: dict, content_type: str, stream_id: object) -> None:
    """Write that a stream starts, and remember its title for :func:`note_stream_problem`."""
    title = _title(request, source, content_type, str(stream_id))
    request.state.stream_title = title
    player = _player(request)
    journal(
        "players",
        f"Playing: {title}",
        {"source": source.get("name") or source.get("id"), "type": content_type, **player},
        quiet=(("stream", source.get("id"), content_type, str(stream_id), *player.values()), _STREAM_QUIET_SECONDS),
    )


def note_stream_problem(request: Request, reason: str) -> None:
    title = getattr(request.state, "stream_title", "a stream")
    journal(
        "players",
        f"Playback problem: {title}",
        {"reason": reason, **_player(request)},
        "warning",
        quiet=(("stream problem", title, reason), _PROBLEM_QUIET_SECONDS),
    )


def _title(request: Request, source: dict, content_type: str, stream_id: str) -> str:
    if content_type != "series":  # the catalogue lists the series, not their episodes
        cache = getattr(request.app.state, "cache_service", None)
        stream = cache.stream(content_type, str(source.get("id")), stream_id) if cache is not None else None
        if stream and stream.get("name"):
            return stream["name"]
    label = {"live": "channel", "vod": "movie", "series": "episode"}.get(content_type, content_type)
    return f"{label} {stream_id}"
