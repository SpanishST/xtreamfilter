"""A small local Xtream provider, so browser tests run on a realistic catalogue.

Three accounts share one server: ``strong``, ``smarters`` and ``trex``. Titles
overlap between them, group names hold pipes, and the answers use the mix of
strings and numbers that real panels send.
"""

from __future__ import annotations

import json
import os
import re
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

from tests import fake_tmdb

DAY = 86_400
PASSWORD = "secret"
ACCOUNTS = ("strong", "smarters", "trex")

# name, poster, TMDB id, rating, age in days, accounts
MOVIES = [
    ("Winter Hives (2026)", "winterhives", 900001, 7.7, 1, ("strong",)),
    ("Kilometre Zero (2026)", "kmzero", 900002, 7.1, 2, ACCOUNTS),
    ("Orchard Line (2026)", "orchard", 900003, 6.3, 3, ("trex",)),
    ("The Salt Road (2025)", "saltroad", 900004, 7.4, 20, ACCOUNTS),
    ("Paper Wolves (2025)", "paperwolves", 900005, 8.0, 25, ("trex", "strong")),
    ("Low Orbit (2025)", "loworbit", 900006, 6.5, 30, ("smarters",)),
    ("Toits d'Ardoise (2025)", "toits", 900007, 7.2, 41, ("strong", "trex")),
    ("Night Ferry (2024)", "nightferry", 900008, 6.9, 60, ("strong", "trex")),
    ("Marea Baja (2024)", "mareabaja", 900009, 6.8, 80, ("smarters", "trex")),
    ("The Last Reel (2023)", "lastreel", 900010, 7.9, 120, ("strong",)),
]
# name, poster, TMDB id, rating, episodes per season, accounts
SERIES = [
    ("Station Nord (2024)", "stationnord", 800001, 8.1, (6, 8), ACCOUNTS),
    ("Valle Rojo (2025)", "vallerojo", 800002, 7.5, (8, 8), ("smarters", "strong")),
    ("The Ninth Floor (2023)", "ninth", 800003, 7.8, (10, 10), ("strong",)),
    ("Iron Coast (2022)", "ironcoast", 800004, 7.0, (8,), ("strong",)),
    ("Breakwater (2025)", "breakwater", 800005, 6.7, (12,), ("smarters", "trex")),
]
CHANNELS = [
    ("FR| Actualités 24 HD", "News"),
    ("FR| Sport Arena 1 FHD", "Sport"),
    ("FR| Sport Arena 2 FHD", "Sport"),
    ("ES| Canal Cocina HD", "Lifestyle"),
    ("ES| Teledeporte Norte", "Sport"),
    ("UK| Nature One 4K", "Documentary"),
    ("UK| Classic Cinema", "Movies"),
]
# The sheets of the provider, by TMDB id. The others hold nothing more than the name.
SHEETS = {
    900003: {
        "plot": "Three sisters keep an orchard alive while the railway plans to run through it.",
        "cast": "Ilse Brandt, Pavel Orsa, June Okafor",
        "director": "Marek Dunn",
        "genre": "Drama / Family",
        "duration_secs": 6300,
        "duration": "01:45:00",
        "releasedate": "2026-05-02",
        "youtube_trailer": "https://www.youtube.com/watch?v=orchardLine",
        "backdrop_path": ["{posters}/orchard-wide.jpg"],
    },
    800004: {
        "plot": "A harbour town finds a ship that left forty years ago.",
        "cast": "Greta Holm, Sam Iversen",
        "genre": "Crime",
        "episode_run_time": "52",
        "youtube_trailer": "",
        "backdrop_path": [],
    },
}
EPISODE_TITLES = ("First Light", "Crevasse", "The Replacement", "Thaw", "Open Water", "Drift", "Distress Call")
VOD_GROUPS = ("FR| DRAMA", "FR| 4K | DOLBY", "ADULTS 18+")
SERIES_GROUP = "FR| SERIES"
FILLER_MOVIES = 130
_BLOCK = os.urandom(100_003)


class FakeXtream:
    """The provider; use it as a context manager."""

    def __init__(self, port: int = 0, file_size: int = 300_000, speed: int = 0, media_dir: str | None = None):
        self.file_size = file_size
        #: Bytes per second for media files, 0 for no limit.
        self.speed = speed
        self.media_dir = Path(media_dir) if media_dir else None
        #: Media paths that answer with this HTTP status.
        self.failing: dict[str, int] = {}
        #: The next media answers are cut after this many bytes, one entry each.
        self.cuts: list[int] = []
        #: While set, media answers stop halfway and the connection stays open.
        self.stalled = threading.Event()
        #: Whether a download can go on from where it stopped.
        self.resumable = True
        #: Seconds that each list of the catalogue takes to arrive.
        self.list_seconds = 0.0
        #: The same for the TV guide, which is empty.
        self.guide_seconds = 0.0
        #: Extra movies released while the tests run: (name, tmdb id).
        self.released: list[tuple[str, int]] = []
        #: Extra episodes added to the last season of every series.
        self.extra_episodes = 0
        self.requests: list[str] = []
        # Read once: Browse proposes the newest version of a title first, so a second
        # that passes between two accounts would change the source it proposes.
        self._now = int(time.time())
        provider = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *_args):
                pass

            def do_HEAD(self):
                provider._answer(self, body=False)

            def do_GET(self):
                provider._answer(self, body=True)

        self._server = ThreadingHTTPServer(("127.0.0.1", port), Handler)
        self._server.daemon_threads = True
        self.url = f"http://127.0.0.1:{self._server.server_address[1]}"

    def __enter__(self) -> FakeXtream:
        threading.Thread(target=self._server.serve_forever, daemon=True).start()
        return self

    def __exit__(self, *_exc) -> None:
        self._server.shutdown()
        self._server.server_close()

    # -- Catalogue ---------------------------------------------------------

    def _poster(self, name: str) -> str:
        return f"{self.url}/posters/{name}.jpg"

    def vod(self, account: str) -> list[dict]:
        now = self._now
        rows = [
            {
                "stream_id": 1000 + index,
                "name": name,
                "stream_icon": self._poster(poster),
                "category_id": "1" if index % 4 else "2",
                "rating": str(rating),
                "added": str(now - age * DAY),
                "container_extension": "mp4" if account == "smarters" else "mkv",
                "tmdb": str(tmdb),
            }
            for index, (name, poster, tmdb, rating, age, accounts) in enumerate(MOVIES)
            if account in accounts
        ]
        rows += [
            {
                "stream_id": 3000 + index,
                "name": name,
                "stream_icon": "",
                "category_id": "1",
                "rating": "0",
                "added": str(now),
                "container_extension": "mkv",
                "tmdb": tmdb,
            }
            for index, (name, tmdb) in enumerate(self.released)
            if account == "strong"
        ]
        if account == "trex":
            rows += [
                {
                    "stream_id": 2000 + index,
                    "name": f"Archive Reel {index:03d} (1999)",
                    # Providers often send broken artwork.
                    "stream_icon": self._poster("missing") if index % 2 else "",
                    "category_id": "3" if index % 10 == 0 else "1",
                    "rating": index % 9,
                    "added": str(now - (200 + index) * DAY),
                    "container_extension": "avi",
                    "tmdb": "",
                }
                for index in range(FILLER_MOVIES)
            ]
        return rows

    def series(self, account: str) -> list[dict]:
        now = self._now
        return [
            {
                "series_id": 500 + index,
                "name": name,
                "cover": self._poster(poster),
                "category_id": "10",
                "rating": rating,
                "last_modified": str(now - index * 3 * DAY),
                "tmdb": str(tmdb),
            }
            for index, (name, poster, tmdb, rating, _seasons, accounts) in enumerate(SERIES)
            if account in accounts
        ]

    def _sheet(self, tmdb: object) -> dict:
        sheet = SHEETS.get(int(tmdb or 0), {})
        posters = f"{self.url}/posters"
        return {
            field: [link.replace("{posters}", posters) for link in value] if isinstance(value, list) else value
            for field, value in sheet.items()
        }

    def series_info(self, series_id: int) -> dict:
        name, poster, tmdb, _rating, seasons, _accounts = SERIES[series_id - 500]
        episodes = {}
        for season, count in enumerate(seasons, start=1):
            if season == len(seasons):
                count += self.extra_episodes
            episodes[str(season)] = [
                {
                    "id": str(series_id * 10_000 + season * 100 + number),
                    "episode_num": number,
                    "title": EPISODE_TITLES[(number - 1) % len(EPISODE_TITLES)],
                    "container_extension": "mkv",
                    "info": {"plot": f"The story of episode {number}.", "duration": "00:52:00", "air_date": "2022-10-07"}
                    if tmdb in SHEETS and number < 3
                    else {},
                }
                for number in range(1, count + 1)
            ]
        info = {"name": name, "cover": self._poster(poster), "tmdb": str(tmdb), **self._sheet(tmdb)}
        return {"info": info, "episodes": episodes}

    def live(self) -> list[dict]:
        return [
            {
                "stream_id": 100 + index,
                "name": name,
                "stream_icon": "",
                "epg_channel_id": f"channel{index}",
                "category_id": str(20 + index),
                "added": "1700000000",
            }
            for index, (name, _group) in enumerate(CHANNELS)
        ]

    def _api(self, account: str, action: str, query: dict) -> object:
        if action == "get_live_categories":
            return [{"category_id": str(20 + i), "category_name": group} for i, (_n, group) in enumerate(CHANNELS)]
        if action == "get_vod_categories":
            return [{"category_id": str(i), "category_name": name} for i, name in enumerate(VOD_GROUPS, start=1)]
        if action == "get_series_categories":
            return [{"category_id": "10", "category_name": SERIES_GROUP}]
        if action == "get_live_streams":
            return self.live()
        if action == "get_vod_streams":
            return self.vod(account)
        if action == "get_series":
            return self.series(account)
        if action == "get_series_info":
            return self.series_info(int(query["series_id"][0]))
        if action == "get_vod_info":
            movie = next(row for row in self.vod(account) if str(row["stream_id"]) == query["vod_id"][0])
            return {
                "info": {"name": movie["name"], "tmdb_id": movie["tmdb"], **self._sheet(movie["tmdb"])},
                "movie_data": movie,
            }
        expiry = {"strong": str(int(time.time()) + 32 * DAY), "smarters": None}.get(
            account, str(int(time.time()) + 3 * DAY)
        )
        return {
            "user_info": {
                "username": account,
                "password": PASSWORD,
                "auth": 1,
                "status": "Active",
                "exp_date": expiry,
                "is_trial": "0",
                "active_cons": "0",
                "max_connections": "2" if account == "strong" else "1",
                "allowed_output_formats": ["m3u8", "ts"],
            },
            "server_info": {"url": "127.0.0.1", "port": "80", "timezone": "UTC"},
        }

    # -- HTTP --------------------------------------------------------------

    @staticmethod
    def media(start: int, count: int) -> bytes:
        """*count* bytes of the media file from *start*: the same on every request."""
        offset = start % len(_BLOCK)
        repeat = (offset + count) // len(_BLOCK) + 1
        return (_BLOCK * repeat)[offset : offset + count]

    def _answer(self, handler: BaseHTTPRequestHandler, body: bool) -> None:
        url = urlsplit(handler.path)
        self.requests.append(handler.path)
        if "python" in handler.headers.get("User-Agent", "python"):
            # Some real panels hang up on what does not look like a player or a browser.
            handler.close_connection = True
            return
        query = parse_qs(url.query)
        if url.path == "/player_api.php":
            account = query.get("username", [""])[0]
            if account not in ACCOUNTS or query.get("password", [""])[0] != PASSWORD:
                self._send(handler, 403, b"", "text/plain", body)
                return
            data = json.dumps(self._api(account, query.get("action", [""])[0], query)).encode()
            self._send(handler, 200, data, "application/json", body, self.list_seconds if "action" in query else 0)
        elif url.path.startswith("/3/"):
            status, found = fake_tmdb.answer(url.path, query, handler.headers.get("Authorization", ""))
            self._send(handler, status, json.dumps(found).encode(), "application/json", body)
        elif url.path == "/xmltv.php":
            self._send(handler, 200, b'<?xml version="1.0"?><tv></tv>', "application/xml", body, self.guide_seconds)
        elif url.path.startswith("/posters/"):
            file = self.media_dir / "posters" / Path(url.path).name if self.media_dir else None
            if file and file.is_file():
                self._send(handler, 200, file.read_bytes(), "image/jpeg", body)
            elif "missing" in url.path:
                self._send(handler, 404, b"", "text/plain", body)
            else:
                colour = f"#{hash(url.path) & 0x7F7F7F:06x}"
                svg = f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 2 3"><path fill="{colour}" d="M0 0h2v3H0z"/></svg>'
                self._send(handler, 200, svg.encode(), "image/svg+xml", body)
        elif re.fullmatch(r"(/movie|/series|/live)?/[^/]+/[^/]+/\d+\.\w+", url.path):
            self._media(handler, url.path, body)
        else:
            self._send(handler, 404, b"", "text/plain", body)

    @staticmethod
    def _send(handler, status: int, data: bytes, kind: str, body: bool, seconds: float = 0) -> None:
        handler.send_response(status)
        handler.send_header("Content-Type", kind)
        handler.send_header("Content-Length", str(len(data)))
        handler.end_headers()
        if body and seconds:
            size = len(data) // 10 + 1
            for start in range(0, len(data), size):
                handler.wfile.write(data[start : start + size])
                time.sleep(seconds / 10)
        elif body:
            handler.wfile.write(data)

    def _media(self, handler, path: str, body: bool) -> None:
        for name, status in self.failing.items():
            if name in path:
                self._send(handler, status, b"", "text/plain", body)
                return
        sample = self.media_dir / "sample.mp4" if self.media_dir else None
        content = sample.read_bytes() if sample and sample.is_file() and path.endswith(".mp4") else None
        size = len(content) if content else self.file_size
        start, end = 0, size - 1
        match = re.match(r"bytes=(\d+)-(\d*)", handler.headers.get("Range", "")) if self.resumable else None
        if match:
            start = int(match[1])
            end = min(int(match[2] or end), end)
        handler.send_response(206 if match else 200)
        handler.send_header("Content-Type", "video/mp4")
        handler.send_header("Accept-Ranges", "bytes")
        handler.send_header("Content-Length", str(max(0, end - start + 1)))
        if match:
            handler.send_header("Content-Range", f"bytes {start}-{end}/{size}")
        handler.end_headers()
        if not body:
            return
        step = 64 * 1024
        left = self.cuts.pop(0) if self.cuts else size
        try:
            while start <= end:
                if left <= 0:
                    handler.close_connection = True
                    return
                while self.stalled.is_set() and start >= size // 2:
                    time.sleep(0.05)
                count = min(step, end - start + 1, left)
                handler.wfile.write(content[start : start + count] if content else self.media(start, count))
                start += count
                left -= count
                if self.speed:
                    time.sleep(count / self.speed)
        except (BrokenPipeError, ConnectionError):
            handler.close_connection = True
