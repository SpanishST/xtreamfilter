# Routes and API Reference

## Xtream and Playlist Routes

| Route | Description |
| --- | --- |
| `/merged/player_api.php` | Merged Xtream API for all enabled sources |
| `/merged/live/{username}/{password}/{stream_id}` | Merged live stream route |
| `/merged/movie/{username}/{password}/{stream_id}` | Merged movie stream route |
| `/merged/series/{username}/{password}/{stream_id}` | Merged series stream route |
| `/player_api.php` | Same as `/merged`, for players configured with the server address alone |
| `/full/player_api.php` | Merged Xtream API without the filters |
| `/{source_route}/player_api.php` | Filtered Xtream API for one dedicated source |
| `/{source_route}/full/player_api.php` | Unfiltered Xtream API for one dedicated source |
| `/playlist.m3u` | Merged M3U playlist |
| `/playlist_full.m3u`, `/full.m3u` | Merged M3U playlist without the filters |
| `/{source_route}/playlist.m3u` | Filtered M3U playlist for one source |
| `/{source_route}/full/playlist.m3u` | Unfiltered M3U playlist for one source |
| `/get.php`, `/{source_route}/get.php`, `/{source_route}/full/get.php` | Same as the playlists, at the address that Xtream players expect |
| `/merged/xmltv.php`, `/merged/epg.xml` | Merged XMLTV/EPG output, also at `/xmltv.php`, `/full/xmltv.php` and `/full/epg.xml` |
| `/{source_route}/xmltv.php`, `/{source_route}/epg.xml` | XMLTV/EPG output of one source |

Any username and password are accepted: the [account](#account) of the web UI is not used here.

## Web UI Routes

| Route | Description |
| --- | --- |
| `/` | Overview: catalogue, sources, and addresses for players |
| `/browse` | Catalogue |
| `/cart` | Download queue |
| `/monitor` | Series and movie monitoring |
| `/downloads` | Files already downloaded; `/history` leads there too |
| `/filters` | Filter rules of each source |
| `/settings` | Settings |
| `/settings/downloads` | Folders, download hours, and speed |
| `/settings/integrations` | Telegram, Jellyfin, TMDB, and webhooks |
| `/logs` | Activity log |
| `/more` | Menu of the other pages, on a phone |

## Health and Version

FastAPI also describes every endpoint at `/docs`, `/redoc`, and `/openapi.json`.

| Route | Method | Description |
| --- | --- | --- |
| `/health` | `GET` | Liveness check |
| `/api/version` | `GET` | Current version, latest release, and update availability |

## Account

Every endpoint below, and `/api/version`, answers `401` without the cookie that signing in gives.

| Endpoint | Method | Description |
| --- | --- | --- |
| `/api/auth` | `GET` | Whether the account exists (`account`), and the `email` of whoever is signed in, or `null` |
| `/api/auth/setup` | `POST` | Create the account with an `email` and a `password`, and sign in. `409` when it exists already |
| `/api/auth/login` | `POST` | Sign in with `email` and `password`. After 5 wrong passwords in a row, answers `429` for a minute |
| `/api/auth/logout` | `POST` | Sign this browser out |

A script signs in once and keeps the cookie, for 30 days:

```bash
curl -c cookies.txt -H 'Content-Type: application/json' \
  -d '{"email": "me@example.com", "password": "…"}' http://localhost:8080/api/auth/login
curl -b cookies.txt http://localhost:8080/api/cart/status
```

## Source Management

| Endpoint | Method | Description |
| --- | --- | --- |
| `/api/sources` | `GET` | List sources (passwords are never returned, only `has_password`) |
| `/api/sources` | `POST` | Create a source; its `route` must be free |
| `/api/sources/{source_id}` | `GET` | Get one source |
| `/api/sources/{source_id}` | `PUT` | Update one source; omit `password`, or leave it empty, to keep the current one |
| `/api/sources/{source_id}` | `DELETE` | Delete one source |
| `/api/sources/{source_id}/info` | `GET` | Subscription of the source, asked to the provider: status, end date, connections. Answers `skipped` while a file downloads |
| `/api/sources/test` | `POST` | Try a `host`, `username` and `password` without saving them. With `source_id`, an empty password stands for the saved one |
| `/api/sources/{source_id}/filters` | `GET` | Get source filters |
| `/api/sources/{source_id}/filters` | `POST` | Replace source filters. Like every change of filters, it leaves the automatic categories that apply them as they are, until `/api/categories/update` or the next refresh of the catalogue |
| `/api/sources/{source_id}/filters/add` | `POST` | Add one filter rule |
| `/api/sources/{source_id}/filters/delete` | `POST` | Delete one filter rule |

## Cache Management

| Endpoint | Method | Description |
| --- | --- | --- |
| `/api/cache/status` | `GET` | Cache status, `counts` of every version and `titles` as Browse counts them, in total and by source |
| `/api/cache/refresh` | `POST` | Trigger a background refresh. With `?after_change=true`, a running refresh is followed by another one |
| `/api/cache/cancel-refresh` | `POST` | Stop the running refresh |
| `/api/cache/clear` | `POST` | Clear the cached data |
| `/api/epg/status` | `GET` | Status of the TV guide |
| `/api/epg/refresh` | `POST` | Refresh the TV guide in the background |
| `/api/database/cleanup` | `POST` | Optimise the database in the background |
| `/api/database/cleanup/status` | `GET` | Progress of the optimisation |
| `/api/database/cleanup/cancel` | `POST` | Stop the optimisation |

## Browse APIs

| Endpoint | Method | Description |
| --- | --- | --- |
| `/groups` | `GET` | Lightweight group list for a content type and source |
| `/channels` | `GET` | Lightweight channel/item list |
| `/api/browse` | `GET` | Main browse/search endpoint. Movies and series are grouped by title: `total` and `page` count titles, `items[].items` lists the versions. `download_status` takes `all`, `not_downloaded`, `partial` (series with episodes left, or whose number of episodes is not known yet) or `downloaded` |
| `/api/browse/groups` | `GET` | Group list with title counts for current source/type |
| `/api/title-details` | `GET` | Plot, cast, trailer… of a movie or series. `type` is `vod` or `series`, `keys` lists its versions as JSON (`[{"source_id": "…", "stream_id": "…"}]`), `tmdb_id` and `language` (`en`, `fr`…) are for TMDB |
| `/api/title-details/season` | `GET` | Plot, date and length of the episodes of a season (`tmdb_id`, `season`, `language`); empty without TMDB |

## Categories API

| Endpoint | Method | Description |
| --- | --- | --- |
| `/api/categories` | `GET` | List categories with full data |
| `/api/categories` | `POST` | Create a category |
| `/api/categories/summary` | `GET` | Lightweight category list for nav and quick state |
| `/api/categories/progress` | `GET` | Whether the automatic categories follow the source filters: `outdated` counts those that wait for an update. During one, `in_progress` is true, with `done` and `total`. `failed` is true when the last one left some behind |
| `/api/categories/update` | `POST` | Update the `outdated` categories in the background. Answers at once, the same as `/api/categories/progress`. A change of filters meanwhile stops it |
| `/api/categories/{category_id}` | `GET` | Get one category |
| `/api/categories/{category_id}` | `PUT` | Update one category |
| `/api/categories/{category_id}` | `DELETE` | Delete one category |
| `/api/categories/{category_id}/items` | `POST` | Add an item to a manual category |
| `/api/categories/{category_id}/items/{content_type}/{source_id}/{item_id}` | `DELETE` | Remove an item from a manual category |
| `/api/categories/refresh` | `POST` | Refresh automatic categories |

## General Options APIs

| Endpoint | Method | Description |
| --- | --- | --- |
| `/api/options` | `GET`, `POST` | Get or update the options object |
| `/api/options/proxy` | `GET`, `POST` | Get or set proxy mode |
| `/api/options/refresh_interval` | `GET`, `POST` | Get or set background refresh interval |
| `/api/setup` | `GET`, `PUT` | Get or set the kinds of content sent to players (`content_types`), and the account of configurations that predate sources |

## Logs APIs

Areas are `cache`, `cart`, `monitor`, `settings`, `integrations`, `players`, and `system`.

| Endpoint | Method | Description |
| --- | --- | --- |
| `/api/logs` | `GET` | List entries, newest first; supports `category` (an area), `level` (`info`, `warning`, `error`), `limit` (up to 500), and `offset` |
| `/api/logs` | `DELETE` | Delete every entry, or those of one `category` |
| `/api/logs/counts` | `GET` | Number of entries of each area |

## Live Updates

| Endpoint | Method | Description |
| --- | --- | --- |
| `/api/events` | `GET` | Stream of [Server-Sent Events](https://developer.mozilla.org/docs/Web/API/Server-sent_events) that tells the web UI what changed, once a second at most |

| Event | Data |
| --- | --- |
| `ready` | Nothing. Changes are heard from here on: read what you need now |
| `cart-status` | Same as `/api/cart/status`. Sent first, then whenever it changes, every second during a download or a copy |
| `refresh` | The `refresh_progress` of `/api/cache/status` |
| `maintenance` | Same as `/api/database/cleanup/status` |
| `categories` | Same as `/api/categories/progress`. Read the categories again once `in_progress` is false |
| `changed` | List of what to read again: `cart`, `monitor`, `logs`, `cache`, `telegram` |
| `ping` | Nothing. Sent after 20 seconds of silence |

The endpoints that give a status can still be read at any time, by scripts for example.

## Integration APIs

### Telegram

| Endpoint | Method | Description |
| --- | --- | --- |
| `/api/config/telegram` | `GET` | Get Telegram settings with masked token |
| `/api/config/telegram` | `POST` | Update Telegram settings (`enabled`, `bot_token`, `chat_id`, `interactive_enabled`, `allowed_chat_ids`, `admin_chat_ids`); restarts the interactive bot when changed |
| `/api/config/telegram/bot/status` | `GET` | Interactive bot runtime status (running, username, allowlist sizes, last error) |
| `/api/config/telegram/test` | `POST` | Send a test notification; `bot_token` and `chat_id` replace the saved ones for this test |
| `/api/config/telegram/test-diff` | `POST` | Send a sample category-style notification |

### Jellyfin

| Endpoint | Method | Description |
| --- | --- | --- |
| `/api/config/jellyfin` | `GET` | Get Jellyfin settings with masked API key |
| `/api/config/jellyfin` | `POST` | Update Jellyfin base URL, API key, and trigger settings |
| `/api/config/jellyfin/test` | `POST` | Validate the configured Jellyfin connection |

### TMDB

| Endpoint | Method | Description |
| --- | --- | --- |
| `/api/config/tmdb` | `GET` | Get TMDB settings with masked API key |
| `/api/config/tmdb` | `POST` | Update TMDB settings (`enabled`, `api_key`); an empty key keeps the saved one |
| `/api/config/tmdb/test` | `POST` | Try the `api_key` given, or the saved one |

## Webhook API

| Endpoint | Method | Description |
| --- | --- | --- |
| `/api/config/webhooks` | `GET` | List configured endpoints (secrets are never returned) |
| `/api/config/webhooks` | `POST` | Create an endpoint |
| `/api/config/webhooks/{endpoint_id}` | `PUT` | Update an endpoint; omit `secret` to keep its current secret |
| `/api/config/webhooks/{endpoint_id}` | `DELETE` | Remove an endpoint and cancel its pending deliveries |
| `/api/config/webhooks/{endpoint_id}/test` | `POST` | Send a signed test event; `url` and `secret` replace the saved ones for this test |
| `/api/config/webhooks/test` | `POST` | Send a test event to a `url` that is not saved yet |
| `/api/config/webhooks/deliveries` | `GET` | List recent delivery attempts; supports `limit` and `endpoint_id` |

## Download APIs

### Queue

| Endpoint | Method | Description |
| --- | --- | --- |
| `/api/cart` | `GET` | List cart items |
| `/api/cart` | `POST` | Add movie, episode, season, or full-series items |
| `/api/cart/batch` | `POST` | Add up to 200 `selections` at once |
| `/api/cart/{item_id}` | `DELETE` | Remove one item |
| `/api/cart/{item_id}/destination` | `PATCH` | Change the folder of a waiting item (`destination`) |
| `/api/cart/reorder` | `POST` | Change the order of the waiting items (`item_ids`) |
| `/api/cart/{item_id}/retry` | `POST` | Retry a failed, cancelled, or move-failed item |
| `/api/cart/{item_id}/move` | `POST` | Retry only the final move step for a `move_failed` item |
| `/api/cart/retry-all` | `POST` | Retry all failed/cancelled/move-failed items; files already downloaded are only moved |
| `/api/cart/clear` | `POST` | Remove items; `mode` is `completed` (default), `failed`, `finished` (both), or `all` but the active download |
| `/api/cart/start` | `POST` | Start the queue now, even outside the download hours |
| `/api/cart/cancel` | `POST` | Request cancellation of the active download |
| `/api/cart/pause` | `POST` | Pause the queue without cancelling the active download |
| `/api/cart/resume` | `POST` | Resume a paused queue |
| `/api/cart/status` | `GET` | Queue and active-download status; `moves` tells how far the copies of downloaded files into their folders are, `downloads` counts the files downloaded since the server started, `next_opening` is when the schedule opens next on the server's clock |
| `/api/cart/active-source-downloads` | `GET` | Count active downloads by source |
| `/api/cart/series-folder/{source_id}/{series_id}` | `GET` | Folder name the series already has, or `null` |
| `/api/cart/series-episodes/{source_id}/{series_id}` | `GET` | Fetch season/episode structure for a series |
| `/api/download-history` | `GET` | Files already downloaded, newest first; supports `type` (`vod`, `series`), `source`, `search`, `limit` (up to 200), and `offset` |
| `/api/download-history/item` | `GET` | Last downloads of the versions of one title |

### Options

| Endpoint | Method | Description |
| --- | --- | --- |
| `/api/options/download_path` | `GET`, `POST` | Get or set the final download directory |
| `/api/options/download_temp_path` | `GET`, `POST` | Get or set the temp directory |
| `/api/options/download_destinations` | `GET`, `POST` | Get or set relative movie and series destinations |
| `/api/options/download_folders` | `GET`, `POST` | Browse or create folders below the download root |
| `/api/options/test_path` | `POST` | Validate write access to a path |
| `/api/options/download_throttle` | `GET`, `POST` | Get or set throttling, pause, and profile options |
| `/api/options/player_profiles` | `GET` | List supported player profiles |
| `/api/options/download_notifications` | `GET`, `POST` | Get or set Telegram download notification options |
| `/api/options/download_schedule` | `GET`, `POST` | Get or set the day-by-day download schedule |

Jellyfin refresh settings are available from **Settings → Integrations** and use Jellyfin's server-wide `/Library/Refresh` API.

## Monitoring APIs

| Endpoint | Method | Description |
| --- | --- | --- |
| `/api/monitor` | `GET` | List monitored series |
| `/api/monitor` | `POST` | Add a monitored series |
| `/api/monitor/{id}` | `PUT` | Update a monitored series |
| `/api/monitor/{id}` | `DELETE` | Delete a monitored series |
| `/api/monitor/{id}/episodes` | `GET` | Preview detected episodes and their status |
| `/api/monitor/{id}/redownload` | `POST` | Download chosen `episodes` again from one `source_id` |
| `/api/monitor/{id}/rebuild-known` | `POST` | Take every episode that is out as known, when a provider has changed its numbering |
| `/api/monitor/series-lookup` | `GET` | Search the sources for a series by name, TMDB or IMDb ID |
| `/api/monitor/series-meta/{source_id}/{series_id}` | `GET` | Fetch series metadata used by the UI |
| `/api/monitor/check` | `POST` | Trigger a manual monitoring run |
| `/api/monitor/movies` | `GET` | List monitored movies |
| `/api/monitor/movies` | `POST` | Add a monitored movie |
| `/api/monitor/movies/{movie_id}` | `PUT` | Update a monitored movie |
| `/api/monitor/movies/{movie_id}` | `DELETE` | Delete a monitored movie |
| `/api/monitor/movie-lookup` | `GET` | Search the VOD cache by title or TMDB ID for movie setup |
| `/api/monitor/custom-categories` | `GET` | List custom categories usable as monitoring channels |
| `/api/monitor/vod-categories` | `GET` | List VOD categories grouped by enabled source |

## Built-In Player APIs

`{number}` is the permanent number of the source, found in the IDs of the merged catalogue.

| Endpoint | Method | Description |
| --- | --- | --- |
| `/api/player/info/{content_type}/{number}/{stream_id}` | `GET` | Format, length, video codec, and audio tracks of a stream |
| `/api/player/stream/{content_type}/{number}/{stream_id}` | `GET` | The stream, always through this server |
| `/api/player/transcode/{content_type}/{number}/{stream_id}` | `GET` | The stream converted by `ffmpeg` for the browser |
