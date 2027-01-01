# Configuration, Sources, and Playlists

## Sources

Each provider account is a source. Add one with **Add source** on the **Overview** page, and change it with **Edit**:

| Setting | Description |
| --- | --- |
| Name | How the source is shown in XtreamFilter |
| Server address, username, password | The details your provider gave you. **Test connection** checks them |
| Address on this server | The route of the source, such as `main` in `/main/player_api.php` |
| Connections allowed | How many streams the provider accepts at once. You are warned before playing if downloads already use them all |
| Prefix added to group names | Optional, to tell the groups of several sources apart |
| Use this source | Turn it off to hide its titles without losing its settings |

![The Overview page, with the sources and the addresses for players](images/overview-dark.webp)

## Merged and Dedicated Access

XtreamFilter exposes content in two ways:

- **Merged access:** all enabled sources appear under one virtualized endpoint.
- **Dedicated access:** each source keeps its own Xtream-compatible endpoint.

IDs in the merged catalogue contain a permanent number given to each source. Reordering, disabling, or deleting a source never makes a saved channel play another provider. A deleted source that is added again gets a new number: reload the playlist in your players.

## Addresses for Players

The **Overview** page lists them under **Connect a player**, ready to copy. In a player that asks for a server, a username and a password, enter one of these servers:

| Server | What the player receives |
| --- | --- |
| `http://YOUR_SERVER_IP:8080/merged` | Every source, filtered. The server address alone gives the same |
| `http://YOUR_SERVER_IP:8080/full` | Every source, without the filters |
| `http://YOUR_SERVER_IP:8080/<route>` | One source, filtered |
| `http://YOUR_SERVER_IP:8080/<route>/full` | One source, without the filters |

Any username and password work: XtreamFilter does not check them, and uses those of each source with the provider. This also means that these addresses are [open to whoever can reach them](installation.md#access).

### M3U Playlists

| URL | Description |
| --- | --- |
| `/playlist.m3u` | Every source, filtered |
| `/playlist_full.m3u` | Every source, without the filters |
| `/<route>/playlist.m3u` | One source, filtered |
| `/<route>/full/playlist.m3u` | One source, without the filters |

### TV Guide

| URL | Description |
| --- | --- |
| `/merged/xmltv.php` | XMLTV guide of every source |
| `/<route>/xmltv.php` | XMLTV guide of one source |

## Stream Proxy Mode

With **Settings → Send streams through this server**, on by default, players receive the video from XtreamFilter and never contact the provider. When it is off, XtreamFilter redirects them to the address of the provider, which holds your username and password.

The same setting in the API, once [signed in](api-reference.md#account):

```bash
curl -b cookies.txt http://localhost:8080/api/options/proxy

curl -b cookies.txt -X POST http://localhost:8080/api/options/proxy \
  -H "Content-Type: application/json" \
  -d '{"enabled": true}'
```

## Language

The web interface speaks English, French, Spanish, Galician, German, Italian and European Portuguese. It starts in the language of your browser, or in English when that one is not offered.

To change it, use the button with the name of the language: in the menu on a computer, under **More** on a phone, or below the sign-in form. The choice is kept in that browser only, so each person can have their own.

The entries of the **Logs** page and the messages sent on Telegram stay in English.

The texts are in `frontend/src/i18n`, one JSON file per language, with the English text as the key.

## Logs

The **Logs** page (`/logs`) tells what XtreamFilter did, newest first. Choose an area, or **All**:

| Area | What it holds |
| --- | --- |
| Refresh | Catalogue and guide refreshes, sources that sent no guide, a cancelled refresh, a cleared catalogue |
| Cart | Queue changes, downloads, retries, moves, download hours, and the alerts about them |
| Monitor | Series and movies added, changed or removed, every check and what it found |
| Settings | Sources, filter rules, categories and options: what changed, with the old and the new value |
| Integrations | Telegram bot, Jellyfin scans, calls to TMDB that failed, webhooks that could not be delivered, and the tests of each |
| Players | Players that connect, what they play, and streams that fail, with the address of the player |
| System | Start and stop, database cleanup, and unexpected errors |

- Usernames, passwords, tokens, keys and webhook addresses are never written: the page only says that they changed.
- A player that asks for the same thing many times gives one line: a stream is written again after 30 minutes without a request, a connection after 6 hours. An unexpected error that repeats is written once an hour.
- Entries are deleted after the time chosen in **Keep for** (30 days by default), once a day.

The console (`docker logs`) shows the same lines, and more technical ones.

## Filters

The **Filters** page (`/filters`) chooses what each source sends to your players, separately for live TV, movies and series.

![The Filters page](images/filters.webp)

- Turn a group on or off in the list on the right, or write rules on the names of groups or titles.
- “Keep” rules choose what stays. Without any, everything stays. “Hide” rules then remove from it.
- **Hide everything, then pick groups** starts from an empty list: only what you keep comes back.
- Each rule is saved as soon as it changes. Players see the result on their next update.
- Automatic categories that apply the source filters wait until you are done: click **Update the categories** at the bottom of the page, or in Browse. On a large catalogue this takes a while, and the page shows how many are done. Without a click, they follow at the next refresh of the catalogue.

In the API and in `config.json`, a “Keep” rule has the type `include` and a “Hide” rule the type `exclude`. Rules on groups are under `groups`, and rules on titles under `channels`, for each of `live`, `vod` and `series`:

| `match` | In the page | Description |
| --- | --- | --- |
| `contains` | contains | The text appears anywhere |
| `not_contains` | does not contain | The text does not appear |
| `starts_with` | starts with | The name begins with the text |
| `ends_with` | ends with | The name ends with the text |
| `exact` | is exactly | The name is the text |
| `regex` | matches the pattern | Regular expression |
| `all` | | Everything. With `exclude`, it hides everything until an `include` rule exists, and that rule then decides what comes back |

## Refreshes

XtreamFilter keeps a copy of the catalogue of each source, so players and the web UI never wait for the providers.

- It is refreshed every hour. Change this in **Settings → Automatic refresh**, or start one with **Refresh now** on the **Overview** page, which also shows the progress and what failed.
- When a source does not answer, the copy it already had is kept.
- Automatic categories and [monitoring](downloads-and-monitoring.md#monitoring) run after each refresh.
- The TV guide is refreshed every 6 hours.

**Settings → Maintenance** can empty the catalogue until the next refresh, or optimise the database.

## Data and Configuration Storage

Runtime data is stored under `/data`, including:

- `config.json` for source and option settings
- `app.db` for the catalogue, categories, cart, download history, monitoring, and logs
- The copy of the TV guide

Back up this folder to keep your setup. `config.json` holds the passwords of your sources in clear text: do not share it.

You can set everything in the web UI. The main parts of `config.json` are:

- `sources`: provider definitions and per-source filters
- `content_types`: global enablement of live, VOD, and series, for every M3U and Xtream address given to players
- `options.proxy_streams`: stream proxy toggle
- `options.refresh_interval`: seconds between two refreshes
- `options.telegram`: Telegram credentials, alerts, and chat bot
- `options.jellyfin`: Jellyfin base URL, API key, and refresh triggers
- `options.tmdb`: TMDB API key, for the details of movies and series
- `options.webhooks`: webhook addresses, their events, and their secrets
- `options.download_path` and `options.download_temp_path`: file-system destinations
- `options.download_movie_destination` and `options.download_series_destination`: relative folders below `download_path`
- `options.download_schedule`: download hours of each day
- `options.download_*`: speed limit, pauses, player profile, and notifications

Example configuration shape:

```json
{
  "sources": [
    {
      "id": "abc12345",
      "name": "Provider A",
      "host": "http://provider.example.com",
      "username": "user",
      "password": "pass",
      "enabled": true,
      "prefix": "[A] ",
      "route": "providera",
      "max_connections": 1,
      "filters": {
        "live": { "groups": [], "channels": [] },
        "vod": { "groups": [], "channels": [] },
        "series": { "groups": [], "channels": [] }
      }
    }
  ],
  "content_types": {
    "live": true,
    "vod": true,
    "series": true
  },
  "options": {
    "proxy_streams": true,
    "refresh_interval": 3600,
    "telegram": {
      "enabled": false,
      "bot_token": "",
      "chat_id": ""
    },
    "jellyfin": {
      "enabled": false,
      "base_url": "http://jellyfin:8096",
      "api_key": "",
      "trigger_file": true,
      "trigger_queue": true
    },
    "tmdb": {
      "enabled": false,
      "api_key": ""
    },
    "download_path": "/downloads",
    "download_temp_path": "/downloads/.tmp",
    "download_movie_destination": "Films",
    "download_series_destination": "Series"
  }
}
```
