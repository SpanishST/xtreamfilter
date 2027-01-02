# XtreamFilter

[![Docker Hub](https://img.shields.io/docker/pulls/spanishst/xtreamfilter.svg)](https://hub.docker.com/r/spanishst/xtreamfilter)
[![Docker Image Size](https://img.shields.io/docker/image-size/spanishst/xtreamfilter/latest)](https://hub.docker.com/r/spanishst/xtreamfilter)

XtreamFilter sits between your IPTV providers and your players. It combines several Xtream Codes accounts into one catalogue, keeps only what you want to see, and downloads movies and series to your media library.

<picture>
  <source media="(prefers-color-scheme: light)" srcset="doc/images/browse-light.webp">
  <img alt="The Browse page, with movies from three sources" src="doc/images/browse-dark.webp">
</picture>

## Features

- **One address for every player.** All your sources behind one Xtream API, M3U playlist and TV guide, or one address per source.
- **Filters.** Keep or hide groups and titles, for each source and for live TV, movies and series.
- **One entry per title.** The versions that several sources have of a movie or series are shown together.
- **Categories.** Collections you fill by hand, or that fill themselves from rules.
- **Downloads.** A queue with set hours, a speed limit and retries. Files come with the folders, `.nfo` files and posters that Jellyfin and Kodi expect.
- **Monitoring.** New episodes, and movies you wait for, are downloaded or announced on their own.
- **Integrations.** Telegram alerts and chat bot, Jellyfin library scans, and signed webhooks.
- **Any screen.** Dark and light modes, on a computer or a phone, with a built-in video player.
- **Your language.** English, French, Spanish, Galician, German, Italian and Portuguese.

## Screenshots

| | |
| --- | --- |
| ![Overview](doc/images/overview-light.webp)<br>**Overview:** your sources, their subscriptions and the addresses for your players | ![Movie](doc/images/movie.webp)<br>**A movie:** play it, or choose which source to download it from |
| ![Filters](doc/images/filters.webp)<br>**Filters:** what each source sends to your players | ![Cart](doc/images/cart.webp)<br>**Cart:** the download queue |
| ![Monitor](doc/images/monitor.webp)<br>**Monitor:** series and movies being watched for | ![Download settings](doc/images/download-settings.webp)<br>**Download settings:** folders, hours and speed |

On a phone:

<p>
  <img alt="Overview on a phone" src="doc/images/phone-overview.webp" width="30%">
  <img alt="Browse on a phone" src="doc/images/phone-browse.webp" width="30%">
  <img alt="Cart on a phone" src="doc/images/phone-cart.webp" width="30%">
</p>

The providers, titles and posters in these pictures are invented.

## Quick Start

```yaml
services:
  xtreamfilter:
    image: spanishst/xtreamfilter:latest
    container_name: xtreamfilter
    ports:
      - "8080:5000"
    volumes:
      - ./data:/data
      - ./downloads:/downloads
    restart: unless-stopped
    environment:
      - TZ=Europe/Paris
      - PUID=1000
      - PGID=1000
```

1. Start it with `docker compose up -d`, open `http://localhost:8080` and create your account.
2. Enter the details of your first source. The catalogue is then fetched, which takes a few minutes.
3. Copy an address from **Connect a player** into your player.

> [!WARNING]
> The account protects the web UI, not the addresses for players: whoever can reach the server can watch with your subscriptions. Keep it on your home network, or behind a VPN.

To build from source, clone the repository and run `docker compose up --build -d`.

## Documentation

- [Documentation index](doc/README.md)
- [Installation and permissions](doc/installation.md)
- [Configuration, sources, and playlists](doc/configuration.md)
- [Catalogue, categories, and filtering](doc/catalog.md)
- [Downloads and monitoring](doc/downloads-and-monitoring.md)
- [Notifications and integrations](doc/integrations.md)
- [Routes and API reference](doc/api-reference.md)

## Development

For local development and tests, see [Installation and permissions](doc/installation.md#development-and-tests).
