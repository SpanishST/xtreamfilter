# Installation and Permissions

## Docker Compose

Create a `docker-compose.yml` file:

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

Start the service:

```bash
docker compose up -d
```

Alternatively, run the image directly:

```bash
docker run -d \
  --name xtreamfilter \
  -p 8080:5000 \
  -v ./data:/data \
  -v ./downloads:/downloads \
  --restart unless-stopped \
  -e TZ=Europe/Paris \
  -e PUID=1000 \
  -e PGID=1000 \
  spanishst/xtreamfilter:latest
```

## Build From Source

```bash
git clone https://github.com/SpanishST/xtreamfilter.git
cd xtreamfilter
docker compose up --build -d
```

### Build and Publish the Image

`scripts/docker-build.sh` builds the image, and publishes it only with `--publish`:

```bash
scripts/docker-build.sh                                    # spanishst/xtreamfilter:dev, on this computer only
scripts/docker-build.sh --tag beta --publish               # publish a beta
scripts/docker-build.sh --tag 0.6.0 --latest --publish     # publish a release
```

A published image is made for `linux/amd64` and `linux/arm64`; choose others with `--platform`. Publishing needs `docker login` first, a `--tag`, and no uncommitted change. Use `--dry-run` to see the commands, and `--help` for every option. On Windows, run it from WSL or Git Bash, wherever `docker` works.

## First Steps

1. Open `http://localhost:8080` and create your account: an email address, never sent anywhere, and a password.
2. Enter the details of your first source. Nothing is saved until the connection works; the catalogue is then fetched, which takes a few minutes.
3. In **Filters**, hide the groups you never watch.
4. On the **Overview** page, copy an address from **Connect a player** into your player.
5. To download, check the folders in **Settings → Download settings**. With the Docker setup above, the defaults are right.

Add other sources from the **Overview** page. See [Configuration](configuration.md) for the rest.

## Access

The first visit after an installation, or after an upgrade from a version without accounts, asks to create the account: an email address and a password. There is only one. Do it right away, because the first visitor creates it. Until then the web UI stays closed, while players, downloads and monitoring go on as before.

A browser stays signed in for 30 days after its last visit. Sign out in **Settings → Account**.

**The account does not protect the addresses for players**, which accept any username and password: whoever can reach the server can watch with your subscriptions. With **Send streams through this server** turned off, those addresses also reveal the username and password of your provider. Keep XtreamFilter on your home network.

To use it from outside, prefer a VPN. If you publish it through a reverse proxy, use HTTPS and make the proxy ask for a password too. Most players cannot answer such a request, so they need the VPN.

### Forgotten Password

Remove the account, then open the page at once to create a new one. Nothing else changes:

```bash
docker exec xtreamfilter python -m app.reset_account
```

The same command changes the password. Without Docker, run `uv run python -m app.reset_account` with the same `DATA_DIR` as the server.

The pages stay up to date through one connection that remains open, `/api/events`. nginx, Traefik and Caddy pass it on without any setting. If a proxy blocks it, the pages still follow, every 30 seconds.

## User and Group Permissions

The container supports `PUID` and `PGID` environment variables to control file ownership on mounted volumes. Match them to the owner of the host directories:

```bash
id -u   # UID
id -g   # GID
```

The startup entrypoint remaps the internal `appuser` to the specified UID/GID, creates `/data` and `/downloads` if needed, recursively changes ownership of `/data`, changes ownership of `/downloads` without recursing, checks that `/downloads` is writable, and then drops privileges with `gosu` before starting the application.

The non-recursive `/downloads` ownership change keeps SMB/NFS mounts safe. Existing files inside `/downloads` are not changed. If files are owned by root from a previous installation, fix them manually:

```bash
sudo chown -R 1000:1000 ./downloads
```

If you previously ran the container without `PUID`/`PGID` (or as root), existing files under `/data` will be reassigned to the configured user on startup. For large databases, the first startup after changing ownership may take longer. The `/downloads` directory itself is chowned non-recursively; existing root-owned files inside it may need the manual fix above.

Make sure host directories are writable by the target UID/GID. For example:

```bash
sudo chown -R 1000:1000 ./data ./downloads
```

If `chown` fails (for example on NFS with `root_squash` or a read-only bind mount), the entrypoint checks whether the target user can write to `/data`. If not, the container falls back to running as root so it can start. Check `docker logs` for a warning if you suspect this is happening.

## Development and Tests

The web UI is a React single-page app (Vite + TypeScript + shadcn/ui) that is
built to `frontend/dist` and served directly by the FastAPI server, so the
frontend must be built before running the app locally.

Run locally without Docker:

```bash
# Python dependencies, with the test tools
uv sync --extra dev

# Build the React UI (required — the server serves frontend/dist)
cd frontend && npm install && npm run build && cd ..

uv run uvicorn app.main:app --host 0.0.0.0 --port 5000 --timeout-graceful-shutdown 5
```

The application is then available at `http://localhost:5000`. It keeps its data in `./data`; set `DATA_DIR` to use another folder. Playing most videos in the browser needs `ffmpeg` in the path.

For UI work with hot reload, start the Vite dev server next to the API; it
proxies `/api`, `/playlist.m3u` and `/health` to port 5000:

```bash
cd frontend && npm run dev
```

Run the test suite:

```bash
uv run pytest tests/ -v
```

The browser-based end-to-end tests run against the built SPA: build the
frontend first (see above), then install a Chromium with
`uv run playwright install chromium`. Set `PLAYWRIGHT_EXECUTABLE_PATH` to use
a specific browser binary instead of the Playwright-managed one.
