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

1. Open `http://localhost:8080`.
2. Add one or more Xtream sources.
3. Configure the dedicated route for each source.
4. Adjust filters for live, VOD, and series as needed.
5. Refresh the cache.
6. Use the displayed Xtream or M3U URLs in your IPTV client.

## User and Group Permissions

The container supports `PUID` and `PGID` environment variables to control file ownership on mounted volumes. Match them to the owner of the host directories:

```bash
id -u   # UID
id -g   # PGID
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
# Python dependencies (includes test tooling)
uv sync

# Build the React UI (required — the server serves frontend/dist)
cd frontend && npm install && npm run build && cd ..

uv run uvicorn app.main:app --host 0.0.0.0 --port 5000
```

The application is then available at `http://localhost:5000`.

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
