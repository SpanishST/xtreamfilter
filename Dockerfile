# syntax=docker/dockerfile:1

# ---------------------------------------------------------------------------
# Stage 1 — build the React SPA.
# Runs on the build host's architecture ($BUILDPLATFORM) so npm never needs
# emulation when cross-building for other platforms.
# ---------------------------------------------------------------------------
FROM --platform=$BUILDPLATFORM node:22-alpine AS frontend
WORKDIR /build

# Install dependencies first so this layer is cached across source changes.
COPY frontend/package.json frontend/package-lock.json ./
RUN npm ci

# Copy the frontend sources and build the static bundle to /build/dist.
COPY frontend/ ./
RUN npm run build

# ---------------------------------------------------------------------------
# Stage 2 — list the Python packages, in the exact versions of uv.lock: those
# the tests run with. "uv lock --upgrade" moves them.
# ---------------------------------------------------------------------------
FROM --platform=$BUILDPLATFORM python:3.13-slim AS requirements
WORKDIR /build
RUN pip install --no-cache-dir uv
COPY pyproject.toml uv.lock ./
RUN uv export --locked --no-dev --no-emit-project --output-file requirements.txt

# ---------------------------------------------------------------------------
# Stage 3 — runtime image.
# ---------------------------------------------------------------------------
FROM python:3.13-slim

WORKDIR /src

# Ensure app package is importable regardless of working directory
ENV PYTHONPATH=/src
ENV LANG=C.UTF-8
ENV LC_ALL=C.UTF-8
ENV PYTHONIOENCODING=utf-8

# Install gosu for user switching, ffmpeg for stream remuxing, mkvtoolnix for MKV metadata
RUN apt-get update \
    && apt-get install -y --no-install-recommends gosu ffmpeg mkvtoolnix \
    && rm -rf /var/lib/apt/lists/* \
    && gosu nobody true

# Create default user/group (will be remapped at runtime by entrypoint)
RUN groupadd -g 1000 appuser && useradd -u 1000 -g 1000 -m appuser

# Install dependencies
COPY --from=requirements /build/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

# Copy application as a proper Python package
COPY app/ /src/app/

# Copy the built React SPA (app/routes/ui.py serves it from /src/frontend/dist)
COPY --from=frontend /build/dist /src/frontend/dist

# Copy entrypoint script
COPY scripts/entrypoint.sh /entrypoint.sh
RUN chmod +x /entrypoint.sh

# Expose port
EXPOSE 5000

# PUID/PGID defaults (overridable via docker-compose / docker run)
ENV PUID=1000
ENV PGID=1000

ENTRYPOINT ["/entrypoint.sh"]

# Run with uvicorn for async production. An open page keeps a connection for as
# long as it is shown, and so does a player: a stop waits 5 seconds for them.
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "5000", "--timeout-keep-alive", "65", "--timeout-graceful-shutdown", "5"]