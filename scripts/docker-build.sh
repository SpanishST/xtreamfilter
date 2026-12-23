#!/usr/bin/env bash
# Build the Docker image, and publish it when asked to. See --help.
set -euo pipefail

IMAGE=${DOCKER_IMAGE:-spanishst/xtreamfilter}
DEFAULT_TAG=dev
PUBLISH_PLATFORMS=linux/amd64,linux/arm64
BUILDER=xtreamfilter

usage() {
    cat <<EOF
Build the XtreamFilter Docker image, and publish it when asked to.

Usage: scripts/docker-build.sh [options]

  -t, --tag TAG          Tag of the image. Repeat it for several tags.
                         Default: $DEFAULT_TAG. Required with --publish.
      --latest           Also tag the image "latest".
  -p, --publish          Send the image to the registry. Without it, the image
                         stays on this computer.
  -i, --image NAME       Image name. Default: $IMAGE
                         (or the DOCKER_IMAGE environment variable).
      --platform LIST    Platforms, separated by commas. Default: this computer's,
                         or $PUBLISH_PLATFORMS with --publish.
      --no-cache         Build every step again.
      --pull             Fetch the latest base images first.
      --allow-dirty      Publish even with changes that are not committed.
  -n, --dry-run          Show the commands without running them.
  -h, --help             Show this help.

Examples:
  scripts/docker-build.sh                              # $IMAGE:$DEFAULT_TAG, here only
  scripts/docker-build.sh --tag beta --publish         # publish a beta
  scripts/docker-build.sh --tag 0.6.0 --latest --publish

Publishing needs "docker login" first.
EOF
}

say() { printf '%s\n' "$*"; }
warn() { printf 'Warning: %s\n' "$*" >&2; }
die() {
    printf 'Error: %s\n' "$*" >&2
    exit 1
}

tags=()
latest=false
publish=false
platform=
allow_dirty=false
dry_run=false
build_options=()

while [ $# -gt 0 ]; do
    # Accept --option=value as well as --option value.
    case $1 in
        --*=*)
            option=${1%%=*}
            value=${1#*=}
            shift
            case $option in
                --tag | --image | --platform) set -- "$option" "$value" "$@" ;;
                *) die "$option takes no value. See --help." ;;
            esac
            ;;
    esac
    case $1 in
        -t | --tag | -i | --image | --platform)
            if [ $# -lt 2 ] || [ -z "$2" ] || [ "${2#-}" != "$2" ]; then
                die "$1 needs a value. See --help."
            fi
            case $1 in
                -t | --tag) tags+=("$2") ;;
                -i | --image) IMAGE=$2 ;;
                --platform) platform=$2 ;;
            esac
            shift
            ;;
        --latest) latest=true ;;
        -p | --publish) publish=true ;;
        --no-cache | --pull) build_options+=("$1") ;;
        --allow-dirty) allow_dirty=true ;;
        -n | --dry-run) dry_run=true ;;
        -h | --help)
            usage
            exit 0
            ;;
        *) die "unknown option: $1. See --help." ;;
    esac
    shift
done

cd "$(dirname "${BASH_SOURCE[0]}")/.."

# ---------------------------------------------------------------------------
# Checks, before a build that takes several minutes
# ---------------------------------------------------------------------------

if [ ${#tags[@]} -eq 0 ]; then
    # Never guess what to overwrite in the registry.
    if $publish; then die "--publish needs at least one --tag, for example --tag beta."; fi
    tags=("$DEFAULT_TAG")
fi
if $latest; then tags+=(latest); fi

for tag in "${tags[@]}"; do
    [[ $tag =~ ^[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}$ ]] || die "\"$tag\" is not a valid tag."
done
# The end of the name may hold a registry with a port, so look after the last slash.
case ${IMAGE##*/} in
    *:*) die "give the tag with --tag, not in --image." ;;
esac

if ! $publish; then
    case $platform in
        *,*) die "several platforms cannot be kept on this computer. Pick one, or add --publish." ;;
    esac
fi

# With Windows line endings the container cannot start: "no such file or directory".
if LC_ALL=C grep -q $'\r' scripts/entrypoint.sh; then
    die "scripts/entrypoint.sh has Windows line endings, so the image would not start.
Fix it with: rm scripts/entrypoint.sh && git checkout -- scripts/entrypoint.sh"
fi

# The app compares its own version with the last release to announce updates.
version=$(sed -n 's/^APP_VERSION = "\(.*\)"[[:space:]]*$/\1/p' app/routes/health.py)
for tag in "${tags[@]}"; do
    if [[ $tag =~ ^v?[0-9]+\.[0-9]+\.[0-9]+ ]] && [ "${tag#v}" != "$version" ]; then
        warn "the tag is $tag but the app says it is version $version (app/routes/health.py)."
    fi
done

revision=$(git rev-parse HEAD 2>/dev/null || echo unknown)
if [ -n "$(git status --porcelain 2>/dev/null)" ]; then
    if $publish && ! $allow_dirty; then
        die "some changes are not committed, so nobody could tell what is in the image.
Commit them, or add --allow-dirty."
    fi
    revision=$revision-dirty
fi

if ! $dry_run; then
    command -v docker >/dev/null || die "docker was not found."
    docker info >/dev/null 2>&1 || die "Docker does not answer. Is it started?"
    docker buildx version >/dev/null 2>&1 || die "this needs the buildx plugin of Docker."
fi

# ---------------------------------------------------------------------------
# Build
# ---------------------------------------------------------------------------

run() {
    printf '+'
    printf ' %q' "$@"
    printf '\n'
    if ! $dry_run; then "$@"; fi
}

if $publish; then platform=${platform:-$PUBLISH_PLATFORMS}; fi

command=(docker buildx build)
case $platform in
    *,*)
        # Docker's default builder makes one platform at a time.
        if $dry_run || ! docker buildx inspect "$BUILDER" >/dev/null 2>&1; then
            run docker buildx create --name "$BUILDER" --driver docker-container
        fi
        if ! $dry_run; then
            known=$(docker buildx inspect --bootstrap "$BUILDER")
            for wanted in ${platform//,/ }; do
                case $known in
                    *"$wanted"*) ;;
                    *) die "this computer cannot build for $wanted. Add its emulation with:
docker run --privileged --rm tonistiigi/binfmt --install ${wanted#*/}
docker buildx rm $BUILDER" ;;
                esac
            done
        fi
        command+=(--builder "$BUILDER")
        ;;
esac
if [ -n "$platform" ]; then command+=(--platform "$platform"); fi
for tag in "${tags[@]}"; do command+=(--tag "$IMAGE:$tag"); done
command+=(
    --label "org.opencontainers.image.source=https://github.com/SpanishST/xtreamfilter"
    --label "org.opencontainers.image.version=${tags[0]}"
    --label "org.opencontainers.image.revision=$revision"
)
if [ ${#build_options[@]} -gt 0 ]; then command+=("${build_options[@]}"); fi
if $publish; then command+=(--push); else command+=(--load); fi

if ! run "${command[@]}" .; then
    if $publish; then die "nothing was published. If access was denied, run \"docker login\" first."; fi
    die "the image could not be built."
fi

if $dry_run; then
    say "Dry run: nothing was built."
elif $publish; then
    say "Published:"
    printf '  %s\n' "${tags[@]/#/$IMAGE:}"
else
    say "Built, on this computer only:"
    printf '  %s\n' "${tags[@]/#/$IMAGE:}"
    say "Try it with: docker run --rm -p 8080:5000 $IMAGE:${tags[0]}"
fi
