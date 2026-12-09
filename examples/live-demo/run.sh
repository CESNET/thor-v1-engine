#!/bin/sh
set -eu

DEMO_DIR=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
cd "$DEMO_DIR/../.."

# Do not create any demo containers on a remote Docker daemon.
if [ -n "${DOCKER_CONTEXT:-}" ]; then
    CONTEXT=$DOCKER_CONTEXT
elif [ -n "${DOCKER_HOST:-}" ]; then
    echo "Unset DOCKER_HOST and select a local Docker context first." >&2
    exit 1
else
    CONTEXT=$(docker context show)
fi
ENDPOINT=$(docker context inspect "$CONTEXT" --format '{{.Endpoints.docker.Host}}')
case "$ENDPOINT" in
    unix://*) ;;
    *) echo "Use a local Docker context (Unix socket), not $CONTEXT." >&2; exit 1 ;;
esac
export DOCKER_CONTEXT="$CONTEXT"
unset DOCKER_HOST

uv sync --frozen
# Each launch gets its own project. An already occupied host port makes
# Compose fail instead of allowing the demo to use that broker or store.
RUN_DIR=$(mktemp -d "${TMPDIR:-/tmp}/thor-live-demo.XXXXXXXX")
PROJECT="thor-live-demo-$(basename "$RUN_DIR" | tr '[:upper:]' '[:lower:]' | cut -d. -f2)"
compose() {
    docker compose --env-file /dev/null -p "$PROJECT" -f "$DEMO_DIR/compose.yml" "$@"
}
clean_up() {
    compose down -v || echo "Could not remove demo containers for $PROJECT." >&2
    rmdir "$RUN_DIR"
}
trap clean_up EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
compose up -d --wait --wait-timeout 120
uv run --no-sync python "$DEMO_DIR/demo.py" "$@"
