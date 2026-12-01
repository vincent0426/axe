#!/usr/bin/env bash
# Runs the official MCP SDKs against axed's MCP endpoint: the TypeScript
# SDK v1 and client v2 (clients.mjs) and the Python SDK (test_mcp.py), each
# in both protocol eras it supports.
#
# axed runs as PID 1 in a container with --mcp-listen and a bearer token;
# each client runs in another container on the same private docker network,
# with the versions pinned in package-lock.json and constraints.txt.
#
# Env:
#   AXE_CONFORMANCE_WORK  scratch dir (default: mktemp -d)
#   NODE_IMAGE            default node:22-slim
#   PYTHON_IMAGE          default python:3.12-slim
#   AXE_RUNTIME_IMAGE     image axed runs in (default rust:1-bookworm, glibc-compatible with the build)
#   SKIP_BUILD=1          reuse the axed already in this checkout's target volume
set -euo pipefail
shopt -s inherit_errexit

here="$(cd "$(dirname "$0")" && pwd)"
repo="$(cd "$here/../.." && pwd)"
id="axe-mcp-$$"
net="$id-net"
work="${AXE_CONFORMANCE_WORK:-$(mktemp -d "${TMPDIR:-/tmp}/$id.XXXXXX")}"
mkdir -p "$work"
work="$(cd "$work" && pwd)"
node_image="${NODE_IMAGE:-node:22-slim}"
py_image="${PYTHON_IMAGE:-python:3.12-slim}"
runtime_image="${AXE_RUNTIME_IMAGE:-rust:1-bookworm}"

log() { printf '==> %s\n' "$*" >&2; }

cleanup() {
  docker rm -f "$id" >/dev/null 2>&1 || true
  docker network rm "$net" >/dev/null 2>&1 || true
}
trap cleanup EXIT

if [ "${SKIP_BUILD:-0}" != 1 ]; then
  log "building axed (scripts/dev cargo build --profile e2e -p axed)"
  CARGO_TERM_COLOR=never "$repo/scripts/dev" cargo build --locked --profile e2e -p axed
fi

printf 'mcp-e2e-token' > "$work/token"
docker network create "$net" >/dev/null
docker run -d --name "$id" --network "$net" --network-alias axed \
  -v "$("$repo/scripts/dev" --target-volume)":/target:ro -v "$work/token":/etc/axe/token:ro \
  --entrypoint /bin/sh "$runtime_image" \
  -c 'mkdir -p /workspace && exec /target/e2e/axed --log-format text --agent-sandbox=false \
        --mcp-listen tcp://0.0.0.0:7070 --auth-token-file /etc/axe/token --root-dir /workspace' >/dev/null
up=0
for _ in $(seq 1 100); do
  # Unauthenticated, a live endpoint answers 401.
  if [ "$(docker exec "$id" curl -s -o /dev/null -w '%{http_code}' -X POST http://127.0.0.1:7070/mcp 2>/dev/null)" = 401 ]; then
    up=1; break
  fi
  if [ "$(docker inspect -f '{{.State.Running}}' "$id")" != true ]; then break; fi
  sleep 0.1
done
if [ "$up" != 1 ]; then docker logs "$id" >&2; exit 1; fi

env_args=(-e AXE_MCP_URL=http://axed:7070/mcp -e AXE_MCP_TOKEN=mcp-e2e-token)
rc=0

log "TypeScript SDK v1 and client v2"
mkdir -p "$work/node"
cp "$here/package.json" "$here/package-lock.json" "$here/clients.mjs" "$work/node/"
docker run --rm --network "$net" -v "$work/node":/work -w /work "${env_args[@]}" "$node_image" \
  sh -ec 'npm ci --silent --no-audit --no-fund && node clients.mjs' || rc=1

log "Python SDK"
mkdir -p "$work/python"
cp "$here/test_mcp.py" "$here/constraints.txt" "$work/python/"
docker run --rm --network "$net" -v "$work/python":/work -w /work "${env_args[@]}" \
  -v axe-conformance-pipcache:/root/.cache/pip -e PIP_CONSTRAINT=/work/constraints.txt "$py_image" sh -ec '
    python -m venv /work/venv
    /work/venv/bin/pip install -q --disable-pip-version-check mcp pytest anyio
    /work/venv/bin/python -m pytest -p no:cacheprovider -c /dev/null --rootdir /work -v -rfEs test_mcp.py
  ' || rc=1

if [ "$rc" != 0 ]; then
  log "axed log"
  docker logs "$id" 2>&1 | tail -n 50 >&2
fi
exit "$rc"
