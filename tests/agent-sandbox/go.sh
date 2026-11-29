#!/usr/bin/env bash
# Runs the agent-sandbox Go SDK against axed.
#
# 1. Exports the pinned agent-sandbox commit into a scratch dir (from
#    $AGENT_SANDBOX_SRC, a cached clone, or a fresh clone) and drops
#    go/axe_conformance_test.go into clients/go/sandbox.
# 2. Builds axed in the Linux dev container (scripts/dev; binary lands in the
#    axe-target docker volume).
# 3. For each variant (noauth, auth) starts axed in a container on a private
#    docker network and runs `go test -run AXE` from a golang container.
#
# Exits non-zero if any variant fails. Logs land in $AXE_CONFORMANCE_WORK.
#
# Env:
#   AGENT_SANDBOX_SRC     existing agent-sandbox git checkout to export from
#   AXE_CONFORMANCE_WORK scratch dir (default: mktemp -d)
#   GO_IMAGE              default golang:1.27
#   AXE_RUNTIME_IMAGE    image axed runs in (default rust:1-bookworm, glibc-compatible with the build)
#   GO_TEST_RUN           -run regexp (default AXE)
#   VARIANTS              default "noauth auth"
#   SKIP_BUILD=1          reuse the axed already in the axe-target volume
set -euo pipefail

PINNED_COMMIT=36756fec635f943e578436665c225c748f4de0c1
UPSTREAM_URL=https://github.com/kubernetes-sigs/agent-sandbox.git

here="$(cd "$(dirname "$0")" && pwd)"
repo="$(cd "$here/../.." && pwd)"
work="${AXE_CONFORMANCE_WORK:-$(mktemp -d "${TMPDIR:-/tmp}/axe-conformance.XXXXXX")}"
mkdir -p "$work"
work="$(cd "$work" && pwd)"
go_image="${GO_IMAGE:-golang:1.27}"
runtime_image="${AXE_RUNTIME_IMAGE:-rust:1-bookworm}"
run_re="${GO_TEST_RUN:-AXE}"
variants="${VARIANTS:-noauth auth}"
id="axe-conf-$$"
net="$id-net"

log() { printf '==> %s\n' "$*" >&2; }

cleanup() {
  docker rm -f "$id-noauth" "$id-auth" >/dev/null 2>&1 || true
  docker network rm "$net" >/dev/null 2>&1 || true
}
trap cleanup EXIT

# --- 1. upstream checkout at the pinned commit -------------------------------
src="${AGENT_SANDBOX_SRC:-$repo/tests/.cache/agent-sandbox}"
if ! git -C "$src" cat-file -e "$PINNED_COMMIT^{commit}" 2>/dev/null; then
  if [ -d "$src/.git" ] || git -C "$src" rev-parse --git-dir >/dev/null 2>&1; then
    log "fetching $PINNED_COMMIT into $src"
    git -C "$src" fetch --quiet origin "$PINNED_COMMIT"
  else
    log "cloning $UPSTREAM_URL into $src"
    mkdir -p "$(dirname "$src")"
    git clone --quiet --filter=blob:none "$UPSTREAM_URL" "$src"
  fi
fi
tree="$work/agent-sandbox"
rm -rf "$tree"
mkdir -p "$tree"
log "exporting agent-sandbox@${PINNED_COMMIT:0:12} to $tree"
git -C "$src" archive "$PINNED_COMMIT" | tar -x -C "$tree"
cp "$here/axe_conformance_test.go" "$tree/clients/go/sandbox/axe_conformance_test.go"

# --- 2. build axed ------------------------------------------------------------
if [ "${SKIP_BUILD:-0}" != 1 ]; then
  log "building axed (scripts/dev cargo build -p axed)"
  CARGO_TERM_COLOR=never "$repo/scripts/dev" cargo build -p axed
fi

docker network create "$net" >/dev/null

token="axe-conformance-$(od -An -N8 -tx1 /dev/urandom | tr -d ' \n')"
printf '%s\n' "$token" > "$work/auth-token"

start_axed() { # name extra-args...
  local name="$1"; shift
  docker run -d --name "$name" --network "$net" --network-alias "$name" \
    -v axe-target:/target:ro \
    -v "$work/auth-token":/etc/axe/auth-token:ro \
    -e SANDBOX_CONFORMANCE=yes -e SANDBOX_API_TOKEN=must-not-leak -e OTHER_CONFORMANCE=no \
    --entrypoint /bin/sh "$runtime_image" \
    -c 'mkdir -p /workspace && exec /target/debug/axed --log-format text "$@"' axed "$@" >/dev/null
  for _ in $(seq 1 100); do
    if docker exec "$name" curl -sf http://127.0.0.1:8080/v1/health >/dev/null 2>&1; then
      return 0
    fi
    if [ "$(docker inspect -f '{{.State.Running}}' "$name")" != true ]; then break; fi
    sleep 0.1
  done
  log "axed $name did not become healthy"; docker logs "$name" >&2 || true
  return 1
}

run_variant() { # variant
  local v="$1" name="$id-$1" tokenenv=() args=()
  if [ "$v" = auth ]; then
    args=(--auth-token-file /etc/axe/auth-token)
    tokenenv=(-e "AXE_AUTH_TOKEN=$token")
  fi
  log "variant $v: starting axed"
  start_axed "$name" "${args[@]}" || return 1
  log "variant $v: go test -run '$run_re'"
  local rc=0
  docker run --rm --network "$net" \
    -v "$tree":/src -w /src/clients/go/sandbox \
    -v axe-conformance-gomod:/go/pkg/mod \
    -v axe-conformance-gocache:/root/.cache/go-build \
    -e GOTOOLCHAIN=local -e GOFLAGS=-mod=readonly \
    -e AXE_REST_URL="http://$name:8080" -e AXE_GRPC_ADDR="$name:9090" \
    -e AXE_ROOT_DIR=/workspace -e AXE_METADATA=1 "${tokenenv[@]}" \
    "$go_image" go test -count=1 -timeout 15m -run "$run_re" -v . \
    > "$work/go-test-$v.log" 2>&1 || rc=$?
  docker logs "$name" > "$work/axed-$v.log" 2>&1 || true
  docker rm -f "$name" >/dev/null 2>&1 || true
  grep -E '^\s*--- (FAIL|PASS|SKIP)' "$work/go-test-$v.log" | sed "s/^/[$v] /" || true
  grep -E '^(ok|FAIL|panic)' "$work/go-test-$v.log" | sed "s/^/[$v] /" || true
  return $rc
}

status=0
for v in $variants; do
  if ! run_variant "$v"; then
    status=1
    log "variant $v FAILED (log: $work/go-test-$v.log, axed: $work/axed-$v.log)"
  else
    log "variant $v passed"
  fi
done
log "logs in $work"
exit $status
