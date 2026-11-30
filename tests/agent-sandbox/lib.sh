# shellcheck shell=bash
# Shared by go.sh and python.sh. The sourcing script sets `id` and defines
# `run_tests <variant> <axed container>`; run_variants starts one axed per
# variant on a private docker network, with the auth variant's client
# environment in the token_env array, and calls run_tests against it.

# The single pin for agent-sandbox. .github/workflows/bench.yml repeats it.
AGENT_SANDBOX_COMMIT=36756fec635f943e578436665c225c748f4de0c1
UPSTREAM_URL=https://github.com/kubernetes-sigs/agent-sandbox.git

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repo="$(cd "$here/../.." && pwd)"
work="${AXE_CONFORMANCE_WORK:-$(mktemp -d "${TMPDIR:-/tmp}/$id.XXXXXX")}"
mkdir -p "$work"
work="$(cd "$work" && pwd)"
runtime_image="${AXE_RUNTIME_IMAGE:-rust:1-bookworm}"
variants="${VARIANTS:-noauth auth}"
net="$id-net"
tree="$work/agent-sandbox"

log() { printf '==> %s\n' "$*" >&2; }

cleanup() {
  docker rm -f "$id-noauth" "$id-auth" >/dev/null 2>&1 || true
  docker network rm "$net" >/dev/null 2>&1 || true
}
trap cleanup EXIT

export_upstream() { # [paths...]
  local src="${AGENT_SANDBOX_SRC:-$repo/tests/.cache/agent-sandbox}"
  if ! git -C "$src" cat-file -e "$AGENT_SANDBOX_COMMIT^{commit}" 2>/dev/null; then
    if [ -d "$src/.git" ] || git -C "$src" rev-parse --git-dir >/dev/null 2>&1; then
      log "fetching $AGENT_SANDBOX_COMMIT into $src"
      git -C "$src" fetch --quiet origin "$AGENT_SANDBOX_COMMIT"
    else
      log "cloning $UPSTREAM_URL into $src"
      mkdir -p "$(dirname "$src")"
      git clone --quiet --filter=blob:none "$UPSTREAM_URL" "$src"
    fi
  fi
  rm -rf "$tree"
  mkdir -p "$tree"
  log "exporting agent-sandbox@${AGENT_SANDBOX_COMMIT:0:12} to $tree"
  git -C "$src" archive "$AGENT_SANDBOX_COMMIT" "$@" | tar -x -C "$tree"
}

build_axed() {
  [ "${SKIP_BUILD:-0}" = 1 ] && return
  log "building axed (scripts/dev cargo build -p axed)"
  CARGO_TERM_COLOR=never "$repo/scripts/dev" cargo build -p axed
}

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

# shellcheck disable=SC2034 # token_env is read by run_tests
run_variants() { # test-log-prefix
  local v name axed_args status=0
  docker network create "$net" >/dev/null
  token="axe-conformance-$(od -An -N8 -tx1 /dev/urandom | tr -d ' \n')"
  printf '%s\n' "$token" > "$work/auth-token"
  for v in $variants; do
    name="$id-$v"
    axed_args=(); token_env=()
    if [ "$v" = auth ]; then
      axed_args=(--auth-token-file /etc/axe/auth-token)
      token_env=(-e "AXE_AUTH_TOKEN=$token")
    fi
    log "variant $v: starting axed"
    if start_axed "$name" ${axed_args[@]+"${axed_args[@]}"} && run_tests "$v" "$name"; then
      log "variant $v passed"
    else
      status=1
      log "variant $v FAILED (log: $work/$1-$v.log, axed: $work/axed-$v.log)"
    fi
    docker logs "$name" > "$work/axed-$v.log" 2>&1 || true
    docker rm -f "$name" >/dev/null 2>&1 || true
  done
  log "logs in $work"
  return $status
}
