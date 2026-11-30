# shellcheck shell=bash
# Shared by go.sh and python.sh. The sourcing script sets `id` and defines
# `run_tests <variant> <daemon container>`; run_variants starts one daemon per
# variant on a private docker network, with the auth variant's client
# environment in the token_env array, and calls run_tests against it.
#
# DAEMON picks the daemon: axed (default, built with the e2e profile) or
# sandboxd (upstream's, built from the pinned commit). Both run the same way
# in the same image. The suites see the choice as AXE_TARGET: they must pass
# on both, except tests of the differences listed in
# docs/reference/sandboxd-compatibility.mdx, which skip on sandboxd.

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repo="$(cd "$here/../.." && pwd)"
# shellcheck source=tests/lib/upstream.sh
. "$repo/tests/lib/upstream.sh"
daemon="${DAEMON:-axed}"
case "$daemon" in
  axed|sandboxd) ;;
  *) echo "DAEMON must be axed or sandboxd, not $daemon" >&2; exit 2 ;;
esac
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
  log "exporting agent-sandbox@${AGENT_SANDBOX_COMMIT:0:12} to $tree"
  export_pinned "$AGENT_SANDBOX_URL" "$AGENT_SANDBOX_COMMIT" "$tree" "$@"
}

# Builds the daemon and sets daemon_mount and daemon_cmd, which start_daemon
# uses to run it.
build_daemon() {
  if [ "$daemon" = sandboxd ]; then
    local image="axe-conformance-sandboxd:${AGENT_SANDBOX_COMMIT:0:12}" cid
    log "building sandboxd@${AGENT_SANDBOX_COMMIT:0:12}"
    build_sandboxd "$image"
    mkdir -p "$work/bin"
    cid="$(docker create "$image")"
    docker cp "$cid:/usr/local/bin/sandboxd" "$work/bin/sandboxd" >/dev/null
    docker rm "$cid" >/dev/null
    daemon_mount=(-v "$work/bin:/daemon:ro")
    daemon_cmd='exec /daemon/sandboxd "$@"'
  else
    if [ "${SKIP_BUILD:-0}" != 1 ]; then
      log "building axed (scripts/dev cargo build --profile e2e -p axed)"
      CARGO_TERM_COLOR=never "$repo/scripts/dev" cargo build --locked --profile e2e -p axed
    fi
    daemon_mount=(-v "$("$repo/scripts/dev" --target-volume)":/target:ro)
    daemon_cmd='exec /target/e2e/axed --log-format text "$@"'
  fi
}

start_daemon() { # name extra-args...
  local name="$1"; shift
  docker run -d --name "$name" --network "$net" --network-alias "$name" \
    "${daemon_mount[@]}" \
    -v "$work/auth-token":/etc/axe/auth-token:ro \
    -e SANDBOX_CONFORMANCE=yes -e SANDBOX_API_TOKEN=must-not-leak -e OTHER_CONFORMANCE=no \
    --entrypoint /bin/sh "$runtime_image" \
    -c "mkdir -p /workspace && $daemon_cmd" "$daemon" "$@" >/dev/null
  for _ in $(seq 1 100); do
    if docker exec "$name" curl -sf http://127.0.0.1:8080/v1/health >/dev/null 2>&1; then
      return 0
    fi
    if [ "$(docker inspect -f '{{.State.Running}}' "$name")" != true ]; then break; fi
    sleep 0.1
  done
  log "$daemon $name did not become healthy"; docker logs "$name" >&2 || true
  return 1
}

# shellcheck disable=SC2034 # token_env is read by run_tests
run_variants() { # test-log-prefix
  local v name daemon_args status=0
  docker network create "$net" >/dev/null
  token="axe-conformance-$(od -An -N8 -tx1 /dev/urandom | tr -d ' \n')"
  printf '%s\n' "$token" > "$work/auth-token"
  for v in $variants; do
    name="$id-$v"
    daemon_args=(); token_env=()
    if [ "$v" = auth ]; then
      daemon_args=(--auth-token-file /etc/axe/auth-token)
      token_env=(-e "AXE_AUTH_TOKEN=$token")
    fi
    log "variant $v: starting $daemon"
    if start_daemon "$name" ${daemon_args[@]+"${daemon_args[@]}"} && run_tests "$v" "$name"; then
      log "variant $v passed"
    else
      status=1
      log "variant $v FAILED (log: $work/$1-$v.log, $daemon: $work/$daemon-$v.log)"
    fi
    docker logs "$name" > "$work/$daemon-$v.log" 2>&1 || true
    docker rm -f "$name" >/dev/null 2>&1 || true
  done
  log "logs in $work"
  return $status
}
