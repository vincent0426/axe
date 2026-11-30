#!/usr/bin/env bash
# Runs the agent-sandbox Go SDK against axed (or, with DAEMON=sandboxd,
# against upstream sandboxd).
#
# 1. Exports the agent-sandbox commit pinned in tests/pins.sh into a scratch
#    dir and drops axe_conformance_test.go into clients/go/sandbox.
# 2. Builds the daemon (see lib.sh).
# 3. For each variant (noauth, auth) starts the daemon in a container on a
#    private docker network and runs `go test -run AXE` from a golang
#    container.
#
# Exits non-zero if any variant fails, if no test passed, or if the auth
# variant did not run the auth tests. Logs land in $AXE_CONFORMANCE_WORK.
#
# Env:
#   DAEMON                axed (default) or sandboxd
#   AXE_CONFORMANCE_WORK  scratch dir (default: mktemp -d)
#   GO_IMAGE              default golang:1.27
#   AXE_RUNTIME_IMAGE     image the daemon runs in (default rust:1-bookworm, glibc-compatible with the build)
#   GO_TEST_RUN           -run regexp (default AXE)
#   VARIANTS              default "noauth auth"
#   SKIP_BUILD=1          reuse the axed already in this checkout's target volume
set -euo pipefail
shopt -s inherit_errexit

id="axe-conf-$$"
# shellcheck source=tests/agent-sandbox/lib.sh
. "$(dirname "$0")/lib.sh"
go_image="${GO_IMAGE:-golang:1.27}"
run_re="${GO_TEST_RUN:-AXE}"

run_tests() { # variant daemon-name
  local v="$1" name="$2" rc=0 out="$work/go-test-$1.log"
  log "variant $v: go test -run '$run_re'"
  docker run --rm --network "$net" \
    -v "$tree":/src -w /src/clients/go/sandbox \
    -v axe-conformance-gomod:/go/pkg/mod \
    -v axe-conformance-gocache:/root/.cache/go-build \
    -e GOTOOLCHAIN=local -e GOFLAGS=-mod=readonly \
    -e AXE_REST_URL="http://$name:8080" -e AXE_GRPC_ADDR="$name:9090" -e AXE_TARGET="$daemon" \
    -e AXE_ROOT_DIR=/workspace -e AXE_METADATA=1 ${token_env[@]+"${token_env[@]}"} \
    "$go_image" go test -count=1 -timeout 15m -run "$run_re" -v . \
    > "$out" 2>&1 || rc=$?
  grep -E '^\s*--- (FAIL|PASS|SKIP)' "$out" | sed "s/^/[$v] /" || true
  grep -E '^(ok|FAIL|panic)' "$out" | sed "s/^/[$v] /" || true
  if ! grep -qE '^--- PASS' "$out"; then
    log "variant $v: no test passed (does -run '$run_re' match any test?)"
    rc=1
  fi
  if [ "$v" = auth ] && ! grep -qE '^--- PASS: TestAXEAuth ' "$out"; then
    log "variant $v: TestAXEAuth did not pass"
    rc=1
  fi
  return $rc
}

export_upstream
cp "$here/axe_conformance_test.go" "$tree/clients/go/sandbox/axe_conformance_test.go"
build_daemon
run_variants go-test
