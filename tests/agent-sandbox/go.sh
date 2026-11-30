#!/usr/bin/env bash
# Runs the agent-sandbox Go SDK against axed.
#
# 1. Exports the agent-sandbox commit pinned in lib.sh into a scratch dir
#    (from $AGENT_SANDBOX_SRC, a cached clone, or a fresh clone) and drops
#    axe_conformance_test.go into clients/go/sandbox.
# 2. Builds axed in the Linux dev container (scripts/dev; binary lands in the
#    axe-target docker volume).
# 3. For each variant (noauth, auth) starts axed in a container on a private
#    docker network and runs `go test -run AXE` from a golang container.
#
# Exits non-zero if any variant fails. Logs land in $AXE_CONFORMANCE_WORK.
#
# Env:
#   AGENT_SANDBOX_SRC     existing agent-sandbox git checkout to export from
#   AXE_CONFORMANCE_WORK  scratch dir (default: mktemp -d)
#   GO_IMAGE              default golang:1.27
#   AXE_RUNTIME_IMAGE     image axed runs in (default rust:1-bookworm, glibc-compatible with the build)
#   GO_TEST_RUN           -run regexp (default AXE)
#   VARIANTS              default "noauth auth"
#   SKIP_BUILD=1          reuse the axed already in the axe-target volume
set -euo pipefail

id="axe-conf-$$"
# shellcheck source=tests/agent-sandbox/lib.sh
. "$(dirname "$0")/lib.sh"
go_image="${GO_IMAGE:-golang:1.27}"
run_re="${GO_TEST_RUN:-AXE}"

run_tests() { # variant axed-name
  local v="$1" name="$2" rc=0
  log "variant $v: go test -run '$run_re'"
  docker run --rm --network "$net" \
    -v "$tree":/src -w /src/clients/go/sandbox \
    -v axe-conformance-gomod:/go/pkg/mod \
    -v axe-conformance-gocache:/root/.cache/go-build \
    -e GOTOOLCHAIN=local -e GOFLAGS=-mod=readonly \
    -e AXE_REST_URL="http://$name:8080" -e AXE_GRPC_ADDR="$name:9090" \
    -e AXE_ROOT_DIR=/workspace -e AXE_METADATA=1 ${token_env[@]+"${token_env[@]}"} \
    "$go_image" go test -count=1 -timeout 15m -run "$run_re" -v . \
    > "$work/go-test-$v.log" 2>&1 || rc=$?
  grep -E '^\s*--- (FAIL|PASS|SKIP)' "$work/go-test-$v.log" | sed "s/^/[$v] /" || true
  grep -E '^(ok|FAIL|panic)' "$work/go-test-$v.log" | sed "s/^/[$v] /" || true
  return $rc
}

export_upstream
cp "$here/axe_conformance_test.go" "$tree/clients/go/sandbox/axe_conformance_test.go"
build_axed
run_variants go-test
