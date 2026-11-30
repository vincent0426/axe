#!/usr/bin/env bash
# Runs the agent-sandbox Python SDK (k8s_agent_sandbox) against axed (or,
# with DAEMON=sandboxd, against upstream sandboxd).
#
# 1. Exports the agent-sandbox commit pinned in tests/pins.sh into a scratch
#    dir.
# 2. Builds the daemon (see lib.sh).
# 3. Installs the unmodified SDK from that export, with its async and grpc
#    extras, into a venv in the scratch dir (python container), with every
#    dependency pinned by constraints.txt.
# 4. For each variant (noauth, auth) starts the daemon as PID 1 in a
#    container on a private docker network and runs test_axe_conformance.py
#    with pytest from a python container on the same network.
#
# Exits non-zero if any variant fails or if the auth variant did not run the
# auth tests. Logs land in $AXE_CONFORMANCE_WORK.
#
# Env:
#   DAEMON                axed (default) or sandboxd
#   AXE_CONFORMANCE_WORK  scratch dir (default: mktemp -d)
#   PYTHON_IMAGE          default python:3.12-slim
#   AXE_RUNTIME_IMAGE     image the daemon runs in (default rust:1-bookworm, glibc-compatible with the build)
#   PYTEST_K              optional pytest -k expression
#   VARIANTS              default "noauth auth"
#   SKIP_BUILD=1          reuse the axed already in this checkout's target volume
set -euo pipefail
shopt -s inherit_errexit

id="axe-conf-py-$$"
# shellcheck source=tests/agent-sandbox/lib.sh
. "$(dirname "$0")/lib.sh"
py_image="${PYTHON_IMAGE:-python:3.12-slim}"
pytest_k="${PYTEST_K:-}"

run_tests() { # variant daemon-name
  local v="$1" name="$2" rc=0 out="$work/pytest-$1.log"
  log "variant $v: pytest"
  docker run --rm --network "$net" \
    -v "$work":/work -w /work/tests \
    -e AXE_HOST="$name" -e AXE_REST_PORT=8080 -e AXE_GRPC_PORT=9090 -e AXE_TARGET="$daemon" \
    -e AXE_ROOT_DIR=/workspace -e AXE_METADATA=1 ${token_env[@]+"${token_env[@]}"} \
    "$py_image" /work/venv/bin/python -m pytest -p no:cacheprovider -c /dev/null --rootdir /work/tests \
      -v -rfEs test_axe_conformance.py ${pytest_k:+-k "$pytest_k"} \
    > "$out" 2>&1 || rc=$?
  grep -E '(PASSED|FAILED|ERROR|SKIPPED)( |$)' "$out" | grep -E '::' | sed "s/^/[$v] /" || true
  tail -n 1 "$out" | sed "s/^/[$v] /" || true
  if [ "$v" = auth ] && [ -z "$pytest_k" ] && ! grep -qE '::test_auth_valid PASSED' "$out"; then
    log "variant $v: the auth tests did not pass"
    rc=1
  fi
  return $rc
}

export_upstream clients/python/agentic-sandbox-client
mkdir -p "$work/tests"
cp "$here/test_axe_conformance.py" "$here/constraints.txt" "$work/tests/"
build_daemon

# The export has no .git, so setuptools-scm needs an explicit version.
log "installing k8s-agent-sandbox[async,grpc] from the pinned export"
docker run --rm \
  -v "$work":/work -v axe-conformance-pipcache:/root/.cache/pip \
  -e SETUPTOOLS_SCM_PRETEND_VERSION=0.0.0+axe -e PIP_CONSTRAINT=/work/tests/constraints.txt \
  "$py_image" sh -ec '
    python -m venv /work/venv
    /work/venv/bin/pip install -q --disable-pip-version-check \
      "/work/agent-sandbox/clients/python/agentic-sandbox-client[async,grpc]" pytest
    /work/venv/bin/python -c "import k8s_agent_sandbox, grpc, httpx; print(\"sdk from\", k8s_agent_sandbox.__file__)"
  ' > "$work/pip-install.log" 2>&1 || { cat "$work/pip-install.log" >&2; exit 1; }

run_variants pytest
