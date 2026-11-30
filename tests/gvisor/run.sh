#!/usr/bin/env bash
# Runs AXE's engine test suites and an end-to-end axed probe inside gVisor.
#
# Downloads the pinned gVisor release bundle (fetch.sh), builds the test
# binaries and axed (e2e profile: release, panic = "abort") in the Linux dev
# container, then executes everything under `runsc do` with the systrap
# platform (no KVM needed). Exits non-zero on any failure.
#
# Env: GVISOR_RELEASE (default in tests/pins.sh), GVISOR_DIR (download cache).
set -euo pipefail
shopt -s inherit_errexit
repo="$(cd "$(dirname "$0")/../.." && pwd)"
# shellcheck source=tests/gvisor/fetch.sh
. "$repo/tests/gvisor/fetch.sh"
gv="${GVISOR_DIR:-$repo/tests/.cache/gvisor-$gvisor_release}"
arch="$(docker info --format '{{.Architecture}}')"
case "$arch" in arm64|aarch64) arch=aarch64 ;; *) arch=x86_64 ;; esac
fetch_gvisor "$gv" "$arch"

AXE_DEV_DOCKER_ARGS="--privileged -v $gv:/gv -v $repo/tests:/p" "$repo/scripts/dev" bash -O inherit_errexit -euo pipefail -c '
  out=/src/target/tests-gvisor
  rm -rf "$out"; mkdir -p "$out"
  cargo build -q --locked --profile e2e -p axed -p axectl
  cp target/e2e/axed target/e2e/axectl "$out/"
  cargo test -q --locked -p axe --no-run --message-format=json > "$out/build.json"
  python3 - "$out" <<"PY"
import json, shutil, sys
out = sys.argv[1]
n = 0
for line in open(f"{out}/build.json"):
    m = json.loads(line)
    if m.get("reason") == "compiler-artifact" and m.get("executable") and m["profile"]["test"]:
        name = m["target"]["name"]
        shutil.copy(m["executable"], f"{out}/t-{name}")
        n += 1
if n == 0:
    sys.exit("no test binaries in cargo output")
PY
  runsc() { /gv/runsc --platform=systrap --network=none --ignore-cgroups "$@"; }
  echo "==> $(runsc --version | head -1)"
  runsc do uname -r
  fail=0
  for t in "$out"/t-*; do
    echo "==> $(basename "$t") under gVisor"
    set +e
    runsc do "$t" -q --test-threads=1 2>&1 | grep -E "test result|panicked|FAILED"
    [ "${PIPESTATUS[0]}" -eq 0 ] || fail=1
    set -e
  done
  echo "==> axed end-to-end probe under gVisor"
  mkdir -p /k && cp "$out/axed" "$out/axectl" /k/
  runsc do bash /p/gvisor/probe.sh || fail=1
  exit $fail
'
