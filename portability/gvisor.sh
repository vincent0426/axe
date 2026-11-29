#!/usr/bin/env bash
# Runs AXE's engine test suites and an end-to-end axed probe inside gVisor.
#
# Downloads the gVisor release bundle, builds the test binaries and axed in
# the Linux dev container, then executes everything under `runsc do` with the
# systrap platform (no KVM needed). Exits non-zero on any failure.
#
# Env: GVISOR_RELEASE (default "latest"), GVISOR_DIR (download cache).
set -euo pipefail
repo="$(cd "$(dirname "$0")/.." && pwd)"
release="${GVISOR_RELEASE:-latest}"
gv="${GVISOR_DIR:-$repo/portability/.cache/gvisor-$release}"
arch="$(docker info --format '{{.Architecture}}')"
case "$arch" in arm64|aarch64) arch=aarch64 ;; *) arch=x86_64 ;; esac

if [ ! -x "$gv/runsc" ]; then
  mkdir -p "$gv"
  curl -sfL "https://storage.googleapis.com/gvisor/releases/release/$release/$arch/gvisor.tar.bz2" | tar xjf - -C "$gv"
fi

AXE_DEV_DOCKER_ARGS="--privileged -v $gv:/gv -v $repo/portability:/p" "$repo/scripts/dev" bash -euo pipefail -c '
  out=/src/target/portability; mkdir -p $out
  cargo build -q -p axed -p axectl
  cp target/debug/axed target/debug/axectl $out/
  cargo test -q -p axe --no-run --message-format=json 2>/dev/null \
    | grep -o "\"executable\":\"[^\"]*\"" | cut -d\" -f4 \
    | while read -r f; do cp "$f" "$out/t-$(basename "$f" | sed "s/-[0-9a-f]*$//")"; done
  runsc() { /gv/runsc --platform=systrap --network=none --ignore-cgroups "$@"; }
  echo "==> $(runsc --version | head -1)"
  runsc do uname -r
  fail=0
  for t in $out/t-*; do
    echo "==> $(basename $t) under gVisor"
    runsc do "$t" -q --test-threads=1 2>&1 | grep -E "test result|panicked|FAILED" || true
    runsc do "$t" -q --test-threads=1 >/dev/null 2>&1 || fail=1
  done
  echo "==> axed end-to-end probe under gVisor"
  mkdir -p /k && cp $out/axed $out/axectl /k/
  runsc do bash /p/probe.sh
  exit $fail
'
