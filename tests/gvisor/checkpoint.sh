#!/usr/bin/env bash
# Checkpoints and restores a gVisor sandbox running axed as its PID 1 and
# checks that a detached process, its offset-addressed output, resume
# detection, and running-time timeouts all survive. Exits non-zero on failure.
#
# The host drives every step through `docker exec` into a long-lived
# privileged container: runsc's sandbox processes must not share a process
# with the test driver's shell.
#
# Env: GVISOR_RELEASE (default in tests/pins.sh), FREEZE_SECONDS (default 15).
set -euo pipefail
shopt -s inherit_errexit
repo="$(cd "$(dirname "$0")/../.." && pwd)"
# shellcheck source=tests/gvisor/fetch.sh
. "$repo/tests/gvisor/fetch.sh"
# shellcheck source=tests/lib/checks.sh
. "$repo/tests/lib/checks.sh"
freeze="${FREEZE_SECONDS:-15}"
cache="$repo/tests/.cache"
gv="$cache/gvisor-$gvisor_release"
arch="$(docker info --format '{{.Architecture}}')"
case "$arch" in arm64|aarch64) arch=aarch64 ;; *) arch=x86_64 ;; esac
fetch_gvisor "$gv" "$arch"
if [ ! -d "$cache/rootfs/usr" ]; then
  tmp="$(mktemp -d "$cache/.rootfs.XXXXXX")"
  chmod 755 "$tmp" # mktemp makes it 0700; it becomes the sandbox's /
  cid=$(docker create debian:bookworm-slim)
  docker export "$cid" | tar xf - -C "$tmp"
  docker rm "$cid" >/dev/null
  rm -rf "$cache/rootfs"
  mv "$tmp" "$cache/rootfs"
fi
"$repo/scripts/dev" cargo build -q --locked --profile e2e -p axed -p axectl

c="axe-cr-$$"
docker run -d --rm --name "$c" --privileged -v "$gv:/gv" -v "$cache/rootfs:/rootfs-src:ro" \
  -v "$("$repo/scripts/dev" --target-volume)":/t "$("$repo/scripts/dev" --image)" sleep infinity >/dev/null
trap 'docker stop -t 1 "$c" >/dev/null 2>&1 || true' EXIT
inside() { docker exec "$c" bash -c "$1"; }
k() { docker exec "$c" /gv/runsc --platform=systrap --network=none --ignore-cgroups --root=/run/runsc exec axe /usr/local/bin/axectl "$@"; }
on_fail() {
  echo "--- runsc run / restore logs ---"
  inside 'ls -l /tmp /bundle/rootfs/usr/local/bin; tail -n 50 /tmp/run.log /tmp/restore.log; r list 2>&1' || true
}

inside 'printf "#!/bin/sh\nexec /gv/runsc --platform=systrap --network=none --ignore-cgroups --root=/run/runsc \"\$@\"\n" > /usr/local/bin/r
    chmod +x /usr/local/bin/r
    b=/bundle; mkdir -p $b; cp -a /rootfs-src $b/rootfs; mkdir -p $b/rootfs/ws
    cp /t/e2e/axed /t/e2e/axectl $b/rootfs/usr/local/bin/
    cd $b && r spec -- /usr/local/bin/axed --root-dir /ws --listen-host 127.0.0.1 --cgroups off --log-format text
    sed -i "s/\"terminal\": true/\"terminal\": false/; s/\"readonly\": true/\"readonly\": false/" config.json'
docker exec -d "$c" bash -c 'r run -detach -bundle /bundle axe > /tmp/run.log 2>&1'
up
echo "runsc: $(inside 'r --version | head -1')"

snapshot_start
inside 'mkdir -p /ck && r checkpoint --image-path /ck axe && r delete -force axe' || fail "checkpoint failed"
echo "checkpointed; frozen for ${freeze}s"
sleep "$freeze"
docker exec -d "$c" bash -c 'r restore -detach -image-path /ck -bundle /bundle axe > /tmp/restore.log 2>&1'
up
snapshot_verify "$freeze"
echo PASS
