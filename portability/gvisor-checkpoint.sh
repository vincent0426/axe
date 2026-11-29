#!/usr/bin/env bash
# Checkpoints and restores a gVisor sandbox running axed as its PID 1 and
# checks that a detached process, its offset-addressed output, resume
# detection, and running-time timeouts all survive. Exits non-zero on failure.
#
# The host drives every step through `docker exec` into a long-lived
# privileged container: runsc's sandbox processes must not share a process
# with the test driver's shell.
#
# Env: GVISOR_RELEASE (default "latest"), FREEZE_SECONDS (default 15).
set -euo pipefail
repo="$(cd "$(dirname "$0")/.." && pwd)"
release="${GVISOR_RELEASE:-latest}"
freeze="${FREEZE_SECONDS:-15}"
cache="$repo/portability/.cache"
gv="$cache/gvisor-$release"
arch="$(docker info --format '{{.Architecture}}')"
case "$arch" in arm64|aarch64) arch=aarch64 ;; *) arch=x86_64 ;; esac
if [ ! -x "$gv/runsc" ]; then
  mkdir -p "$gv"
  curl -sfL "https://storage.googleapis.com/gvisor/releases/release/$release/$arch/gvisor.tar.bz2" | tar xjf - -C "$gv"
fi
if [ ! -d "$cache/rootfs/usr" ]; then
  mkdir -p "$cache/rootfs"
  cid=$(docker create debian:bookworm-slim)
  docker export "$cid" | tar xf - -C "$cache/rootfs"
  docker rm "$cid" >/dev/null
fi
"$repo/scripts/dev" cargo build -q -p axed -p axectl

c="axe-cr-$$"
docker run -d --rm --name "$c" --privileged -v "$gv:/gv" -v "$cache/rootfs:/rootfs-src:ro" -v axe-target:/t \
  axe-dev sleep infinity >/dev/null
trap 'docker stop -t 1 "$c" >/dev/null 2>&1 || true' EXIT
inside() { docker exec "$c" bash -c "$1"; }
k() { docker exec "$c" /gv/runsc --platform=systrap --network=none --ignore-cgroups --root=/run/runsc exec axe /usr/local/bin/axectl "$@"; }
fail() { echo "FAIL: $*"; exit 1; }

inside 'printf "#!/bin/sh\nexec /gv/runsc --platform=systrap --network=none --ignore-cgroups --root=/run/runsc \"\$@\"\n" > /usr/local/bin/r
    chmod +x /usr/local/bin/r
    b=/bundle; mkdir -p $b; cp -a /rootfs-src $b/rootfs; mkdir -p $b/rootfs/ws
    cp /t/debug/axed /t/debug/axectl $b/rootfs/usr/local/bin/
    cd $b && r spec -- /usr/local/bin/axed --root-dir /ws --listen-host 127.0.0.1 --cgroups off --log-format text
    sed -i "s/\"terminal\": true/\"terminal\": false/; s/\"readonly\": true/\"readonly\": false/" config.json'
docker exec -d "$c" bash -c 'r run -detach -bundle /bundle axe > /tmp/run.log 2>&1'
for _ in $(seq 50); do k info >/dev/null 2>&1 && break; sleep 0.2; done
echo "runsc: $(inside 'r --version | head -1')"

id=$(k run --timeout 20s -- sh -c 'i=0; while true; do echo tick $i; i=$((i+1)); sleep 1; done')
sleep 3
before=$(k logs "$id" | wc -l)
echo "before checkpoint: process $id printed $before lines"

inside 'mkdir -p /ck && r checkpoint --image-path /ck axe && r delete -force axe'
echo "checkpointed; frozen for ${freeze}s"
sleep "$freeze"
docker exec -d "$c" bash -c 'r restore -detach -image-path /ck -bundle /bundle axe > /tmp/restore.log 2>&1'
for _ in $(seq 50); do k info >/dev/null 2>&1 && break; sleep 0.2; done
sleep 2

gen=$(k info | awk '/generation/{print $2}')
echo "after restore: generation $gen"
[ "$gen" -ge 1 ] || fail "resume was not detected"
k ps | grep -c "^$id .*running" >/dev/null || fail "detached process did not survive"
after=$(k logs "$id" | wc -l)
[ "$after" -gt "$before" ] || fail "process stopped producing output ($before -> $after lines)"
first=$(k logs --from 0 "$id" | sed -n 1p)
[ "$first" = "tick 0" ] || fail "replay from offset 0 returned '$first'"
echo "after restore: still running, $after lines, replay from offset 0 intact"

for _ in $(seq 40); do k ps | grep -c "^$id .*timed-out" >/dev/null && break; sleep 1; done
k ps | grep -c "^$id .*timed-out" >/dev/null || fail "timeout never fired"
ticks=$(k logs "$id" | wc -l)
echo "timed out after $ticks one-second ticks of a 20s limit, with ${freeze}s frozen"
[ "$ticks" -ge 18 ] || fail "frozen time counted against the timeout"
echo PASS
