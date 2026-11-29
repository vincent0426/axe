#!/usr/bin/env bash
# Boots a Firecracker microVM with axed as its PID 1, drives it from the host
# over vsock, then snapshots, stops and restores the VM and checks that a
# detached process, its output, and running-time timeouts survive.
#
# Needs a Linux host with read-write /dev/kvm, Docker, curl, python3 and
# mkfs.ext4. Exits non-zero on any failure and prints the guest console.
#
# Env: FIRECRACKER_VERSION (default: latest release), FREEZE_SECONDS (15).
set -euo pipefail
repo="$(cd "$(dirname "$0")/.." && pwd)"
freeze="${FREEZE_SECONDS:-15}"
arch="$(uname -m)"
cache="$repo/portability/.cache/firecracker"
work="$(mktemp -d "${TMPDIR:-/tmp}/axe-fc.XXXXXX")"
mkdir -p "$cache"

[ -r /dev/kvm ] && [ -w /dev/kvm ] || { echo "needs read-write /dev/kvm" >&2; exit 2; }

releases=https://github.com/firecracker-microvm/firecracker/releases
version="${FIRECRACKER_VERSION:-$(basename "$(curl -fsSLI -o /dev/null -w '%{url_effective}' "$releases/latest")")}"
fc="$cache/firecracker-$version"
if [ ! -x "$fc" ]; then
  curl -fsSL "$releases/download/$version/firecracker-$version-$arch.tgz" | tar -xz -C "$work"
  mv "$work/release-$version-$arch/firecracker-$version-$arch" "$fc"
fi
# Firecracker's CI publishes guest kernels per minor release.
kernel="$cache/vmlinux-${version%.*}-$arch"
if [ ! -s "$kernel" ]; then
  bucket=https://s3.amazonaws.com/spec.ccfc.min
  key=$(curl -fsSL "$bucket/?prefix=firecracker-ci/${version%.*}/$arch/vmlinux-&list-type=2" \
    | grep -oE "firecracker-ci/${version%.*}/$arch/vmlinux-[0-9]+\.[0-9]+\.[0-9]+" | sort -V | tail -1)
  [ -n "$key" ] || { echo "no CI kernel published for ${version%.*}/$arch" >&2; exit 2; }
  curl -fsSL -o "$kernel" "$bucket/$key"
  echo "$key" > "$kernel.key"
fi

# Rootfs: static busybox, static axed, and an init that mounts the kernel
# filesystems and execs axed so it runs as PID 1.
docker build -q -t axe "$repo" >/dev/null
root="$work/rootfs"; mkdir -p "$root"
cid=$(docker create busybox:1.37.0-musl); docker export "$cid" | tar -x -C "$root"; docker rm "$cid" >/dev/null
cid=$(docker create axe); mkdir -p "$root/usr/local/bin"
docker cp "$cid:/axed" "$root/usr/local/bin/"; docker cp "$cid:/axectl" "$root/usr/local/bin/"; docker rm "$cid" >/dev/null
mkdir -p "$root"/{proc,sys,dev,tmp,workspace}
cat > "$root/init" <<'EOF'
#!/bin/sh
mount -t proc proc /proc
mount -t sysfs sys /sys
mount -t devtmpfs dev /dev
mkdir -p /dev/pts && mount -t devpts devpts /dev/pts
mount -t cgroup2 cgroup2 /sys/fs/cgroup
mount -t tmpfs tmp /tmp
mount -t tmpfs workspace /workspace
exec /usr/local/bin/axed --listen 'vsock://any:1024?auth=none' --root-dir /workspace \
  --agent-sandbox=false --log-format text
EOF
chmod +x "$root/init"
mkfs.ext4 -q -F -d "$root" -E root_owner=0:0 "$work/rootfs.ext4" 128M

boot() { # api-socket
  rm -f "$1" "$work/vsock"
  "$fc" --api-sock "$1" >> "$work/console.log" 2>&1 &
  for _ in $(seq 100); do [ -S "$1" ] && return; sleep 0.05; done
  echo "firecracker did not create its API socket" >&2; return 1
}
api() { # socket method path body
  curl -fsS --unix-socket "$1" -X "$2" "http://localhost/$3" -H 'Content-Type: application/json' -d "$4" \
    || { echo "firecracker API $2 /$3 failed" >&2; return 1; }
}
k() { AXE_ADDR="unix://$work/axe.sock" "$root/usr/local/bin/axectl" "$@"; }
up() { for _ in $(seq 100); do k info >/dev/null 2>&1 && return; sleep 0.1; done; fail "axed unreachable over vsock"; }
fail() { echo "FAIL: $*"; echo "--- guest console ---"; tail -50 "$work/console.log"; exit 1; }
cleanup() { pkill -P $$ 2>/dev/null || true; rm -rf "$work"; }
trap cleanup EXIT

echo "firecracker $version, kernel $(cat "$kernel.key" 2>/dev/null || basename "$kernel")"
boot "$work/api"
api "$work/api" PUT boot-source "{\"kernel_image_path\":\"$kernel\",\"boot_args\":\"console=ttyS0 reboot=k panic=1 pci=off init=/init\"}"
api "$work/api" PUT drives/rootfs "{\"drive_id\":\"rootfs\",\"path_on_host\":\"$work/rootfs.ext4\",\"is_root_device\":true,\"is_read_only\":false}"
api "$work/api" PUT machine-config '{"vcpu_count":2,"mem_size_mib":512}'
api "$work/api" PUT vsock "{\"guest_cid\":3,\"uds_path\":\"$work/vsock\"}"
api "$work/api" PUT actions '{"action_type":"InstanceStart"}'
python3 "$repo/portability/vsock_proxy.py" "$work/axe.sock" "$work/vsock" 1024 &
up
k info

echo "==> processes, PTYs, limits and tree kill inside the microVM"
k info | grep -q '^pid1 *true' || fail "axed is not PID 1"
k info | grep -q '^cgroup *-' && fail "axed did not take the guest's cgroup v2 hierarchy"
id=$(k run -- sh -c 'echo hi; sleep 0.5; echo bye')
k wait "$id" >/dev/null
[ "$(k logs "$id")" = "$(printf 'hi\nbye')" ] || fail "logs: $(k logs "$id")"
[ "$(k attach --from 3 "$id")" = bye ] || fail "attach from offset 3"
k exec -t -- tty | grep -q '^/dev/pts/' || fail "no pseudo-terminal"
id=$(k run --memory 33554432 -- sh -c 'x=$(yes | head -c 200000000); echo survived')
k wait "$id" >/dev/null || true
k ps | grep -q "^$id .*oom-killed" || fail "memory limit not enforced: $(k ps | grep "^$id")"
id=$(k run -- sh -c 'sleep 300 & sleep 300 & wait')
sleep 0.5
k rm -f "$id"
sleep 0.5
left=$(k exec -- sh -c 'pgrep sleep | wc -l')
[ "$left" -eq 0 ] || fail "$left sleeps survived a tree kill"
echo "ok"

echo "==> snapshot, ${freeze}s stopped, restore"
instance=$(k info | awk '/^instance/{print $2}')
id=$(k run --timeout 20s -- sh -c 'i=0; while true; do echo tick $i; i=$((i+1)); sleep 1; done')
sleep 3
before=$(k logs "$id" | wc -l)
api "$work/api" PATCH vm '{"state":"Paused"}'
api "$work/api" PUT snapshot/create "{\"snapshot_type\":\"Full\",\"snapshot_path\":\"$work/snap\",\"mem_file_path\":\"$work/mem\"}"
pkill -f -- "--api-sock $work/api\$"
sleep "$freeze"
boot "$work/api2"
api "$work/api2" PUT snapshot/load "{\"snapshot_path\":\"$work/snap\",\"mem_backend\":{\"backend_type\":\"File\",\"backend_path\":\"$work/mem\"},\"resume_vm\":true}"
up
[ "$(k info | awk '/^instance/{print $2}')" = "$instance" ] || fail "instance id changed across a memory restore"
echo "detected by clocks alone: generation $(k info | awk '/^generation/{print $2}')"
resumed=$(k resumed)
echo "after axectl resumed: $resumed"
[ "$(echo "$resumed" | awk '{print $2}' | tr -d ,)" -ge 1 ] || fail "resume not recorded"
k ps | grep -q "^$id .*running" || fail "detached process did not survive"
sleep 2
after=$(k logs "$id" | wc -l)
[ "$after" -gt "$before" ] || fail "process stopped producing output ($before -> $after lines)"
[ "$(k logs --from 0 "$id" | sed -n 1p)" = "tick 0" ] || fail "replay from offset 0"
for _ in $(seq 40); do k ps | grep -q "^$id .*timed-out" && break; sleep 1; done
k ps | grep -q "^$id .*timed-out" || fail "timeout never fired"
ticks=$(k logs "$id" | wc -l)
echo "timed out after $ticks one-second ticks of a 20s limit, with ${freeze}s stopped"
[ "$ticks" -ge 18 ] || fail "stopped time counted against the timeout"
[ "$ticks" -le 26 ] || fail "timeout ran long: $ticks ticks"
echo PASS
