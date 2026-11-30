#!/usr/bin/env bash
# Boots a Firecracker microVM with axed as its PID 1, drives it from the host
# over vsock, then snapshots, stops and restores the VM and checks that a
# detached process, its output, and running-time timeouts survive.
#
# Needs a Linux host with read-write /dev/kvm, Docker, curl, python3 and
# mkfs.ext4. Exits non-zero on any failure and prints the guest console.
#
# Env: FIRECRACKER_VERSION, GUEST_KERNEL (a key under Firecracker's CI bucket;
# defaults and digests in tests/pins.sh), FREEZE_SECONDS (default 15),
# AXE_ALLOW_UNPINNED=1 to use a version override without a pinned digest.
set -euo pipefail
shopt -s inherit_errexit
repo="$(cd "$(dirname "$0")/../.." && pwd)"
# shellcheck source=tests/lib/upstream.sh
. "$repo/tests/lib/upstream.sh"
# shellcheck source=tests/lib/checks.sh
. "$repo/tests/lib/checks.sh"
freeze="${FREEZE_SECONDS:-15}"
arch="$(uname -m)"
cache="$repo/tests/.cache/firecracker"
work="$(mktemp -d "${TMPDIR:-/tmp}/axe-fc.XXXXXX")"
mkdir -p "$cache"

if [ ! -r /dev/kvm ] || [ ! -w /dev/kvm ]; then echo "needs read-write /dev/kvm" >&2; exit 2; fi

version="${FIRECRACKER_VERSION:-$FIRECRACKER_VERSION_PINNED}"
fc="$cache/firecracker-$version-$arch"
if [ ! -x "$fc" ]; then
  pin="FIRECRACKER_SHA256_$arch"
  digest="$(pinned_digest "Firecracker" "$version" "$FIRECRACKER_VERSION_PINNED" "${!pin:-}")"
  fetch_verified "https://github.com/firecracker-microvm/firecracker/releases/download/$version/firecracker-$version-$arch.tgz" \
    "$work/firecracker.tgz" "${digest:+sha256:$digest}"
  tar -xzf "$work/firecracker.tgz" -C "$work"
  mv "$work/release-$version-$arch/firecracker-$version-$arch" "$fc.part"
  mv "$fc.part" "$fc"
fi
# Firecracker's CI kernels lag its releases; any 6.1 guest boots on newer VMMs.
pinned_key="${GUEST_KERNEL_PINNED//ARCH/$arch}"
key="${GUEST_KERNEL:-$pinned_key}"
kernel="$cache/$(basename "$(dirname "$(dirname "$key")")")-$(basename "$key")-$arch"
if [ ! -s "$kernel" ]; then
  pin="GUEST_KERNEL_SHA256_$arch"
  digest="$(pinned_digest "guest kernel" "$key" "$pinned_key" "${!pin:-}")"
  fetch_verified "https://s3.amazonaws.com/spec.ccfc.min/$key" "$kernel" "${digest:+sha256:$digest}"
fi

# Rootfs: static busybox, static axed, and an init that mounts the kernel
# filesystems and execs axed so it runs as PID 1.
docker build -q --target static -t axe-firecracker:test "$repo" >/dev/null
root="$work/rootfs"; mkdir -p "$root"
cid=$(docker create busybox:1.37.0-musl); docker export "$cid" | tar -x -C "$root"; docker rm "$cid" >/dev/null
cid=$(docker create axe-firecracker:test); mkdir -p "$root/usr/local/bin"
docker cp "$cid:/axed" "$root/usr/local/bin/"; docker cp "$cid:/axectl" "$root/usr/local/bin/"; docker rm "$cid" >/dev/null
mkdir -p "$root"/{proc,sys,dev,tmp,workspace}
cat > "$root/init" <<'EOF'
#!/bin/sh
mount -t proc proc /proc
mount -t sysfs sys /sys
mountpoint -q /dev || mount -t devtmpfs dev /dev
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
on_fail() { echo "--- guest console ---"; tail -50 "$work/console.log"; }
cleanup() { pkill -P $$ 2>/dev/null || true; rm -rf "$work"; }
trap cleanup EXIT

echo "firecracker $version, kernel $key"
boot "$work/api"
api "$work/api" PUT boot-source "{\"kernel_image_path\":\"$kernel\",\"boot_args\":\"console=ttyS0 reboot=k panic=1 pci=off init=/init\"}"
api "$work/api" PUT drives/rootfs "{\"drive_id\":\"rootfs\",\"path_on_host\":\"$work/rootfs.ext4\",\"is_root_device\":true,\"is_read_only\":false}"
api "$work/api" PUT machine-config '{"vcpu_count":2,"mem_size_mib":512}'
api "$work/api" PUT vsock "{\"guest_cid\":3,\"uds_path\":\"$work/vsock\"}"
api "$work/api" PUT actions '{"action_type":"InstanceStart"}'
python3 "$repo/tests/firecracker/vsock_proxy.py" "$work/axe.sock" "$work/vsock" 1024 &
up
k info

echo "==> processes, PTYs, limits and tree kill inside the microVM"
[ "$(info_field pid1)" = true ] || fail "axed is not PID 1"
echo "guest cgroup controllers: $(k exec -- cat /sys/fs/cgroup/cgroup.subtree_control)"
cg="$(info_field cgroup)"
if [ -z "$cg" ] || [ "$cg" = - ]; then fail "axed did not take the guest's cgroup v2 hierarchy"; fi
check_output_replay
check_pty
id=$(k run --memory 33554432 -- sh -c 'x=$(yes | head -c 200000000); echo survived')
k wait "$id" >/dev/null || true
state_is "$id" oom-killed || fail "memory limit not enforced: $(grep "^$id" <<<"$(k ps)")"
echo "ok: memory limit enforced"
check_tree_kill

echo "==> snapshot, ${freeze}s stopped, restore"
snapshot_start
api "$work/api" PATCH vm '{"state":"Paused"}'
api "$work/api" PUT snapshot/create "{\"snapshot_type\":\"Full\",\"snapshot_path\":\"$work/snap\",\"mem_file_path\":\"$work/mem\"}"
pkill -f -- "--api-sock $work/api\$"
sleep "$freeze"
boot "$work/api2"
api "$work/api2" PUT snapshot/load "{\"snapshot_path\":\"$work/snap\",\"mem_backend\":{\"backend_type\":\"File\",\"backend_path\":\"$work/mem\"},\"resume_vm\":true}"
up
# Firecracker freezes the guest's clocks, so nothing reveals the resume until
# the host reports it.
resumed=$(k resumed)
echo "after axectl resumed: $resumed"
[ "$(echo "$resumed" | awk '{print $2}' | tr -d ,)" -ge 1 ] || fail "resume not recorded"
snapshot_verify "$freeze"
echo PASS
