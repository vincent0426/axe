# Portability

AXE runs inside a sandbox it did not create. This page says, platform by platform, what AXE needs from the environment, what has been verified and how, and what is still unverified.

## What the engine needs from Linux

| Feature | Used for | Without it |
| --- | --- | --- |
| `waitid(WNOWAIT)`, `wait4` | The single reaper thread | Required |
| `PR_SET_CHILD_SUBREAPER` | Collecting orphans when not PID 1 | Orphans are reaped by whoever is PID 1 |
| `openat` with `O_PATH`, `O_NOFOLLOW` | Race-free path resolution | Required |
| `O_TMPFILE` and `linkat` through `/proc/self/fd` | Invisible, crash-safe uploads | Falls back to a named `.axe-tmp-*` file |
| `pidfd_open`, `pidfd_send_signal` | Signalling a leader without pid-reuse races | Falls back to `kill` |
| inotify | Directory watching | Watch calls fail; everything else works |
| PTYs (`/dev/ptmx`) | Terminal sessions | Terminal sessions fail |
| cgroup v2, delegated and writable | Whole-tree kill, hard limits, OOM detection, freeze | Process groups and rlimits; no CPU limits or freeze |
| `CLOCK_BOOTTIME` | Telling a resume from a late timer | Resumes that only move boot time go unnoticed |
| `AF_VSOCK` | The vsock listener | That listener fails to bind |

## Linux containers (runc, crun)

Verified by every test suite: the engine's unit and integration tests, the daemon tests, the Agent Sandbox Go and Python SDK conformance suites, and the benchmark. axed runs as PID 1 or under another init. With `--cgroups auto` it uses cgroups only when it owns its cgroup (PID 1, or alone in it), which in Kubernetes requires the container to get a writable, delegated cgroup v2 mount.

## gVisor

Verified with gVisor `release-20261123.2` on the systrap platform (no KVM needed):

- `portability/gvisor.sh` runs all of the engine's test binaries under `runsc` without code changes, then probes axed end to end: detach and offset replay, PTYs, running-time timeouts, atomic uploads, watching, path confinement, and tree kill without cgroups.
- `portability/gvisor-checkpoint.sh` runs axed as the sandbox's PID 1, starts a detached process with a 20 s timeout, checkpoints the sandbox, keeps it frozen for 15 s, and restores it. The process keeps running, replay from offset 0 is intact, axed records the resume (`generation` 1, gap about 15 s), and the timeout fires after 20 s of running time, not wall time.

gVisor exposes no delegated cgroup hierarchy, so axed runs without cgroups there; the platform enforces sandbox-wide limits.

## Firecracker

Verified with Firecracker v1.18.0 and its CI guest kernel 6.1.155 on a GitHub Actions runner (`portability/firecracker.sh`, run by `.github/workflows/ci.yml`). The test boots a busybox rootfs whose init mounts the kernel filesystems and execs axed as PID 1 on a vsock listener. The host reaches it through Firecracker's vsock Unix socket via `portability/vsock_proxy.py`, which performs the `CONNECT` handshake. Observed:

- axed is PID 1 and takes the guest's cgroup v2 hierarchy. That kernel offers the `memory` and `pids` controllers but not `cpu`, so memory limits are enforced (an over-limit process is reported `oom-killed`) and CPU limits are refused.
- Offset replay, PTYs and whole-tree kill work as in containers.
- After pause, snapshot, 15 s stopped and restore, the instance id is unchanged, the detached process keeps running with replay from offset 0 intact, and open client connections are replaced by new ones through the surviving listener.
- Firecracker freezes every guest clock across the snapshot, so clock sampling alone does not see the resume (generation stays 0), and running-time timeouts are right without help: a 20 s timeout fired after 20 one-second ticks. The guest's wall clock was 19 s behind; `axectl resumed` stepped it, added entropy and recorded the resume (generation 1).

A Firecracker platform should therefore call `System.Configure` (`axectl resumed`) after every restore.

## Kata Containers

Not yet verified. Kata guests reach their agent over vsock, the transport the Firecracker test exercises, and Kata on Cloud Hypervisor is the configuration Agent Substrate uses. Known differences from containers:

- Open vsock connections close when a VMM restores a snapshot, while listeners survive. Clients reattach by offset and retry starts with a request id, which is what the API is built for.
- A restored guest's clock may be frozen at snapshot time until something fixes it. `System.Configure` (`axectl resumed`) takes the host's wall time and steps the clock when it is off by more than 50 ms, and takes entropy for the kernel pool so snapshot clones stop sharing random state.
- With Cloud Hypervisor 53 or newer the guest's monotonic clock jumps forward by the downtime on restore. AXE detects the jump and excludes it from timeouts. That reasoning follows from the documented VMM behavior but has not been observed in a test.

## Kubernetes Agent Sandbox

axed with `--agent-sandbox` (the default) is a drop-in replacement for sandboxd: same flags, ports and wire formats. The upstream Go SDK (58 tests) and Python SDK (73 tests) pass unmodified against it, with and without a token (`conformance/`). [compatibility.md](compatibility.md) lists every intentional difference.

## Agent Substrate

Agent Substrate (github.com/agent-substrate/substrate) multiplexes many suspended actors onto few gVisor or Kata/Cloud Hypervisor workers. It snapshots whole sandboxes without calling into the guest, cancels every client stream before a snapshot, can fall back from a memory snapshot to cold-booting over the persisted disk, and expects the actor's main process not to exit on SIGTERM so it can be suspended instead. AXE's fit:

- Memory restores are transparent, and detached processes with offset replay are the model the platform assumes: clients reconnect and continue.
- A cold-boot fallback starts a new axed instance. `instance_id` changes and old process ids are unknown, so no client mistakes a new process for an old one.
- `--on-sigterm=stay` satisfies the eviction contract: axed keeps running and reports `eviction_pending` through `System.Health`.
- `--agent-substrate` serves Substrate's guest API, `ateenv.v1alpha`, so axed can replace `ate-env-guest`. Substrate's own guest tests pass against it (`conformance/run-substrate.sh`, 22 tests). Three tests that configure server-side policies axed does not have (a concurrency cap, a log size cap, a default timeout) are skipped.
- `ate-env-guest` serves its wakeup probe, `GET /readyz`, on its gRPC port. axed does not; point the template's wakeup probe at the Agent Sandbox adapter's `GET /v1/health` on `--rest-port` instead.

## CRIU

Not a target. CRIU does not checkpoint pidfds on older versions, and inotify and PTYs need care. None of the platforms surveyed snapshot sandboxes with CRIU.
