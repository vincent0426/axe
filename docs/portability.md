---
title: "Portability"
description: "What AXE needs from Linux, and how each platform was tested."
---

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

Covered by every suite: the engine and daemon tests, the upstream SDK suites, the kind test and the benchmark. axed runs as PID 1 or under another init. With `--cgroups auto` it uses cgroups only when it owns its cgroup (PID 1, or alone in it), which in Kubernetes means the container needs a writable, delegated cgroup v2 mount.

## gVisor

Tested with gVisor `release-20261123.2` on the systrap platform, no KVM needed.

- `tests/run.sh gvisor` runs the engine's test binaries under `runsc` unchanged, then probes axed end to end: detach and offset replay, PTYs, running-time timeouts, atomic uploads, watching, path confinement and tree kill without cgroups.
- `tests/run.sh gvisor-checkpoint` runs axed as PID 1, starts a detached process with a 20 s timeout, checkpoints the sandbox, keeps it frozen for 15 s and restores it. The process keeps running, replay from offset 0 is intact, axed records the resume (generation 1, gap about 15 s), and the timeout fires after 20 s of running time, not wall time.

gVisor offers no delegated cgroup hierarchy, so axed runs without cgroups there and the platform enforces sandbox-wide limits.

## Firecracker

Tested with Firecracker v1.18.0 and its CI guest kernel 6.1.155 on a GitHub Actions runner (`tests/run.sh firecracker`). The guest's init execs axed as PID 1 on a vsock listener, and the host reaches it through Firecracker's vsock Unix socket.

- axed takes the guest's cgroup v2 hierarchy. That kernel has the `memory` and `pids` controllers but not `cpu`, so memory limits are enforced (an over-limit process is reported `oom-killed`) and CPU limits are refused.
- Offset replay, PTYs and whole-tree kill work as in containers.
- After pause, snapshot, 15 s stopped and restore, the detached process keeps running with replay intact, and clients reconnect through the surviving listener.
- Firecracker freezes guest clocks across the snapshot, so timeouts stay right without help, but the guest's wall clock falls behind. Call `System.Configure` (`axectl resumed`) after every restore: it steps the clock, adds entropy and records the resume.

## Kata Containers

TBD: not tested yet. Kata guests reach their agent over vsock, the transport the Firecracker test covers.

## Kubernetes Agent Sandbox

axed is a drop-in replacement for sandboxd, with the same flags, ports, image layout and wire formats. `tests/run.sh kind` runs upstream's two example templates with only the image swapped, and the upstream Go, Python and TypeScript SDKs pass unmodified. [compatibility.md](compatibility.md) lists every intentional difference.

## Agent Substrate

Agent Substrate snapshots whole sandboxes without calling into the guest, cancels client streams before a snapshot, can cold-boot from the persisted disk instead of restoring memory, and expects the main process to survive SIGTERM so the actor can be suspended.

- Memory restores are transparent: clients reconnect and continue from an offset.
- A cold boot starts a new axed instance with a new `instance_id`, so no client mistakes a new process for an old one.
- `--on-sigterm=stay` keeps axed running on SIGTERM and reports `eviction_pending` through `System.Health`.
- `--agent-substrate` serves Substrate's guest API, `ateenv.v1alpha`, so axed can replace `ate-env-guest`. Substrate's own guest tests pass (`tests/run.sh substrate`, 22 tests); three that configure policies axed does not have are skipped.
- Point the template's wakeup probe at `GET /v1/health` on `--rest-port`; axed does not serve `ate-env-guest`'s `GET /readyz`.
