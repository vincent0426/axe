# AXE design

This document explains why AXE is built the way it is. It records the research behind the scope, the decisions that shape the code, and the alternatives that lost.

## What problem AXE solves

A sandbox runtime such as gVisor, Kata or Firecracker isolates a workload. Something inside the sandbox still has to run commands, stream their output, and move files in and out for the agent or orchestrator outside. In the Kubernetes Agent Sandbox project that component is `sandboxd` (`kubernetes-sigs/agent-sandbox`, `packages/sandboxd`), specified by KEP-539.2. E2B's `envd` plays the same role for E2B.

Reading the sandboxd source turned up the gaps AXE closes:

- **Process lifetime is tied to the RPC.** `ProcessService.Start` kills the process tree when the stream's context ends (`killProcessGroupOnContextDone` in `process.go`). A network blip or a client restart kills a long build or a dev server. Output is never stored, so a client that reconnects cannot see what it missed.
- **Path confinement is check-then-use.** `SanitizePath` resolves symlinks with `filepath.EvalSymlinks`, checks the prefix, and then opens the path again by name. A process in the sandbox can swap a directory for a symlink between the check and the open and redirect a write outside the root. That matters whenever the daemon runs with more privilege than the sandboxed code.
- **Unary `Execute` buffers without bound** unless the operator sets limits, so one `cat /dev/urandom` can take the daemon down.
- **Orphan reaping polls.** As PID 1, sandboxd scans `/proc` on `SIGCHLD` and every 10 seconds, and needs `/proc/<pid>/task/<tid>/children`.

AXE keeps sandboxd's wire protocol so existing SDKs work unchanged. It adds durable sessions through a separate service instead of changing what existing RPCs mean.

## Scope

AXE is three crates and two binaries:

- `axe` is the engine library. It has no network code. It supervises processes, keeps their output, confines filesystem access, watches directories, and applies limits.
- `axe-proto` holds the protocols: the Agent Sandbox `process.v1` and `watcher.v1` protos copied verbatim from upstream, and AXE's `axe.v1` session API.
- `axed` is the daemon and `axectl` is the CLI.

AXE deliberately leaves out several things:

- **No Jupyter kernel API.** KEP-539.2 lists stateful code interpretation for "full conformance", but sandboxd does not implement it either, and a kernel is a process AXE can already run.
- **No `Setup`/`Clean` reset API.** Resetting a filesystem needs overlay mounts and privileges that belong to the sandbox provider.
- **No restart durability.** Processes do not survive a axed restart. Inside a sandbox axed is usually PID 1, and when PID 1 exits the kernel kills the whole PID namespace, so per-process shims (the containerd model) would cost memory for a case that cannot occur. Durability here means surviving client disconnects, which is the failure that actually happens.
- **No TLS.** Like sandboxd, axed expects pod isolation, NetworkPolicy or a mesh in front of it, and offers bearer-token auth.

## Decisions

### Detached processes live beside the compatible API

`process.v1.Start` keeps sandboxd's contract: the stream owns the process. Changing that would surprise clients that rely on disconnect-to-kill for cleanup. Durable processes come from `axe.v1.Sessions.Spawn`, which returns an id. Process ids are shared across both services, so `process.v1.WriteStdin`, `SendSignal` and `ResizeTTY` work on detached processes too, and an SDK can adopt sessions one call at a time.

### One output log per process, addressed by byte offset

Each process has one log holding stdout and stderr interleaved in write order. Every byte has an absolute offset. A client that reconnects passes the offset after the last byte it saw and gets exactly the rest, or a gap event naming the range that was evicted. The log keeps the newest `retain_bytes` (default 1 MiB). Memory grows only with actual output, and pumps read into a per-thread scratch buffer, so an idle process holds no output buffer at all.

A reader is either lossless or lossy. A lossless reader pins the bytes it has not read: when the log is full, the writer waits, the pipe fills, and the process blocks on `write`. That is the backpressure a terminal gives, and `Start` and `Execute` use it so they never drop output. A lossy reader never slows the process and gets gap events instead. With no lossless readers attached, a detached process never blocks on output.

The alternative was a bounded channel per subscriber. It would duplicate every byte per reader and cannot replay history to a late reader.

### One thread owns `wait`

AXE reaps every child with `wait4(-1)` from a dedicated thread. As PID 1 it must collect orphans; otherwise it registers as a child subreaper so orphaned grandchildren come back to it. Mixing a global reaper with per-child waiting races, so nothing else waits. Spawning and reaping share a lock, which guarantees a child that exits instantly is never reaped before its exit channel exists. The thread blocks in `waitid(WNOWAIT)` instead of handling `SIGCHLD`, so the reaper works under any async runtime, and each child's `rusage` comes for free from `wait4`.

### Paths resolve one component at a time

`axe::fs::Root` walks each request path with `openat(O_PATH | O_NOFOLLOW)` against directory descriptors it already holds and expands symlinks itself. Absolute symlinks that point inside the root are followed, as in sandboxd, so behavior matches for well-behaved trees. Resolution can never leave the root, and nothing is reopened by name after the check, so a symlink swap cannot redirect an operation. `openat2(RESOLVE_BENEATH)` was the other candidate. It needs Linux 5.6 and rejects every absolute symlink, which would break `/workspace/a -> /workspace/b` links that sandboxd accepts.

Uploads go to an `O_TMPFILE` in the target directory and are linked into place on commit. A reader never sees a half-written file, an aborted upload leaves nothing behind, and a create-only write is a single `linkat` that fails with `EEXIST` if someone else won. Filesystems without `O_TMPFILE` fall back to a named temporary file.

### Cgroups when delegated, process groups otherwise

With a writable cgroup v2 subtree, axed moves itself into a `axed` leaf, enables the `cpu`, `memory` and `pids` controllers, and gives every process its own cgroup. That buys a kill that reaches every descendant (`cgroup.kill`), memory, CPU and task limits for the whole tree, and accounting that includes reparented grandchildren. Without delegation, AXE kills the process group plus every descendant it can find through `/proc`, and maps limits to rlimits. CPU limits need cgroups and are rejected otherwise. axed refuses to take over a cgroup shared with other processes unless it is PID 1, because moving someone else's processes would surprise them.

### Errors map once, at the edge

The engine returns typed errors (`NotFound`, `PermissionDenied`, `Conflict`, and others) and raw I/O errors with context. `axed` maps them to gRPC codes and to sandboxd's REST `{"code", "message"}` bodies in one place, `errors.rs`, including errno mapping such as `ENOSPC` to 507.
