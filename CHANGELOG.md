# Changelog

All notable changes to AXE are recorded here. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow the policy in [CONTRIBUTING.md](CONTRIBUTING.md#versioning).

## [Unreleased]

The first public release. Nothing has been tagged yet; this section lists what the first version will contain.

### Added

- `axe`, the engine library. It supervises processes with an optional PTY, keeps one output log per process addressed by byte offset, confines file access to a root directory, watches directories, applies resource limits, and detects suspend and restore. It has no network code and builds for Linux only.
- One reaper thread that collects every child, as PID 1 or as a child subreaper.
- Output replay from any retained byte offset, with lossless readers that apply backpressure and lossy readers that receive gap events. Retention is per process (`--retain`, `--max-retain`) and bounded globally (`--output-budget`, `--capture-budget`).
- Detached processes that outlive their clients, optional names, and idempotent starts with a request id.
- Suspend detection from the monotonic, boot and wall clocks, and timeouts that count only running time. `System.Configure` (`axectl resumed`) reports a restore where the clocks do not show it, and `System.Freeze` (`axectl freeze`) freezes every process tree through its cgroup.
- Path resolution one component at a time through held directory descriptors, so a symlink swapped in during a request cannot redirect it. Uploads appear only when they commit.
- Per-process cgroup v2 leaves when axed owns a delegated subtree: whole-tree kill, memory, CPU and task limits, OOM detection and freezing. Without cgroups, process groups and rlimits, with CPU limits and freezing refused.
- `axed`, the daemon. It serves the native `axe.v1` API (`Processes`, `Files`, `System`) and gRPC reflection on any number of `--listen` endpoints over TCP, Unix sockets, vsock and inherited descriptors, with bearer-token auth per listener.
- The Kubernetes Agent Sandbox adapter, on by default: sandboxd's `process.v1` and `watcher.v1` gRPC services and its REST API, with sandboxd's command line accepted unchanged. The official Go, Python and TypeScript SDKs run against it unmodified. [sandboxd compatibility](https://axe-engine.mintlify.site/reference/sandboxd-compatibility) lists every intended difference.
- The Agent Substrate adapter (`--agent-substrate`), serving `ateenv.v1alpha`, and `--on-sigterm=stay` for its eviction contract.
- `axectl`, the command-line client: `run`, `exec`, `attach`, `logs`, `ps`, `kill`, `wait`, `rm`, `watch`, `freeze`, `resumed` and `info`.
- A Dockerfile with two targets: a default image laid out like sandboxd's runtime image, and a `static` image holding the statically linked musl binaries.
- End-to-end suites (`tests/run.sh`) for the Agent Sandbox Go and Python SDKs, upstream's templates on kind, Agent Substrate's guest tests, gVisor with checkpoint and restore, and Firecracker with snapshot and restore.
- A benchmark against sandboxd (`bench/`) and documentation at [axe-engine.mintlify.site](https://axe-engine.mintlify.site).

[Unreleased]: https://github.com/vincent0426/axe/commits/main
