# Changelog

All notable changes to AXE are recorded here. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow the policy in [CONTRIBUTING.md](CONTRIBUTING.md#versioning).

## [Unreleased]

### Added

- `--shutdown-grace` sets how long processes get to exit after `SIGTERM` when axed shuts down, which was fixed at 2 seconds. Processes that need longer to stop cleanly, such as a database flushing to disk, no longer get killed partway through.
- Waiting for a process can end as soon as it is ready, instead of only at its exit: when something listens on a TCP port, or when its output contains some text. MCP `run` and `read_output` take `ready_port` and `ready_output`, the native `Wait` takes `ready_port` and `ready_output`, and `axectl wait` takes `--port` and `--output`. An agent that starts a dev server gets control back once the server is up, instead of after the whole `wait_seconds`.
- MCP `run` takes `terminal`, to run a command on a terminal instead of pipes, for programs that need one. `send_input` of Ctrl-C then interrupts the command's foreground job.
- MCP `read_output` takes `tail`, to return the last bytes of a process's output in one call instead of paging from the start.
- Native `Run`, `Attach` and `Watch` take `heartbeat_interval`, to receive an empty `heartbeat` event whenever the stream has been quiet that long, so proxies that cut idle streams after about a minute keep a silent build or a quiet watch open. Unset sends none; the shortest interval is 1 second.
- `Files.ReadArchive` streams a directory as a tar archive, so a client can download a whole tree in one call instead of file by file. Symlinks are stored as links and never followed, and a failure partway ends the stream with an error status rather than a short archive that looks complete. The engine exposes the same as `Root::archive_tar`. See [Download a directory](https://axe-engine.mintlify.site/files/transfer#download-a-directory).

### Changed

- MCP `run` returns the start and the end of output larger than `max_bytes`, half each, with a line naming the bytes left out between them. It returned only the start, so an agent lost the error a failing build prints last.
- MCP `run` runs commands with `bash -c` when the sandbox has `/bin/bash`, and with `/bin/sh -c` otherwise. Agents write bash syntax such as `[[ ]]`, which failed where `/bin/sh` is dash, as on Debian and Ubuntu images.
- MCP `list_processes` shows the first 200 bytes of each command argument, so commands that carried whole scripts no longer fill the agent's context.
- MCP `send_input` fails while the process has not read the input an earlier call left writing in the background, instead of queuing another write, so a process that never reads cannot make axed hold any amount of input.
- `axectl run --timeout` takes Go duration syntax, the same as axed's flags: `1h30m` rather than `1h 30m`. Durations in axed's error messages and `axectl` output print the same way.
- axed and axectl no longer depend on `humantime`, which RustSec lists as unmaintained (RUSTSEC-2026-0542).

### Fixed

- A background job that kept a process's output open, such as `npm run dev &` in MCP `run`, was killed by `SIGPIPE` the next time it printed after the drain grace (5 seconds) ended, because axed closed the pipe. axed now keeps reading the pipe and drops what the job prints.
- A process run as another user, with `--default-user` or a request's `user`, kept axed's `HOME`, `USER` and `LOGNAME`, so tools put their caches and settings in root's home, or failed to write there. A user with an `/etc/passwd` entry now gets the entry's home directory and its name, as a login would, unless the request sets them. In the engine, `axe::User` carries the entry as `account` and is no longer `Copy`.
- A process run as another user got no supplementary groups, so a user that `/etc/group` puts in a group, such as `docker` or `video`, could not use what that group grants. It now gets the groups `/etc/group` lists it in, as `initgroups` gives a login; a user in more than 4096 groups fails to resolve. A uid with no `/etc/passwd` entry, or a `uid:gid`, still gets none.
- With `--default-user`, files and directories created through the file APIs, on every protocol, belonged to axed's user, usually root, so the processes running as the default user could not change or delete what a client had uploaded. They now belong to the default user. A replaced file gets the default user as well; writing into an existing file keeps its owner. Without `CAP_CHOWN`, files stay axed's and the write still succeeds. In the engine, `Root::owned_by` sets the owner.
- A process that read from `/dev/tty` hung, stopped by `SIGTTIN`, when axed had a controlling terminal, as under `docker run -t`. Processes without a terminal now get a session of their own, so opening `/dev/tty` fails instead.
- Processes inherited the signals axed ignored, such as `SIGQUIT` when axed was started in the background by a shell, so sending them did nothing. Every signal now starts at its default.
- Starting a process when the sandbox was out of processes, memory, descriptors or pseudo-terminals failed with `INTERNAL`, as if axed were broken, and running out of pseudo-terminals read as a full disk. These now fail with `RESOURCE_EXHAUSTED`, and so do file operations that run out of descriptors or memory (503 on REST). A command whose arguments and environment are over the kernel's limit fails with `INVALID_ARGUMENT`.
- axed aborted when a filesystem request came while the sandbox was at its process limit, for example during a fork bomb, with no thread left in its blocking pool: the async runtime panics when the system refuses the thread it needs. axed now starts the pool with a thread and keeps every thread it starts, at most 64, even across a pause of the sandbox, so the request runs on one instead, and starting a process fails with `Resource temporarily unavailable` until processes exit.
- Starting a program could fail with `ETXTBSY` ("text file busy") right after the program was written, when another process was being started at the same moment: the new child briefly holds a copy of the descriptor that wrote the file. The engine now retries the start for up to 127 ms while the program is open for writing.
- Duration flags such as `--default-timeout` lost up to a nanosecond on long values with a fraction, from adding in floating point. They now parse in whole nanoseconds, as Go does.

## [0.2.0] - 2026-12-01

Compatible with agent-sandbox commit [`36756fe`](https://github.com/kubernetes-sigs/agent-sandbox/commit/36756fec635f943e578436665c225c748f4de0c1) and Agent Substrate env commit [`28041b5`](https://github.com/agent-substrate/env/commit/28041b5fc1946acf6b532ab2e4030dcd0ac7f478), the versions its end-to-end suites test against.

### Added

- `--mcp-listen`: serves the Model Context Protocol at `/mcp`, so agents can run commands, follow their output, send input, signal processes, and read, write and list files through MCP tools. Off unless given. It takes the same endpoints and per-listener auth as `--listen`, and serves both the 2026-07-28 protocol and the `initialize` handshake of the 2025 revisions. See [Agents over MCP](https://axe-engine.mintlify.site/deploy/mcp).

## [0.1.0] - 2026-12-01

The first public release. It is compatible with agent-sandbox commit [`36756fe`](https://github.com/kubernetes-sigs/agent-sandbox/commit/36756fec635f943e578436665c225c748f4de0c1) and Agent Substrate env commit [`28041b5`](https://github.com/agent-substrate/env/commit/28041b5fc1946acf6b532ab2e4030dcd0ac7f478), the versions its end-to-end suites test against.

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
- Exit reasons (exited, signaled, timed out, OOM-killed, killed, owner gone, shutdown) in the engine's `Exit` and in `axe.v1`, and resource usage for running processes, read on request from the cgroup or, without one, from `/proc` for the leader.
- Protection for axed as PID 1: children raise their own `oom_score_adj` (`--child-oom-score-adj`), axed lowers its own when it may and reserves `memory.min` in its cgroup, and `--default-user` runs processes unprivileged when a request names no user.
- Daemon-wide default limits and ceilings, all off by default: `--default-timeout`, `--default-memory`, `--default-max-tasks`, `--max-timeout`, `--max-memory`.
- `--auth-token-file` reloads on change and on `SIGHUP`, accepting the previous token for 60 seconds.
- `grpc.health.v1` on every listener, `GET /readyz` on the REST port, and `System.Info` features, adapters and policies.
- `axe.v1`: idempotent `Exec` with a `request_id`, request id reuse with a different request refused, `google.rpc.ErrorInfo` reasons on the errors clients branch on, `GetRequest` and `WaitRequest`, `ProcessRef.instance_id`, starts refused while frozen, and `thaw` in `Configure`.
- `axectl`, the command-line client: `run`, `exec`, `attach`, `logs`, `ps`, `kill`, `wait`, `rm`, `watch`, `freeze`, `resumed` and `info`.
- A Dockerfile with two targets: a default image laid out like sandboxd's runtime image, and a `static` image holding the statically linked musl binaries.
- End-to-end suites (`tests/run.sh`) for the Agent Sandbox Go and Python SDKs, upstream's templates on kind, Agent Substrate's guest tests, gVisor with checkpoint and restore, and Firecracker with snapshot and restore.
- Documentation at [axe-engine.mintlify.site](https://axe-engine.mintlify.site), with benchmark results against sandboxd.

[Unreleased]: https://github.com/vincent0426/axe/compare/v0.2.0...HEAD
[0.2.0]: https://github.com/vincent0426/axe/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/vincent0426/axe/releases/tag/v0.1.0
