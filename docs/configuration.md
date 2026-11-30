---
title: "Configuration"
description: "Every axed flag, the sandboxd-compatible flags, and the axectl commands."
---

`axed --help` prints every flag. Sizes take a byte count or a binary unit (`64KiB`, `1MiB`, `2GiB`). Durations use Go's syntax (`500ms`, `1.5s`, `1h30m`), and `0` turns a limit off.

## axed

| Flag | Default | Meaning |
| --- | --- | --- |
| `--listen` | `tcp://LISTEN_HOST:GRPC_PORT` | Endpoint for AXE's native API: `tcp://host:port`, `unix:///path`, `vsock://cid:port` (`any` for the cid) or `fd://N`. Append `?auth=none` to skip the token on a non-TCP channel that is itself the trust boundary. Repeatable. |
| `--root-dir` | `/workspace` | Directory that file operations and working directories are confined to. Created if missing. |
| `--auth-token-file`, `--auth-token-sha256` | none | Bearer token required on every call except `GET /v1/health`. axed keeps only its SHA-256 digest. |
| `--cgroups` | `auto` | `auto` uses cgroups when axed owns a writable cgroup v2 subtree, `off` never does, `required` refuses to start without them. |
| `--retain` | `1MiB` | Output kept per process for replay, unless the client asks for more. |
| `--max-retain` | `64MiB` | Most output a client may ask to keep per process. |
| `--output-budget` | `256MiB` | Ceiling on output kept across all processes. A start evicts the oldest finished processes to fit, and fails with `RESOURCE_EXHAUSTED` when running processes fill it. |
| `--max-processes` | `1024` | Most processes tracked at once, running or finished. |
| `--max-finished` | `256` | Finished processes kept for reattach before the oldest is forgotten. |
| `--on-sigterm` | `shutdown` | `stay` keeps running and reports `eviction_pending`, so the platform can suspend the sandbox instead of losing it. SIGINT always shuts down. |
| `--agent-sandbox` | `true` | Serve the Kubernetes Agent Sandbox API: its gRPC services on every listener and its REST API on `--rest-port`. |
| `--agent-substrate` | `false` | Serve Agent Substrate's guest API (`ateenv.v1alpha`) on every listener. |
| `--log-format` | `json` | `json` or `text`. `AXE_LOG` sets the level with a tracing filter such as `debug`. |

## sandboxd's flags

With `--agent-sandbox`, axed takes sandboxd's command line as Go parses it, single-dash flags included.

| Flag | Default | Meaning |
| --- | --- | --- |
| `--listen-host` | `0.0.0.0` | Interface for the default listeners. |
| `--grpc-port` | `9090` | Port of the default gRPC listener. |
| `--rest-port` | `8080` | Port of the REST API. `0` lets the kernel pick. |
| `--metadata-env-prefix` | `SANDBOX_` | Only environment variables with this prefix appear on `GET /v1/metadata`. |
| `--shutdown-timeout` | `10s` | Bound on graceful shutdown. |
| `--http-idle-timeout` | `60s` | Close REST connections idle, stuck writing or stalled uploading for this long. |
| `--stream-chunk-size` | `0` (64KiB) | Largest output chunk read from a process at once. |
| `--execute-default-time-limit`, `--execute-max-time-limit` | `0` | Default and maximum time limit for `Execute`. |
| `--execute-default-stdout-limit-bytes`, `--execute-max-stdout-limit-bytes` | `0` | Default and maximum stdout captured by `Execute`. Sizes accept units. |
| `--execute-default-stderr-limit-bytes`, `--execute-max-stderr-limit-bytes` | `0` | The same for stderr. |
| `--zap-devel`, `--zap-encoder`, `--zap-log-level` | | Logging in controller-runtime's terms. `--zap-stacktrace-level` and `--zap-time-encoding` are accepted and ignored. |

[compatibility.md](compatibility.md) lists every place axed behaves differently from sandboxd.

## axectl

`axectl` talks to axed's gRPC port. It reads `AXE_ADDR` (default `127.0.0.1:9090`; also `unix:///path` and `vsock://cid:port`) and `AXE_TOKEN`, or the `--addr` and `--token` flags.

| Command | Does |
| --- | --- |
| `run [-t] [-a] [--name N] [-l K=V] -- CMD...` | Start a process that keeps running after the client exits. Prints its id. `-t` allocates a terminal, `-a` attaches. |
| `exec -- CMD...` | Run attached; the process stops if the client disconnects. |
| `attach [-i] [--from OFFSET] PROC` | Replay output, then follow it. `-i` forwards stdin. Ctrl-P Ctrl-Q detaches. |
| `logs [-f] [--from OFFSET] PROC` | Print retained output; `-f` follows it. |
| `ps [-l K=V]` | List processes with their status and bytes written. |
| `kill [-s SIGNAL] PROC` | Signal the process group; `TERM` by default. |
| `wait PROC` | Wait for the process and exit with its exit code. |
| `rm PROC` | Forget a finished process. |
| `watch [-r] DIR` | Stream file changes under a workspace directory. |
| `freeze [--thaw]` | Pause every process before a snapshot (needs cgroups). |
| `resumed` | After a snapshot restore: send the host's time and fresh entropy. |
| `info` | Daemon version, limits and capabilities. |

`PROC` is an id, or a name: the running process with that name, or after it exits, the most recent one. `axectl` exits with the process's exit code where there is one (128 plus the signal number for a process killed by a signal), 130 when interrupted, and 125 when `axectl` itself fails. [Getting started](getting-started.md#run-the-daemon) shows a full session.
