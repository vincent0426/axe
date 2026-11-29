# AXE

Lightweight, durable execution infrastructure for sandboxes.

AXE runs inside an already-isolated environment, such as a container, a gVisor or Kata pod, or a microVM. It manages what happens there: it launches processes with pipes or a PTY, keeps their output replayable after clients disconnect, reaps orphans as PID 1, applies limits, and confines file access to a root directory. Isolation stays the job of the runtime around it.

`axed` is a drop-in replacement for `sandboxd`, the runtime daemon of [Kubernetes Agent Sandbox](https://github.com/kubernetes-sigs/agent-sandbox). It takes the same flags, listens on the same ports and speaks the same wire protocol, so existing Go, Python and TypeScript SDKs work without changes. On top of that it adds detached sessions: processes that outlive the client that started them, with output you can replay from any byte offset.

## What you get over sandboxd

- **Processes survive disconnects.** `axe.v1.Sessions.Spawn` starts a process that keeps running when the client goes away. Any client can attach later, replay retained output from an offset, and detach again. `process.v1.Start` keeps sandboxd's behavior, where the stream owns the process.
- **Output is never silently lost.** Attached readers apply backpressure to the process. Readers that opt out of backpressure get an explicit gap event naming the bytes they missed.
- **Race-free path confinement.** Paths are resolved one component at a time against held directory descriptors, so swapping a directory for a symlink mid-request cannot redirect a write outside the root.
- **Crash-safe uploads.** Writes land in an unnamed temporary file that is linked into place on commit. Readers never see partial files and aborted uploads leave nothing behind.
- **Whole-tree limits and accounting.** With a delegated cgroup v2 subtree, every process gets its own cgroup for `cgroup.kill`, memory, CPU and task limits, and CPU and peak-memory accounting. Without one, AXE falls back to process groups and rlimits.
- **A bounded daemon.** Unary `Execute` caps buffered output, and idle processes hold no output buffers.

## Measured against sandboxd

[bench/RESULTS.md](bench/RESULTS.md) compares axed with upstream sandboxd, both as production builds in identical pinned containers. Each figure is the median of 7 alternating runs, and every result was verified:

| | axed | sandboxd |
| --- | --- | --- |
| Idle memory (RSS) | 3.15 MiB | 31.0 MiB |
| Memory per tracked process | 21.8 KiB | 69.4 KiB |
| Startup to healthy | 16.9 ms | 156 ms |
| Unary `Execute` p50 | 0.36 ms | 0.57 ms |
| Daemon CPU per `Execute` | 150 µs | 340 µs |
| Daemon CPU per GiB streamed | 0.65 s | 2.04 s |
| Binary size | 3.7 MB | 37.9 MB |

The upstream Go and Python SDKs pass their full conformance suites against axed unmodified (`conformance/`).

[docs/design.md](docs/design.md) explains these decisions and what AXE leaves out on purpose. [docs/compatibility.md](docs/compatibility.md) lists every intentional difference from sandboxd.

## Layout

- `crates/axe` is the embeddable engine library: supervisor, output log, reaper, confined filesystem, watcher, cgroups. It has no network code.
- `crates/axe-proto` holds the protocols. `proto/process` and `proto/watcher` are copied unchanged from agent-sandbox; `proto/axe/v1/axe.proto` is the session API.
- `crates/axed` is the daemon.
- `crates/axectl` is the CLI.

AXE targets Linux. On other systems, build and test inside the dev container with `scripts/dev`.

## Run it

Build the image, which holds static `axed` and `axectl` binaries on a scratch base:

```sh
docker build -t axe .
docker run --rm -p 8080:8080 -p 9090:9090 axe --root-dir /workspace
```

To add AXE to an existing image, copy the static binary and make it the entrypoint:

```dockerfile
COPY --from=axe /axed /usr/local/bin/axed
ENTRYPOINT ["/usr/local/bin/axed"]
```

Then drive it with `axectl`:

```sh
axectl run -l job=build -- make -j8      # prints the process id, e.g. 1
axectl logs -f 1                         # replay and follow; Ctrl-C leaves it running
axectl attach --from 4096 1              # resume from a byte offset
axectl run -t -a -- bash                 # interactive shell; Ctrl-P Ctrl-Q detaches
axectl exec -- ls -la                    # tied to this client, like process.v1 Start
axectl ps -l job=build
axectl kill -s INT 1
axectl rm 1
```

`axectl` reads `AXE_ADDR` (default `http://127.0.0.1:9090`) and `AXE_TOKEN`.

## Configuration

Every sandboxd flag is accepted with the same meaning: `--listen-host`, `--grpc-port`, `--rest-port`, `--root-dir`, `--metadata-env-prefix`, `--shutdown-timeout`, `--stream-chunk-size`, the `--execute-*` limit flags, `--auth-token-sha256` and `--auth-token-file`. AXE adds these:

| Flag | Default | Meaning |
| --- | --- | --- |
| `--cgroups` | `auto` | `auto` uses cgroups when axed owns a writable cgroup v2 subtree, `off` never does, `required` refuses to start without them. |
| `--retain-bytes` | `1048576` | Output retained per process when the client does not choose. |
| `--max-retain-bytes` | `67108864` | Largest retention a client may request. |
| `--max-finished` | `256` | Finished detached processes kept for reattach before the oldest is forgotten. |
| `--output-budget-bytes` | `268435456` | Ceiling on output retained across all processes. A spawn evicts the oldest finished records to fit and fails with `RESOURCE_EXHAUSTED` when running processes fill it. |
| `--max-processes` | `1024` | Most processes tracked at once, running or finished. |
| `--log-format` | `json` | `json` or `text`. Set the level with `AXE_LOG`, for example `AXE_LOG=debug`. |

## Security model

axed binds `0.0.0.0` by default, like sandboxd, and does not terminate TLS. Restrict access with NetworkPolicy, a service mesh or `--listen-host=127.0.0.1`, and set a bearer token with `--auth-token-file`. The token is required on every call except `GET /v1/health`; axed holds only its SHA-256 digest. Code inside the sandbox can reach `/v1/metadata`, so it exposes only `SANDBOX_`-prefixed variables and drops names that look like credentials.

## Development

```sh
scripts/dev cargo test --workspace     # Linux container via Docker
conformance/run-go.sh                  # upstream Go SDK against a live axed
conformance/run-python.sh              # upstream Python SDK against a live axed
bench/run.sh                           # comparative benchmark against sandboxd
```

## License

Apache License 2.0. `proto/process` and `proto/watcher` are copyright The Kubernetes Authors under the same license.
