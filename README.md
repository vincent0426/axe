# AXE

AXE, the Agent Execution Engine, is a portable, embeddable execution primitive for agent infrastructure. It starts processes and keeps them running, streams and replays their output, gives them terminals, moves and watches files, and bounds what all of it costs.

Every agent platform rebuilds this layer: E2B's `envd`, the Kata agent, microsandbox's `agentd`, OpenSandbox's `execd`, Kubernetes Agent Sandbox's `sandboxd`, Agent Substrate's guest. Each gets different parts of it wrong. AXE is that layer built once, for other projects to adopt instead of reinventing.

- **The engine is a library.** `crates/axe` has no network, protocol, provider or orchestrator in it. Link it into a host agent, a sandbox guest, a CI runner or a test harness.
- **The daemon is one way to deploy it.** `axed` wraps the engine with a native gRPC API and thin adapters for other projects' protocols, served over TCP, Unix sockets, vsock or inherited descriptors. Run it as a microVM's PID 1, as a container sidecar, or on a host.
- **It interoperates rather than replaces.** `axed` is a drop-in for sandboxd and for Agent Substrate's guest, and their upstream clients pass unmodified. Adding another protocol means writing an adapter, not a new runtime.

AXE does not provision, isolate, schedule or orchestrate. Whatever does those jobs, a container runtime, gVisor, Firecracker, Kata or a plain host, stays in charge of them.

## What it does

- **Processes outlive their clients.** A process started through AXE keeps running when the client disconnects, which on snapshot-based platforms happens on every suspend. Its output stays in a bounded log addressed by byte offset, so a client reattaches and continues from the last byte it saw, or learns exactly which bytes were evicted.
- **Output is never silently lost.** Attached readers apply backpressure to the process; readers that opt out get explicit gap events. None of the surveyed agents offer both bounded replay and lossless backpressure.
- **Retries are safe.** Process ids are opaque and never reused. A start retried with the same request id returns the first process, and a stdin write that names its offset is acknowledged, not repeated, when retried.
- **Checkpoint/restore is a normal event.** AXE detects resumes from clock behavior, counts them in a generation number, and measures timeouts in running time, so a sandbox that sleeps for an hour does not wake up to kill its jobs. It can freeze every process tree as a quiesce point and take clock and entropy updates after a restore.
- **Files are confined without races.** Paths resolve one component at a time against held directory descriptors, so a symlink swapped in by sandboxed code cannot redirect an operation outside the root. Uploads are invisible until committed, and an interrupted upload leaves nothing behind.
- **Resources are bounded.** Output memory has a global budget and the process table a cap. With a delegated cgroup v2 subtree every process tree gets its own cgroup for `cgroup.kill`, hard memory, CPU and task limits, OOM detection and accounting; without one AXE falls back to process groups and rlimits.
- **It speaks your transport.** One daemon serves the same API over TCP, Unix sockets, vsock and inherited descriptors at once, each with its own authentication policy.

## Measured

Against upstream sandboxd, both as static production builds in one pinned container image, on a GitHub Actions runner (x86_64, 2 vCPUs: one for the daemon, one for the load generator; run 46307028683). Each figure is the median of 5 alternating runs; every run had zero errors and verified output, and every row below except REST GET separates the two daemons in all 5 runs (exact Mann-Whitney p = 0.008). Runners vary in hardware between jobs, so compare the columns, not these numbers with another run ([bench/RESULTS.md](bench/RESULTS.md)):

| | axed | sandboxd |
| --- | --- | --- |
| Idle memory (RSS) | 4.6 MiB | 30.0 MiB |
| Memory per tracked process | 16.6 KiB | 50.7 KiB |
| Threads with 100 running processes | 4 | 105 |
| Startup to healthy | 4.2 ms | 15.6 ms |
| Unary `Execute` p50 / p99 | 0.61 / 0.81 ms | 0.68 / 2.13 ms |
| Daemon CPU per `Execute` | 180 µs | 290 µs |
| `Execute` throughput, 16 concurrent clients | 2,005/s | 1,627/s |
| Output streaming, 1 / 4 parallel streams | 323 / 821 MB/s | 252 / 330 MB/s |
| Daemon CPU per GiB streamed | 1.6 s | 2.9 s |
| REST GET of 64 MiB | 10.2 ms | 10.4 ms (tie, p = 0.55) |
| REST PUT of 64 MiB | 55.4 ms | 46.1 ms |
| Binary size | 6.1 MB | 40.5 MB |

Downloads go out with `sendfile`, as Go's do, so file reads tie. The upload row predates a fix: in run 46315448911 a 64 MiB upload took 58.0 ms on axed against 63.9 ms on sandboxd (p = 0.10) with less daemon CPU, after a profile found axed's upload path making hyper allocate a fresh buffer for every read ([bench/RESULTS.md](bench/RESULTS.md)).

## Where it runs

| Platform | Status | Evidence |
| --- | --- | --- |
| Linux containers (runc) | Tested | Unit, integration and SDK conformance suites |
| gVisor | Tested, including checkpoint/restore | `portability/gvisor.sh`, `portability/gvisor-checkpoint.sh` |
| Firecracker | Tested as the microVM's PID 1 over vsock, including snapshot/restore | `portability/firecracker.sh` (in CI) |
| Kata Containers | Not yet run; uses the same vsock transport | `crates/axed/tests/daemon.rs` |
| Kubernetes Agent Sandbox | Drop-in for sandboxd: upstream's templates run on kind with only the image swapped, and the upstream Go, Python and TypeScript SDKs pass unmodified | `conformance/kind/run.sh`, `conformance/run-go.sh`, `conformance/run-python.sh` |
| Agent Substrate | Drop-in guest (`--agent-substrate`); Substrate's own guest tests pass | `conformance/run-substrate.sh` |

[docs/portability.md](docs/portability.md) covers each platform in detail, including Agent Substrate.

## Layout

- `crates/axe` is the engine: supervisor, output log, reaper, lifecycle, confined filesystem, watcher, cgroups. It knows nothing about networks or protocols, and can be embedded directly.
- `crates/axe-proto` holds the protocols: `proto/axe/v1` is AXE's native API, and `proto/process` and `proto/watcher` are the Agent Sandbox protos, copied unchanged.
- `crates/axed` is the daemon. `native/` serves `axe.v1`; `adapters/` holds thin translations of other projects' protocols onto the engine: the Kubernetes Agent Sandbox API (sandboxd) and Agent Substrate's guest API (`ateenv.v1alpha`).
- `crates/axectl` is the CLI.

AXE targets Linux. On other systems, build and test inside the dev container with `scripts/dev`.

## The native API

`axe.v1` has three gRPC services; see [proto/axe/v1/axe.proto](proto/axe/v1/axe.proto).

- `Processes`: Start, Run, Exec, Attach, Wait, Get, List, WriteInput, StreamInput, Signal, Resize, Remove.
- `Files`: Stat, List, MakeDir, Move, Copy, Remove, Read, Write, Watch.
- `System`: Health, Info, Configure, Freeze.

## Run it

The default image is sandboxd's runtime image with axed in its place: the same Debian base, user 1000, `/workspace`, ports 8080 and 9090, and `/usr/local/bin/sandboxd` (a link to axed). Swap it into an Agent Sandbox template and change nothing else.

```sh
docker build -t axe .
docker run --rm -p 8080:8080 -p 9090:9090 axe
```

The `static` target holds only the static `axed` and `axectl` binaries, small enough to copy into any image:

```sh
docker build --target static -t axe:static .
```

```dockerfile
COPY --from=axe:static /axed /usr/local/bin/axed
ENTRYPOINT ["/usr/local/bin/axed", "--listen", "vsock://any:1024?auth=none"]
```

Then drive it with `axectl`:

```sh
axectl run --name build -l job=ci -- make -j8   # prints the process id
axectl logs -f build                            # replay and follow; Ctrl-C leaves it running
axectl attach --from 4096 build                 # resume from a byte offset
axectl run -t -a -- bash                        # interactive shell; Ctrl-P Ctrl-Q detaches
axectl exec -- ls -la                           # tied to this client
axectl wait build                               # exits with the process's status
axectl ps -l job=ci
axectl watch -r src
axectl freeze                                   # quiesce before a snapshot; --thaw after
axectl resumed                                  # after a restore: host wall time, entropy, new generation
axectl info
```

`axectl` reads `AXE_ADDR` (default `http://127.0.0.1:9090`; also `unix:///path` and `vsock://cid:port`) and `AXE_TOKEN`.

## Configuration

| Flag | Default | Meaning |
| --- | --- | --- |
| `--listen` | `tcp://LISTEN_HOST:GRPC_PORT` | Native API endpoint: `tcp://host:port`, `unix:///path`, `vsock://cid:port` (`any` for the cid) or `fd://N`. Append `?auth=none` to skip the token on a non-TCP channel that is itself the trust boundary. Repeatable. |
| `--root-dir` | `/workspace` | Directory that file operations and working directories are confined to. |
| `--auth-token-file`, `--auth-token-sha256` | none | Bearer token required on every call. axed holds only its SHA-256 digest. |
| `--cgroups` | `auto` | `auto` uses cgroups when axed owns a writable cgroup v2 subtree, `off` never does, `required` refuses to start without them. |
| `--retain-bytes` | `1048576` | Output retained per process when the client does not choose. |
| `--max-retain-bytes` | `67108864` | Largest retention a client may request. |
| `--output-budget-bytes` | `268435456` | Ceiling on output retained across all processes. A start evicts the oldest finished records to fit and fails with `RESOURCE_EXHAUSTED` when running processes fill it. |
| `--max-processes` | `1024` | Most processes tracked at once, running or finished. |
| `--max-finished` | `256` | Finished processes kept for reattach before the oldest is forgotten. |
| `--on-sigterm` | `shutdown` | `stay` keeps running and reports `eviction_pending`, so the platform can suspend the sandbox instead of losing it. SIGINT always shuts down. |
| `--agent-sandbox` | `true` | Serve the Kubernetes Agent Sandbox API: its gRPC services on every listener and its REST API on `--rest-port`. |
| `--agent-substrate` | `false` | Serve Agent Substrate's guest API (`ateenv.v1alpha`) on every listener. |
| `--log-format` | `json` | `json` or `text`. Set the level with `AXE_LOG`. |

With `--agent-sandbox`, every sandboxd flag is accepted with the same meaning (`--grpc-port`, `--rest-port`, `--listen-host`, `--metadata-env-prefix`, `--shutdown-timeout`, `--stream-chunk-size`, the `--execute-*` limits). [docs/compatibility.md](docs/compatibility.md) lists every intentional difference from sandboxd.

## Security model

AXE is not an isolation boundary; the sandbox around it is. Within that boundary it assumes the code it runs is untrusted. Path resolution cannot be redirected outside the root, and resource use is bounded. TCP listeners always require the bearer token when one is configured. axed does not terminate TLS, so put it behind pod isolation, NetworkPolicy or a mesh, or use vsock or a Unix socket. With the Agent Sandbox adapter, sandboxed code can read `/v1/metadata`, so it exposes only `SANDBOX_`-prefixed variables and drops names that look like credentials.

## Development

```sh
scripts/dev cargo test --workspace     # Linux container via Docker
conformance/run-go.sh                  # upstream Agent Sandbox Go SDK against axed
conformance/run-python.sh              # upstream Agent Sandbox Python SDK against axed
conformance/run-substrate.sh           # Agent Substrate's guest tests against axed
portability/gvisor.sh                  # engine and daemon under gVisor
portability/gvisor-checkpoint.sh       # gVisor checkpoint/restore end to end
portability/firecracker.sh             # Firecracker microVM with axed as PID 1, snapshot/restore (needs KVM)
scripts/dev cargo test -p axed --test stress -- --ignored --test-threads=1   # fault and load scenarios
bench/run.sh                           # comparative benchmark against sandboxd
```

`.github/workflows/ci.yml` runs all of these except the benchmark, and `bench.yml` runs the benchmark. Both run only when triggered by hand (`gh workflow run ci`, or the Actions tab). GitHub's Linux runners expose `/dev/kvm`, which the Firecracker test needs. Shared runners are noisy, so trust the benchmark's axed-to-sandboxd ratios and its memory and CPU figures there, not absolute latency.

[docs/design.md](docs/design.md) explains the design and what AXE leaves out on purpose.

## License

Apache License 2.0. `proto/process` and `proto/watcher` are copyright The Kubernetes Authors, and `proto/ateenv` is copyright Google LLC, under the same license.
