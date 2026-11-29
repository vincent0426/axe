# AXE

**AXE, the Agent Execution Engine, runs and supervises processes and files inside agent sandboxes.** It starts processes and keeps them running, streams and replays their output, gives them terminals, moves and watches files, and bounds what all of it costs.

Every agent platform ships its own version of this layer: E2B's `envd`, the Kata agent, Kubernetes Agent Sandbox's `sandboxd`, Agent Substrate's guest. AXE is one implementation that any of them can adopt. It does not provision, isolate or schedule sandboxes; it runs inside whatever does.

## Highlights

- **Drop-in for sandboxd.** Swap the image in an Agent Sandbox template and change nothing else. The upstream Go, Python and TypeScript SDKs pass unmodified.
- **Small.** 4.6 MiB of memory at idle against sandboxd's 30 MiB, and 17 KiB per tracked process against 49 KiB.
- **Processes outlive their clients.** Output is kept in a bounded log addressed by byte offset, so a client that reconnects, for example after a snapshot restore, continues from the last byte it saw.
- **Snapshot-aware.** Resumes are detected, and timeouts count running time, so a sandbox suspended for an hour does not wake up to kill its jobs.
- **Safe with untrusted code.** Paths cannot be redirected outside the root, uploads are invisible until complete, and memory, processes and connections are all bounded.
- **One engine, many deployments.** `crates/axe` is a library with no network code. `axed` serves it over TCP, Unix sockets, vsock or inherited descriptors.

## Quick start

Replace sandboxd: build the image and use it wherever a template names sandboxd's.

```sh
docker build -t axe .
docker run --rm -p 8080:8080 -p 9090:9090 axe
```

The image matches sandboxd's (Debian base, user 1000, `/workspace`, ports 8080 and 9090, and `/usr/local/bin/sandboxd`), so both of upstream's deployment templates work unchanged.

Or copy the static binaries into any image, such as a microVM's root filesystem:

```dockerfile
COPY --from=axe:static /axed /axectl /usr/local/bin/
ENTRYPOINT ["/usr/local/bin/axed", "--listen", "vsock://any:1024?auth=none"]
```

Build that image with `docker build --target static -t axe:static .`, then drive the daemon with `axectl`:

```sh
axectl run --name build -- make -j8    # start detached
axectl logs -f build                   # replay and follow; Ctrl-C leaves it running
axectl run -t -a -- bash               # interactive shell
```

## Performance

Against upstream sandboxd on a GitHub Actions runner, both as static production builds, median of 5 alternating runs ([method and details](bench/RESULTS.md)):

| | axed | sandboxd |
| --- | --- | --- |
| Memory at idle | 4.6 MiB | 30.4 MiB |
| Memory per tracked process | 17.0 KiB | 49.1 KiB |
| Threads with 100 processes running | 5 | 105 |
| Startup | 2.8 ms | 11.5 ms |
| `Execute` latency, median / p99 | 0.41 / 0.60 ms | 0.56 / 1.43 ms |
| `Execute` throughput, 16 clients | 3,896/s | 3,293/s |
| Output streaming, 4 streams | 1,531 MB/s | 760 MB/s |
| 64 MiB download | 12.8 ms | 12.8 ms |
| 64 MiB upload | 39.7 ms | 28.8 ms |
| Binary size | 6.1 MB | 40.5 MB |

## Where it runs

| Platform | Status | Test |
| --- | --- | --- |
| Linux containers | Tested | `scripts/dev cargo test --workspace` |
| Kubernetes Agent Sandbox | Drop-in for sandboxd | `tests/run.sh kind`, `go`, `python` |
| Agent Substrate | Drop-in guest (`--agent-substrate`) | `tests/run.sh substrate` |
| gVisor | Tested, with checkpoint and restore | `tests/run.sh gvisor`, `gvisor-checkpoint` |
| Firecracker | Tested as PID 1 over vsock, with snapshot and restore | `tests/run.sh firecracker` |
| Kata Containers | TBD | |

[docs/portability.md](docs/portability.md) has the details for each platform.

## Documentation

- [Configuration](docs/configuration.md): flags, sizes and `axectl`.
- [Design](docs/design.md): how the engine works and what it leaves out on purpose.
- [Compatibility with sandboxd](docs/compatibility.md): every intentional difference.
- [Portability](docs/portability.md): what AXE needs from Linux, platform by platform.
- [Benchmark](bench/RESULTS.md): method, results and experiments.
- [Native API](proto/axe/v1/axe.proto): the `axe.v1` gRPC services.

## Security

AXE is not an isolation boundary; the sandbox around it is. Inside that boundary it treats the code it runs as untrusted. TCP listeners require the bearer token when one is configured. axed does not terminate TLS, so keep it behind pod isolation, a NetworkPolicy or a mesh, or use vsock or a Unix socket.

## Development

AXE targets Linux. `scripts/dev` runs any command in a Linux container, so it works from macOS too.

```sh
scripts/dev cargo test --workspace   # unit and integration tests
tests/run.sh <suite>                 # end-to-end suites; run without a suite to list them
bench/run.sh                         # benchmark against sandboxd
```

CI runs only when started by hand: `gh workflow run ci` for the tests, and `gh workflow run bench` for the benchmark.

## License

[Apache License 2.0](LICENSE). The protos under `proto/process` and `proto/watcher` are copyright The Kubernetes Authors, and `proto/ateenv` is copyright Google LLC, both under the same license.
