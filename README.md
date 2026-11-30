<div align="center">

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/axe-logo-dark.png">
  <img alt="AXE" src="docs/assets/axe-logo-light.png" width="300">
</picture>

**The Agent Execution Engine: runs processes and files inside agent sandboxes.**

[![License](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)

[Documentation](https://axe-engine.mintlify.site) · [Quickstart](#quickstart) · [Getting started](docs/getting-started.md) · [Design](docs/design.md) · [Configuration](docs/configuration.md) · [Benchmark](docs/benchmark.md) · [Security](SECURITY.md)

</div>

## What is AXE?

Every sandbox platform for AI agents needs a component inside the sandbox that runs commands, streams their output, and reads and writes files for the agent outside. Each platform writes its own: E2B has `envd`, Kubernetes Agent Sandbox has `sandboxd`, Agent Substrate has its guest, and Kata has its agent.

AXE is that component, built once for any platform to adopt. It keeps processes running when clients disconnect, replays their output from any point, survives snapshot and restore, and confines file access so untrusted code cannot escape the workspace. It does this in a few megabytes of memory.

> [!NOTE]
> **Scope:** AXE runs *inside* a sandbox. It does not create, isolate or schedule sandboxes. Containers, gVisor, Firecracker or Kata provide the isolation, and AXE runs in whatever they provide.

## How it works

- **An engine library.** `crates/axe` supervises processes, keeps their output, confines file access and applies resource limits. It has no network code, so you can link it into your own agent.
- **A daemon.** `axed` serves the engine over gRPC and REST, on TCP, Unix sockets or vsock. It is usually the sandbox's first process.
- **Adapters for existing protocols.** `axed` speaks Kubernetes Agent Sandbox's and Agent Substrate's APIs, so their existing clients work without changes.

## Why AXE

- **Drop-in for sandboxd.** Replace the image in an Agent Sandbox template and change nothing else. The official Go, Python and TypeScript SDKs work unmodified.
- **Processes outlive their clients.** A client that reconnects, for example after a snapshot restore, picks up output from the last byte it saw.
- **Snapshot-aware.** AXE notices when the sandbox was suspended, and timeouts count only running time, so a sandbox paused for an hour does not wake up and kill its jobs.
- **Safe with untrusted code.** File paths cannot be redirected outside the workspace, uploads appear only when complete, and memory, processes and connections are all capped.
- **Small.** About 5 MiB of memory at idle, a sixth of sandboxd's, and a 6 MB static binary.

## Quickstart

### Replace sandboxd

Build the image and use it wherever an Agent Sandbox template names sandboxd's image:

```sh
docker build -t axe .
docker run --rm -p 8080:8080 -p 9090:9090 axe
```

The image has the same layout as sandboxd's: Debian base, user 1000, `/workspace`, ports 8080 and 9090, and the binary at `/usr/local/bin/sandboxd`. Both of upstream's deployment templates work unchanged.

### Run it anywhere

The `static` image holds just the `axed` daemon and the `axectl` CLI, ready to copy into any image or microVM root filesystem:

```sh
docker build --target static -t axe:static .
```

```dockerfile
COPY --from=axe:static /axed /axectl /usr/local/bin/
ENTRYPOINT ["/usr/local/bin/axed", "--listen", "vsock://any:1024?auth=none"]
```

Then drive it with `axectl`:

```sh
axectl run --name build -- make -j8    # start a process that keeps running
axectl logs -f build                   # replay its output and follow it
axectl run -t -a -- bash               # open an interactive shell
```

### Embed the engine

Link `crates/axe` into your own agent instead of running the daemon. [`examples/embed.rs`](crates/axe/examples/embed.rs) is a complete program:

```sh
cargo run -p axe --example embed
```

[Getting started](docs/getting-started.md) walks through all three, with a Docker setup for `axectl`, the sandboxd API at a glance, and what embedding requires.

## Performance

Compared with sandboxd, both built for production and run on the same machine:

| | AXE | sandboxd |
| --- | --- | --- |
| Memory at idle | 4.6 MiB | 30.4 MiB |
| Threads with 100 processes running | 5 | 105 |
| Startup | 2.8 ms | 11.5 ms |
| Command latency, 99th percentile | 0.60 ms | 1.43 ms |
| Output streaming, 4 streams | 1.5 GB/s | 0.76 GB/s |
| 64 MiB download | 12.8 ms | 12.8 ms |
| 64 MiB upload | 39.7 ms | 28.8 ms |

sandboxd is still faster at uploads. [The benchmark write-up](docs/benchmark.md) explains how these were measured and why.

## Platform support

| Platform | Status |
| --- | --- |
| Linux containers | Supported |
| Kubernetes Agent Sandbox | Supported, as a drop-in for sandboxd |
| Agent Substrate | Supported, as a drop-in guest |
| gVisor | Supported, including checkpoint and restore |
| Firecracker | Supported, including snapshot and restore |
| Kata Containers | Not tested yet |

[Portability](docs/portability.md) covers what AXE needs from each platform.

## Documentation

- [Design](docs/design.md): how AXE works, and what it leaves out on purpose.
- [Getting started](docs/getting-started.md): replace sandboxd, run the daemon, or embed the engine.
- [Configuration](docs/configuration.md): every flag, and the `axectl` commands.
- [Compatibility with sandboxd](docs/compatibility.md): every place AXE behaves differently.
- [Portability](docs/portability.md): platform requirements and test coverage.
- [Benchmark](docs/benchmark.md): results against sandboxd, and how they were measured.
- [Native API](proto/axe/v1/axe.proto): AXE's own gRPC services.

## Development

AXE targets Linux. `scripts/dev` runs any command in a Linux container, so development also works on macOS.

```sh
scripts/dev cargo test --workspace   # unit and integration tests
tests/run.sh                         # list the end-to-end suites
```

## Security

AXE is not an isolation boundary; the sandbox around it is. To report a vulnerability, see [SECURITY.md](SECURITY.md).

## License

AXE is licensed under the [Apache License 2.0](LICENSE). The protocol definitions in `proto/process` and `proto/watcher` are copyright The Kubernetes Authors, and `proto/ateenv` is copyright Google LLC, under the same license.
