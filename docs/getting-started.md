---
title: "Getting started"
description: "Replace sandboxd, run the daemon with axectl, or embed the engine in your own program."
---

Three ways to use AXE, from least to most work:

1. [Replace sandboxd](#replace-sandboxd) in Kubernetes Agent Sandbox: change one image.
2. [Run the daemon](#run-the-daemon) anywhere and drive it with `axectl`.
3. [Embed the engine](#embed-the-engine) in your own Rust program.

Everything below runs on Linux, or on macOS through Docker. Build the image first:

```sh
docker build -t axe .
```

## Replace sandboxd

In a SandboxTemplate, replace sandboxd's image with this one. Nothing else changes: the image has sandboxd's layout (Debian base, user 1000, `/workspace`, ports 8080 and 9090, the binary at `/usr/local/bin/sandboxd`), axed accepts sandboxd's flags, and the Agent Sandbox SDKs connect to it as they do to sandboxd.

```yaml
containers:
  - name: sandboxd
    image: <your registry>/axe:<tag>    # was .../agent-sandbox/sandboxd:<tag>
```

Templates that copy the binary into another image (`cp /usr/local/bin/sandboxd ...`) work too: the binary is static.

To try it without a cluster, run the image with the same restrictions a sandbox pod has:

```sh
docker run -d --name axe --user 1000:1000 --cap-drop ALL --security-opt no-new-privileges \
  --tmpfs /workspace:uid=1000,gid=1000 -p 8080:8080 -p 9090:9090 axe
```

It logs `cgroups unavailable; using process groups and rlimits`, which is expected in a pod without a delegated cgroup, and a warning that no auth token is set. Then use the same API the SDKs use. Files are on the REST port, 8080:

```sh
curl localhost:8080/v1/health
curl -X PUT --data-binary 'hello' localhost:8080/v1/files/notes/hello.txt   # upload; 204 and no body on success
curl localhost:8080/v1/files/notes/hello.txt                                # download
curl localhost:8080/v1/files/notes                                          # list a directory
curl 'localhost:8080/v1/files/notes/hello.txt?stat=true'                    # metadata
curl -X DELETE localhost:8080/v1/files/notes/hello.txt
```

Processes are on the gRPC port, 9090. axed serves gRPC reflection, so `grpcurl` needs no proto files. Without `grpcurl` installed, run it from its image (`--network host` reaches the published port on Linux and Docker Desktop):

```sh
docker run --rm --network host fullstorydev/grpcurl:v1.9.3 -plaintext \
  -d '{"config": {"command": ["sh", "-c", "echo hi from $(pwd)"]}}' \
  localhost:9090 process.v1.ProcessService/Execute
```

It prints `{"stdout": "aGkgZnJvbSAvd29ya3NwYWNlCg=="}`: output fields are base64, as gRPC's JSON mapping requires for bytes, and fields equal to zero, such as an exit code of 0, are left out.

The Agent Sandbox SDKs always find their sandbox through Kubernetes, so they need a cluster. `tests/run.sh kind` runs upstream's templates and the Go and TypeScript SDKs against this image on a local kind cluster. To require a token, mount a file holding it and pass `--auth-token-file`; clients then send `Authorization: Bearer <token>`.

### API at a glance

| Port | Endpoint | Does |
| --- | --- | --- |
| 8080 | `GET /v1/health` | Readiness. Never needs the token. |
| 8080 | `GET /v1/metadata` | Environment variables starting with `SANDBOX_`. |
| 8080 | `GET /v1/files/{path}` | Download a file, or list a directory (`?recursive=true`, `?max_depth=N`). `?stat=true` returns metadata only. |
| 8080 | `PUT /v1/files/{path}` | Upload, raw or as the `file` field of a form. `?mode=0644`, `?append=true`, `?extract=tar` to unpack a tar or tar.gz, `?type=directory&parents=true` to make a directory. |
| 8080 | `DELETE /v1/files/{path}` | Delete; `?recursive=true` for a directory. |
| 8080 | `POST /v1/files/{path}:move`, `:copy` | `?destination=<path>`, `&overwrite=true`. |
| 9090 | `process.v1.ProcessService` | `Execute`, `ExecuteWithLimits`, `Start` (streaming), `WriteStdin`, `SendSignal`, `ResizeTTY`. |
| 9090 | `watcher.v1.FileWatcherService` | `WatchDir` (streaming). |

[compatibility.md](compatibility.md) lists every place axed differs from sandboxd.

## Run the daemon

axed serves AXE's own API, `axe.v1`, on its gRPC port, 9090. `axectl` is its command-line client. Both binaries are in the image; on macOS, run `axectl` in a container too, on the same Docker network as the daemon.

```sh
docker network create axe
echo -n "$(openssl rand -hex 16)" > token
docker run -d --name axed --network axe -v "$PWD/token:/run/token:ro" axe --auth-token-file /run/token

axectl() {
  docker run --rm -it --detach-keys=ctrl-] --network axe --entrypoint axectl \
    -e AXE_ADDR=axed:9090 -e AXE_TOKEN="$(cat token)" axe "$@"
}
```

In a script or CI job with no terminal, use `-i` instead of `-it`.

On Linux you can copy `axectl` out of the image (`docker cp`) and set `AXE_ADDR` and `AXE_TOKEN` yourself. `AXE_ADDR` is `host:port` for TCP, or `unix:///path` or `vsock://cid:port`. Port 8080 is the sandboxd-compatible REST API; `axectl` does not use it.

Processes started with `run` keep running after the client exits:

```sh
axectl run --name ticker -- sh -c 'while true; do date; sleep 1; done'
axectl logs ticker            # everything retained so far
axectl logs -f ticker         # then follow live; Ctrl-C stops following, not the process
axectl ps                     # ids, names, status, and bytes written in OUTPUT
axectl kill ticker            # SIGTERM to the process group; --signal KILL to force
axectl wait ticker; echo $?   # 143: killed by signal 15 shows as 128 + 15
axectl rm ticker              # forget a finished process
```

To pick up where you left off instead of replaying everything, note the OUTPUT byte count from `ps` and pass it back later:

```sh
axectl ps                             # OUTPUT 1180
axectl logs --from 1180 -f ticker     # only what came after
```

A name refers to the running process with that name, or after it exits, to the most recent one. Every command also takes the id that `run` prints.

Interactive shells:

```sh
axectl run -t -a --name shell -- bash   # a terminal; Ctrl-P Ctrl-Q detaches and leaves it running
axectl attach -i shell                  # reattach with input
```

`-a` keeps stdin open; add `-i` to a detached `run` you mean to type into later. Docker claims Ctrl-P Ctrl-Q for itself, which is why the `axectl` function above sets `--detach-keys`. Run `axectl watch` in a second terminal to see a shell's file changes as they happen. Other commands:

```sh
axectl exec -- ls -la         # attached run; stops if the client disconnects
axectl watch -r .             # stream file changes under the workspace
axectl freeze                 # pause every process before a snapshot; --thaw to resume
axectl resumed                # after a snapshot restore: fix the clock and entropy
axectl info                   # daemon version, limits and capabilities
```

`axectl` exits with the process's exit code where there is one, 130 when interrupted with Ctrl-C, and 125 when `axectl` itself fails. [configuration.md](configuration.md) lists every flag.

## Embed the engine

`crates/axe` is a library: link it into your own agent and skip the daemon. [`examples/embed.rs`](https://github.com/vincent0426/axe/blob/main/crates/axe/examples/embed.rs) runs a command, streams its output and works with a confined workspace:

```sh
cargo run -p axe --example embed               # on Linux
scripts/dev cargo run -p axe --example embed   # on macOS, in a Linux container
```

`cargo doc -p axe --open` documents every type, starting with a quickstart. One rule matters most: AXE reaps every child process, so your program must start processes through `Supervisor::spawn` and never wait for children itself.
