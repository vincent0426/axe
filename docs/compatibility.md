---
title: "Compatibility with sandboxd"
description: "Every place axed intentionally behaves differently from sandboxd."
---

axed's Agent Sandbox adapter (`crates/axed/src/adapters/agent_sandbox`, on by default, off with `--agent-sandbox=false`) implements the Kubernetes Agent Sandbox runtime API as defined by `packages/sandboxd` in kubernetes-sigs/agent-sandbox. The protos in `proto/process` and `proto/watcher` are copied unchanged, the upstream Go and Python SDKs pass their conformance suites unmodified (`tests/run.sh go`, `tests/run.sh python`), and `tests/run.sh kind` runs upstream's two example templates on kind with only the image swapped, driven by upstream's Go client example and the TypeScript SDK, with identical results for sandboxd and axed. This page lists every place where axed intentionally behaves differently. Anything not listed here is a bug.

## Processes

| Behavior | sandboxd | axed | Why |
| --- | --- | --- | --- |
| `Execute` output with no configured limit | Buffered without bound | Capped at 256 MiB per stream; exceeding it returns `RESOURCE_EXHAUSTED`, the same code sandboxd uses for policy truncation | One command must not exhaust daemon memory |
| Default `--stream-chunk-size` | 4096 bytes | 64 KiB maximum read; chunks are whatever one read returns | Fewer messages for bulk output. Clients never depend on chunk boundaries |
| `TERM` for PTY processes | Inherited only | Set to `xterm-256color` when neither the request nor the daemon environment sets it | Interactive programs misbehave without `TERM` |

## Filesystem REST API

| Behavior | sandboxd | axed | Why |
| --- | --- | --- | --- |
| `EACCES` while resolving a path | 500 `INTERNAL` | 403 `PERMISSION_DENIED` | A permission error is not a server fault, and SDKs retry 500s |
| Literal `.` or `..` segments in the URL | 301 redirect from Go's router | Cleaned lexically, then the normal rules apply (`../` above the root is 403) | No redirect for clients that refuse redirects |
| Range requests with several ranges | `multipart/byteranges` | Range header ignored, full 200 response | RFC 9110 allows ignoring Range; no SDK sends multi-range |
| Temporary files during upload | `.sandboxd-tmp-*` visible in the target directory, and seen by watchers | Unnamed `O_TMPFILE`, invisible until commit. Falls back to `.axe-tmp-*` on filesystems without `O_TMPFILE` | Partial uploads stay invisible and crashes leave no debris |
| `DELETE` with an invalid `recursive` value on a missing path | 404 | 400 | Parameters are validated before the filesystem is touched |
| Symlink swap during a request | Can redirect the operation outside the root (check-then-use) | Cannot | Resolution uses held descriptors |
| `--http-idle-timeout` | Closes idle keep-alive connections | Same, and also closes connections stalled mid-transfer | All listeners share one connection cap of half the descriptor limit |

## Watcher

| Behavior | sandboxd | axed | Why |
| --- | --- | --- | --- |
| Detecting removal of the watched directory | Watches the parent directory | Uses the directory's own `IN_DELETE_SELF` and `IN_MOVE_SELF` | No events from siblings, no parent watch to maintain |

## Command line

axed takes sandboxd's command line as Go parses it: every sandboxd flag with the same defaults, single-dash flags (`-root-dir`), Go durations (`1.5s`, `0`), hostnames and the empty string for `--listen-host`, `--version`, and controller-runtime's `--zap-devel`, `--zap-encoder` and `--zap-log-level`. `--zap-stacktrace-level` and `--zap-time-encoding` are accepted and have no effect. `--http-idle-timeout=0` disables the idle limit, as in sandboxd. `AXE_LOG` (a tracing filter) overrides the zap level.

## Additions

- axed also serves AXE's native API, `axe.v1`, on every listener. It is a separate API with its own process ids; the adapter's integer ids address the same processes only through the adapter's own RPCs.
- New flags: `--listen`, `--agent-sandbox`, `--on-sigterm`, `--cgroups`, `--retain`, `--max-retain`, `--max-finished`, `--output-budget`, `--max-processes` and `--log-format`. `--rest-port 0` lets the kernel pick a port.
