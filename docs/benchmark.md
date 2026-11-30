---
title: "Benchmark"
description: "AXE compared with sandboxd."
---

This compares axed with upstream sandboxd, the daemon it can replace in Kubernetes Agent Sandbox. Both are production builds, measured on the same machine.

## Results

Measured on November 30, 2026, on a 4-vCPU x86_64 Linux VM. Each figure is the median of 5 rounds per daemon.

| | axed | sandboxd |
| --- | --- | --- |
| Memory at idle (RSS) | 4.6 MiB | 30.4 MiB |
| Memory per tracked process | 18.0 KiB | 49.9 KiB |
| Threads with 100 processes running | 5 | 106 |
| Startup to healthy | 4.3 ms | 17.7 ms |
| `Execute` latency, median / p99 | 0.77 / 0.85 ms | 0.95 / 1.85 ms |
| Daemon CPU per `Execute` | 310 µs | 650 µs |
| `Execute` throughput, 16 clients | 2,200/s | 1,773/s |
| Output streaming, 4 streams | 1,009 MB/s | 431 MB/s |
| Daemon CPU per GiB streamed, 4 streams | 1.5 s | 3.8 s |
| 64 MiB download | 13.2 ms | 12.4 ms |
| 64 MiB upload | 53.4 ms | 54.9 ms |
| Daemon CPU per upload and download | 74 ms | 66 ms |
| Binary size | 6.1 MB | 40.5 MB |

Absolute figures depend on the machine; compare the columns. axed uses less memory, fewer threads and less CPU per command and per streamed byte. Uploads and downloads are about even, with sandboxd using less CPU per transfer.
