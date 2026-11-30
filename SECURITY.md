# Security

## Reporting a vulnerability

Report vulnerabilities privately through [GitHub's security advisories](https://github.com/vincent0426/axe/security/advisories/new). Do not open a public issue.

Include what you found, how to reproduce it, and the version or commit you tested. You will get a reply within a week.

## Security model

AXE is not an isolation boundary. The sandbox it runs in (a container, gVisor, Firecracker or Kata) is. Inside that boundary AXE treats the code it runs as untrusted:

- File paths resolve one directory at a time against open handles, so sandboxed code cannot redirect an operation outside the workspace by swapping in a symlink.
- Memory for process output, the number of processes, client connections and file watches are all capped.
- Processes AXE starts inherit only standard input, output and error.
- When a token is configured, every call needs it, except REST `GET /v1/health` and calls on Unix socket, vsock or `fd://` listeners marked `?auth=none`.

axed does not terminate TLS. Keep it behind pod isolation, a NetworkPolicy or a service mesh, or reach it over vsock or a Unix socket.
