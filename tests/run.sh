#!/usr/bin/env bash
# Runs one end-to-end suite. The Rust unit and integration tests run with
# `scripts/dev cargo test --workspace`.
#
#   tests/run.sh go | python | go-sandboxd | python-sandboxd | kind | substrate | mcp | gvisor | gvisor-checkpoint | firecracker
set -euo pipefail
shopt -s inherit_errexit
here="$(cd "$(dirname "$0")" && pwd)"
suite="${1:-}"
shift || true
case "$suite" in
  go)                exec "$here/agent-sandbox/go.sh" "$@" ;;     # upstream Go SDK against axed
  python)            exec "$here/agent-sandbox/python.sh" "$@" ;; # upstream Python SDK against axed
  go-sandboxd)       DAEMON=sandboxd exec "$here/agent-sandbox/go.sh" "$@" ;;     # the same suite against upstream sandboxd
  python-sandboxd)   DAEMON=sandboxd exec "$here/agent-sandbox/python.sh" "$@" ;; # the same suite against upstream sandboxd
  kind)              exec "$here/agent-sandbox/kind.sh" "$@" ;;   # upstream templates and TypeScript SDK on kind
  substrate)         exec "$here/agent-substrate/run.sh" "$@" ;;  # Agent Substrate's guest tests
  mcp)               exec "$here/mcp/run.sh" "$@" ;;              # the official MCP SDKs against --mcp-listen
  gvisor)            exec "$here/gvisor/run.sh" "$@" ;;           # engine tests and a probe under runsc
  gvisor-checkpoint) exec "$here/gvisor/checkpoint.sh" "$@" ;;    # checkpoint and restore under runsc
  firecracker)       exec "$here/firecracker/run.sh" "$@" ;;      # axed as a microVM's PID 1 over vsock
  *) sed -n '5p' "$0" | sed 's/^# *//' >&2; exit 2 ;;
esac
