# AGENTS.md

Guidance for coding agents working in this repository. To *use* AXE, start with the [documentation](https://axe-engine.mintlify.site).

## Layout

| Path | What it is |
| --- | --- |
| `crates/axe` | The engine library: supervisor, output log, reaper, lifecycle, confined filesystem, watcher, cgroups. It has no network code. |
| `crates/axed` | The daemon. `native/` serves `axe.v1`; `adapters/` translates the Agent Sandbox, Agent Substrate and MCP protocols onto the engine. |
| `crates/axectl` | The CLI for `axe.v1`. |
| `crates/axe-proto` | Generated code for everything in `proto/`. |
| `proto/` | `axe/v1` is AXE's own API. `process`, `watcher` and `ateenv` are copied unchanged from upstream; never edit them. |
| `tests/` | End-to-end suites, run with `tests/run.sh <suite>`. |
| `docs/` | The documentation site (Mintlify). `docs.json` defines its navigation. |

## Commands

AXE builds and runs on Linux only. On macOS, prefix every cargo command with `scripts/dev`, which runs it in a Linux container.

```sh
scripts/dev cargo fmt --all
scripts/dev cargo clippy --workspace --all-targets -- -D warnings
scripts/dev cargo test --workspace
AXE_DEV_DOCKER_ARGS="--privileged --cgroupns=private" scripts/dev cargo test --workspace   # also runs the cgroup tests
tests/run.sh go          # one end-to-end suite; run without arguments to list them
scripts/lint             # shellcheck, the conformance suites, the toolchain pin
scripts/deny             # RustSec advisories, licenses and sources (deny.toml)
scripts/fuzz check       # replay the fuzz seeds and regressions; `scripts/fuzz run TARGET` fuzzes
```

The toolchain is pinned in `rust-toolchain.toml`; the minimum supported Rust is `rust-version` in `Cargo.toml`. Upstream commits and download digests the suites use are pinned in `tests/pins.sh`.

CI runs only when started by hand: `gh workflow run ci`.

## Rules

- **The engine owns `wait`.** One reaper thread collects every child. Never call `wait`, `waitpid` or `tokio::process` anywhere in the code base. Clippy enforces this (`disallowed-methods` in `clippy.toml`); only `axe::reaper` allows it.
- **Paths go through `axe::fs::Root`.** Never open a client-supplied path with `std::fs`; resolve it with `Root` so symlinks cannot escape the workspace. Clippy flags `std::fs` path functions outside `axe::fs`; any other use needs `#[allow(clippy::disallowed_methods, reason = "...")]` saying why the path is not client-supplied.
- **Untrusted input must not crash the daemon.** axed is often PID 1 and its release build aborts on panic. No `unwrap` on anything a client or sandboxed process controls; walk directories iteratively. Clippy denies `unwrap` and `expect` outside tests; an invariant that justifies one gets `#[allow(clippy::expect_used, reason = "...")]`.
- **Everything is bounded.** New buffers, queues and tables need a limit.
- **Adapters stay thin.** Protocol quirks live in `crates/axed/src/adapters`; semantics live in the engine.
- **sandboxd compatibility.** Any intended difference from sandboxd goes in `docs/reference/sandboxd-compatibility.mdx`; anything else is a bug.
- **Tests assert behavior.** A fix comes with a test that fails without it.
- **Commits** follow Conventional Commits (`fix(axed): ...`, `docs: ...`), with a body that explains why.
