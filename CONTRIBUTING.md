# Contributing to AXE

Thanks for your interest in AXE. This guide covers how to build and test it, the rules the code follows, and how changes get in. [AGENTS.md](AGENTS.md) holds the same rules in short form for coding agents.

## Before you start

For anything larger than a small fix, open an issue first so we can agree on the approach. Security problems go through [private vulnerability reporting](https://github.com/vincent0426/axe/security/advisories/new), never a public issue. See [SECURITY.md](SECURITY.md).

## Where things are

| Path | What it is |
| --- | --- |
| `crates/axe` | The engine library: supervisor, output log, reaper, lifecycle, confined filesystem, watcher, cgroups. No network code. |
| `crates/axed` | The daemon. `native/` serves `axe.v1`; `adapters/` translates the Agent Sandbox, Agent Substrate and MCP protocols onto the engine. |
| `crates/axectl` | The CLI for `axe.v1`. |
| `crates/axe-proto` | Generated code for everything in `proto/`. |
| `proto/` | `axe/v1` is AXE's own API. `process`, `watcher` and `ateenv` are copied unchanged from upstream; never edit them. |
| `tests/` | End-to-end suites, run with `tests/run.sh <suite>`. |
| `docs/` | The documentation site (Mintlify). `docs.json` defines its navigation. |

Read these before changing how something works:

- [Architecture](https://axe-engine.mintlify.site/architecture) (`docs/architecture.mdx`): how the engine, the daemon and the adapters fit together.
- [Design decisions](https://axe-engine.mintlify.site/design) (`docs/design.md`): why the code is built this way, what AXE leaves out on purpose, and the alternatives that lost.
- [Compatibility with sandboxd](https://axe-engine.mintlify.site/reference/sandboxd-compatibility) (`docs/reference/sandboxd-compatibility.mdx`): every intended difference from sandboxd.

## Development loop

AXE builds and runs on Linux only. The `axe` crate refuses to compile for any other target.

On Linux, use cargo directly. The toolchain comes from `rust-toolchain.toml`, which rustup reads.

```sh
cargo build --workspace
cargo test --workspace
```

On macOS, prefix every cargo command with `scripts/dev`. It runs the command in a Linux toolchain container with the repository mounted, and keeps the cargo registry and each checkout's `target/` in Docker volumes:

```sh
scripts/dev cargo fmt --all
scripts/dev cargo clippy --workspace --all-targets -- -D warnings
scripts/dev cargo test --workspace
```

`scripts/dev` passes the contents of `AXE_DEV_DOCKER_ARGS` to `docker run`, which is how the privileged tests below get their cgroup.

Before you send a change, these must pass:

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked
scripts/lint
scripts/deny
```

The workspace denies `clippy::unwrap_used`, `clippy::expect_used` and the methods listed in `clippy.toml`. A justified exception gets a scoped `#[allow(..., reason = "...")]`.

## Tests

| Tier | Command | Needs |
| --- | --- | --- |
| Unit and integration | `cargo test --workspace` | Linux, or Docker for `scripts/dev` on macOS. The cgroup tests skip and print `skipping: no writable delegated cgroup v2`. |
| Cgroup tests | `AXE_DEV_DOCKER_ARGS="--privileged --cgroupns=private" scripts/dev cargo test --workspace` | Docker that can run a privileged container. On a Linux host, a writable delegated cgroup v2 subtree works too. |
| Fault and load scenarios | `AXE_DEV_DOCKER_ARGS="--privileged --cgroupns=private" scripts/dev cargo test -p axed --test stress --locked -- --ignored --test-threads=1` | The same as the cgroup tests. Ignored by default because they are slow. Includes a soak run of a mixed workload that fails on wrong results or growing resource use; `AXE_SOAK_SECONDS` sets its length (default 60), passed with `AXE_DEV_DOCKER_ARGS="... -e AXE_SOAK_SECONDS=3600"`. |
| End-to-end suites | `tests/run.sh <suite>` | See below. Run `tests/run.sh` with no argument to list the suites. |
| Dependencies | `scripts/deny` | Docker. Checks RustSec advisories, licenses and crate sources against `deny.toml`. |
| Fuzzing | `scripts/fuzz check` replays the saved inputs; `scripts/fuzz run TARGET [SECONDS]` fuzzes one target | Docker. The first run builds a toolchain image with a pinned nightly compiler and `cargo-fuzz`. |
| Lint | `scripts/lint` | `shellcheck`, `go`, `python3` and `npm` on the host. Checks shell scripts, the conformance suites and the toolchain pin. |

On a cold cache, the first build takes several minutes; later runs reuse the target volume. CI's timeouts give an upper bound: 60 minutes for the Rust tests and stress scenarios together, 45 minutes per conformance suite.

The end-to-end suites download what they test against at the commits and digests pinned in `tests/pins.sh`:

| Suite | What it runs | Needs |
| --- | --- | --- |
| `go`, `python` | The upstream Agent Sandbox Go and Python SDKs against axed, with and without a token | Docker |
| `go-sandboxd`, `python-sandboxd` | The same suites against upstream sandboxd, to check the tests themselves | Docker |
| `substrate` | Agent Substrate's own guest API tests against axed | Docker |
| `mcp` | The official MCP TypeScript and Python SDKs against `--mcp-listen`, in each protocol version they support | Docker |
| `kind` | Upstream's sandboxd templates and the TypeScript SDK on a kind cluster, once with sandboxd's image and once with axed's | A kind cluster running the agent-sandbox controller with extensions; see the header of `tests/agent-sandbox/kind.sh` |
| `gvisor` | The engine's test binaries and an axed probe under `runsc` (systrap, no KVM) | Docker that can run a privileged container |
| `gvisor-checkpoint` | Checkpoint and restore with axed as PID 1 | Docker that can run a privileged container |
| `firecracker` | axed as a microVM's PID 1 over vsock, with snapshot and restore | A Linux host with read-write `/dev/kvm`, Docker, `curl`, `python3` and `mkfs.ext4` |

If you change wire behavior, run `go`, `python`, `substrate`, `go-sandboxd` and `python-sandboxd`.

## Rules

- **The engine owns `wait`.** One reaper thread collects every child. Never call `wait`, `waitpid` or `tokio::process` anywhere in the code base.
- **Paths go through `axe::fs::Root`.** Never open a client-supplied path with `std::fs`; resolve it with `Root` so symlinks cannot escape the workspace.
- **Untrusted input must not crash the daemon.** axed is often PID 1 and its release build aborts on panic. No `unwrap` on anything a client or sandboxed process controls; walk directories iteratively.
- **Everything is bounded.** New buffers, queues and tables need a limit.
- **Adapters stay thin.** Protocol quirks live in `crates/axed/src/adapters`; semantics live in the engine.
- **sandboxd compatibility.** Any intended difference from sandboxd goes in `docs/reference/sandboxd-compatibility.mdx`; anything else is a bug.
- **Tests assert behavior.** A fix comes with a test that fails without it.
- **Docs follow behavior.** A change to public behavior updates the page under `docs/` that describes it, in the same plain style: short declarative sentences, no marketing.

## Commits and pull requests

Commits follow [Conventional Commits](https://www.conventionalcommits.org/): `fix(axed): ...`, `feat(axe): ...`, `docs: ...`, `test: ...`. The body explains why the change is needed, not only what it does. Keep commits small enough to review one at a time.

Add a line to the `Unreleased` section of [CHANGELOG.md](CHANGELOG.md) for anything a user would notice.

The pull request template asks what changed and why, how you tested it, which docs you updated, and whether the change affects sandboxd compatibility.

## CI

CI runs only when started by hand. The repository owner starts it with `gh workflow run ci` once a pull request is ready. Contributors cannot start it, so paste the output of the checks above, and of any end-to-end suite you ran, into the pull request.

## Versioning

AXE follows [Semantic Versioning](https://semver.org/). While the version is 0.x, a minor release may break compatibility and a patch release does not. Every breaking change is listed in [CHANGELOG.md](CHANGELOG.md). AXE has three public surfaces, each with its own rules:

- **The `axe` crate's Rust API** follows Cargo's semver rules. On 0.x, a breaking change to a public item bumps the minor version.
- **The `axe.v1` wire API** (`proto/axe/v1`) follows protobuf compatibility rules. Fields, RPCs and enum values may be added. Field numbers and types never change, and a removed field's number and name are reserved, never reused. A change that would break an existing client goes into a new package, `axe.v2`, which axed serves next to `axe.v1` until the CHANGELOG announces v1's removal. The wire API does not break in a 0.x minor release.
- **The `axed` command line**: flag names, value syntax, defaults and exit codes. Renaming or removing a flag, or changing a default, bumps the minor version on 0.x. Flags that sandboxd also has keep sandboxd's name, default and meaning, except where [the compatibility page](docs/reference/sandboxd-compatibility.mdx) says otherwise.

The protocols the adapters serve (`process.v1`, `watcher.v1`, `ateenv.v1alpha`) belong to their upstream projects; AXE follows them. Each release is tested against the agent-sandbox and Agent Substrate commits pinned in `tests/pins.sh`, and its CHANGELOG entry names the agent-sandbox commit it is compatible with.

## Releases

Maintainers release by setting the workspace version in `Cargo.toml`, and the version of the `axe` and `axe-proto` dependencies there to match (`scripts/lint` checks), moving the `Unreleased` entries into a section for that version, running CI on the commit, and pushing a `vX.Y.Z` tag. `.github/workflows/release.yml` refuses a tag whose commit has no successful `ci` run, then publishes the images to `ghcr.io`, the static binaries with checksums, signatures, provenance and an SBOM to a GitHub Release.

## Code of conduct

Everyone taking part in this project follows the [Code of Conduct](CODE_OF_CONDUCT.md).
