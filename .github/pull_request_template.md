## What and why

<!-- What this changes, and the problem it solves. Link the issue if there is one. -->

## Tests

<!-- The test that fails without this change, and the output of the checks you ran.
CI runs only when the owner starts it, so paste results here. -->

- [ ] `cargo fmt --all --check`
- [ ] `cargo clippy --workspace --all-targets --locked -- -D warnings`
- [ ] `cargo test --workspace --locked` (with `AXE_DEV_DOCKER_ARGS="--privileged --cgroupns=private"` if it touches cgroups)
- [ ] `scripts/lint` (if it touches shell scripts, workflows, bench or tests)
- [ ] `tests/run.sh` suites (if it changes wire behavior): go, python, substrate, go-sandboxd, python-sandboxd

## Docs

<!-- The docs/ pages updated for any change in public behavior, and the CHANGELOG.md line. -->

## sandboxd compatibility

<!-- Does this change how the Agent Sandbox API behaves compared with sandboxd?
If so, describe it and update docs/reference/sandboxd-compatibility.mdx. Otherwise write "None". -->
