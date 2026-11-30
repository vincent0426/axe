#!/usr/bin/env bash
# Runs Agent Substrate's own guest API tests (agent-substrate/env, pinned in
# tests/pins.sh) against axed's ateenv adapter.
#
# The upstream test bodies are unchanged. Only their two setup helpers are
# redirected: when AXE_BIN is set they start an axed with the root the test
# asks for and dial it over a Unix socket instead of an in-process server.
# Tests that configure server-side policy start axed with the matching flags
# (axe_flags_test.go); the one whose policy axed does not have, a log size
# cap, is skipped.
#
# Env: SKIP_BUILD=1, GO_IMAGE (default golang:1.27), AXE_CONFORMANCE_WORK
#      (scratch dir for the patched export and go-test.log; default: mktemp -d).
set -euo pipefail
shopt -s inherit_errexit
here="$(cd "$(dirname "$0")" && pwd)"
repo="$(cd "$here/../.." && pwd)"
# shellcheck source=tests/lib/upstream.sh
. "$repo/tests/lib/upstream.sh"
work="${AXE_CONFORMANCE_WORK:-$(mktemp -d "${TMPDIR:-/tmp}/axe-substrate.XXXXXX")}"
export_pinned "$AGENT_SUBSTRATE_ENV_URL" "$AGENT_SUBSTRATE_ENV_COMMIT" "$work/env"

for pkg in process filesystem; do
  sed "s/^package PACKAGE/package $pkg/" "$here/axe_dial_test.go" > "$work/env/guest/$pkg/axe_dial_test.go"
done
cp "$here/axe_flags_test.go" "$work/env/guest/process/"
# Redirect the setup helpers; the tests themselves are untouched.
python3 - "$work/env/guest" <<'PY'
import sys
root = sys.argv[1]

def replace_once(path, s, old, new):
    n = s.count(old)
    if n != 1:
        sys.exit(f"{path}: expected the setup text exactly once, found {n}:\n{old}")
    return s.replace(old, new)

p = f"{root}/process/service_test.go"
s = open(p).read()
s = replace_once(p, s,
    "func setupTestServerWithConfig(t *testing.T, cfg TrackerConfig) ateenvv1alpha.ProcessServiceClient {\n\tt.Helper()\n",
    "func setupTestServerWithConfig(t *testing.T, cfg TrackerConfig) ateenvv1alpha.ProcessServiceClient {\n\tt.Helper()\n"
    "\tif os.Getenv(\"AXE_BIN\") != \"\" {\n\t\treturn ateenvv1alpha.NewProcessServiceClient(axeConn(t, cfg.Workspace, axeFlags(cfg)...))\n\t}\n")
open(p, "w").write(s)
p = f"{root}/filesystem/service_test.go"
s = open(p).read()
s = replace_once(p, s,
    "\tlis := bufconn.Listen(1024 * 1024)\n\tserver := grpc.NewServer()\n\tsvc := NewService(cfg)",
    "\tif os.Getenv(\"AXE_BIN\") != \"\" {\n\t\treturn ateenvv1alpha.NewFileSystemServiceClient(axeConn(t, cfg.RootDirectory)), func() {}\n\t}\n"
    "\tlis := bufconn.Listen(1024 * 1024)\n\tserver := grpc.NewServer()\n\tsvc := NewService(cfg)")
if '"os"' not in s:
    s = replace_once(p, s, 'import (\n', 'import (\n\t"os"\n')
open(p, "w").write(s)
PY

[ "${SKIP_BUILD:-}" = 1 ] || "$repo/scripts/dev" cargo build -q --locked --profile e2e -p axed
if ! docker run --rm -v "$work/env:/env" -w /env -v "$("$repo/scripts/dev" --target-volume)":/t:ro \
  -v axe-conformance-gomod:/go/pkg/mod -v axe-conformance-gocache:/root/.cache/go-build \
  -e AXE_BIN=/t/e2e/axed "${GO_IMAGE:-golang:1.27}" \
  go test -count=1 -v ./guest/process/ ./guest/filesystem/ \
    -skip TestLogCapping 2>&1 | tee "$work/go-test.log" | grep -E '^(--- |ok|FAIL|PASS)'; then
  echo "==> FAILED (log: $work/go-test.log)"; exit 1
fi
grep -qE '^--- PASS' "$work/go-test.log" || { echo "==> FAILED: no test passed (log: $work/go-test.log)"; exit 1; }
echo "==> passed (log: $work/go-test.log)"
