#!/usr/bin/env bash
# Runs Agent Substrate's own guest API tests (agent-substrate/env, pinned)
# against axed's ateenv adapter.
#
# The upstream test bodies are unchanged. Only their two setup helpers are
# redirected: when AXE_BIN is set they start an axed with the root the test
# asks for and dial it over a Unix socket instead of an in-process server.
# Tests that configure server-side policy axed does not have (process
# concurrency caps, log size caps, a default timeout) are skipped.
#
# Env: ENV_SRC (existing agent-substrate/env checkout), SKIP_BUILD=1,
#      GO_IMAGE (default golang:1.27), AXE_CONFORMANCE_WORK (scratch dir for
#      the patched export and go-test.log; default: mktemp -d).
set -euo pipefail
PINNED_COMMIT=28041b5a9b4a6bbcae3e09bf2a8e3bbbf2f7d1f2
UPSTREAM_URL=https://github.com/agent-substrate/env.git
here="$(cd "$(dirname "$0")" && pwd)"
repo="$(cd "$here/../.." && pwd)"
work="${AXE_CONFORMANCE_WORK:-$(mktemp -d "${TMPDIR:-/tmp}/axe-substrate.XXXXXX")}"
src="${ENV_SRC:-$repo/tests/.cache/env}"
if [ ! -d "$src/.git" ]; then
  git clone -q "$UPSTREAM_URL" "$src"
fi
commit=$(git -C "$src" rev-parse --verify -q "${PINNED_COMMIT:0:7}^{commit}" || true)
[ -n "$commit" ] || git -C "$src" fetch -q origin
mkdir -p "$work/env"
git -C "$src" archive "${PINNED_COMMIT:0:7}" | tar -x -C "$work/env"

for pkg in process filesystem; do
  sed "s/^package PACKAGE/package $pkg/" "$here/axe_dial_test.go" > "$work/env/guest/$pkg/axe_dial_test.go"
done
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
    "\tif os.Getenv(\"AXE_BIN\") != \"\" {\n\t\treturn ateenvv1alpha.NewProcessServiceClient(axeConn(t, cfg.Workspace))\n\t}\n")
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

[ "${SKIP_BUILD:-}" = 1 ] || "$repo/scripts/dev" cargo build -q -p axed
if ! docker run --rm -v "$work/env:/env" -w /env -v axe-target:/t:ro \
  -v axe-conformance-gomod:/go/pkg/mod -v axe-conformance-gocache:/root/.cache/go-build \
  -e AXE_BIN=/t/debug/axed "${GO_IMAGE:-golang:1.27}" \
  go test -count=1 -v ./guest/process/ ./guest/filesystem/ \
    -skip 'TestConcurrencyLimiter|TestLogCapping|TestDefaultTimeoutKills' 2>&1 | tee "$work/go-test.log" | grep -E '^(--- |ok|FAIL|PASS)'; then
  echo "==> FAILED (log: $work/go-test.log)"; exit 1
fi
echo "==> passed (log: $work/go-test.log)"
