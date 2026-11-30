#!/usr/bin/env bash
# End-to-end checks of axed inside a gVisor sandbox; run.sh runs it under
# `runsc do` with axed and axectl in /k and tests/ in /p. Exits non-zero on
# the first failure.
set -euo pipefail
shopt -s inherit_errexit
# shellcheck source=tests/lib/checks.sh
. /p/lib/checks.sh
k() { /k/axectl "$@"; }
on_fail() { echo "--- axed log ---"; tail -50 /tmp/k.log; }
rest=http://localhost:8080/v1/files

mkdir -p /ws
/k/axed --root-dir /ws --log-format text --listen-host 127.0.0.1 2>/tmp/k.log &
up

check_output_replay
check_pty

# runsc runs with --ignore-cgroups, so axed has no cgroups here: the memory
# limit falls back to an rlimit and only the timeout is observable.
id=$(k run --memory 20000000 --timeout 300ms -- sleep 5) || fail "run with memory and timeout limits"
poll 50 0.1 state_is "$id" timed-out || fail "timeout did not fire: $(grep "^$id" <<<"$(k ps)")"
echo "ok: a process with a memory limit starts, and its timeout fires"

code=$(curl -s -o /dev/null -w '%{http_code}' -X PUT --data-binary hello "$rest/a/b.txt")
[[ "$code" == 2?? ]] || fail "upload returned $code"
[ "$(curl -sf "$rest/a/b.txt")" = hello ] || fail "download did not return the upload"
echo "ok: REST upload and download"

k watch -r . > /tmp/w &
watcher=$!
primed() { rm -f /ws/mark; touch /ws/mark; grep -q 'mark$' /tmp/w; }
poll 50 0.1 primed || fail "watch reported nothing"
touch /ws/zz
curl -sf -o /dev/null -X PUT --data-binary y "$rest/up.txt" || fail "upload for watch failed"
poll 50 0.1 grep -q 'zz$' /tmp/w || fail "watch missed zz: $(cat /tmp/w)"
poll 50 0.1 grep -q 'up\.txt$' /tmp/w || fail "watch missed up.txt: $(cat /tmp/w)"
kill "$watcher"
echo "ok: watch"

ln -s /etc /ws/esc
code=$(curl -s -o /dev/null -w '%{http_code}' "$rest/esc/passwd")
[ "$code" = 403 ] || fail "symlink escape returned $code, want 403"
echo "ok: symlink escape refused"

check_tree_kill
echo PASS
