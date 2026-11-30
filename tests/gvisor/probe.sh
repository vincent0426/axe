#!/usr/bin/env bash
# End-to-end checks of axed inside a gVisor sandbox; run.sh runs it under
# `runsc do` with axed and axectl in /k. Exits non-zero on the first failure.
set -euo pipefail
K=/k/axectl
rest=http://localhost:8080/v1/files
fail() { echo "FAIL: $*"; echo "--- axed log ---"; tail -20 /tmp/k.log; exit 1; }
poll() { # condition-command...
  for _ in $(seq 50); do "$@" && return 0; sleep 0.1; done
  return 1
}
sleeps() { pgrep -c -x -f 'sleep 30' || true; }

mkdir -p /ws
/k/axed --root-dir /ws --log-format text --listen-host 127.0.0.1 2>/tmp/k.log &
poll "$K" info >/dev/null 2>&1 || fail "axed did not start"

id=$("$K" run -- sh -c 'echo hi; sleep 0.5; echo bye')
"$K" wait "$id" >/dev/null
[ "$("$K" logs "$id")" = "$(printf 'hi\nbye')" ] || fail "logs: $("$K" logs "$id")"
[ "$("$K" attach --from 3 "$id")" = bye ] || fail "attach from offset 3: $("$K" attach --from 3 "$id")"
echo "ok: detached output replays, attach --from 3"

pty=$("$K" exec -t -- sh -c 'tty; stty size' | tr -d '\r')
grep -q '^/dev/pts/' <<<"$pty" || fail "no pseudo-terminal: $pty"
grep -Eq '^[0-9]+ [0-9]+$' <<<"$pty" || fail "stty size: $pty"
echo "ok: pty"

id=$("$K" run --memory 20000000 --timeout 300ms -- sleep 5) || fail "run with memory and timeout limits"
timed_out() { grep -q "^$id .*timed-out" <<<"$("$K" ps)"; }
poll timed_out || fail "timeout did not fire: $(grep "^$id" <<<"$("$K" ps)")"
echo "ok: memory-limited process timed out"

code=$(curl -s -o /dev/null -w '%{http_code}' -X PUT --data-binary hello "$rest/a/b.txt")
[[ "$code" == 2?? ]] || fail "upload returned $code"
[ "$(curl -sf "$rest/a/b.txt")" = hello ] || fail "download did not return the upload"
echo "ok: REST upload and download"

"$K" watch -r . > /tmp/w &
watcher=$!
primed() { rm -f /ws/mark; touch /ws/mark; grep -q 'mark$' /tmp/w; }
poll primed || fail "watch reported nothing"
touch /ws/zz
curl -sf -o /dev/null -X PUT --data-binary y "$rest/up.txt" || fail "upload for watch failed"
poll grep -q 'zz$' /tmp/w || fail "watch missed zz: $(cat /tmp/w)"
poll grep -q 'up\.txt$' /tmp/w || fail "watch missed up.txt: $(cat /tmp/w)"
kill "$watcher"
echo "ok: watch"

ln -s /etc /ws/esc
code=$(curl -s -o /dev/null -w '%{http_code}' "$rest/esc/passwd")
[ "$code" = 403 ] || fail "symlink escape returned $code, want 403"
echo "ok: symlink escape refused"

id=$("$K" run -- sh -c 'sleep 30 & sleep 30 & wait')
two_sleeps() { [ "$(sleeps)" -eq 2 ]; }
poll two_sleeps || fail "process tree did not start: $(sleeps) sleeps"
"$K" rm -f "$id"
no_sleeps() { [ "$(sleeps)" -eq 0 ]; }
poll no_sleeps || fail "$(sleeps) sleeps survived rm -f"
echo "ok: rm -f kills the process tree"
echo PASS
