# shellcheck shell=bash
# Checks shared by the gVisor and Firecracker suites. The sourcing script
# defines `k` (axectl against the axed under test) and may define `on_fail`
# (print logs that explain a failure). Every check fails through `fail`.

fail() {
  echo "FAIL: $*"
  echo "--- processes ---"; k ps 2>&1 || true
  if declare -F on_fail >/dev/null; then on_fail || true; fi
  exit 1
}

poll() { # tries interval condition-command...
  local tries="$1" interval="$2" i
  shift 2
  for ((i = 0; i < tries; i++)); do
    "$@" && return 0
    sleep "$interval"
  done
  return 1
}

info_field() { k info | awk -v f="$1" '$1 == f { print $2 }'; }
state_is() { grep -q "^$1 .*$2" <<<"$(k ps)"; } # id state
up() { poll 600 0.1 k info >/dev/null 2>&1 || fail "axed did not answer within 60s"; }

check_output_replay() {
  local id
  id=$(k run -- sh -c 'echo hi; sleep 0.5; echo bye')
  k wait "$id" >/dev/null
  [ "$(k logs "$id")" = "$(printf 'hi\nbye')" ] || fail "logs: $(k logs "$id")"
  [ "$(k attach --from 3 "$id")" = bye ] || fail "attach from offset 3: $(k attach --from 3 "$id")"
  echo "ok: detached output replays, attach --from 3"
}

check_pty() {
  local pty
  pty=$(k exec -t -- sh -c 'tty; stty size' | tr -d '\r')
  grep -q '^/dev/pts/' <<<"$pty" || fail "no pseudo-terminal: $pty"
  grep -Eq '^[0-9]+ [0-9]+$' <<<"$pty" || fail "stty size: $pty"
  echo "ok: pty"
}

# Two sleeps under a shell; rm -f must take all three down.
sleeps() { k exec -- sh -c "pgrep -f '^sleep 3601\$' | wc -l" | tr -d ' \r'; }
check_tree_kill() {
  local id
  [ "$(sleeps)" -eq 0 ] || fail "$(sleeps) sleeps already running before the tree-kill check"
  id=$(k run -- sh -c 'sleep 3601 & sleep 3601 & wait')
  poll 50 0.1 eval '[ "$(sleeps)" -eq 2 ]' || fail "process tree did not start: $(sleeps) sleeps"
  k rm -f "$id"
  poll 50 0.1 eval '[ "$(sleeps)" -eq 0 ]' || fail "$(sleeps) sleeps survived rm -f"
  echo "ok: rm -f kills the process tree"
}

# A process with a 20s running-time timeout that prints one line a second.
# snapshot_start starts it before a snapshot; snapshot_verify checks, after the
# restore, that it survived with its output and that the time the sandbox was
# stopped did not count against its timeout.
snapshot_start() {
  snap_id=$(k run --timeout 20s -- sh -c 'i=0; while true; do echo tick $i; i=$((i+1)); sleep 1; done')
  sleep 3
  state_is "$snap_id" running || fail "ticking process is not running before the snapshot"
  snap_before=$(k logs "$snap_id" | wc -l)
  [ "$snap_before" -ge 2 ] || fail "ticking process printed $snap_before lines in 3s"
  snap_instance=$(info_field instance)
  [ -n "$snap_instance" ] || fail "axectl info shows no instance"
  echo "before snapshot: process $snap_id printed $snap_before lines"
}

snapshot_verify() { # stopped-seconds
  local gen after first ticks
  [ "$(info_field instance)" = "$snap_instance" ] || fail "instance changed across a memory restore"
  resumed() { gen=$(info_field generation); [ -n "$gen" ] && [ "$gen" -ge 1 ]; }
  poll 10 0.5 resumed || fail "resume was not detected within 5s (generation '$gen')"
  echo "after restore: generation $gen"
  state_is "$snap_id" running || fail "detached process did not survive"
  sleep 2
  after=$(k logs "$snap_id" | wc -l)
  [ "$after" -gt "$snap_before" ] || fail "process stopped producing output ($snap_before -> $after lines)"
  first=$(k logs --from 0 "$snap_id" | sed -n 1p)
  [ "$first" = "tick 0" ] || fail "replay from offset 0 returned '$first'"
  echo "after restore: still running, $after lines, replay from offset 0 intact"
  poll 40 1 state_is "$snap_id" timed-out || fail "timeout did not fire within 40s of the restore"
  ticks=$(k logs "$snap_id" | wc -l)
  echo "timed out after $ticks one-second ticks of a 20s limit, with ${1}s stopped"
  [ "$ticks" -ge 18 ] || fail "stopped time counted against the timeout ($ticks ticks)"
  [ "$ticks" -le 26 ] || fail "timeout ran long ($ticks ticks)"
}
