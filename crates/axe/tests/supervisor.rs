#![allow(clippy::unwrap_used, clippy::expect_used, clippy::disallowed_methods, reason = "test code")]
use std::sync::{Arc, Barrier};
use std::time::{Duration, Instant};

use axe::fs::Root;
use axe::output::{Delivery, Item, Reader, Stream};
use axe::{
    CaptureLimits, Command, Config, Error, ExitReason, ExitStatus, IfRunning, Limits, Owned, SignalTarget,
    SpawnOptions, Status, Stdio, Supervisor, UsageScope, WinSize, WorkDir,
};

fn supervisor() -> Arc<Supervisor> {
    Supervisor::new(Config { drain_grace: Duration::from_millis(300), ..Config::default() }, None).unwrap()
}

fn slash() -> WorkDir {
    Root::new("/").unwrap().dir(".").unwrap()
}

fn sh(script: &str) -> Command {
    Command::new(["sh", "-c", script], slash())
}

async fn collect(mut reader: Reader) -> (Vec<u8>, Vec<u8>) {
    let (mut out, mut err) = (Vec::new(), Vec::new());
    while let Some(item) = reader.next().await {
        match item {
            Item::Chunk(c) if c.stream == Stream::Stdout => out.extend_from_slice(&c.data),
            Item::Chunk(c) => err.extend_from_slice(&c.data),
            Item::Gap { from, to } => panic!("unexpected gap {from}..{to}"),
        }
    }
    (out, err)
}

fn attached() -> SpawnOptions {
    SpawnOptions { keep: true, attach: Some(Delivery::Lossless), ..SpawnOptions::default() }
}

#[tokio::test]
async fn attached_reader_sees_all_output_then_exit_code() {
    let sup = supervisor();
    let (p, reader) = sup.spawn(sh("echo out; echo err >&2; exit 3"), attached()).unwrap();
    let (out, err) = collect(reader.unwrap()).await;
    assert_eq!(out, b"out\n");
    assert_eq!(err, b"err\n");
    assert_eq!(p.wait().await.status, ExitStatus::Exited(3));
}

#[tokio::test]
async fn detached_process_outlives_its_reader_and_replays_on_reattach() {
    let sup = supervisor();
    let opts = SpawnOptions { keep: true, ..SpawnOptions::default() };
    let (p, _) = sup.spawn(sh("echo one; sleep 0.2; echo two"), opts).unwrap();

    let mut first = p.reader(None, Delivery::Lossy).unwrap();
    let Some(Item::Chunk(c)) = first.next().await else { panic!("expected output") };
    assert_eq!(&c.data[..], b"one\n");
    drop(first);

    p.wait().await;
    let again = sup.get(p.id()).expect("finished process is retained");
    let (out, _) = collect(again.reader(Some(0), Delivery::Lossy).unwrap()).await;
    assert_eq!(out, b"one\ntwo\n");

    let (tail, _) = collect(again.reader(Some(4), Delivery::Lossy).unwrap()).await;
    assert_eq!(tail, b"two\n");
}

#[tokio::test]
async fn unkept_process_disappears_after_exit() {
    let sup = supervisor();
    let (p, reader) =
        sup.spawn(sh("true"), SpawnOptions { attach: Some(Delivery::Lossless), ..Default::default() }).unwrap();
    collect(reader.unwrap()).await;
    p.wait().await;
    assert!(sup.get(p.id()).is_none());
}

#[tokio::test]
async fn signal_death_reports_128_plus_signal() {
    let sup = supervisor();
    let (p, _) = sup.spawn(sh("sleep 30"), SpawnOptions { keep: true, ..Default::default() }).unwrap();
    p.signal(libc::SIGTERM, SignalTarget::Group).unwrap();
    let exit = p.wait().await;
    assert_eq!(exit.status, ExitStatus::Signaled(libc::SIGTERM));
    assert_eq!(exit.status.code(), 128 + 15);
}

#[tokio::test]
async fn stdin_pipe_delivers_bytes_and_eof() {
    let sup = supervisor();
    let mut cmd = Command::new(["cat"], slash());
    cmd.stdio = Stdio::Pipes { stdin: true };
    let (p, reader) = sup.spawn(cmd, attached()).unwrap();
    p.write_stdin(b"hello", None).await.unwrap();
    p.close_stdin().await.unwrap();
    let (out, _) = collect(reader.unwrap()).await;
    assert_eq!(out, b"hello");
    assert_eq!(p.wait().await.status, ExitStatus::Exited(0));
}

#[tokio::test]
async fn pty_is_a_controlling_terminal_with_the_requested_size() {
    let sup = supervisor();
    let mut cmd = sh("tty -s && echo tty; stty size; read line; stty size; echo got:$line");
    cmd.stdio = Stdio::Pty(Some(WinSize { cols: 100, rows: 30 }));
    let (p, reader) = sup.spawn(cmd, attached()).unwrap();
    let mut reader = reader.unwrap();
    let mut seen = Vec::new();
    while !String::from_utf8_lossy(&seen).contains("30 100\r\n") {
        match reader.next().await {
            Some(Item::Chunk(c)) => seen.extend_from_slice(&c.data),
            other => panic!("output ended early: {other:?} after {seen:?}"),
        }
    }
    assert!(String::from_utf8_lossy(&seen).contains("tty\r\n30 100\r\n"), "{seen:?}");
    p.resize(WinSize { cols: 120, rows: 40 }).unwrap();
    assert!(matches!(p.close_stdin().await, Err(Error::FailedPrecondition(_))));
    p.write_stdin(b"hi\n", None).await.unwrap();
    let (out, err) = collect(reader).await;
    let text = String::from_utf8_lossy(&out);
    assert!(err.is_empty(), "pty merges stderr into stdout");
    assert!(text.contains("40 120\r\ngot:hi"), "{text:?}");
}

#[tokio::test]
async fn kill_tree_reaches_grandchildren() {
    let sup = supervisor();
    let (p, reader) = sup.spawn(sh("sleep 60 & echo $!; wait"), attached()).unwrap();
    let mut reader = reader.unwrap();
    let Some(Item::Chunk(c)) = reader.next().await else { panic!("expected pid") };
    let grandchild: i32 = String::from_utf8_lossy(&c.data).trim().parse().unwrap();

    p.kill_tree();
    let exit = p.wait().await;
    assert_eq!(exit.status, ExitStatus::Signaled(libc::SIGKILL));
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!std::path::Path::new(&format!("/proc/{grandchild}")).exists() || is_zombie(grandchild));
}

fn is_zombie(pid: i32) -> bool {
    std::fs::read_to_string(format!("/proc/{pid}/stat")).is_ok_and(|s| s.contains(") Z "))
}

#[tokio::test]
async fn timeout_kills_the_tree_and_is_reported() {
    let sup = supervisor();
    let mut cmd = sh("sleep 30");
    cmd.limits = Limits { timeout: Some(Duration::from_millis(100)), ..Limits::default() };
    let (p, _) = sup.spawn(cmd, SpawnOptions { keep: true, ..Default::default() }).unwrap();
    let exit = p.wait().await;
    assert_eq!(exit.reason, ExitReason::TimedOut);
    assert_eq!(exit.status, ExitStatus::Signaled(libc::SIGKILL));
}

#[tokio::test]
async fn background_child_holding_stdout_does_not_hang_exit() {
    let sup = supervisor();
    let started = Instant::now();
    // Not kept, so the background child is killed with the record.
    let opts = SpawnOptions { attach: Some(Delivery::Lossless), ..Default::default() };
    let (p, reader) = sup.spawn(sh("echo hi; sleep 30 &"), opts).unwrap();
    let (out, _) = collect(reader.unwrap()).await;
    assert_eq!(out, b"hi\n");
    assert_eq!(p.wait().await.status, ExitStatus::Exited(0));
    assert!(started.elapsed() < Duration::from_secs(5));
}

#[tokio::test]
async fn missing_program_is_not_found() {
    let sup = supervisor();
    let err = sup.spawn(Command::new(["/no/such/binary"], slash()), attached()).unwrap_err();
    assert!(matches!(err, Error::NotFound(_)), "{err:?}");
}

#[tokio::test]
async fn remove_requires_kill_for_running_processes() {
    let sup = supervisor();
    let (p, _) = sup.spawn(sh("sleep 30"), SpawnOptions { keep: true, ..Default::default() }).unwrap();
    assert!(matches!(sup.remove(p.id(), IfRunning::Fail).await, Err(Error::FailedPrecondition(_))));
    sup.remove(p.id(), IfRunning::Kill).await.unwrap();
    assert!(sup.get(p.id()).is_none());
    assert!(matches!(p.status(), Status::Exited(_)));
}

#[tokio::test]
async fn shutdown_terminates_then_kills() {
    let sup = supervisor();
    let opts = SpawnOptions { keep: true, ..Default::default() };
    let (polite, _) = sup.spawn(sh("sleep 30"), opts.clone()).unwrap();
    let ready = SpawnOptions { attach: Some(Delivery::Lossy), ..opts.clone() };
    let (stubborn, reader) = sup.spawn(sh("trap '' TERM; echo ready; sleep 30"), ready).unwrap();
    let Some(Item::Chunk(c)) = reader.unwrap().next().await else { panic!("expected output") };
    assert_eq!(&c.data[..], b"ready\n", "SIGTERM is ignored from here on");
    sup.shutdown(Duration::from_millis(200)).await;
    assert_eq!(polite.wait().await.status, ExitStatus::Signaled(libc::SIGTERM));
    assert_eq!(stubborn.wait().await.status, ExitStatus::Signaled(libc::SIGKILL));
    assert!(sup.spawn(sh("true"), opts).is_err());
}

#[tokio::test]
async fn usage_is_accounted_on_exit() {
    let sup = supervisor();
    let (p, _) = sup
        .spawn(
            sh("i=0; while [ $i -lt 200000 ]; do i=$((i+1)); done"),
            SpawnOptions { keep: true, ..Default::default() },
        )
        .unwrap();
    let exit = p.wait().await;
    assert!(exit.usage.user_cpu + exit.usage.system_cpu > Duration::ZERO);
    assert!(exit.usage.peak_memory_bytes > 0);
}

#[tokio::test]
async fn output_budget_evicts_finished_records_then_refuses() {
    let sup = Supervisor::new(
        Config {
            output_budget_bytes: 4 << 20,
            max_retain_bytes: 2 << 20,
            drain_grace: Duration::from_millis(300),
            ..Config::default()
        },
        None,
    )
    .unwrap();
    let opts = SpawnOptions { retain_bytes: 2 << 20, keep: true, ..SpawnOptions::default() };
    let (done, _) = sup.spawn(sh("true"), opts.clone()).unwrap();
    done.wait().await;
    let (running, _) = sup.spawn(sh("sleep 30"), opts.clone()).unwrap();

    let (second, _) = sup.spawn(sh("sleep 30"), opts.clone()).unwrap();
    assert!(sup.get(done.id()).is_none(), "the finished record made room");

    let err = sup.spawn(sh("true"), opts.clone()).unwrap_err();
    assert!(matches!(err, Error::BudgetExhausted(_)), "{err:?}");

    sup.remove(second.id(), IfRunning::Kill).await.unwrap();
    let (last, _) = sup.spawn(sh("true"), opts).expect("removal returned the reservation");
    running.kill_tree();
    running.wait().await;
    last.wait().await;
}

#[tokio::test]
async fn request_id_makes_spawn_idempotent() {
    let sup = supervisor();
    let cmd = sh("sleep 30");
    let opts = SpawnOptions { keep: true, request_id: Some("req-1".into()), ..Default::default() };
    let (first, _) = sup.spawn(cmd.clone(), opts.clone()).unwrap();
    let (again, _) = sup.spawn(cmd, opts).unwrap();
    assert_eq!(first.id(), again.id());
    assert_eq!(sup.list().len(), 1);
    first.kill_tree();
    first.wait().await;
}

#[tokio::test]
async fn a_request_id_reused_for_a_different_spawn_is_refused() {
    let sup = supervisor();
    let opts = SpawnOptions { keep: true, request_id: Some("req".into()), ..Default::default() };
    let mut cmd = sh("sleep 30");
    cmd.env = vec![("A".into(), "1".into()), ("B".into(), "2".into())];
    let (first, _) = sup.spawn(cmd.clone(), opts.clone()).unwrap();
    let mut reordered = cmd.clone();
    reordered.env.reverse();
    let (again, _) = sup.spawn(reordered, opts.clone()).expect("environment order is not a difference");
    assert_eq!(again.id(), first.id());
    let err = sup.spawn(sh("sleep 31"), opts.clone()).unwrap_err();
    assert!(matches!(err, Error::RequestIdConflict(_)), "{err:?}");
    let labelled = SpawnOptions { labels: [("k".into(), "v".into())].into(), ..opts };
    assert!(matches!(sup.spawn(cmd, labelled), Err(Error::RequestIdConflict(_))));
    first.kill_tree();
    first.wait().await;
}

#[tokio::test]
async fn a_request_id_whose_process_was_evicted_expires() {
    let sup = Supervisor::new(Config { max_finished: 1, ..Config::default() }, None).unwrap();
    let keyed = |r: &str| SpawnOptions { keep: true, request_id: Some(r.into()), ..Default::default() };
    let (first, _) = sup.spawn(sh("true"), keyed("first")).unwrap();
    first.wait().await;
    let (second, _) = sup.spawn(sh("true"), keyed("second")).unwrap();
    second.wait().await;
    assert!(sup.get(first.id()).is_none(), "evicted by the newer record");
    let err = sup.spawn(sh("true"), keyed("first")).unwrap_err();
    assert!(matches!(err, Error::RequestExpired(_)), "a retry must not run the command again: {err:?}");

    sup.remove(second.id(), IfRunning::Fail).await.unwrap();
    sup.spawn(sh("true"), keyed("second")).expect("a key removed on purpose may start again");
}

#[tokio::test]
async fn a_retried_capture_returns_the_first_runs_result() {
    let sup = supervisor();
    let mark = tempfile::NamedTempFile::new().unwrap();
    let script = "echo once >> \"$0\"; echo out; echo err >&2; exit 4";
    let cmd = Command::new(["sh", "-c", script, &mark.path().display().to_string()], slash());
    let first = sup.capture_once(cmd.clone(), CaptureLimits::default(), "x".into(), 0).await.unwrap();
    let again = sup.capture_once(cmd, CaptureLimits::default(), "x".into(), 0).await.unwrap();
    for r in [&first, &again] {
        assert_eq!((&r.stdout.data[..], &r.stderr.data[..]), (&b"out\n"[..], &b"err\n"[..]));
        assert_eq!(r.exit.status, ExitStatus::Exited(4));
    }
    assert_eq!(std::fs::read_to_string(mark.path()).unwrap(), "once\n", "the command ran once");

    // A first call dropped midway leaves the process running for the retry.
    let dropped = sup.capture_once(sh("sleep 0.3; echo late"), CaptureLimits::default(), "y".into(), 0);
    assert!(tokio::time::timeout(Duration::from_millis(50), dropped).await.is_err());
    let late = sup.capture_once(sh("sleep 0.3; echo late"), CaptureLimits::default(), "y".into(), 0).await.unwrap();
    assert_eq!(&late.stdout.data[..], b"late\n");
    assert_eq!(late.exit.reason, ExitReason::Exited);
}

#[tokio::test]
async fn a_retried_capture_whose_output_was_evicted_fails() {
    let sup = supervisor();
    let cmd = sh("head -c 300000 /dev/zero");
    let opts = SpawnOptions { keep: true, request_id: Some("big".into()), retain_bytes: 65536, ..Default::default() };
    let (p, _) = sup.spawn(cmd.clone(), opts).unwrap();
    p.wait().await;
    let err = sup.capture_once(cmd, CaptureLimits::default(), "big".into(), 65536).await.unwrap_err();
    assert!(matches!(err, Error::RequestExpired(_)), "{err:?}");
}

#[tokio::test]
async fn exits_say_why_the_process_ended() {
    let sup = supervisor();
    let keep = || SpawnOptions { keep: true, ..Default::default() };
    let (p, _) = sup.spawn(sh("exit 2"), keep()).unwrap();
    assert_eq!(p.wait().await.reason, ExitReason::Exited);

    let (p, _) = sup.spawn(sh("sleep 30"), keep()).unwrap();
    p.signal(libc::SIGKILL, SignalTarget::Group).unwrap();
    assert_eq!(p.wait().await.reason, ExitReason::Signaled, "a caller's signal is not the engine's kill");

    let (p, _) = sup.spawn(sh("sleep 30"), keep()).unwrap();
    p.kill_tree();
    assert_eq!(p.wait().await.reason, ExitReason::Killed);

    let (p, _) = sup.spawn(sh("sleep 30"), keep()).unwrap();
    drop(Owned::new(Arc::clone(&p)));
    let exit = p.wait().await;
    assert_eq!((exit.reason, exit.status), (ExitReason::OwnerGone, ExitStatus::Signaled(libc::SIGKILL)));

    let (p, _) = sup.spawn(sh("sleep 30"), keep()).unwrap();
    let removed = p.clone();
    sup.remove(removed.id(), IfRunning::Kill).await.unwrap();
    assert_eq!(p.wait().await.reason, ExitReason::Killed);

    let (p, _) = sup.spawn(sh("sleep 30"), keep()).unwrap();
    sup.shutdown(Duration::from_secs(5)).await;
    let exit = p.wait().await;
    assert_eq!((exit.reason, exit.status), (ExitReason::Shutdown, ExitStatus::Signaled(libc::SIGTERM)));
}

#[tokio::test]
async fn a_process_that_exited_on_its_own_keeps_its_reason_when_its_owner_leaves() {
    let sup = Supervisor::new(Config { drain_grace: Duration::from_secs(2), ..Config::default() }, None).unwrap();
    // The leader exits at once; the background child holds the output open,
    // so the process is still draining when its owner goes away.
    let (p, _) = sup.spawn(sh("sleep 5 & exit 0"), SpawnOptions { keep: true, ..Default::default() }).unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(matches!(p.status(), Status::Running), "output is still draining");
    drop(Owned::new(Arc::clone(&p)));
    assert_eq!(p.wait().await.reason, ExitReason::Exited);
}

#[tokio::test]
async fn a_running_process_reports_its_leaders_usage_without_a_cgroup() {
    let sup = supervisor();
    let (p, _) = sup
        .spawn(
            sh("i=0; while [ $i -lt 200000 ]; do i=$((i+1)); done; sleep 30"),
            SpawnOptions { keep: true, ..Default::default() },
        )
        .unwrap();
    let mut usage = p.usage().expect("running processes report usage");
    let deadline = Instant::now() + Duration::from_secs(10);
    while usage.user_cpu + usage.system_cpu == Duration::ZERO && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(20)).await;
        usage = p.usage().unwrap();
    }
    assert_eq!(usage.scope, UsageScope::Leader);
    assert!(usage.user_cpu + usage.system_cpu > Duration::ZERO, "{usage:?}");
    assert!(usage.memory_bytes > 0, "{usage:?}");
    assert!(usage.tasks >= 1, "{usage:?}");
    assert_eq!(usage.peak_memory_bytes, None);
    p.kill_tree();
    p.wait().await;
    assert!(p.usage().is_none(), "the exit has the totals");
}

#[tokio::test]
async fn children_raise_their_own_oom_score() {
    let sup = Supervisor::new(Config { child_oom_score_adj: Some(500), ..Config::default() }, None).unwrap();
    let r = sup.capture(sh("cat /proc/self/oom_score_adj"), CaptureLimits::default()).await.unwrap();
    assert_eq!(&r.stdout.data[..], b"500\n");
    let own = std::fs::read_to_string("/proc/self/oom_score_adj").unwrap();
    assert_ne!(own.trim(), "500", "the embedding process keeps its own score");
    if rustix::process::getuid().is_root() {
        let mut cmd = sh("cat /proc/self/oom_score_adj");
        cmd.user = Some(axe::User { uid: 65534, gid: 65534 });
        let r = sup.capture(cmd, CaptureLimits::default()).await.unwrap();
        assert_eq!(&r.stdout.data[..], b"500\n", "set before the user changes");
    }
    let refused = Supervisor::new(Config { child_oom_score_adj: Some(1001), ..Config::default() }, None);
    assert!(matches!(refused, Err(Error::InvalidArgument(_))));
}

#[tokio::test]
async fn names_are_unique_among_running_processes_only() {
    let sup = supervisor();
    let cmd = sh("sleep 30");
    let opts = SpawnOptions { keep: true, name: Some("build".into()), ..Default::default() };
    let (first, _) = sup.spawn(cmd.clone(), opts.clone()).unwrap();
    assert!(matches!(sup.spawn(cmd.clone(), opts.clone()), Err(Error::NameInUse(_))));
    assert_eq!(sup.get_by_name("build").unwrap().id(), first.id());
    first.kill_tree();
    first.wait().await;
    assert_eq!(sup.get_by_name("build").unwrap().id(), first.id(), "a finished process keeps its name");
    let (second, _) = sup.spawn(cmd, opts).expect("the name is free once its process exits");
    assert_ne!(second.id(), first.id());
    assert_eq!(sup.get_by_name("build").unwrap().id(), second.id(), "the running process wins");
    assert_eq!(sup.get(first.id()).unwrap().name(), Some("build"), "finished records stay addressable");
    second.kill_tree();
    second.wait().await;
}

#[tokio::test]
async fn stdin_offsets_make_retried_writes_safe() {
    let sup = supervisor();
    let mut cmd = Command::new(["cat"], slash());
    cmd.stdio = Stdio::Pipes { stdin: true };
    let (p, reader) = sup.spawn(cmd, attached()).unwrap();
    assert_eq!(p.write_stdin(b"abc", Some(0)).await.unwrap(), 3);
    assert_eq!(p.write_stdin(b"abc", Some(0)).await.unwrap(), 3, "a retried write is acknowledged, not repeated");
    assert_eq!(p.write_stdin(b"cde", Some(2)).await.unwrap(), 5, "an overlapping retry writes only the new bytes");
    assert!(matches!(p.write_stdin(b"x", Some(9)).await, Err(Error::FailedPrecondition(_))));
    p.close_stdin().await.unwrap();
    let (out, _) = collect(reader.unwrap()).await;
    assert_eq!(out, b"abcde");
}

#[tokio::test]
async fn stdin_offset_overflow_is_refused() {
    let sup = supervisor();
    let mut cmd = Command::new(["cat"], slash());
    cmd.stdio = Stdio::Pipes { stdin: true };
    let (p, _) = sup.spawn(cmd, SpawnOptions { keep: true, ..Default::default() }).unwrap();
    assert!(matches!(p.write_stdin(b"x", Some(u64::MAX)).await, Err(Error::InvalidArgument(_))));
    p.close_stdin().await.unwrap();
    p.wait().await;
}

#[tokio::test]
async fn stdin_offset_counts_bytes_accepted_before_a_failed_write() {
    let sup = supervisor();
    let mut cmd = Command::new(["head", "-c", "100000"], slash());
    cmd.stdio = Stdio::Pipes { stdin: true };
    let (p, _) = sup.spawn(cmd, SpawnOptions { keep: true, ..Default::default() }).unwrap();
    let data = vec![b'x'; 8 << 20];
    assert!(p.write_stdin(&data, Some(0)).await.is_err(), "the reader went away mid-write");
    let accepted = p.stdin_offset();
    assert!((100_000..data.len() as u64).contains(&accepted), "offset {accepted}");
    p.wait().await;
}

#[tokio::test]
async fn a_blocked_stdin_writer_does_not_hold_back_the_exit() {
    let sup = supervisor();
    // The background child keeps stdin open without reading it, and lives on
    // because the record is kept; the leader exits at once. An asynchronous list
    // starts with stdin on /dev/null, so it gets the pipe through another descriptor.
    let mut cmd = sh("exec 3<&0; sleep 30 <&3 3<&- >/dev/null 2>&1 & exit 0");
    cmd.stdio = Stdio::Pipes { stdin: true };
    let (p, _) = sup.spawn(cmd, SpawnOptions { keep: true, ..Default::default() }).unwrap();
    let writer = {
        let p = Arc::clone(&p);
        tokio::spawn(async move { p.write_stdin(&vec![0u8; 8 << 20], None).await })
    };
    let exit = tokio::time::timeout(Duration::from_secs(10), p.wait()).await.expect("exit published");
    assert_eq!(exit.status, ExitStatus::Exited(0));
    let written = tokio::time::timeout(Duration::from_secs(10), writer).await.expect("writer released").unwrap();
    assert!(matches!(written, Err(Error::ProcessExited(_))), "{written:?}");
    p.kill_tree();
}

#[tokio::test]
async fn stdin_offset_is_readable_while_a_write_is_blocked() {
    let sup = supervisor();
    let mut cmd = sh("exec 3<&0 0</dev/null; echo ready; sleep 30");
    cmd.stdio = Stdio::Pipes { stdin: true };
    let (p, reader) = sup.spawn(cmd, attached()).unwrap();
    let Some(Item::Chunk(_)) = reader.unwrap().next().await else { panic!("expected output") };
    assert_eq!(p.write_stdin(b"abc", None).await.unwrap(), 3);
    let writer = {
        let p = Arc::clone(&p);
        tokio::spawn(async move { p.write_stdin(&vec![0u8; 8 << 20], None).await })
    };
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!writer.is_finished(), "nothing reads stdin, so the write stays blocked");
    let offset = p.stdin_offset();
    assert!((3..8 << 20).contains(&offset), "offset {offset}");
    p.kill_tree();
    p.wait().await;
    assert!(writer.await.unwrap().is_err());
}

#[tokio::test]
async fn signals_never_target_a_reaped_leader_pid() {
    let sup = Supervisor::new(Config { drain_grace: Duration::from_secs(30), ..Config::default() }, None).unwrap();
    // The background child holds stdout, so output keeps draining (and the
    // status stays Running) after the leader is reaped.
    let opts = SpawnOptions { keep: true, attach: Some(Delivery::Lossy), ..Default::default() };
    let (p, reader) = sup.spawn(sh("sleep 30 & echo $!"), opts).unwrap();
    let Some(Item::Chunk(c)) = reader.unwrap().next().await else { panic!("expected pid") };
    let holder: i32 = String::from_utf8_lossy(&c.data).trim().parse().unwrap();
    let leader = std::path::PathBuf::from(format!("/proc/{}", p.pid()));
    let deadline = Instant::now() + Duration::from_secs(10);
    while leader.exists() {
        assert!(Instant::now() < deadline, "leader was not reaped");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(matches!(p.status(), Status::Running));

    // The leader's pid, and with it the group id, may already name another
    // process.
    p.signal(libc::SIGTERM, SignalTarget::Group).unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(alive(holder), "a signal after the leader was reaped went to its old group");

    p.kill_tree();
    let exit = tokio::time::timeout(Duration::from_secs(10), p.wait()).await.expect("exit published");
    assert_eq!(exit.status, ExitStatus::Exited(0));
    let deadline = Instant::now() + Duration::from_secs(10);
    while alive(holder) {
        assert!(Instant::now() < deadline, "kill_tree left the group running");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

fn alive(pid: i32) -> bool {
    std::path::Path::new(&format!("/proc/{pid}")).exists() && !is_zombie(pid)
}

#[tokio::test]
async fn an_owned_process_dies_with_its_owner() {
    let sup = supervisor();
    let opts = SpawnOptions { keep: true, ..Default::default() };
    let (p, _) = sup.spawn(sh("sleep 30"), opts.clone()).unwrap();
    drop(axe::Owned::new(Arc::clone(&p)));
    let exit = tokio::time::timeout(Duration::from_secs(10), p.wait()).await.expect("killed");
    assert_eq!(exit.status, ExitStatus::Signaled(libc::SIGKILL));

    // Dropping the owner of a finished process does nothing.
    let (done, _) = sup.spawn(sh("exit 4"), opts).unwrap();
    let owned = axe::Owned::new(Arc::clone(&done));
    assert_eq!(owned.wait().await.status, ExitStatus::Exited(4));
    drop(owned);
    assert_eq!(done.wait().await.status, ExitStatus::Exited(4));
}

async fn drain(mut events: axe::Events) -> (Vec<u8>, Option<axe::Exit>) {
    let (mut out, mut exit) = (Vec::new(), None);
    while let Some(e) = events.next().await {
        assert!(exit.is_none(), "nothing follows the exit");
        match e {
            axe::Event::Output(Item::Chunk(c)) => out.extend_from_slice(&c.data),
            axe::Event::Output(Item::Gap { from, to }) => panic!("unexpected gap {from}..{to}"),
            axe::Event::Exited(e) => exit = Some(e),
        }
    }
    (out, exit)
}

#[tokio::test]
async fn events_follow_output_to_the_exit_or_snapshot_what_is_retained() {
    let sup = supervisor();
    let (p, _) = sup
        .spawn(sh("echo one; sleep 0.2; echo two; exit 5"), SpawnOptions { keep: true, ..Default::default() })
        .unwrap();
    let follow = p.events(p.reader(Some(0), Delivery::Lossless).unwrap(), axe::Replay::Follow);
    let (out, exit) = drain(follow).await;
    assert_eq!(out, b"one\ntwo\n");
    assert_eq!(exit.unwrap().status, ExitStatus::Exited(5));

    let (after, exit) = drain(p.events(p.reader(Some(4), Delivery::Lossy).unwrap(), axe::Replay::Snapshot)).await;
    assert_eq!(after, b"two\n");
    assert_eq!(exit.unwrap().status, ExitStatus::Exited(5), "a snapshot of an exited process ends with the exit");

    let (running, reader) = sup.spawn(sh("echo ready; sleep 30"), attached()).unwrap();
    let mut reader = reader.unwrap();
    let Some(Item::Chunk(_)) = reader.next().await else { panic!("expected output") };
    let (now, exit) =
        drain(running.events(running.reader(None, Delivery::Lossy).unwrap(), axe::Replay::Snapshot)).await;
    assert_eq!(now, b"ready\n");
    assert!(exit.is_none(), "a snapshot of a running process has no exit");
    running.kill_tree();
    running.wait().await;
}

#[tokio::test]
async fn capture_keeps_a_prefix_within_its_limits_and_the_supervisor_budget() {
    let sup = Supervisor::new(
        Config { capture_budget_bytes: 1000, drain_grace: Duration::from_millis(300), ..Config::default() },
        None,
    )
    .unwrap();
    let limits = axe::CaptureLimits { stdout_bytes: 4, stderr_bytes: 0 };
    let r = sup.capture(sh("echo hello; echo oops >&2; exit 2"), limits).await.unwrap();
    assert_eq!(r.exit.status, ExitStatus::Exited(2));
    assert_eq!(&r.stdout.data[..], b"hell");
    assert!(r.stdout.truncated);
    assert_eq!(&r.stderr.data[..], b"oops\n");
    assert!(!r.stderr.truncated);
    drop(r);

    // A held capture uses up the budget, so the next one is cut short
    // instead of waiting; releasing it frees the budget.
    let big = sup.capture(sh("head -c 1000 /dev/zero"), axe::CaptureLimits::default()).await.unwrap();
    assert_eq!(big.stdout.data.len(), 1000);
    let starved = sup.capture(sh("echo hi"), axe::CaptureLimits::default()).await.unwrap();
    assert!(starved.stdout.data.is_empty() && starved.stdout.truncated);
    drop(big);
    let fed = sup.capture(sh("echo hi"), axe::CaptureLimits::default()).await.unwrap();
    assert_eq!(&fed.stdout.data[..], b"hi\n");
    assert!(sup.list().is_empty(), "captured processes are not kept");
}

#[tokio::test]
async fn dropping_a_capture_kills_its_process() {
    let sup = supervisor();
    let capture = sup.capture(sh("sleep 30"), axe::CaptureLimits::default());
    let _ = tokio::time::timeout(Duration::from_millis(300), capture).await;
    let deadline = Instant::now() + Duration::from_secs(10);
    while !sup.list().is_empty() {
        assert!(Instant::now() < deadline, "the abandoned capture's process is still tracked");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test]
async fn processes_list_in_spawn_order_and_ids_round_trip() {
    let sup = supervisor();
    let opts = SpawnOptions { keep: true, ..Default::default() };
    let mut ids = Vec::new();
    for _ in 0..20 {
        ids.push(sup.spawn(sh("true"), opts.clone()).unwrap().0.id());
    }
    assert_eq!(sup.list().iter().map(|p| p.id()).collect::<Vec<_>>(), ids);
    let text = ids[0].to_string();
    assert_eq!(text.len(), 32);
    assert_eq!(text.parse::<axe::ProcessId>().unwrap(), ids[0]);
    assert!(text.to_uppercase().parse::<axe::ProcessId>().is_err(), "one spelling per id");
    assert!("+1".parse::<axe::ProcessId>().is_err());
}

/// Spawns `n` copies at once from separate threads and returns the distinct
/// processes that came back.
async fn spawn_at_once(
    sup: &Arc<Supervisor>,
    n: usize,
    script: &'static str,
    opts: SpawnOptions,
) -> Vec<Arc<axe::Process>> {
    let barrier = Arc::new(Barrier::new(n));
    let tasks: Vec<_> = (0..n)
        .map(|_| {
            let (sup, barrier, opts) = (Arc::clone(sup), Arc::clone(&barrier), opts.clone());
            tokio::task::spawn_blocking(move || {
                barrier.wait();
                sup.spawn(sh(script), opts).ok().map(|(p, _)| p)
            })
        })
        .collect();
    let mut processes: Vec<Arc<axe::Process>> = Vec::new();
    for t in tasks {
        if let Some(p) = t.await.unwrap()
            && !processes.iter().any(|q| q.id() == p.id())
        {
            processes.push(p);
        }
    }
    processes
}

#[tokio::test(flavor = "multi_thread")]
async fn concurrent_spawns_with_one_request_id_start_one_process() {
    let sup = supervisor();
    let opts = SpawnOptions { keep: true, request_id: Some("req".into()), ..Default::default() };
    let started = spawn_at_once(&sup, 8, "sleep 30", opts).await;
    assert_eq!(started.len(), 1, "every spawn returns the first one's process");
    assert_eq!(sup.list().len(), 1);
    sup.shutdown(Duration::from_secs(5)).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn concurrent_spawns_with_one_name_start_one_process() {
    let sup = supervisor();
    let opts = SpawnOptions { keep: true, name: Some("build".into()), ..Default::default() };
    let started = spawn_at_once(&sup, 8, "sleep 30", opts).await;
    assert_eq!(started.len(), 1, "the other spawns fail with a conflict");
    assert_eq!(sup.list().len(), 1);
    sup.shutdown(Duration::from_secs(5)).await;
}

#[tokio::test]
async fn a_failed_launch_frees_its_name_and_request_id() {
    let sup = supervisor();
    let opts = SpawnOptions { keep: true, name: Some("n".into()), request_id: Some("r".into()), ..Default::default() };
    assert!(sup.spawn(Command::new(["/no/such/binary"], slash()), opts.clone()).is_err());
    let (p, _) = sup.spawn(sh("true"), opts).expect("name and request id are free again");
    p.wait().await;
}

#[tokio::test]
async fn forgetting_a_record_leaves_a_newer_holder_of_its_name_and_request_id() {
    let sup = supervisor();
    let opts = SpawnOptions { keep: true, request_id: Some("r".into()), name: Some("n".into()), ..Default::default() };
    let (first, _) = sup.spawn(sh("true"), opts.clone()).unwrap();
    first.wait().await;
    // A request id is reused only after its process is forgotten; take it
    // back through a second record so the first can be forgotten later.
    let (second, _) = sup.spawn(sh("sleep 30"), SpawnOptions { request_id: None, ..opts.clone() }).unwrap();
    sup.remove(first.id(), IfRunning::Fail).await.unwrap();
    assert_eq!(sup.get_by_name("n").unwrap().id(), second.id(), "forgetting the first left the name alone");
    let (third, _) = sup.spawn(sh("sleep 30"), SpawnOptions { name: None, ..opts.clone() }).unwrap();
    sup.remove(second.id(), IfRunning::Kill).await.unwrap();
    let repeat = sup.spawn(sh("sleep 30"), SpawnOptions { name: None, ..opts }).unwrap().0;
    assert_eq!(repeat.id(), third.id(), "the request id still names the third");
    sup.shutdown(Duration::from_secs(5)).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn shutdown_reaches_spawns_that_were_still_launching() {
    for _ in 0..10 {
        let sup = supervisor();
        let n = 16;
        let barrier = Arc::new(Barrier::new(n + 1));
        let tasks: Vec<_> = (0..n)
            .map(|_| {
                let (sup, barrier) = (Arc::clone(&sup), Arc::clone(&barrier));
                tokio::task::spawn_blocking(move || {
                    barrier.wait();
                    sup.spawn(sh("trap '' TERM; sleep 30"), SpawnOptions { keep: true, ..Default::default() }).ok()
                })
            })
            .collect();
        let b = Arc::clone(&barrier);
        tokio::task::spawn_blocking(move || b.wait()).await.unwrap();
        sup.shutdown(Duration::from_millis(100)).await;
        for t in tasks {
            if let Some((p, _)) = t.await.unwrap() {
                let running = matches!(p.status(), Status::Running);
                p.kill_tree();
                assert!(!running, "a process spawned during shutdown outlived it");
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn drain_grace_never_cuts_off_a_lossless_reader() {
    let sup = Supervisor::new(
        Config {
            default_retain_bytes: 64 << 10,
            chunk_size: 64 << 10,
            drain_grace: Duration::from_millis(200),
            ..Config::default()
        },
        None,
    )
    .unwrap();
    let (p, reader) = sup.spawn(sh("head -c 150000 /dev/zero"), attached()).unwrap();
    // The reader stalls well past the grace while the log is full.
    tokio::time::sleep(Duration::from_secs(1)).await;
    let (out, _) = collect(reader.unwrap()).await;
    assert_eq!(out.len(), 150_000);
    assert_eq!(p.wait().await.status, ExitStatus::Exited(0));
}

#[tokio::test]
async fn drain_grace_bounds_the_wait_for_descendants_holding_output() {
    let sup = supervisor();
    let started = Instant::now();
    let (p, reader) = sup.spawn(sh("echo hi; sleep 30 &"), attached()).unwrap();
    let (out, _) = collect(reader.unwrap()).await;
    assert_eq!(out, b"hi\n");
    assert_eq!(p.wait().await.status, ExitStatus::Exited(0));
    assert!(started.elapsed() < Duration::from_secs(5), "{:?}", started.elapsed());
    p.kill_tree();
}

#[tokio::test]
async fn a_background_job_that_writes_after_the_drain_grace_keeps_running() {
    let sup = supervisor();
    let dir = tempfile::tempdir().unwrap();
    let done = dir.path().join("done");
    let script = format!("(sleep 1; echo late; touch '{}') &", done.display());
    let (p, reader) = sup.spawn(sh(&script), attached()).unwrap();
    collect(reader.unwrap()).await;
    assert_eq!(p.wait().await.status, ExitStatus::Exited(0));
    let started = Instant::now();
    while !done.exists() && started.elapsed() < Duration::from_secs(10) {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(done.exists(), "the job was killed when it wrote to its output");
}

#[tokio::test]
async fn an_unkept_process_group_dies_as_soon_as_the_leader_is_reaped() {
    let sup = Supervisor::new(Config { drain_grace: Duration::from_secs(60), ..Config::default() }, None).unwrap();
    let opts = SpawnOptions { attach: Some(Delivery::Lossless), ..Default::default() };
    let (p, reader) = sup.spawn(sh("echo hi; sleep 60 &"), opts).unwrap();
    let (out, _) = tokio::time::timeout(Duration::from_secs(10), collect(reader.unwrap()))
        .await
        .expect("the leftover holding stdout dies with the leader, not after the drain grace");
    assert_eq!(out, b"hi\n");
    assert_eq!(p.wait().await.status, ExitStatus::Exited(0));
}

#[tokio::test]
async fn an_argument_over_the_kernels_limit_is_an_invalid_argument() {
    let long = "x".repeat(200 << 10);
    let err = supervisor().spawn(Command::new(["echo", long.as_str()], slash()), attached()).err();
    assert!(matches!(err, Some(Error::InvalidArgument(ref m)) if m.contains("too long")), "{err:?}");
}

#[test]
fn nonsense_configs_are_refused() {
    let refused = |config: Config| matches!(Supervisor::new(config, None), Err(Error::InvalidArgument(_)));
    assert!(refused(Config { chunk_size: 0, ..Config::default() }));
    assert!(refused(Config { max_processes: 0, ..Config::default() }));
    assert!(refused(Config { default_retain_bytes: 2 << 20, max_retain_bytes: 1 << 20, ..Config::default() }));

    let raised = Supervisor::new(
        Config {
            chunk_size: 4 << 20,
            default_retain_bytes: 1 << 20,
            max_retain_bytes: 2 << 20,
            output_budget_bytes: 1 << 20,
            ..Config::default()
        },
        None,
    )
    .unwrap();
    let c = raised.config();
    assert_eq!((c.default_retain_bytes, c.max_retain_bytes), (4 << 20, 4 << 20), "retention holds a chunk");
    assert_eq!(c.output_budget_bytes, 4 << 20, "the budget holds the raised maximum window");
}

#[tokio::test]
async fn end_input_sends_a_terminal_eof_once_without_moving_the_stdin_offset() {
    let sup = supervisor();
    let mut cmd = Command::new(["cat"], slash());
    cmd.stdio = Stdio::Pty(None);
    let (p, reader) = sup.spawn(cmd, attached()).unwrap();
    assert_eq!(p.write_stdin(b"hi\n", Some(0)).await.unwrap(), 3);
    p.end_input().await.unwrap();
    p.end_input().await.expect("ending input again does nothing");
    assert_eq!(p.stdin_offset(), 3, "the end-of-file character is not input");
    assert_eq!(p.write_stdin(b"hi\n", Some(0)).await.unwrap(), 3, "a retried write is still acknowledged");
    let more = p.write_stdin(b"more\n", None).await;
    assert!(matches!(more, Err(Error::FailedPrecondition(_) | Error::ProcessExited(_))), "{more:?}");
    let exit = tokio::time::timeout(Duration::from_secs(10), p.wait()).await.expect("cat saw end of input");
    assert_eq!(exit.status, ExitStatus::Exited(0));
    let (out, _) = collect(reader.unwrap()).await;
    assert!(String::from_utf8_lossy(&out).contains("hi"), "{out:?}");
}

#[tokio::test]
async fn end_input_closes_a_stdin_pipe_and_is_idempotent() {
    let sup = supervisor();
    let mut cmd = Command::new(["cat"], slash());
    cmd.stdio = Stdio::Pipes { stdin: true };
    let (p, reader) = sup.spawn(cmd, attached()).unwrap();
    p.write_stdin(b"abc", Some(0)).await.unwrap();
    p.end_input().await.unwrap();
    p.end_input().await.unwrap();
    let (out, _) = collect(reader.unwrap()).await;
    assert_eq!(out, b"abc");
    assert_eq!(p.wait().await.status, ExitStatus::Exited(0));
    p.end_input().await.expect("after the exit too");
}

#[tokio::test]
async fn a_program_is_found_on_the_commands_own_path_and_keeps_its_name() {
    let sup = supervisor();
    let mut cmd = sh("tr '\\0' ' ' < /proc/$$/cmdline; [ -t 0 ] || cat");
    cmd.env.push(("PATH".into(), "/nonexistent:/usr/bin:/bin".into()));
    let (p, reader) = sup.spawn(cmd, attached()).unwrap();
    let (out, _) = collect(reader.unwrap()).await;
    assert!(String::from_utf8_lossy(&out).starts_with("sh -c "), "{out:?}");
    assert_eq!(p.wait().await.status, ExitStatus::Exited(0), "stdin is /dev/null, so cat ends at once");

    let mut missing = Command::new(["no-such-program"], slash());
    missing.env.push(("PATH".into(), "/usr/bin:/bin".into()));
    let err = sup.spawn(missing, attached()).unwrap_err();
    assert!(matches!(err, Error::NotFound(_)), "{err:?}");
}

#[tokio::test]
async fn children_get_blocking_stdio() {
    let sup = supervisor();
    let mut cmd = sh("for fd in 0 1 2; do grep '^flags' /proc/self/fdinfo/$fd; done");
    cmd.stdio = Stdio::Pipes { stdin: true };
    let (p, reader) = sup.spawn(cmd, attached()).unwrap();
    let (out, _) = collect(reader.unwrap()).await;
    let text = String::from_utf8_lossy(&out);
    assert_eq!(text.lines().count(), 3, "{text}");
    for line in text.lines() {
        let flags = u32::from_str_radix(line.split_whitespace().nth(1).unwrap(), 8).unwrap();
        assert_eq!(flags & libc::O_NONBLOCK as u32, 0, "{line}");
    }
    p.end_input().await.unwrap();
    p.wait().await;
}
