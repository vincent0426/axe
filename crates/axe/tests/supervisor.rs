use std::sync::Arc;
use std::time::{Duration, Instant};

use axe::output::{Item, Reader, Stream};
use axe::{Command, Config, Error, ExitStatus, Limits, SpawnOptions, Status, Stdio, Supervisor, WinSize};

fn supervisor() -> Arc<Supervisor> {
    Supervisor::new(Config { drain_grace: Duration::from_millis(300), ..Config::default() }, None)
}

fn sh(script: &str) -> Command {
    Command::new(["sh", "-c", script], "/")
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

const ATTACHED: SpawnOptions = SpawnOptions { retain_bytes: 0, keep: true, attach: Some(true) };

#[tokio::test]
async fn attached_reader_sees_all_output_then_exit_code() {
    let sup = supervisor();
    let (p, reader) = sup.spawn(sh("echo out; echo err >&2; exit 3"), ATTACHED).unwrap();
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

    let mut first = p.reader(None, false);
    let Some(Item::Chunk(c)) = first.next().await else { panic!("expected output") };
    assert_eq!(&c.data[..], b"one\n");
    drop(first);

    p.wait().await;
    let again = sup.get(p.id()).expect("finished process is retained");
    let (out, _) = collect(again.reader(Some(0), false)).await;
    assert_eq!(out, b"one\ntwo\n");

    let (tail, _) = collect(again.reader(Some(4), false)).await;
    assert_eq!(tail, b"two\n");
}

#[tokio::test]
async fn unkept_process_disappears_after_exit() {
    let sup = supervisor();
    let (p, reader) = sup.spawn(sh("true"), SpawnOptions { attach: Some(true), ..Default::default() }).unwrap();
    collect(reader.unwrap()).await;
    p.wait().await;
    assert!(sup.get(p.id()).is_none());
}

#[tokio::test]
async fn signal_death_reports_128_plus_signal() {
    let sup = supervisor();
    let (p, _) = sup.spawn(sh("sleep 30"), SpawnOptions { keep: true, ..Default::default() }).unwrap();
    p.signal(libc::SIGTERM, false).unwrap();
    let exit = p.wait().await;
    assert_eq!(exit.status, ExitStatus::Signaled(libc::SIGTERM));
    assert_eq!(exit.status.code(), 128 + 15);
}

#[tokio::test]
async fn stdin_pipe_delivers_bytes_and_eof() {
    let sup = supervisor();
    let mut cmd = Command::new(["cat"], "/");
    cmd.stdio = Stdio::Pipes { stdin: true };
    let (p, reader) = sup.spawn(cmd, ATTACHED).unwrap();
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
    let (p, reader) = sup.spawn(cmd, ATTACHED).unwrap();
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
    let (p, reader) = sup.spawn(sh("sleep 60 & echo $!; wait"), ATTACHED).unwrap();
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
    assert!(exit.timed_out);
    assert_eq!(exit.status, ExitStatus::Signaled(libc::SIGKILL));
}

#[tokio::test]
async fn background_child_holding_stdout_does_not_hang_exit() {
    let sup = supervisor();
    let started = Instant::now();
    let (p, reader) = sup.spawn(sh("echo hi; sleep 30 &"), ATTACHED).unwrap();
    let (out, _) = collect(reader.unwrap()).await;
    assert_eq!(out, b"hi\n");
    assert_eq!(p.wait().await.status, ExitStatus::Exited(0));
    assert!(started.elapsed() < Duration::from_secs(5));
}

#[tokio::test]
async fn missing_program_is_not_found() {
    let sup = supervisor();
    let err = sup.spawn(Command::new(["/no/such/binary"], "/"), ATTACHED).unwrap_err();
    assert!(matches!(err, Error::NotFound(_)), "{err:?}");
}

#[tokio::test]
async fn remove_requires_kill_for_running_processes() {
    let sup = supervisor();
    let (p, _) = sup.spawn(sh("sleep 30"), SpawnOptions { keep: true, ..Default::default() }).unwrap();
    assert!(matches!(sup.remove(p.id(), false).await, Err(Error::FailedPrecondition(_))));
    sup.remove(p.id(), true).await.unwrap();
    assert!(sup.get(p.id()).is_none());
    assert!(matches!(p.status(), Status::Exited(_)));
}

#[tokio::test]
async fn shutdown_terminates_then_kills() {
    let sup = supervisor();
    let opts = SpawnOptions { keep: true, ..Default::default() };
    let (polite, _) = sup.spawn(sh("sleep 30"), opts).unwrap();
    let (stubborn, _) = sup.spawn(sh("trap '' TERM; sleep 30"), opts).unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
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
    );
    let opts = SpawnOptions { retain_bytes: 2 << 20, keep: true, attach: None };
    let (done, _) = sup.spawn(sh("true"), opts).unwrap();
    done.wait().await;
    let (running, _) = sup.spawn(sh("sleep 30"), opts).unwrap();

    let (second, _) = sup.spawn(sh("sleep 30"), opts).unwrap();
    assert!(sup.get(done.id()).is_none(), "the finished record made room");

    let err = sup.spawn(sh("true"), opts).unwrap_err();
    assert!(matches!(err, Error::ResourceExhausted(_)), "{err:?}");

    sup.remove(second.id(), true).await.unwrap();
    sup.spawn(sh("true"), opts).expect("removal returned the reservation");
    running.kill_tree();
}

#[tokio::test]
async fn request_id_makes_spawn_idempotent() {
    let sup = supervisor();
    let mut cmd = sh("sleep 30");
    cmd.request_id = Some("req-1".into());
    let opts = SpawnOptions { keep: true, ..Default::default() };
    let (first, _) = sup.spawn(cmd.clone(), opts).unwrap();
    let (again, _) = sup.spawn(cmd, opts).unwrap();
    assert_eq!(first.handle(), again.handle());
    assert_eq!(sup.list().len(), 1);
    first.kill_tree();
}

#[tokio::test]
async fn names_are_unique_among_running_processes_only() {
    let sup = supervisor();
    let mut cmd = sh("sleep 0.2");
    cmd.name = Some("build".into());
    let opts = SpawnOptions { keep: true, ..Default::default() };
    let (first, _) = sup.spawn(cmd.clone(), opts).unwrap();
    assert!(matches!(sup.spawn(cmd.clone(), opts), Err(Error::Conflict(_))));
    assert_eq!(sup.get_by_name("build").unwrap().handle(), first.handle());
    first.wait().await;
    assert_eq!(sup.get_by_name("build").unwrap().handle(), first.handle(), "a finished process keeps its name");
    let (second, _) = sup.spawn(cmd, opts).expect("the name is free once its process exits");
    assert_ne!(second.handle(), first.handle());
    assert_eq!(sup.get_by_name("build").unwrap().handle(), second.handle(), "the running process wins");
    assert_eq!(sup.get_by_handle(first.handle()).unwrap().id(), first.id(), "finished records stay addressable");
}

#[tokio::test]
async fn stdin_offsets_make_retried_writes_safe() {
    let sup = supervisor();
    let mut cmd = Command::new(["cat"], "/");
    cmd.stdio = Stdio::Pipes { stdin: true };
    let (p, reader) = sup.spawn(cmd, ATTACHED).unwrap();
    assert_eq!(p.write_stdin(b"abc", Some(0)).await.unwrap(), 3);
    assert_eq!(p.write_stdin(b"abc", Some(0)).await.unwrap(), 3, "a retried write is acknowledged, not repeated");
    assert_eq!(p.write_stdin(b"cde", Some(2)).await.unwrap(), 5, "an overlapping retry writes only the new bytes");
    assert!(matches!(p.write_stdin(b"x", Some(9)).await, Err(Error::FailedPrecondition(_))));
    p.close_stdin().await.unwrap();
    let (out, _) = collect(reader.unwrap()).await;
    assert_eq!(out, b"abcde");
}
