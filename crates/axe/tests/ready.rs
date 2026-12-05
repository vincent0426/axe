#![allow(clippy::unwrap_used, clippy::expect_used, reason = "test code")]
use std::num::NonZeroU16;
use std::sync::Arc;
use std::time::{Duration, Instant};

use axe::fs::Root;
use axe::{Command, Config, Error, ExitStatus, Process, Ready, ReadyOutput, SpawnOptions, Status, Supervisor, Waited};

fn spawn(script: &str) -> (Arc<Supervisor>, Arc<Process>) {
    let sup = Supervisor::new(Config::default(), None).unwrap();
    let cmd = Command::new(["bash", "-c", script], Root::new("/").unwrap().dir(".").unwrap());
    let (p, _) = sup.spawn(cmd, SpawnOptions { keep: true, ..SpawnOptions::default() }).unwrap();
    (sup, p)
}

fn output(text: &str) -> Ready {
    Ready::Output(ReadyOutput::new(text.into()).unwrap())
}

const LONG: Duration = Duration::from_secs(20);

#[tokio::test]
async fn a_process_is_ready_once_it_prints_the_text() {
    let (_sup, p) = spawn("echo starting; sleep 0.3; printf 'listening on '; sleep 0.2; echo :8080; sleep 30");
    let started = Instant::now();
    assert_eq!(p.wait_ready(&output("listening on :8080"), LONG).await.unwrap(), Waited::Ready);
    assert!(started.elapsed() >= Duration::from_millis(500), "the text arrives in two pieces after 0.5 s");
    assert_eq!(p.status(), Status::Running);
    assert_eq!(p.wait_ready(&output("starting"), LONG).await.unwrap(), Waited::Ready, "output from the start counts");
    p.kill_tree();
}

#[tokio::test]
async fn a_process_that_exits_first_is_reported_exited() {
    let (_sup, p) = spawn("echo almost ready; exit 4");
    let Waited::Exited(exit) = p.wait_ready(&output("ready!"), LONG).await.unwrap() else { panic!("not exited") };
    assert_eq!(exit.status, ExitStatus::Exited(4));
    let port = Ready::Port(NonZeroU16::new(1).unwrap());
    assert!(matches!(p.wait_ready(&port, LONG).await.unwrap(), Waited::Exited(_)));
}

#[tokio::test]
async fn waiting_ends_at_the_timeout() {
    let (_sup, p) = spawn("sleep 30");
    let started = Instant::now();
    assert_eq!(p.wait_ready(&output("never"), Duration::from_millis(300)).await.unwrap(), Waited::TimedOut);
    assert!(started.elapsed() < Duration::from_secs(5));
    p.kill_tree();
}

#[tokio::test]
async fn a_process_is_ready_once_something_listens_on_the_port() {
    let port = unused_port();
    let (_sup, p) = spawn(&format!("sleep 0.5; exec python3 -m http.server -b 127.0.0.1 {port}"));
    let ready = Ready::Port(NonZeroU16::new(port).unwrap());
    let started = Instant::now();
    assert_eq!(p.wait_ready(&ready, LONG).await.unwrap(), Waited::Ready);
    assert!(started.elapsed() >= Duration::from_millis(500));
    std::net::TcpStream::connect(("127.0.0.1", port)).expect("the server accepts connections");
    p.kill_tree();
}

#[test]
fn the_text_to_wait_for_is_not_empty_and_bounded() {
    assert!(matches!(ReadyOutput::new(String::new()), Err(Error::InvalidArgument(_))));
    assert!(matches!(ReadyOutput::new("x".repeat(axe::MAX_READY_OUTPUT + 1)), Err(Error::LimitExceeded(_))));
    assert!(ReadyOutput::new("x".repeat(axe::MAX_READY_OUTPUT)).is_ok());
}

/// A free port below the kernel's ephemeral range (from 32768 by default),
/// so no socket another test binds to port 0 can take it meanwhile.
fn unused_port() -> u16 {
    let start = 20_000 + (std::process::id() % 10_000) as u16;
    (start..32_768).find(|&p| std::net::TcpListener::bind(("127.0.0.1", p)).is_ok()).expect("a free port")
}
