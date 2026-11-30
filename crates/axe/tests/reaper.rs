//! Alone in its own binary, so no other test's children keep the reaper
//! awake.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::disallowed_methods, reason = "test code")]

use std::path::Path;
use std::time::{Duration, Instant};

use axe::reaper::Reaper;

/// As PID 1 the reaper inherits processes it never spawned, with no spawn
/// to wake it. A child started behind its back stands in for one.
#[test]
fn an_idle_reaper_still_collects_children_it_did_not_spawn() {
    let reaper = Reaper::global();
    // Long enough for the reaper to find no children and go idle.
    std::thread::sleep(Duration::from_millis(200));
    #[allow(clippy::zombie_processes, reason = "the reaper must collect it")]
    let child = std::process::Command::new("true").spawn().unwrap();
    let proc = format!("/proc/{}", child.id());
    let deadline = Instant::now() + Duration::from_secs(5);
    while Path::new(&proc).exists() {
        assert!(Instant::now() < deadline, "the exited child is still a zombie");
        std::thread::sleep(Duration::from_millis(20));
    }
    assert_eq!(reaper.orphans_reaped(), 1);
}
