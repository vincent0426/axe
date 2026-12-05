//! AXE: an embeddable process execution engine for sandboxes.
//!
//! AXE runs inside an already-isolated environment (a container, a gVisor
//! pod, a microVM) and manages what happens there: launching processes with
//! pipes or PTYs, keeping their output replayable after clients disconnect,
//! reaping orphans, enforcing limits, and confining filesystem access to a
//! root directory. Isolation itself is the job of the surrounding runtime.
//!
//! # Quickstart
//!
//! Run a command, stream its output as it arrives, capture another command
//! whole, and use a confined workspace. `examples/embed.rs` is a longer
//! version, runnable with `cargo run -p axe --example embed`.
//!
//! ```no_run
//! use std::io::{Read, Write};
//! use axe::fs::{Opened, Root, WriteMode};
//! use axe::output::{Delivery, Item};
//! use axe::{CaptureLimits, Command, Config, Event, Replay, SpawnOptions, Supervisor};
//!
//! # async fn run() -> Result<(), Box<dyn std::error::Error>> {
//! // Every path a client names resolves inside this directory.
//! let root = Root::new("/workspace")?;
//! // `None`: no cgroups. Pass `axe::cgroup::Cgroups::setup(..)` to get
//! // whole-tree kill, memory and CPU limits.
//! let supervisor = Supervisor::new(Config::default(), None)?;
//!
//! // Working directories come from the root, so they lie inside it.
//! let command = Command::new(["sh", "-c", "echo hello; exit 3"], root.dir(".")?);
//! let options = SpawnOptions { attach: Some(Delivery::Lossless), keep: true, ..SpawnOptions::default() };
//! let (process, reader) = supervisor.spawn(command, options)?;
//! let mut events = process.events(reader.expect("attach returns a reader"), Replay::Follow);
//! while let Some(event) = events.next().await {
//!     match event {
//!         Event::Output(Item::Chunk(chunk)) => print!("{}", String::from_utf8_lossy(&chunk.data)),
//!         // A lossy reader, or one opened at an evicted offset, gets gaps.
//!         Event::Output(Item::Gap { .. }) => {}
//!         Event::Exited(exit) => println!("exit code {}", exit.status.code()),
//!     }
//! }
//!
//! // Or run to completion and keep the output, within bounds.
//! let run = supervisor.capture(Command::new(["uname", "-a"], root.dir(".")?), CaptureLimits::default()).await?;
//! print!("{}", String::from_utf8_lossy(&run.stdout.data));
//!
//! // Files appear only when committed; nothing resolves outside the root.
//! let mut upload = root.create("notes/hello.txt", 0o644, WriteMode::Replace)?;
//! upload.file().write_all(b"hello")?;
//! upload.commit()?;
//! if let Opened::File(mut file, _) = root.open("notes/hello.txt")? {
//!     let mut text = String::new();
//!     file.read_to_string(&mut text)?;
//! }
//! assert!(root.open("../etc/passwd").is_err());
//! assert!(root.open("/etc/passwd").is_err());
//!
//! supervisor.shutdown(std::time::Duration::from_secs(5)).await;
//! # Ok(())
//! # }
//! ```
//!
//! # The engine owns `wait`
//!
//! AXE reaps every child of the process with `wait4(-1)` from one thread,
//! and registers the process as a child subreaper so orphaned grandchildren
//! come back to it. A program that embeds AXE must not wait for children
//! itself: `std::process::Child::wait` and `tokio::process` would race with
//! the reaper. Start every process through [`Supervisor::spawn`].
//!
//! # Platforms
//!
//! AXE builds for Linux on x86_64 and aarch64 only: it starts processes
//! with raw `clone` system calls written for those two architectures.

#[cfg(not(target_os = "linux"))]
compile_error!("axe targets Linux");

mod capture;
pub mod cgroup;
mod error;
pub mod fs;
pub mod lifecycle;
pub mod output;
pub mod process;
pub mod reaper;
pub mod supervisor;
mod user;
pub mod watch;

pub use capture::{Capture, CaptureLimits, Captured, MAX_CAPTURE_BYTES};
pub use error::{Error, Result};
pub use process::{
    Account, Command, Event, Events, Exit, ExitReason, Leftovers, Limits, LiveUsage, MAX_READY_OUTPUT, Owned, Process,
    ProcessId, Ready, ReadyOutput, Replay, SignalTarget, Status, Stdio, UsageScope, User, Waited, WinSize, WorkDir,
};
pub use reaper::{ExitStatus, Usage};
pub use supervisor::{Config, IfRunning, SpawnOptions, Supervisor};
