//! One supervised process: how it is launched, its I/O, and its lifecycle.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::{Duration, SystemTime};

use crate::reaper::{ExitStatus, Usage};

mod handle;
mod monitor;
mod spawn;

pub use handle::Process;
pub(crate) use spawn::{LaunchConfig, launch};

/// Stable handle for a supervised process, independent of the host pid.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ProcessId(pub i32);

impl std::fmt::Display for ProcessId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WinSize {
    pub cols: u16,
    pub rows: u16,
}

impl WinSize {
    /// From wire sizes, which are wider than the kernel's.
    pub fn saturating(cols: u32, rows: u32) -> Self {
        WinSize { cols: cols.try_into().unwrap_or(u16::MAX), rows: rows.try_into().unwrap_or(u16::MAX) }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Stdio {
    /// Separate stdout and stderr pipes. `stdin` keeps a pipe open for
    /// writing; otherwise stdin is `/dev/null`.
    Pipes { stdin: bool },
    /// A pseudo-terminal as the controlling terminal of a new session. Output
    /// is reported as stdout. `None` leaves the kernel's default size.
    Pty(Option<WinSize>),
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Limits {
    pub memory_bytes: Option<u64>,
    pub cpu_millis: Option<u32>,
    pub max_tasks: Option<u32>,
    pub open_files: Option<u64>,
    pub timeout: Option<Duration>,
}

/// What to run. `cwd` is a host path, used as given and resolved again by
/// the kernel at spawn. [`Root::dir_path`](crate::fs::Root::dir_path) checks
/// that a client's directory lies inside the root, but a symlink swapped in
/// after that check can still redirect the working directory.
#[derive(Debug, Clone)]
pub struct Command {
    pub argv: Vec<String>,
    /// Applied on top of the daemon's own environment.
    pub env: Vec<(String, String)>,
    pub cwd: PathBuf,
    pub stdio: Stdio,
    pub limits: Limits,
    pub labels: BTreeMap<String, String>,
    /// Run as this user instead of the daemon's.
    pub user: Option<User>,
    /// Client-chosen name, unique among running processes.
    pub name: Option<String>,
    /// Idempotency key: spawning again with the same key returns the
    /// process the first spawn created.
    pub request_id: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct User {
    pub uid: u32,
    pub gid: u32,
}

impl Command {
    pub fn new(argv: impl IntoIterator<Item = impl Into<String>>, cwd: impl Into<PathBuf>) -> Self {
        Command {
            argv: argv.into_iter().map(Into::into).collect(),
            env: Vec::new(),
            cwd: cwd.into(),
            stdio: Stdio::Pipes { stdin: false },
            limits: Limits::default(),
            labels: BTreeMap::new(),
            user: None,
            name: None,
            request_id: None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Exit {
    pub status: ExitStatus,
    pub usage: Usage,
    pub at: SystemTime,
    pub timed_out: bool,
    pub oom_killed: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Status {
    Running,
    Exited(Exit),
}
