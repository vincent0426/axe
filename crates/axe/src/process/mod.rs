//! One supervised process: how it is launched, its I/O, and its lifecycle.

use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use crate::error::Error;
use crate::reaper::{ExitStatus, Usage};

mod clone;
mod events;
mod handle;
mod monitor;
mod pool;
mod ready;
mod spawn;

pub use events::{Event, Events, Replay};
pub use handle::{Owned, Process, SignalTarget};
pub use ready::{MAX_READY_OUTPUT, Ready, ReadyOutput, Waited};
pub(crate) use spawn::{LaunchConfig, launch};

/// A process's identity: 128 random bits, never reused, independent of the
/// host pid. It prints, and parses back, as 32 lowercase hex digits.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ProcessId(u128);

impl ProcessId {
    pub(crate) fn random() -> Self {
        let mut buf = [0u8; 16];
        let n = rustix::rand::getrandom(&mut buf, rustix::rand::GetRandomFlags::empty());
        assert_eq!(n.ok(), Some(buf.len()), "getrandom failed");
        ProcessId(u128::from_be_bytes(buf))
    }
}

impl std::fmt::Display for ProcessId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:032x}", self.0)
    }
}

/// Accepts exactly what [`Display`](std::fmt::Display) prints, so each id
/// has one spelling.
impl FromStr for ProcessId {
    type Err = Error;

    fn from_str(s: &str) -> Result<Self, Error> {
        if s.len() != 32 || !s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')) {
            return Err(Error::InvalidArgument(format!("malformed process id {s:?}")));
        }
        u128::from_str_radix(s, 16)
            .map(ProcessId)
            .map_err(|_| Error::InvalidArgument(format!("malformed process id {s:?}")))
    }
}

/// A working directory inside a [`Root`](crate::fs::Root), from
/// [`Root::dir`](crate::fs::Root::dir); nothing else can make one.
///
/// It holds the directory's host path as resolution found it, and the
/// kernel resolves that path again when the process starts. Resolution
/// itself cannot leave the root, but a component swapped for a symlink
/// between the two lookups can still redirect the starting directory. That
/// is a narrow race, and it grants the process nothing it could not do
/// itself with `chdir`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct WorkDir {
    path: PathBuf,
}

impl WorkDir {
    pub(crate) fn new(path: PathBuf) -> Self {
        WorkDir { path }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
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

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Stdio {
    /// Separate stdout and stderr pipes. `stdin` keeps a pipe open for
    /// writing; otherwise stdin is `/dev/null`.
    Pipes { stdin: bool },
    /// A pseudo-terminal as the controlling terminal of a new session. Output
    /// is reported as stdout. `None` leaves the kernel's default size.
    Pty(Option<WinSize>),
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
pub struct Limits {
    pub memory_bytes: Option<u64>,
    pub cpu_millis: Option<u32>,
    pub max_tasks: Option<u32>,
    /// The descriptor limit, soft and hard.
    pub open_files: Option<u64>,
    /// A soft descriptor limit that keeps the inherited hard limit, for an
    /// embedder that raised its own soft limit and wants children to start
    /// with the original, as Go's `os/exec` does. `open_files` wins.
    pub open_files_soft: Option<u64>,
    pub timeout: Option<Duration>,
}

/// What to run. How the supervisor tracks it is
/// [`SpawnOptions`](crate::SpawnOptions).
#[derive(Debug, Clone)]
pub struct Command {
    pub argv: Vec<String>,
    /// Applied on top of the embedding process's own environment.
    pub env: Vec<(String, String)>,
    pub cwd: WorkDir,
    pub stdio: Stdio,
    pub limits: Limits,
    /// Run as this user instead of the embedding process's.
    pub user: Option<User>,
    pub leftovers: Leftovers,
}

/// What happens to the rest of the tree when the leader exits on its own.
/// Kills, timeouts and a dropped [`Owned`] end the whole tree either way.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub enum Leftovers {
    /// Kill whatever the leader left running, unless the process is kept.
    #[default]
    Kill,
    /// Leave it running, as a shell leaves a background job. A cgroup
    /// outlives the leader until it empties.
    Leave,
}

/// Who a process runs as, from [`User::resolve`].
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct User {
    pub uid: u32,
    pub gid: u32,
    /// The `/etc/passwd` entry the user was resolved from: none for a uid
    /// without one, or for `uid:gid`.
    pub account: Option<Arc<Account>>,
}

impl User {
    /// A bare uid and gid, with no account.
    pub fn ids(uid: u32, gid: u32) -> Self {
        User { uid, gid, account: None }
    }
}

/// What a login as the user sets up besides its ids.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct Account {
    pub name: String,
    pub home: String,
    /// The supplementary groups, as `initgroups` finds them: the primary
    /// gid, then every group in `/etc/group` that lists the name.
    pub groups: Vec<u32>,
}

impl Command {
    pub fn new(argv: impl IntoIterator<Item = impl Into<String>>, cwd: WorkDir) -> Self {
        Command {
            argv: argv.into_iter().map(Into::into).collect(),
            env: Vec::new(),
            cwd,
            stdio: Stdio::Pipes { stdin: false },
            limits: Limits::default(),
            user: None,
            leftovers: Leftovers::Kill,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Exit {
    pub status: ExitStatus,
    pub usage: Usage,
    pub at: SystemTime,
    pub reason: ExitReason,
}

/// Why a process ended. When the engine killed the tree, the first cause
/// it acted on wins, whatever status that left; otherwise the status says.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum ExitReason {
    /// The leader exited on its own, with a status.
    Exited,
    /// A signal ended the leader, sent by anything but the engine:
    /// [`Process::signal`] included.
    Signaled,
    /// [`Limits::timeout`] ran out.
    TimedOut,
    /// The kernel killed the tree for exceeding its cgroup memory limit.
    /// Seen only with cgroups.
    OomKilled,
    /// A caller asked: [`Process::kill_tree`], or
    /// [`Supervisor::remove`](crate::Supervisor::remove) of a running process.
    Killed,
    /// The [`Owned`] handle was dropped, as when the client of a run goes
    /// away.
    OwnerGone,
    /// [`Supervisor::shutdown`](crate::Supervisor::shutdown) stopped it.
    Shutdown,
    /// The leader was reaped but its status was lost, so how it ended is
    /// not known. See [`ExitStatus::Unknown`].
    Unknown,
}

/// What a running process uses now, from [`Process::usage`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LiveUsage {
    pub scope: UsageScope,
    pub user_cpu: Duration,
    pub system_cpu: Duration,
    /// Memory in use: the cgroup's `memory.current`, or the leader's
    /// resident set.
    pub memory_bytes: u64,
    /// The cgroup's `memory.peak`. `None` for the leader alone, and on
    /// kernels before 5.19.
    pub peak_memory_bytes: Option<u64>,
    /// Tasks: the cgroup's `pids.current`, or the leader's threads.
    pub tasks: u64,
}

/// What a usage figure covers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UsageScope {
    /// The whole tree, from its cgroup.
    Tree,
    /// Only the leader, from `/proc`, for a process without a cgroup.
    Leader,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Status {
    Running,
    Exited(Exit),
}
