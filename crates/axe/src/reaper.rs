//! The single owner of `wait`.
//!
//! AXE reaps every child itself with `wait4(-1)`: as PID 1 it must collect
//! orphans, and as a subreaper it inherits orphaned grandchildren. Mixing that
//! with per-child waiting races, so nothing else in the process may wait.
//!
//! Spawning and reaping share one lock. A child that exits instantly is
//! therefore never reaped before its waiter is registered, and std's own
//! `waitpid` after a failed exec cannot lose the child to us.

#![allow(clippy::disallowed_methods, reason = "the reaper is the single owner of wait (AGENTS.md)")]

use std::collections::HashMap;
use std::io;
use std::os::fd::OwnedFd;
use std::process::Command;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, OnceLock};
use std::time::Duration;

use tokio::sync::oneshot;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExitStatus {
    Exited(i32),
    Signaled(i32),
}

impl ExitStatus {
    /// Shell convention: the exit status, or 128 + the signal number.
    pub fn code(self) -> i32 {
        match self {
            ExitStatus::Exited(c) => c,
            ExitStatus::Signaled(s) => 128 + s,
        }
    }

    pub fn signal(self) -> Option<i32> {
        match self {
            ExitStatus::Signaled(s) => Some(s),
            ExitStatus::Exited(_) => None,
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Usage {
    pub user_cpu: Duration,
    pub system_cpu: Duration,
    pub peak_memory_bytes: u64,
}

#[derive(Debug, Clone, Copy)]
pub struct Reaped {
    pub status: ExitStatus,
    pub usage: Usage,
}

/// How long the reaper sleeps with no children before looking again. As
/// PID 1 it also inherits processes it never spawned (from `docker exec`,
/// say), and nothing announces those.
const IDLE_POLL: Duration = Duration::from_secs(1);

#[derive(Debug, Default)]
struct Waiters {
    by_pid: HashMap<i32, Waiter>,
    spawned: u64,
}

#[derive(Debug)]
struct Waiter {
    exit: oneshot::Sender<Reaped>,
    reaped: Arc<AtomicBool>,
}

/// A child [`Reaper::spawn`] started.
#[derive(Debug)]
pub(crate) struct Spawned {
    pub pid: i32,
    /// Opened before the child could be reaped, so it names this child even
    /// if the child has already exited. `None` on kernels without pidfds.
    pub pidfd: Option<OwnedFd>,
    /// Set under the reaper's lock when the child is reaped, before its exit
    /// is sent: from then on its pid may name another process.
    pub reaped: Arc<AtomicBool>,
    pub exit: oneshot::Receiver<Reaped>,
}

/// Process-wide reaper. A dedicated thread blocks in `waitid(WNOWAIT)` and
/// reaps under the spawn lock, so it works under any (or no) async runtime
/// and installs no signal handlers.
#[derive(Debug)]
pub struct Reaper {
    waiters: Mutex<Waiters>,
    child_spawned: Condvar,
    orphans: AtomicU64,
    subreaper: bool,
}

static REAPER: OnceLock<Reaper> = OnceLock::new();

impl Reaper {
    pub fn global() -> &'static Reaper {
        REAPER.get_or_init(|| {
            let subreaper = std::process::id() == 1 || set_child_subreaper().is_ok();
            #[allow(clippy::expect_used, reason = "the engine cannot reap without its reaper thread")]
            std::thread::Builder::new()
                .name("axe-reaper".into())
                .spawn(|| Reaper::global().run())
                .expect("spawn reaper thread");
            Reaper { waiters: Mutex::default(), child_spawned: Condvar::new(), orphans: AtomicU64::new(0), subreaper }
        })
    }

    pub fn is_subreaper(&self) -> bool {
        self.subreaper
    }

    /// Orphaned descendants reaped so far.
    pub fn orphans_reaped(&self) -> u64 {
        self.orphans.load(Ordering::Relaxed)
    }

    /// Spawns `cmd` and registers it for reaping.
    pub(crate) fn spawn(&self, cmd: &mut Command) -> io::Result<Spawned> {
        let mut waiters = self.lock();
        #[allow(clippy::zombie_processes, reason = "the reaper thread waits for every child")]
        let child = cmd.spawn()?;
        let pid = child.id() as i32;
        let pidfd = rustix::process::Pid::from_raw(pid)
            .and_then(|p| rustix::process::pidfd_open(p, rustix::process::PidfdFlags::empty()).ok());
        let (tx, exit) = oneshot::channel();
        let reaped = Arc::new(AtomicBool::new(false));
        waiters.by_pid.insert(pid, Waiter { exit: tx, reaped: Arc::clone(&reaped) });
        waiters.spawned += 1;
        self.child_spawned.notify_one();
        Ok(Spawned { pid, pidfd, reaped, exit })
    }

    /// Runs `f` unless the child that owns `reaped` has been reaped, holding
    /// the lock reaping takes, so the child's pid cannot be freed and reused
    /// while `f` runs.
    pub(crate) fn unless_reaped<R>(&self, reaped: &AtomicBool, f: impl FnOnce() -> R) -> Option<R> {
        let _waiters = self.lock();
        (!reaped.load(Ordering::Acquire)).then(f)
    }

    fn lock(&self) -> MutexGuard<'_, Waiters> {
        self.waiters.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn run(&self) {
        const MIN_BACKOFF: Duration = Duration::from_millis(10);
        const MAX_BACKOFF: Duration = Duration::from_secs(1);
        let mut backoff = MIN_BACKOFF;
        loop {
            let seen = self.lock().spawned;
            match wait_any_exited() {
                Ok(()) => {
                    backoff = MIN_BACKOFF;
                    self.reap();
                }
                Err(e) if e.raw_os_error() == Some(libc::ECHILD) => {
                    let waiters = self.lock();
                    if waiters.spawned == seen {
                        drop(self.child_spawned.wait_timeout(waiters, IDLE_POLL));
                    }
                }
                Err(e) if e.raw_os_error() == Some(libc::EINTR) => {}
                // Stopping would leave every child unreaped and every waiter
                // hanging; nothing else can take over, so keep trying.
                Err(e) => {
                    tracing::error!(error = %e, retry_ms = backoff.as_millis() as u64, "waitid failed; retrying");
                    std::thread::sleep(backoff);
                    backoff = (backoff * 2).min(MAX_BACKOFF);
                }
            }
        }
    }

    fn reap(&self) {
        let mut waiters = self.lock();
        loop {
            let mut status = 0;
            // rustix has no wait that reports rusage.
            // SAFETY: rusage is plain data; all zeroes is a valid value.
            let mut ru: libc::rusage = unsafe { std::mem::zeroed() };
            // SAFETY: wait4 writes only into the provided status and rusage.
            let pid = unsafe { libc::wait4(-1, &mut status, libc::WNOHANG, &mut ru) };
            if pid <= 0 {
                if pid < 0 && io::Error::last_os_error().raw_os_error() == Some(libc::EINTR) {
                    continue;
                }
                return;
            }
            let status = if libc::WIFSIGNALED(status) {
                ExitStatus::Signaled(libc::WTERMSIG(status))
            } else {
                ExitStatus::Exited(libc::WEXITSTATUS(status))
            };
            let usage = Usage {
                user_cpu: timeval(ru.ru_utime),
                system_cpu: timeval(ru.ru_stime),
                peak_memory_bytes: (ru.ru_maxrss as u64).saturating_mul(1024),
            };
            match waiters.by_pid.remove(&pid) {
                Some(w) => {
                    w.reaped.store(true, Ordering::Release);
                    let _ = w.exit.send(Reaped { status, usage });
                }
                None => {
                    self.orphans.fetch_add(1, Ordering::Relaxed);
                }
            }
        }
    }
}

/// Blocks until some child has exited, without reaping it.
fn wait_any_exited() -> io::Result<()> {
    use rustix::process::{WaitId, WaitIdOptions, waitid};
    waitid(WaitId::All, WaitIdOptions::EXITED | WaitIdOptions::NOWAIT).map(drop).map_err(io::Error::from)
}

fn timeval(tv: libc::timeval) -> Duration {
    Duration::new(tv.tv_sec as u64, (tv.tv_usec as u32) * 1000)
}

fn set_child_subreaper() -> io::Result<()> {
    // The argument is a flag; rustix spells 1 as `Pid::INIT`.
    rustix::process::set_child_subreaper(Some(rustix::process::Pid::INIT)).map_err(io::Error::from)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_child_is_marked_reaped_before_its_exit_arrives() {
        let spawned = Reaper::global().spawn(&mut Command::new("true")).unwrap();
        assert!(spawned.pidfd.is_some(), "the pidfd is opened while the child cannot be reaped");
        let exit = spawned.exit.blocking_recv().unwrap();
        assert_eq!(exit.status, ExitStatus::Exited(0));
        assert!(spawned.reaped.load(Ordering::Acquire), "the flag is set before the exit is sent");
        assert_eq!(Reaper::global().unless_reaped(&spawned.reaped, || ()), None);
    }
}
