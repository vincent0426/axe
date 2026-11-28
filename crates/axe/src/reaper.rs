//! The single owner of `wait`.
//!
//! AXE reaps every child itself with `wait4(-1)`: as PID 1 it must collect
//! orphans, and as a subreaper it inherits orphaned grandchildren. Mixing that
//! with per-child waiting races, so nothing else in the process may wait.
//!
//! Spawning and reaping share one lock. A child that exits instantly is
//! therefore never reaped before its waiter is registered, and std's own
//! `waitpid` after a failed exec cannot lose the child to us.

use std::collections::HashMap;
use std::io;
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Condvar, Mutex, MutexGuard, OnceLock};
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

#[derive(Debug, Default)]
struct Waiters {
    by_pid: HashMap<i32, oneshot::Sender<Reaped>>,
    spawned: u64,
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

    /// Spawns `cmd` and returns its pid with a receiver for its exit.
    pub fn spawn(&self, cmd: &mut Command) -> io::Result<(i32, oneshot::Receiver<Reaped>)> {
        let mut waiters = self.lock();
        #[allow(clippy::zombie_processes, reason = "the reaper thread waits for every child")]
        let child = cmd.spawn()?;
        let pid = child.id() as i32;
        let (tx, rx) = oneshot::channel();
        waiters.by_pid.insert(pid, tx);
        waiters.spawned += 1;
        self.child_spawned.notify_one();
        Ok((pid, rx))
    }

    fn lock(&self) -> MutexGuard<'_, Waiters> {
        self.waiters.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn run(&self) {
        loop {
            let seen = self.lock().spawned;
            match wait_any_exited() {
                Ok(()) => self.reap(),
                Err(e) if e.raw_os_error() == Some(libc::ECHILD) => {
                    let mut waiters = self.lock();
                    while waiters.spawned == seen {
                        waiters = self.child_spawned.wait(waiters).unwrap_or_else(|e| e.into_inner());
                    }
                }
                Err(e) if e.raw_os_error() == Some(libc::EINTR) => {}
                Err(e) => {
                    tracing::error!(error = %e, "waitid failed; reaper stopping");
                    return;
                }
            }
        }
    }

    fn reap(&self) {
        let mut waiters = self.lock();
        loop {
            let mut status = 0;
            // SAFETY: wait4 writes only into the provided status and rusage.
            let mut ru: libc::rusage = unsafe { std::mem::zeroed() };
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
                Some(tx) => {
                    let _ = tx.send(Reaped { status, usage });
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
    // SAFETY: siginfo_t is plain data that waitid fills in.
    let mut info: libc::siginfo_t = unsafe { std::mem::zeroed() };
    let rc = unsafe { libc::waitid(libc::P_ALL, 0, &mut info, libc::WEXITED | libc::WNOWAIT) };
    if rc == 0 { Ok(()) } else { Err(io::Error::last_os_error()) }
}

fn timeval(tv: libc::timeval) -> Duration {
    Duration::new(tv.tv_sec as u64, (tv.tv_usec as u32) * 1000)
}

fn set_child_subreaper() -> io::Result<()> {
    // SAFETY: PR_SET_CHILD_SUBREAPER takes a plain integer argument.
    if unsafe { libc::prctl(libc::PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0) } == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}
