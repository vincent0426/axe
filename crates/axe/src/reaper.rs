//! The single owner of `wait`.
//!
//! AXE reaps every child itself with `wait4(-1)`: as PID 1 it must collect
//! orphans, and as a subreaper it inherits orphaned grandchildren. Mixing that
//! with per-child waiting races, so nothing else in the process may wait.
//!
//! A spawn takes a ticket before it starts its child and registers the
//! child afterwards, holding the reaper's lock only for that. A child
//! reaped in between, because it exited at once, leaves its exit behind
//! for the registration to find, for as long as a spawn that might own it
//! is still pending; after that it was an orphan.

#![allow(clippy::disallowed_methods, reason = "the reaper is the single owner of wait (AGENTS.md)")]

use std::collections::{BTreeSet, HashMap, VecDeque};
use std::io;
use std::os::fd::{AsFd, OwnedFd};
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

/// Exits kept for spawns still pending, beyond which the oldest is taken
/// for an orphan's. Only exits reaped while a spawn starts its child land
/// here.
const MAX_EARLY: usize = 1024;

#[derive(Debug, Default)]
struct Waiters {
    by_pid: HashMap<i32, Waiter>,
    spawned: u64,
    next_ticket: u64,
    /// Tickets of spawns whose child is not registered yet.
    pending: BTreeSet<u64>,
    /// Exits nobody was registered for, oldest first.
    early: VecDeque<Early>,
}

/// An exit reaped before anyone registered for it. Only spawns holding a
/// ticket below `after` started before it was reaped, so only they can own
/// it.
#[derive(Debug)]
struct Early {
    after: u64,
    pid: i32,
    reaped: Reaped,
}

impl Waiters {
    /// Forgets early exits no pending spawn can own, as orphans'.
    fn purge(&mut self, orphans: &AtomicU64) {
        let oldest = self.pending.first().copied();
        while self.early.front().is_some_and(|e| oldest.is_none_or(|t| e.after <= t)) {
            self.early.pop_front();
            orphans.fetch_add(1, Ordering::Relaxed);
        }
    }
}

/// Held by a spawn from before it starts its child until it registers the
/// child with [`Reaper::register`]. Dropping it abandons the spawn.
#[derive(Debug)]
pub(crate) struct Ticket(u64);

impl Drop for Ticket {
    fn drop(&mut self) {
        let reaper = Reaper::global();
        let mut waiters = reaper.lock();
        waiters.pending.remove(&self.0);
        waiters.purge(&reaper.orphans);
    }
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
    /// Names this child even once it has exited, never a process that
    /// reused its pid. `None` on kernels without pidfds.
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

    /// Taken before starting a child that [`Reaper::register`] will
    /// register.
    pub(crate) fn ticket(&self) -> Ticket {
        let mut waiters = self.lock();
        let t = waiters.next_ticket;
        waiters.next_ticket += 1;
        waiters.pending.insert(t);
        Ticket(t)
    }

    /// Registers `pid`, started after `ticket` was taken, for reaping.
    /// `pidfd` came from the kernel with the child, so it names the child
    /// for certain.
    pub(crate) fn register(&self, ticket: Ticket, pid: i32, pidfd: Option<OwnedFd>) -> Spawned {
        let t = ticket.0;
        std::mem::forget(ticket);
        let mut waiters = self.lock();
        waiters.pending.remove(&t);
        // Exits reaped since the ticket was taken. Among those for this pid
        // only the latest can be the child's: an older one freed the pid for
        // it. That latest one is the child's unless the child is still
        // unreaped, which the pidfd tells.
        let early = waiters
            .early
            .iter()
            .rposition(|e| e.pid == pid && e.after > t)
            .filter(|_| pidfd.as_ref().is_none_or(is_reaped))
            .and_then(|i| waiters.early.remove(i));
        let (tx, exit) = oneshot::channel();
        let reaped = Arc::new(AtomicBool::new(false));
        match early {
            Some(e) => {
                reaped.store(true, Ordering::Release);
                let _ = tx.send(e.reaped);
            }
            None => {
                waiters.by_pid.insert(pid, Waiter { exit: tx, reaped: Arc::clone(&reaped) });
            }
        }
        waiters.purge(&self.orphans);
        waiters.spawned += 1;
        self.child_spawned.notify_one();
        Spawned { pid, pidfd, reaped, exit }
    }

    /// Starts a child with `start`, which returns its pid, and registers it,
    /// all under the lock reaping takes: for kernels that hand out no pidfd
    /// with the child, so that the one opened here cannot name a process
    /// that reused the pid.
    pub(crate) fn spawn_locked(&self, start: impl FnOnce() -> io::Result<i32>) -> io::Result<Spawned> {
        let mut waiters = self.lock();
        let pid = start()?;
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
            let reaped = Reaped { status, usage };
            match waiters.by_pid.remove(&pid) {
                Some(w) => {
                    w.reaped.store(true, Ordering::Release);
                    let _ = w.exit.send(reaped);
                }
                None if waiters.pending.is_empty() => {
                    self.orphans.fetch_add(1, Ordering::Relaxed);
                }
                None => {
                    let after = waiters.next_ticket;
                    waiters.early.push_back(Early { after, pid, reaped });
                    if waiters.early.len() > MAX_EARLY {
                        waiters.early.pop_front();
                        self.orphans.fetch_add(1, Ordering::Relaxed);
                        tracing::warn!("too many exits reaped during one spawn; taking the oldest for an orphan's");
                    }
                }
            }
        }
    }
}

/// Whether the child `pidfd` names has been reaped. When the kernel cannot
/// tell (before Linux 5.4), it is taken as reaped.
fn is_reaped(pidfd: &OwnedFd) -> bool {
    use rustix::process::{WaitId, WaitIdOptions, waitid};
    let options = WaitIdOptions::EXITED | WaitIdOptions::NOHANG | WaitIdOptions::NOWAIT;
    waitid(WaitId::PidFd(pidfd.as_fd()), options).is_err()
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

    fn start(cmd: &str, args: &[&str]) -> io::Result<i32> {
        #[allow(clippy::zombie_processes, reason = "the reaper thread waits for every child")]
        std::process::Command::new(cmd).args(args).spawn().map(|c| c.id() as i32)
    }

    fn wait_gone(pid: i32) {
        let proc = format!("/proc/{pid}");
        while std::path::Path::new(&proc).exists() {
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    fn has_early(pid: i32) -> bool {
        Reaper::global().lock().early.iter().any(|e| e.pid == pid)
    }

    #[test]
    fn a_child_is_marked_reaped_before_its_exit_arrives() {
        let spawned = Reaper::global().spawn_locked(|| start("true", &[])).unwrap();
        assert!(spawned.pidfd.is_some(), "the pidfd is opened while the child cannot be reaped");
        let exit = spawned.exit.blocking_recv().unwrap();
        assert_eq!(exit.status, ExitStatus::Exited(0));
        assert!(spawned.reaped.load(Ordering::Acquire), "the flag is set before the exit is sent");
        assert_eq!(Reaper::global().unless_reaped(&spawned.reaped, || ()), None);
    }

    #[test]
    fn a_child_reaped_before_it_is_registered_still_reports_its_exit() {
        let reaper = Reaper::global();
        let ticket = reaper.ticket();
        let pid = start("false", &[]).unwrap();
        wait_gone(pid);
        let spawned = reaper.register(ticket, pid, None);
        assert!(spawned.reaped.load(Ordering::Acquire));
        assert_eq!(spawned.exit.blocking_recv().unwrap().status, ExitStatus::Exited(1));
        assert!(!has_early(pid));
    }

    #[test]
    fn an_exit_nobody_claims_is_an_orphans_once_no_spawn_is_pending() {
        let reaper = Reaper::global();
        let ticket = reaper.ticket();
        let pid = start("true", &[]).unwrap();
        wait_gone(pid);
        assert!(has_early(pid), "kept while a spawn might own it");
        drop(ticket);
        // Spawns other tests started meanwhile may keep it a moment longer.
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while has_early(pid) {
            assert!(std::time::Instant::now() < deadline, "the exit outlived every spawn that might own it");
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    /// An earlier process with the child's pid, reaped after the ticket was
    /// taken, must not pass for the child while the pidfd says the child
    /// is still there.
    #[test]
    fn an_exit_for_a_recycled_pid_is_not_taken_for_a_live_childs() {
        let reaper = Reaper::global();
        let ticket = reaper.ticket();
        let pid = start("sleep", &["30"]).unwrap();
        let Some(pidfd) = rustix::process::pidfd_open(
            rustix::process::Pid::from_raw(pid).unwrap(),
            rustix::process::PidfdFlags::empty(),
        )
        .ok() else {
            eprintln!("skipping: no pidfds");
            return;
        };
        let stale = Reaped { status: ExitStatus::Exited(7), usage: Usage::default() };
        reaper.lock().early.push_back(Early { after: ticket.0 + 1, pid, reaped: stale });
        let spawned = reaper.register(ticket, pid, Some(pidfd));
        assert!(!spawned.reaped.load(Ordering::Acquire), "the child is still running");
        rustix::process::kill_process(rustix::process::Pid::from_raw(pid).unwrap(), rustix::process::Signal::KILL)
            .unwrap();
        assert_eq!(spawned.exit.blocking_recv().unwrap().status, ExitStatus::Signaled(libc::SIGKILL));
    }
}
