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

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::io;
use std::os::fd::{AsFd, OwnedFd};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, OnceLock};
use std::time::{Duration, Instant};

use tokio::sync::oneshot;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExitStatus {
    Exited(i32),
    Signaled(i32),
    /// The child was reaped but its status was lost.
    Unknown,
}

impl ExitStatus {
    /// Shell convention: the exit status, or 128 + the signal number. -1
    /// for [`ExitStatus::Unknown`], which no process can exit with.
    pub fn code(self) -> i32 {
        match self {
            ExitStatus::Exited(c) => c,
            ExitStatus::Signaled(s) => 128 + s,
            ExitStatus::Unknown => -1,
        }
    }

    pub fn signal(self) -> Option<i32> {
        match self {
            ExitStatus::Signaled(s) => Some(s),
            ExitStatus::Exited(_) | ExitStatus::Unknown => None,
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

impl Reaped {
    /// For a child known to be reaped whose exit never reached its waiter.
    pub(crate) fn lost() -> Reaped {
        static ONCE: std::sync::Once = std::sync::Once::new();
        ONCE.call_once(|| tracing::warn!("a child's exit status was lost; reporting it as unknown"));
        Reaped { status: ExitStatus::Unknown, usage: Usage::default() }
    }
}

/// How long the reaper sleeps with no children before looking again. As
/// PID 1 it also inherits processes it never spawned (from `docker exec`,
/// say), and nothing announces those.
const IDLE_POLL: Duration = Duration::from_secs(1);

/// Exits kept for spawns still pending, at most one per pid, beyond which
/// the oldest is taken for an orphan's. Only exits reaped while a spawn
/// starts its child land here. A spawn whose exit went this way still
/// learns from its pidfd that its child was reaped.
const MAX_EARLY: usize = 1 << 16;

/// How often the reaper warns that it dropped early exits.
const EVICTION_WARNING_EVERY: Duration = Duration::from_secs(60);

#[derive(Debug, Default)]
struct Waiters {
    by_pid: HashMap<i32, Waiter>,
    spawned: u64,
    next_ticket: u64,
    /// Tickets of spawns whose child is not registered yet.
    pending: BTreeSet<u64>,
    /// Exits nobody was registered for, in the order they were reaped, and
    /// the one kept for each pid.
    early: BTreeMap<u64, Early>,
    early_by_pid: HashMap<i32, u64>,
    next_early: u64,
    evicted: u64,
    evicted_warned: Option<Instant>,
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
        while let Some(entry) = self.early.first_entry() {
            if oldest.is_some_and(|t| entry.get().after > t) {
                break;
            }
            self.early_by_pid.remove(&entry.remove().pid);
            orphans.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Keeps an exit a pending spawn may own. A second exit for a pid whose
    /// first is still kept means the pid was reused while spawns were
    /// pending, so either exit may be a spawn's and nothing tells which:
    /// a spawn that claims the pid gets an unknown status rather than
    /// another child's.
    fn keep_early(&mut self, pid: i32, reaped: Reaped, orphans: &AtomicU64) {
        let seq = self.next_early;
        self.next_early += 1;
        let mut early = Early { after: self.next_ticket, pid, reaped };
        if let Some(older) = self.early_by_pid.insert(pid, seq) {
            if let Some(older) = self.early.remove(&older) {
                early.after = older.after;
            }
            early.reaped = Reaped::lost();
            orphans.fetch_add(1, Ordering::Relaxed);
        }
        self.early.insert(seq, early);
        if self.early.len() > MAX_EARLY
            && let Some(oldest) = self.early.pop_first()
        {
            self.early_by_pid.remove(&oldest.1.pid);
            orphans.fetch_add(1, Ordering::Relaxed);
            self.evicted += 1;
            let now = Instant::now();
            if self.evicted_warned.is_none_or(|at| now.duration_since(at) >= EVICTION_WARNING_EVERY) {
                self.evicted_warned = Some(now);
                tracing::warn!(dropped = self.evicted, "too many exits reaped during spawns; dropped the oldest");
            }
        }
    }

    /// The exit kept for `pid`, if it was reaped after `ticket` was taken.
    fn take_early(&mut self, pid: i32, ticket: u64) -> Option<Reaped> {
        let seq = *self.early_by_pid.get(&pid)?;
        if self.early.get(&seq)?.after <= ticket {
            return None;
        }
        self.early_by_pid.remove(&pid);
        self.early.remove(&seq).map(|e| e.reaped)
    }

    fn wait_for(&mut self, pid: i32, waiter: Waiter) {
        if let Some(older) = self.by_pid.insert(pid, waiter) {
            // Its pid now names another process, so it was reaped and its
            // exit went astray.
            older.reaped.store(true, Ordering::Release);
            let _ = older.exit.send(Reaped::lost());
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
        // An exit reaped since the ticket was taken is the child's unless
        // the pidfd says the child is still unreaped. A reaped child with no
        // exit kept had its exit dropped.
        let gone = pidfd.as_ref().and_then(is_reaped);
        let early = match gone {
            Some(false) => None,
            _ => waiters.take_early(pid, t),
        };
        let early = early.or_else(|| (gone == Some(true)).then(Reaped::lost));
        let (tx, exit) = oneshot::channel();
        let reaped = Arc::new(AtomicBool::new(false));
        match early {
            Some(e) => {
                reaped.store(true, Ordering::Release);
                let _ = tx.send(e);
            }
            None => waiters.wait_for(pid, Waiter { exit: tx, reaped: Arc::clone(&reaped) }),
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
        waiters.wait_for(pid, Waiter { exit: tx, reaped: Arc::clone(&reaped) });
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
                None => waiters.keep_early(pid, reaped, &self.orphans),
            }
        }
    }
}

/// Whether the child `pidfd` names has been reaped, or `None` when the
/// kernel cannot tell.
fn is_reaped(pidfd: &OwnedFd) -> Option<bool> {
    use rustix::process::{WaitId, WaitIdOptions, waitid};
    let options = WaitIdOptions::EXITED | WaitIdOptions::NOHANG | WaitIdOptions::NOWAIT;
    match waitid(WaitId::PidFd(pidfd.as_fd()), options) {
        Ok(_) => Some(false),
        // gVisor says ESRCH where Linux says ECHILD.
        Err(rustix::io::Errno::CHILD | rustix::io::Errno::SRCH) => Some(true),
        Err(_) => None,
    }
}

/// Blocks until the child `pidfd` names has exited, without reaping it.
/// Returns at once when it has already been reaped.
pub(crate) fn wait_exited(pidfd: &OwnedFd) {
    use rustix::process::{WaitId, WaitIdOptions, waitid};
    while let Err(rustix::io::Errno::INTR) =
        waitid(WaitId::PidFd(pidfd.as_fd()), WaitIdOptions::EXITED | WaitIdOptions::NOWAIT)
    {}
}

/// Whether `waitid` takes a pidfd (Linux 5.4), so that [`Reaper::register`]
/// can tell a child from a process that reused its pid. Without it spawns
/// go through [`Reaper::spawn_locked`].
pub(crate) fn pidfd_waits() -> bool {
    static WORKS: OnceLock<bool> = OnceLock::new();
    *WORKS.get_or_init(|| {
        let Some(me) = rustix::process::Pid::from_raw(std::process::id() as i32) else { return false };
        let Ok(fd) = rustix::process::pidfd_open(me, rustix::process::PidfdFlags::empty()) else { return false };
        // This process is not its own child: a kernel that takes pidfds
        // says so, one that does not refuses the argument.
        is_reaped(&fd) == Some(true)
    })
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
        Reaper::global().lock().early_by_pid.contains_key(&pid)
    }

    #[test]
    fn this_kernel_waits_on_pidfds() {
        assert!(pidfd_waits(), "the test kernels are newer than Linux 5.4");
    }

    /// A child whose exit was dropped before it registered is known to be
    /// reaped from its pidfd, so it ends instead of waiting forever.
    #[test]
    fn a_reaped_child_whose_exit_was_dropped_ends_with_an_unknown_status() {
        let reaper = Reaper::global();
        let ticket = reaper.ticket();
        let pid = start("sleep", &["0.3"]).unwrap();
        let pidfd = rustix::process::pidfd_open(
            rustix::process::Pid::from_raw(pid).unwrap(),
            rustix::process::PidfdFlags::empty(),
        )
        .unwrap();
        wait_gone(pid);
        assert!(reaper.lock().take_early(pid, ticket.0).is_some(), "dropped here");
        let spawned = reaper.register(ticket, pid, Some(pidfd));
        assert!(spawned.reaped.load(Ordering::Acquire), "its pid may name another process");
        assert_eq!(spawned.exit.blocking_recv().unwrap().status, ExitStatus::Unknown);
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

    fn recv_within(mut exit: oneshot::Receiver<Reaped>, limit: Duration) -> Option<Reaped> {
        let deadline = std::time::Instant::now() + limit;
        loop {
            match exit.try_recv() {
                Ok(r) => return Some(r),
                Err(oneshot::error::TryRecvError::Closed) => return None,
                Err(oneshot::error::TryRecvError::Empty) if std::time::Instant::now() > deadline => return None,
                Err(oneshot::error::TryRecvError::Empty) => std::thread::sleep(Duration::from_millis(5)),
            }
        }
    }

    /// The child's exit is reaped first, then more orphans' exits than the
    /// reaper used to keep, all before the spawn registers its child.
    #[test]
    fn a_spawns_exit_survives_many_orphan_exits_before_it_registers() {
        let reaper = Reaper::global();
        let ticket = reaper.ticket();
        let pid = start("false", &[]).unwrap();
        wait_gone(pid);
        let orphans: Vec<_> = (0..1100).map(|_| start("true", &[]).unwrap()).collect();
        orphans.into_iter().for_each(wait_gone);
        let spawned = reaper.register(ticket, pid, None);
        let exit = recv_within(spawned.exit, Duration::from_secs(5)).expect("the exit was lost");
        assert_eq!(exit.status, ExitStatus::Exited(1));
    }

    /// Two registrations for one pid: the older one's process must be gone,
    /// and its waiter hears so instead of losing its channel.
    #[test]
    fn a_pid_registered_twice_ends_the_older_waiter() {
        let reaper = Reaper::global();
        let older = reaper.spawn_locked(|| start("sleep", &["30"])).unwrap();
        let newer = reaper.register(reaper.ticket(), older.pid, None);
        let lost = recv_within(older.exit, Duration::from_secs(5));
        assert_eq!(lost.map(|r| r.status), Some(ExitStatus::Unknown), "the older waiter's channel was dropped");
        assert!(older.reaped.load(Ordering::Acquire), "its pid no longer names its process");
        let pid = rustix::process::Pid::from_raw(older.pid).unwrap();
        rustix::process::kill_process(pid, rustix::process::Signal::KILL).unwrap();
        assert_eq!(newer.exit.blocking_recv().unwrap().status, ExitStatus::Signaled(libc::SIGKILL));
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
        reaper.lock().keep_early(pid, stale, &reaper.orphans);
        let spawned = reaper.register(ticket, pid, Some(pidfd));
        assert!(!spawned.reaped.load(Ordering::Acquire), "the child is still running");
        rustix::process::kill_process(rustix::process::Pid::from_raw(pid).unwrap(), rustix::process::Signal::KILL)
            .unwrap();
        assert_eq!(spawned.exit.blocking_recv().unwrap().status, ExitStatus::Signaled(libc::SIGKILL));
    }
    /// Starts a child at exactly `pid` that exits with `code` at once, and
    /// returns its pidfd, or `None` without the privilege to pick a pid.
    fn start_at(pid: i32, code: i32) -> Option<OwnedFd> {
        #[repr(C)]
        #[derive(Default)]
        struct CloneArgs {
            flags: u64,
            pidfd: u64,
            child_tid: u64,
            parent_tid: u64,
            exit_signal: u64,
            stack: u64,
            stack_size: u64,
            tls: u64,
            set_tid: u64,
            set_tid_size: u64,
            cgroup: u64,
        }
        let tid = pid as libc::pid_t;
        let mut pidfd: libc::c_int = -1;
        let args = CloneArgs {
            flags: libc::CLONE_PIDFD as u64,
            pidfd: &raw mut pidfd as u64,
            exit_signal: libc::SIGCHLD as u64,
            set_tid: &raw const tid as u64,
            set_tid_size: 1,
            ..CloneArgs::default()
        };
        // SAFETY: a fork; the child only calls _exit.
        let r = unsafe { libc::syscall(libc::SYS_clone3, &raw const args, size_of::<CloneArgs>()) };
        match r {
            0 => unsafe { libc::_exit(code) },
            r if r < 0 => None,
            // SAFETY: CLONE_PIDFD handed us this descriptor.
            _ => Some(unsafe { std::os::fd::FromRawFd::from_raw_fd(pidfd) }),
        }
    }

    /// Two spawns pending at once whose children got the same pid, both
    /// reaped by the reaper before either registered: A's child held the
    /// pid and exited 1, then B's child was started at the same pid and
    /// exited 2. Nothing tells the two exits apart, so neither spawn may be
    /// handed the other's.
    #[test]
    fn a_pid_reused_by_two_pending_spawns_never_gets_another_childs_exit() {
        let reaper = Reaper::global();
        let pid = 4_000_000 + (std::process::id() as i32 % 100_000);
        let reaped = |fd: &OwnedFd| {
            while is_reaped(fd) != Some(true) {
                std::thread::sleep(Duration::from_millis(5));
            }
        };
        let a = reaper.ticket();
        let Some(a_fd) = start_at(pid, 1) else {
            eprintln!("skipping: choosing a child's pid needs CAP_SYS_ADMIN");
            return;
        };
        reaped(&a_fd);
        let b = reaper.ticket();
        let b_fd = start_at(pid, 2).expect("the pid is free again");
        reaped(&b_fd);
        let a = reaper.register(a, pid, Some(a_fd));
        let b = reaper.register(b, pid, Some(b_fd));
        let (a, b) = (a.exit.blocking_recv().unwrap().status, b.exit.blocking_recv().unwrap().status);
        assert_ne!(a, ExitStatus::Exited(2), "A got B's exit");
        assert_ne!(b, ExitStatus::Exited(1), "B got A's exit");
        assert_eq!((a, b), (ExitStatus::Unknown, ExitStatus::Unknown));
    }
}
