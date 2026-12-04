//! The handle to a running or finished process: stdin, signals, kills.

use std::collections::BTreeMap;
use std::io;
use std::os::fd::{AsRawFd, OwnedFd};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::SystemTime;

use rustix::process::{Pid, Signal};
use tokio::io::AsyncWriteExt;
use tokio::io::unix::AsyncFd;
use tokio::net::unix::pipe;
use tokio::sync::{Mutex as AsyncMutex, watch};

use super::{Command, Exit, ExitReason, LiveUsage, ProcessId, Status, UsageScope, WinSize};
use crate::error::{Error, IoContext, Result};
use crate::output::{Delivery, OutputLog, Reader};
use crate::reaper::{ExitStatus, Reaper, Usage};

#[derive(Debug)]
pub(super) enum Stdin {
    Pipe(pipe::Sender),
    Pty(Arc<AsyncFd<OwnedFd>>),
}

/// Who receives a signal.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SignalTarget {
    /// The process group the process leads; if the group is gone, the
    /// leader.
    Group,
    /// Only the process that was started, through its pidfd when the kernel
    /// has them, so the signal cannot reach a recycled pid.
    Leader,
}

#[derive(Debug)]
pub struct Process {
    pub(super) id: ProcessId,
    pub(super) name: Option<String>,
    pub(super) request_id: Option<String>,
    pub(super) labels: BTreeMap<String, String>,
    pub(super) pid: i32,
    /// Released at exit, with the terminal: a finished record kept for
    /// reattach holds no descriptors.
    pub(super) pidfd: std::sync::Mutex<Option<OwnedFd>>,
    pub(super) command: Command,
    pub(super) started_at: SystemTime,
    pub(super) output: Arc<OutputLog>,
    pub(super) stdin: AsyncMutex<StdinState>,
    /// Bytes of stdin accepted so far. Written under the stdin lock and read
    /// without it, so describing a process never waits behind a stalled write.
    pub(super) stdin_offset: AtomicU64,
    pub(super) pty: std::sync::Mutex<Option<Arc<AsyncFd<OwnedFd>>>>,
    pub(super) terminal: bool,
    pub(super) status: watch::Receiver<Status>,
    /// Set by the reaper when it collects the leader, while its output may
    /// still be draining. From then on its pid may name another process.
    pub(super) reaped: Arc<AtomicBool>,
    /// Why the engine killed the tree, when it did: the first cause wins.
    pub(super) cause: std::sync::OnceLock<ExitReason>,
    pub(crate) cgroup: Option<Arc<crate::cgroup::Cgroup>>,
}

#[derive(Debug)]
pub(super) struct StdinState {
    pub(super) sink: Option<Stdin>,
}

impl Process {
    pub fn id(&self) -> ProcessId {
        self.id
    }

    /// The name given at spawn, unique among running processes.
    pub fn name(&self) -> Option<&str> {
        self.name.as_deref()
    }

    /// The idempotency key given at spawn.
    pub fn request_id(&self) -> Option<&str> {
        self.request_id.as_deref()
    }

    pub fn labels(&self) -> &BTreeMap<String, String> {
        &self.labels
    }

    /// Whether a write to stdin is under way, such as one waiting for the
    /// process to read.
    pub fn writing_stdin(&self) -> bool {
        self.stdin.try_lock().is_err()
    }

    /// Bytes of stdin accepted so far.
    pub fn stdin_offset(&self) -> u64 {
        self.stdin_offset.load(Ordering::Acquire)
    }

    pub fn pid(&self) -> i32 {
        self.pid
    }

    pub fn command(&self) -> &Command {
        &self.command
    }

    pub fn started_at(&self) -> SystemTime {
        self.started_at
    }

    pub fn has_pty(&self) -> bool {
        self.terminal
    }

    pub fn status(&self) -> Status {
        *self.status.borrow()
    }

    /// Whether the process runs in its own cgroup, so kills, limits, usage
    /// and freezing cover the whole tree.
    pub fn has_cgroup(&self) -> bool {
        self.cgroup.is_some()
    }

    /// What the process uses now, read from its cgroup, or from `/proc` for
    /// the leader alone. `None` once it has exited (its [`Exit`] has the
    /// totals) or when nothing could be read. Each call reads a few small
    /// files; nothing is sampled in the background.
    pub fn usage(&self) -> Option<LiveUsage> {
        if !matches!(self.status(), Status::Running) {
            return None;
        }
        if let Some(cg) = &self.cgroup {
            return cg.live_usage();
        }
        self.unless_reaped(|| leader_usage(self.pid)).flatten()
    }

    /// The output log, for its window and readers. Only the engine writes
    /// to it.
    pub fn output(&self) -> &Arc<OutputLog> {
        &self.output
    }

    /// A reader of this process's output from byte offset `from`, or from
    /// the oldest retained byte with `None`. A lossless reader holds back
    /// the process instead of missing output; a lossy one gets gap items.
    /// Fails once the process has [`MAX_LOSSLESS_READERS`](crate::output::MAX_LOSSLESS_READERS)
    /// lossless readers.
    pub fn reader(&self, from: Option<u64>, delivery: Delivery) -> Result<Reader> {
        self.output.reader(from, delivery)
    }

    /// Resolves once the process has exited and its output is complete.
    pub async fn wait(&self) -> Exit {
        let mut rx = self.status.clone();
        loop {
            if let Status::Exited(exit) = *rx.borrow_and_update() {
                return exit;
            }
            if rx.changed().await.is_err() {
                return match *rx.borrow() {
                    Status::Exited(exit) => exit,
                    // The monitor only vanishes without publishing when its
                    // runtime shuts down; answer instead of waiting forever.
                    Status::Running => Exit {
                        status: ExitStatus::Signaled(libc::SIGKILL),
                        usage: Usage::default(),
                        at: SystemTime::now(),
                        reason: ExitReason::Shutdown,
                    },
                };
            }
        }
    }

    /// Writes `data` to stdin and returns the new stdin offset. With
    /// `expected`, the bytes are taken to start at that offset: a retry of a
    /// write that already landed is acknowledged without writing twice, and
    /// a write that would leave a hole is refused. Bytes the child accepted
    /// count toward the offset even when the write then fails, is cancelled,
    /// or is cut short by the process exiting.
    pub async fn write_stdin(&self, data: &[u8], expected: Option<u64>) -> Result<u64> {
        let mut stdin = self.stdin.lock().await;
        let mut offset = self.stdin_offset();
        let mut data = data;
        if let Some(at) = expected {
            let end = at
                .checked_add(data.len() as u64)
                .ok_or_else(|| Error::InvalidArgument(format!("stdin offset {at} plus the write overflows")))?;
            if at > offset {
                return Err(Error::FailedPrecondition(format!(
                    "stdin offset {at} is past the {offset} bytes accepted so far"
                )));
            }
            if end <= offset {
                return Ok(offset);
            }
            data = &data[(offset - at) as usize..];
        }
        let mut status = self.status.clone();
        while !data.is_empty() {
            let Some(sink) = stdin.sink.as_mut() else {
                return Err(match self.status() {
                    Status::Exited(_) => Error::ProcessExited("the process has exited".into()),
                    Status::Running => Error::FailedPrecondition("the process has no stdin".into()),
                });
            };
            // A child that stops reading must not keep this write, and the
            // stdin lock, from noticing that the process has exited.
            let written = tokio::select! {
                biased;
                () = exited(&mut status) => {
                    return Err(Error::ProcessExited("the process exited before reading all of stdin".into()));
                }
                n = write_some(sink, data) => n,
            };
            let n = written.context(|| "write stdin".into())?;
            offset += n as u64;
            self.stdin_offset.store(offset, Ordering::Release);
            data = &data[n..];
        }
        Ok(offset)
    }

    /// Ends input. A pipe is closed. A terminal gets its end-of-file
    /// character (`VEOF`, normally Ctrl-D), which ends input for a program
    /// reading at the start of a line, and takes no stdin after it. The
    /// character does not count toward the stdin offset, so retried writes
    /// stay acknowledged. Ending input again, or after the process exited,
    /// does nothing.
    pub async fn end_input(&self) -> Result<()> {
        let mut stdin = self.stdin.lock().await;
        let eof = match &stdin.sink {
            Some(Stdin::Pty(master)) => rustix::termios::tcgetattr(master.get_ref())
                .map_or([0x04], |t| [t.special_codes[rustix::termios::SpecialCodeIndex::VEOF]]),
            _ => [0],
        };
        if let Some(sink @ Stdin::Pty(_)) = stdin.sink.as_mut() {
            let mut status = self.status.clone();
            tokio::select! {
                biased;
                () = exited(&mut status) => {}
                written = write_some(sink, &eof) => {
                    written.context(|| "write end of input".into())?;
                }
            }
        }
        stdin.sink.take();
        Ok(())
    }

    /// Closes the stdin pipe. A terminal has no EOF to send: the caller
    /// writes Ctrl-D instead, so PTY processes are rejected.
    pub async fn close_stdin(&self) -> Result<()> {
        let mut stdin = self.stdin.lock().await;
        if matches!(stdin.sink.as_ref(), Some(Stdin::Pty(_))) {
            return Err(Error::FailedPrecondition(
                "the process has a PTY; write 0x04 (Ctrl-D) at the start of a line to end input, or send a signal"
                    .into(),
            ));
        }
        stdin.sink.take();
        Ok(())
    }

    pub fn resize(&self, size: WinSize) -> Result<()> {
        let pty = self.pty.lock().unwrap_or_else(|e| e.into_inner());
        let master = match (pty.as_ref(), self.status()) {
            (_, Status::Exited(_)) => return Err(Error::ProcessExited("the process has exited".into())),
            (Some(master), Status::Running) => master,
            (None, Status::Running) => return Err(Error::FailedPrecondition("the process has no PTY".into())),
        };
        let ws = rustix::termios::Winsize { ws_col: size.cols, ws_row: size.rows, ws_xpixel: 0, ws_ypixel: 0 };
        rustix::termios::tcsetwinsize(master.get_ref(), ws).context(|| "resize terminal".into())
    }

    /// Delivers `signal` to `target`. Signalling a process whose leader has
    /// exited is a no-op.
    pub fn signal(&self, signal: i32, target: SignalTarget) -> Result<()> {
        if self.reaped.load(Ordering::Acquire) || !matches!(self.status(), Status::Running) {
            return Ok(());
        }
        let checked = |rc: i32| if rc == 0 { Ok(()) } else { Err(io::Error::last_os_error()) };
        // SAFETY: plain kill syscalls on our own child and the group it leads.
        let kill = |pid: i32| checked(unsafe { libc::kill(pid, signal) });
        let pidfd = self.pidfd.lock().unwrap_or_else(|e| e.into_inner());
        // The pidfd names the leader even once its pid is free again. Raw
        // pids, including the group id, are used only while the reaper is
        // held off, so they cannot name a recycled process.
        let sent = match (target, pidfd.as_ref()) {
            (SignalTarget::Leader, Some(fd)) => checked(pidfd_send_signal(fd, signal)),
            (SignalTarget::Leader, None) => self.unless_reaped(|| kill(self.pid)).unwrap_or(Ok(())),
            // A leader that left its group has only itself to signal.
            (SignalTarget::Group, _) => {
                self.unless_reaped(|| kill(-self.pid).or_else(|_| kill(self.pid))).unwrap_or(Ok(()))
            }
        };
        match sent {
            Err(e) if e.raw_os_error() == Some(libc::EINVAL) => {
                Err(Error::InvalidArgument(format!("invalid signal {signal}")))
            }
            Err(e) if e.raw_os_error() == Some(libc::EPERM) => Err(Error::PermissionDenied(e.to_string())),
            Err(e) if e.raw_os_error() != Some(libc::ESRCH) => Err(Error::io("send signal", e)),
            _ => Ok(()),
        }
    }

    /// Kills the whole process tree: the cgroup when there is one, otherwise
    /// the process group plus every descendant still reachable through /proc.
    /// Once the leader has been reaped only its process group is left to
    /// kill. The exit reports [`ExitReason::Killed`].
    pub fn kill_tree(&self) {
        self.kill_for(ExitReason::Killed);
    }

    pub(crate) fn kill_for(&self, reason: ExitReason) {
        self.mark(reason);
        self.kill_now();
    }

    /// Records why the engine is ending the process, unless an earlier
    /// cause was recorded or the leader is already gone: a process that
    /// exited on its own keeps its own reason.
    pub(crate) fn mark(&self, reason: ExitReason) {
        if !self.reaped.load(Ordering::Acquire) {
            let _ = self.cause.set(reason);
        }
    }

    /// Why the process ended, given its status and whether the kernel
    /// OOM-killed it.
    pub(super) fn reason(&self, status: ExitStatus, oom_killed: bool) -> ExitReason {
        match (self.cause.get(), status) {
            (Some(&cause), _) => cause,
            (None, _) if oom_killed => ExitReason::OomKilled,
            (None, ExitStatus::Signaled(_)) => ExitReason::Signaled,
            (None, ExitStatus::Exited(_)) => ExitReason::Exited,
            (None, ExitStatus::Unknown) => ExitReason::Unknown,
        }
    }

    fn kill_now(&self) {
        if let Some(cg) = &self.cgroup
            && cg.kill().is_ok()
        {
            return;
        }
        let killed = self.unless_reaped(|| {
            let mut tree = Vec::new();
            collect_descendants(self.pid, &mut tree);
            kill_group(self.pid);
            for pid in tree {
                kill_process(pid);
            }
            kill_process(self.pid);
        });
        if killed.is_none() {
            self.kill_leftover_group();
        }
    }

    fn unless_reaped<R>(&self, f: impl FnOnce() -> R) -> Option<R> {
        Reaper::global().unless_reaped(&self.reaped, f)
    }

    /// Kills what an exited leader left in its process group. Call it right
    /// after the exit, before the leader's pid could name another group.
    /// With a cgroup, destroying the cgroup reaches those processes instead.
    pub(super) fn kill_leftover_group(&self) {
        if self.cgroup.is_none() {
            kill_group(self.pid);
        }
    }
}

/// A process tied to its caller: dropping this kills the process tree if it
/// is still running, as when the client that started a run goes away. The
/// exit then reports [`ExitReason::OwnerGone`].
#[derive(Debug)]
pub struct Owned(Arc<Process>);

impl Owned {
    pub fn new(process: Arc<Process>) -> Self {
        Owned(process)
    }

    pub fn process(&self) -> &Arc<Process> {
        &self.0
    }
}

impl std::ops::Deref for Owned {
    type Target = Process;

    fn deref(&self) -> &Process {
        &self.0
    }
}

impl Drop for Owned {
    fn drop(&mut self) {
        if matches!(self.0.status(), Status::Running) {
            self.0.kill_for(ExitReason::OwnerGone);
        }
    }
}

/// SIGKILLs the process group led by `pid`; a group already gone is fine.
pub(super) fn kill_group(pid: i32) {
    if let Some(pid) = Pid::from_raw(pid) {
        let _ = rustix::process::kill_process_group(pid, Signal::KILL);
    }
}

/// SIGKILLs `pid`; a process already gone is fine.
pub(super) fn kill_process(pid: i32) {
    if let Some(pid) = Pid::from_raw(pid) {
        let _ = rustix::process::kill_process(pid, Signal::KILL);
    }
}

#[allow(clippy::disallowed_methods, reason = "reads /proc, not a client-supplied path")]
fn collect_descendants(root: i32, out: &mut Vec<i32>) {
    let mut seen = std::collections::HashSet::new();
    let mut pending = vec![root];
    while let Some(pid) = pending.pop() {
        let Ok(tasks) = std::fs::read_dir(format!("/proc/{pid}/task")) else { continue };
        for task in tasks.flatten() {
            let Ok(children) = std::fs::read_to_string(task.path().join("children")) else { continue };
            for child in children.split_whitespace().filter_map(|c| c.parse::<i32>().ok()) {
                if seen.insert(child) {
                    out.push(child);
                    pending.push(child);
                }
            }
        }
    }
}

/// The leader's CPU time, resident set and threads from `/proc/<pid>/stat`.
/// Call it only while the pid cannot be recycled.
#[allow(clippy::disallowed_methods, reason = "reads /proc, not a client-supplied path")]
fn leader_usage(pid: i32) -> Option<LiveUsage> {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    // The command name may hold spaces and parentheses; fields resume after
    // the last ')', starting with the third.
    let fields: Vec<&str> = stat.get(stat.rfind(')')? + 1..)?.split_whitespace().collect();
    let field = |n: usize| fields.get(n - 3)?.parse::<u64>().ok();
    // SAFETY: sysconf only reads configuration.
    let (ticks, page) = unsafe { (libc::sysconf(libc::_SC_CLK_TCK), libc::sysconf(libc::_SC_PAGESIZE)) };
    let (ticks, page) = (u64::try_from(ticks).ok().filter(|t| *t > 0)?, u64::try_from(page).ok()?);
    let cpu = |t: u64| std::time::Duration::from_nanos(t.saturating_mul(1_000_000_000 / ticks));
    Some(LiveUsage {
        scope: UsageScope::Leader,
        user_cpu: cpu(field(14)?),
        system_cpu: cpu(field(15)?),
        memory_bytes: field(24)?.saturating_mul(page),
        peak_memory_bytes: None,
        tasks: field(20)?,
    })
}

/// Resolves once the process has published its exit, or its monitor is gone.
async fn exited(status: &mut watch::Receiver<Status>) {
    let _ = status.wait_for(|s| matches!(s, Status::Exited(_))).await;
}

/// Writes some of `data`, returning how many bytes the child accepted.
/// Cancel-safe: nothing is written unless it returns.
async fn write_some(sink: &mut Stdin, data: &[u8]) -> io::Result<usize> {
    let n = match sink {
        Stdin::Pipe(tx) => tx.write(data).await?,
        Stdin::Pty(master) => loop {
            let mut guard = master.writable().await?;
            match guard.try_io(|inner| rustix::io::write(inner.get_ref(), data).map_err(io::Error::from)) {
                Ok(r) => break r?,
                Err(_would_block) => continue,
            }
        },
    };
    if n == 0 {
        return Err(io::ErrorKind::WriteZero.into());
    }
    Ok(n)
}

// `Process::signal` passes client-chosen numbers straight to the kernel,
// which rejects invalid ones; rustix's `Signal` cannot carry 0 (the probe),
// real-time signals, or invalid numbers, so these calls stay on libc.
fn pidfd_send_signal(fd: &OwnedFd, signal: i32) -> i32 {
    // SAFETY: pidfd_send_signal on a pidfd we own, with a null siginfo.
    unsafe { libc::syscall(libc::SYS_pidfd_send_signal, fd.as_raw_fd(), signal, std::ptr::null::<u8>(), 0) as i32 }
}
