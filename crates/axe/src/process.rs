//! One supervised process: how it is launched, its I/O, and its lifecycle.

use std::collections::BTreeMap;
use std::io;
use std::os::fd::{AsFd, AsRawFd, OwnedFd, RawFd};
use std::os::unix::process::CommandExt;
use std::path::PathBuf;
use std::process::Stdio as StdStdio;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, SystemTime};

use rustix::fs::{OFlags, fcntl_setfl};
use tokio::io::AsyncWriteExt;
use tokio::io::unix::AsyncFd;
use tokio::net::unix::pipe;
use tokio::sync::{Mutex as AsyncMutex, watch};

use crate::error::{Error, IoContext, Result};
use crate::output::{OutputLog, Reader, Stream};
use crate::reaper::{ExitStatus, Reaped, Reaper, Usage};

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

#[derive(Debug)]
enum Stdin {
    Pipe(pipe::Sender),
    Pty(Arc<AsyncFd<OwnedFd>>),
}

#[derive(Debug)]
pub struct Process {
    id: ProcessId,
    handle: String,
    pid: i32,
    /// Released at exit, with the terminal: a finished record kept for
    /// reattach holds no descriptors.
    pidfd: std::sync::Mutex<Option<OwnedFd>>,
    command: Command,
    started_at: SystemTime,
    output: Arc<OutputLog>,
    stdin: AsyncMutex<StdinState>,
    pty: std::sync::Mutex<Option<Arc<AsyncFd<OwnedFd>>>>,
    terminal: bool,
    status: watch::Receiver<Status>,
    /// Set as soon as the reaper collects the leader, while its output may
    /// still be draining. From then on its pid may name another process.
    reaped: AtomicBool,
    pub(crate) cgroup: Option<crate::cgroup::Cgroup>,
}

#[derive(Debug)]
struct StdinState {
    sink: Option<Stdin>,
    /// Bytes accepted so far.
    offset: u64,
}

impl Process {
    pub fn id(&self) -> ProcessId {
        self.id
    }

    /// Opaque, never-reused identifier for clients.
    pub fn handle(&self) -> &str {
        &self.handle
    }

    /// Bytes of stdin accepted so far.
    pub async fn stdin_offset(&self) -> u64 {
        self.stdin.lock().await.offset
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

    pub fn output(&self) -> &Arc<OutputLog> {
        &self.output
    }

    /// A reader of this process's output from byte offset `from`, or from
    /// the oldest retained byte with `None`. A `lossless` reader holds back
    /// the process instead of missing output; a lossy one gets gap items.
    /// Fails once the process has [`MAX_LOSSLESS_READERS`](crate::output::MAX_LOSSLESS_READERS)
    /// lossless readers.
    pub fn reader(&self, from: Option<u64>, lossless: bool) -> Result<Reader> {
        self.output.reader(from, lossless)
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
                        timed_out: false,
                        oom_killed: false,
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
        let mut data = data;
        if let Some(at) = expected {
            let end = at
                .checked_add(data.len() as u64)
                .ok_or_else(|| Error::InvalidArgument(format!("stdin offset {at} plus the write overflows")))?;
            if at > stdin.offset {
                return Err(Error::FailedPrecondition(format!(
                    "stdin offset {at} is past the {} bytes accepted so far",
                    stdin.offset
                )));
            }
            if end <= stdin.offset {
                return Ok(stdin.offset);
            }
            data = &data[(stdin.offset - at) as usize..];
        }
        let mut status = self.status.clone();
        while !data.is_empty() {
            let sink =
                stdin.sink.as_mut().ok_or_else(|| Error::FailedPrecondition("the process has no stdin".into()))?;
            // A child that stops reading must not keep this write, and the
            // stdin lock, from noticing that the process has exited.
            let written = tokio::select! {
                biased;
                () = exited(&mut status) => {
                    return Err(Error::FailedPrecondition("the process exited before reading all of stdin".into()));
                }
                n = write_some(sink, data) => n,
            };
            let n = written.context(|| "write stdin".into())?;
            stdin.offset += n as u64;
            data = &data[n..];
        }
        Ok(stdin.offset)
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
            (Some(master), Status::Running) => master,
            _ => {
                return Err(Error::FailedPrecondition("the process has exited or has no PTY".into()));
            }
        };
        let ws = rustix::termios::Winsize { ws_col: size.cols, ws_row: size.rows, ws_xpixel: 0, ws_ypixel: 0 };
        rustix::termios::tcsetwinsize(master.get_ref(), ws).context(|| "resize terminal".into())
    }

    /// Delivers `signal` to the process group, or to the leader alone.
    /// Signalling a process whose leader has exited is a no-op.
    pub fn signal(&self, signal: i32, leader_only: bool) -> Result<()> {
        if self.reaped.load(Ordering::Acquire) || !matches!(self.status(), Status::Running) {
            return Ok(());
        }
        let pidfd = self.pidfd.lock().unwrap_or_else(|e| e.into_inner());
        // The pidfd names the leader even once its pid is free again; the
        // raw pid is the fallback for kernels without pidfds.
        let to_leader = |signal: i32| match pidfd.as_ref() {
            Some(fd) => pidfd_send_signal(fd, signal),
            // SAFETY: plain kill syscall on our own child.
            None => unsafe { libc::kill(self.pid, signal) },
        };
        let rc = if leader_only {
            to_leader(signal)
        } else {
            // The group id is the leader's pid: probe the leader first so a
            // reaped leader's group id is never used.
            match to_leader(0) {
                // SAFETY: plain kill syscall on our own child's process group.
                0 => match unsafe { libc::kill(-self.pid, signal) } {
                    0 => 0,
                    _ => to_leader(signal),
                },
                rc => rc,
            }
        };
        match rc {
            0 => Ok(()),
            _ => match io::Error::last_os_error() {
                e if e.raw_os_error() == Some(libc::ESRCH) => Ok(()),
                e if e.raw_os_error() == Some(libc::EINVAL) => {
                    Err(Error::InvalidArgument(format!("invalid signal {signal}")))
                }
                e if e.raw_os_error() == Some(libc::EPERM) => Err(Error::PermissionDenied(e.to_string())),
                e => Err(Error::io("send signal", e)),
            },
        }
    }

    /// Kills the whole process tree: the cgroup when there is one, otherwise
    /// the process group plus every descendant still reachable through /proc.
    /// Once the leader has been reaped only its process group is left to
    /// kill, as [`Process::kill_leftover_group`] does.
    pub fn kill_tree(&self) {
        if let Some(cg) = &self.cgroup
            && cg.kill().is_ok()
        {
            return;
        }
        if self.reaped.load(Ordering::Acquire) || !matches!(self.status(), Status::Running) {
            self.kill_leftover_group();
            return;
        }
        let mut tree = Vec::new();
        collect_descendants(self.pid, &mut tree);
        // SAFETY: plain kill syscalls; ESRCH for vanished pids is harmless.
        unsafe {
            libc::kill(-self.pid, libc::SIGKILL);
            for pid in tree {
                libc::kill(pid, libc::SIGKILL);
            }
        }
        let _ = self.signal(libc::SIGKILL, true);
    }

    /// Kills what an exited leader left in its process group. Call it right
    /// after the exit, before the leader's pid could name another group.
    /// With a cgroup, [`Process::bury`] reaches those processes instead.
    pub(crate) fn kill_leftover_group(&self) {
        if self.cgroup.is_none() {
            // SAFETY: plain kill syscall; ESRCH once the group is empty.
            unsafe { libc::kill(-self.pid, libc::SIGKILL) };
        }
    }

    /// Kills everything left in the cgroup and removes it. Blocks while the
    /// killed tasks exit.
    pub(crate) fn bury(&self) {
        if let Some(cg) = &self.cgroup {
            cg.destroy();
        }
    }
}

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

fn pidfd_send_signal(fd: &OwnedFd, signal: i32) -> i32 {
    // SAFETY: pidfd_send_signal on a pidfd we own, with a null siginfo.
    unsafe { libc::syscall(libc::SYS_pidfd_send_signal, fd.as_raw_fd(), signal, std::ptr::null::<u8>(), 0) as i32 }
}

/// Parameters the supervisor fixes for every launch.
#[derive(Debug, Clone)]
pub(crate) struct LaunchConfig {
    pub chunk_size: usize,
    pub drain_grace: Duration,
    pub lifecycle: Arc<crate::lifecycle::Lifecycle>,
}

/// Launches `command` and starts its monitor. Returns once the child is
/// running. `attach` creates a reader before any output can be produced.
pub(crate) fn launch(
    id: ProcessId,
    command: Command,
    retain_bytes: usize,
    attach: Option<bool>,
    cgroup: Option<crate::cgroup::Cgroup>,
    config: &LaunchConfig,
    on_exit: impl FnOnce(ProcessId) + Send + 'static,
) -> Result<(Arc<Process>, Option<Reader>)> {
    let Some(program) = command.argv.first() else {
        return Err(Error::InvalidArgument("command is required".into()));
    };
    let mut cmd = std::process::Command::new(program);
    cmd.args(&command.argv[1..]).current_dir(&command.cwd);
    if let Some(user) = command.user {
        cmd.uid(user.uid).gid(user.gid);
    }
    for (k, v) in &command.env {
        cmd.env(k, v);
    }

    let output = OutputLog::new(retain_bytes);
    let reader = attach.map(|lossless| output.reader(Some(0), lossless)).transpose()?;

    let rlimits = rlimits(&command.limits, cgroup.is_some());
    let cgroup_procs = cgroup.as_ref().map(|cg| cg.procs_fd()).transpose()?;
    let cgroup_procs_raw = cgroup_procs.as_ref().map(|fd| fd.as_raw_fd());

    let (io, stdin) = match command.stdio {
        Stdio::Pipes { stdin } => {
            let (out_r, out_w) = pipe_pair()?;
            let (err_r, err_w) = pipe_pair()?;
            cmd.stdout(StdStdio::from(out_w)).stderr(StdStdio::from(err_w));
            let stdin_tx = if stdin {
                let (in_r, in_w) = pipe_pair()?;
                cmd.stdin(StdStdio::from(in_r));
                Some(in_w)
            } else {
                cmd.stdin(StdStdio::null());
                None
            };
            cmd.process_group(0);
            (ChildIo::Pipes { stdout: out_r, stderr: err_r }, stdin_tx)
        }
        Stdio::Pty(size) => {
            let (master, slave) = open_pty(size)?;
            cmd.stdin(StdStdio::from(slave.try_clone().context(|| "dup pty".into())?))
                .stdout(StdStdio::from(slave.try_clone().context(|| "dup pty".into())?))
                .stderr(StdStdio::from(slave));
            if std::env::var_os("TERM").is_none() && !command.env.iter().any(|(k, _)| k == "TERM") {
                cmd.env("TERM", "xterm-256color");
            }
            (ChildIo::Pty(master), None)
        }
    };
    let pty = matches!(command.stdio, Stdio::Pty(_));

    // A pre_exec hook forces std to fork. Without one it can use
    // posix_spawn (vfork-style), which is several times cheaper per spawn.
    let needs_hook = pty || cgroup_procs_raw.is_some() || !rlimits.is_empty();
    if needs_hook {
        // SAFETY: the closure only makes async-signal-safe syscalls on values
        // prepared before fork.
        unsafe { install_hook(&mut cmd, pty, cgroup_procs_raw, rlimits) };
    }

    let (pid, exited) = Reaper::global().spawn(&mut cmd).map_err(|e| spawn_error(program, e))?;
    drop(cmd);
    drop(cgroup_procs);
    let started_at = SystemTime::now();
    let pidfd = pidfd_open(pid);

    let attached = io.into_async().and_then(|(io, pty_master)| {
        let stdin = match (stdin, &pty_master) {
            (Some(fd), _) => {
                Some(Stdin::Pipe(pipe::Sender::from_owned_fd(nonblocking(fd)?).context(|| "stdin".into())?))
            }
            (None, Some(master)) => Some(Stdin::Pty(Arc::clone(master))),
            (None, None) => None,
        };
        Ok((io, pty_master, stdin))
    });
    let (io, pty_master, stdin) = match attached {
        Ok(a) => a,
        Err(e) => {
            // SAFETY: kills the child just spawned, which leads its own
            // process group; the reaper collects it.
            unsafe {
                libc::kill(-pid, libc::SIGKILL);
                libc::kill(pid, libc::SIGKILL);
            }
            if let Some(cg) = cgroup {
                tokio::task::spawn_blocking(move || cg.destroy());
            }
            return Err(e);
        }
    };

    let (status_tx, status_rx) = watch::channel(Status::Running);
    let process = Arc::new(Process {
        id,
        handle: crate::lifecycle::random_id(),
        pid,
        pidfd: std::sync::Mutex::new(pidfd),
        command,
        started_at,
        output,
        stdin: AsyncMutex::new(StdinState { sink: stdin, offset: 0 }),
        terminal: pty_master.is_some(),
        pty: std::sync::Mutex::new(pty_master),
        status: status_rx,
        reaped: AtomicBool::new(false),
        cgroup,
    });

    tokio::spawn(monitor(Arc::clone(&process), io, exited, status_tx, config.clone(), on_exit));
    Ok((process, reader))
}

/// # Safety
/// Runs in the child between fork and exec; everything it touches must be
/// async-signal-safe and prepared before fork.
unsafe fn install_hook(
    cmd: &mut std::process::Command,
    pty: bool,
    cgroup_procs_raw: Option<RawFd>,
    rlimits: Vec<(rustix::process::Resource, u64)>,
) {
    // SAFETY: the caller upholds the contract above.
    unsafe {
        cmd.pre_exec(move || {
            if pty && (libc::setsid() < 0 || libc::ioctl(0, libc::TIOCSCTTY as _, 0) < 0) {
                return Err(io::Error::last_os_error());
            }
            if let Some(fd) = cgroup_procs_raw
                && libc::write(fd, b"0".as_ptr().cast(), 1) < 0
            {
                return Err(io::Error::last_os_error());
            }
            for &(resource, value) in &rlimits {
                let lim = rustix::process::Rlimit { current: Some(value), maximum: Some(value) };
                rustix::process::setrlimit(resource, lim)?;
            }
            Ok(())
        });
    }
}

fn spawn_error(program: &str, e: io::Error) -> Error {
    match e.kind() {
        io::ErrorKind::NotFound => Error::NotFound(format!("command or path not found: {program}: {e}")),
        io::ErrorKind::PermissionDenied => Error::PermissionDenied(format!("{program}: {e}")),
        _ if e.raw_os_error() == Some(libc::ENOTDIR) => {
            Error::NotFound(format!("command or path not found: {program}: {e}"))
        }
        _ => Error::io(format!("failed to start {program}"), e),
    }
}

fn rlimits(limits: &Limits, cgroup: bool) -> Vec<(rustix::process::Resource, u64)> {
    let mut out = Vec::new();
    if let Some(n) = limits.open_files {
        out.push((rustix::process::Resource::Nofile, n));
    }
    if !cgroup {
        if let Some(m) = limits.memory_bytes {
            out.push((rustix::process::Resource::As, m));
        }
        if let Some(t) = limits.max_tasks {
            out.push((rustix::process::Resource::Nproc, t as u64));
        }
    }
    out
}

enum ChildIo {
    Pipes { stdout: OwnedFd, stderr: OwnedFd },
    Pty(OwnedFd),
}

enum AsyncIo {
    Pipes { stdout: pipe::Receiver, stderr: pipe::Receiver },
    Pty(Arc<AsyncFd<OwnedFd>>),
}

impl ChildIo {
    fn into_async(self) -> Result<(AsyncIo, Option<Arc<AsyncFd<OwnedFd>>>)> {
        Ok(match self {
            ChildIo::Pipes { stdout, stderr } => (
                AsyncIo::Pipes {
                    stdout: pipe::Receiver::from_owned_fd(nonblocking(stdout)?).context(|| "stdout".into())?,
                    stderr: pipe::Receiver::from_owned_fd(nonblocking(stderr)?).context(|| "stderr".into())?,
                },
                None,
            ),
            ChildIo::Pty(master) => {
                // SAFETY: OwnedFd always returns the descriptor it owns.
                let master = unsafe { AsyncFd::register(nonblocking(master)?) }
                    .map_err(|e| Error::io("register pty", e.into_parts().1))?;
                let master = Arc::new(master);
                (AsyncIo::Pty(Arc::clone(&master)), Some(master))
            }
        })
    }
}

fn nonblocking(fd: OwnedFd) -> Result<OwnedFd> {
    let flags = rustix::fs::fcntl_getfl(&fd).context(|| "fcntl".into())?;
    fcntl_setfl(&fd, flags | OFlags::NONBLOCK).context(|| "fcntl".into())?;
    Ok(fd)
}

fn pipe_pair() -> Result<(OwnedFd, OwnedFd)> {
    rustix::pipe::pipe_with(rustix::pipe::PipeFlags::CLOEXEC).context(|| "create pipe".into())
}

fn open_pty(size: Option<WinSize>) -> Result<(OwnedFd, OwnedFd)> {
    use rustix::pty::{OpenptFlags, grantpt, openpt, ptsname, unlockpt};
    let master = openpt(OpenptFlags::RDWR | OpenptFlags::NOCTTY | OpenptFlags::CLOEXEC).context(|| "openpt".into())?;
    grantpt(&master).context(|| "grantpt".into())?;
    unlockpt(&master).context(|| "unlockpt".into())?;
    let name = ptsname(&master, Vec::new()).context(|| "ptsname".into())?;
    let slave =
        rustix::fs::open(name.as_c_str(), OFlags::RDWR | OFlags::NOCTTY | OFlags::CLOEXEC, rustix::fs::Mode::empty())
            .context(|| "open pty slave".into())?;
    if let Some(s) = size {
        let ws = rustix::termios::Winsize { ws_col: s.cols, ws_row: s.rows, ws_xpixel: 0, ws_ypixel: 0 };
        rustix::termios::tcsetwinsize(&master, ws).context(|| "set pty size".into())?;
    }
    Ok((master, slave))
}

fn pidfd_open(pid: i32) -> Option<OwnedFd> {
    // SAFETY: pidfd_open takes plain integers and returns a new descriptor.
    let fd = unsafe { libc::syscall(libc::SYS_pidfd_open, pid, 0) } as RawFd;
    // SAFETY: a non-negative result is a descriptor nothing else owns.
    (fd >= 0).then(|| unsafe { std::os::fd::FromRawFd::from_raw_fd(fd) })
}

async fn monitor(
    process: Arc<Process>,
    io: AsyncIo,
    exited: tokio::sync::oneshot::Receiver<Reaped>,
    status: watch::Sender<Status>,
    config: LaunchConfig,
    on_exit: impl FnOnce(ProcessId),
) {
    let log = &process.output;
    let mut pumps = tokio::task::JoinSet::new();
    match io {
        AsyncIo::Pipes { stdout, stderr } => {
            pumps.spawn(pump_pipe(stdout, Stream::Stdout, Arc::clone(log), config.chunk_size));
            pumps.spawn(pump_pipe(stderr, Stream::Stderr, Arc::clone(log), config.chunk_size));
        }
        AsyncIo::Pty(master) => {
            pumps.spawn(pump_pty(master, Arc::clone(log), config.chunk_size));
        }
    }

    let mut timed_out = false;
    let reaped = match process.command.limits.timeout {
        Some(limit) => {
            tokio::pin!(exited);
            let started = config.lifecycle.run_now();
            let mut remaining = limit;
            loop {
                tokio::select! {
                    r = &mut exited => break r,
                    () = tokio::time::sleep(remaining) => {
                        // The timer may have fired because a VM resume moved
                        // the clock; only time the sandbox ran counts.
                        let ran = config.lifecycle.ran_since(started);
                        if ran < limit {
                            remaining = limit - ran;
                            continue;
                        }
                        timed_out = true;
                        process.kill_tree();
                        break exited.await;
                    }
                }
            }
        }
        None => exited.await,
    }
    .expect("reaper outlives every child");
    process.reaped.store(true, Ordering::Release);

    let drained = tokio::time::timeout(config.drain_grace, async { while pumps.join_next().await.is_some() {} }).await;
    if drained.is_err() {
        pumps.abort_all();
    }

    let mut usage = reaped.usage;
    let mut oom_killed = false;
    if let Some(cg) = &process.cgroup {
        let stats = cg.stats();
        usage = stats.usage.unwrap_or(usage);
        oom_killed = stats.oom_killed;
    }
    // A writer blocked on a full pipe holds the stdin lock until it sees the
    // exit, so the exit cannot wait for it.
    let stdin_closed = process.stdin.try_lock().map(|mut s| s.sink.take()).is_ok();
    process.pidfd.lock().unwrap_or_else(|e| e.into_inner()).take();
    process.pty.lock().unwrap_or_else(|e| e.into_inner()).take();
    let exit = Exit { status: reaped.status, usage, at: SystemTime::now(), timed_out, oom_killed };
    status.send_replace(Status::Exited(exit));
    log.close();
    if !stdin_closed {
        process.stdin.lock().await.sink.take();
    }
    if let Some(cg) = &process.cgroup {
        cg.remove_if_empty();
    }
    on_exit(process.id);
}

thread_local! {
    /// Read buffer shared by every pump on a thread, so an idle process
    /// holds no buffer at all. Only the bytes read are copied out.
    static SCRATCH: std::cell::RefCell<Vec<u8>> = const { std::cell::RefCell::new(Vec::new()) };
}

/// Reads once from a ready descriptor into the scratch buffer. `None` means
/// end of output.
fn read_chunk(chunk: usize, read: impl FnOnce(&mut [u8]) -> io::Result<usize>) -> Option<io::Result<bytes::Bytes>> {
    SCRATCH.with_borrow_mut(|buf| {
        if buf.len() < chunk {
            buf.resize(chunk, 0);
        }
        match read(&mut buf[..chunk]) {
            Ok(0) => None,
            Ok(n) => Some(Ok(bytes::Bytes::copy_from_slice(&buf[..n]))),
            Err(e) => Some(Err(e)),
        }
    })
}

async fn pump_pipe(rx: pipe::Receiver, stream: Stream, log: Arc<OutputLog>, chunk: usize) {
    loop {
        if rx.readable().await.is_err() {
            return;
        }
        match read_chunk(chunk, |buf| rx.try_read(buf)) {
            None => return,
            Some(Ok(data)) => log.write(stream, data).await,
            Some(Err(e)) if e.kind() == io::ErrorKind::WouldBlock => continue,
            Some(Err(_)) => return,
        }
    }
}

async fn pump_pty(master: Arc<AsyncFd<OwnedFd>>, log: Arc<OutputLog>, chunk: usize) {
    loop {
        let Ok(mut guard) = master.readable().await else { return };
        let read = guard.try_io(|fd| {
            match read_chunk(chunk, |buf| rustix::io::read(fd.get_ref().as_fd(), buf).map_err(io::Error::from)) {
                None => Ok(None),
                Some(r) => r.map(Some),
            }
        });
        match read {
            Ok(Ok(Some(data))) => log.write(Stream::Stdout, data).await,
            // EOF, or EIO once every slave descriptor is closed.
            Ok(Ok(None)) | Ok(Err(_)) => return,
            Err(_would_block) => continue,
        }
    }
}
