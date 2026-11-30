//! Launching a process: pipes or a PTY, the pre-exec hook, and limits.

use std::io;
use std::os::fd::OwnedFd;
use std::os::unix::process::CommandExt;
use std::process::Stdio as StdStdio;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64};
use std::time::{Duration, SystemTime};

use rustix::fs::{OFlags, fcntl_setfl};
use rustix::process::{Pid, PidfdFlags};
use tokio::io::unix::AsyncFd;
use tokio::net::unix::pipe;
use tokio::sync::{Mutex as AsyncMutex, watch};

use super::handle::{Process, Stdin, StdinState, kill_group, kill_process};
use super::monitor::monitor;
use super::{Command, Limits, ProcessId, Status, Stdio, WinSize};
use crate::error::{Error, IoContext, Result};
use crate::output::{OutputLog, Reader};
use crate::reaper::Reaper;
use crate::supervisor::SpawnOptions;

/// Parameters the supervisor fixes for every launch.
#[derive(Debug, Clone)]
pub(crate) struct LaunchConfig {
    pub chunk_size: usize,
    pub drain_grace: Duration,
    pub lifecycle: Arc<crate::lifecycle::Lifecycle>,
}

/// Launches `command` and starts its monitor. Returns once the child is
/// running. `opts.retain_bytes` is final, and `opts.attach` creates a reader
/// before any output can be produced.
pub(crate) fn launch(
    id: ProcessId,
    command: Command,
    opts: SpawnOptions,
    cgroup: Option<crate::cgroup::Cgroup>,
    config: &LaunchConfig,
    on_exit: impl FnOnce(ProcessId) + Send + 'static,
) -> Result<(Arc<Process>, Option<Reader>)> {
    let Some(program) = command.argv.first() else {
        return Err(Error::InvalidArgument("command is required".into()));
    };
    let mut cmd = std::process::Command::new(program);
    cmd.args(&command.argv[1..]).current_dir(command.cwd.path());
    if let Some(user) = command.user {
        cmd.uid(user.uid).gid(user.gid);
    }
    for (k, v) in &command.env {
        cmd.env(k, v);
    }

    let keep = opts.keep;
    let output = OutputLog::new(opts.retain_bytes);
    let reader = opts.attach.map(|delivery| output.reader(Some(0), delivery)).transpose()?;

    let rlimits = rlimits(&command.limits, cgroup.is_some());
    let cgroup_procs = cgroup.as_ref().map(|cg| cg.procs_fd()).transpose()?;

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
    let needs_hook = pty || cgroup_procs.is_some() || !rlimits.is_empty();
    if needs_hook {
        // SAFETY: the closure only makes async-signal-safe syscalls on values
        // prepared before fork.
        unsafe { install_hook(&mut cmd, pty, cgroup_procs, rlimits) };
    }

    let (pid, exited) = Reaper::global().spawn(&mut cmd).map_err(|e| spawn_error(program, e))?;
    // Closes the cgroup.procs descriptor the hook holds.
    drop(cmd);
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
            // The child just spawned leads its own process group; the
            // reaper collects it.
            kill_group(pid);
            kill_process(pid);
            if let Some(cg) = cgroup {
                tokio::task::spawn_blocking(move || cg.destroy());
            }
            return Err(e);
        }
    };

    let (status_tx, status_rx) = watch::channel(Status::Running);
    let process = Arc::new(Process {
        id,
        name: opts.name,
        request_id: opts.request_id,
        labels: opts.labels,
        pid,
        pidfd: std::sync::Mutex::new(pidfd),
        command,
        started_at,
        output,
        stdin: AsyncMutex::new(StdinState { sink: stdin }),
        stdin_offset: AtomicU64::new(0),
        terminal: pty_master.is_some(),
        pty: std::sync::Mutex::new(pty_master),
        status: status_rx,
        reaped: AtomicBool::new(false),
        cgroup,
    });

    tokio::spawn(monitor(Arc::clone(&process), io, exited, status_tx, keep, config.clone(), on_exit));
    Ok((process, reader))
}

/// # Safety
/// Runs in the child between fork and exec; everything it touches must be
/// async-signal-safe and prepared before fork.
unsafe fn install_hook(
    cmd: &mut std::process::Command,
    pty: bool,
    cgroup_procs: Option<OwnedFd>,
    rlimits: Vec<(rustix::process::Resource, u64)>,
) {
    // SAFETY: the caller upholds the contract above.
    unsafe {
        cmd.pre_exec(move || {
            if pty {
                rustix::process::setsid()?;
                rustix::process::ioctl_tiocsctty(rustix::stdio::stdin())?;
            }
            if let Some(fd) = &cgroup_procs {
                rustix::io::write(fd, b"0")?;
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

pub(super) enum AsyncIo {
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
    rustix::process::pidfd_open(Pid::from_raw(pid)?, PidfdFlags::empty()).ok()
}
