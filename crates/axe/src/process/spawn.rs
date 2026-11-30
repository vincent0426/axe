//! Launching a process: pipes or a PTY, the pre-exec hook, and limits.

use std::io;
use std::os::fd::OwnedFd;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::Stdio as StdStdio;
use std::sync::atomic::AtomicU64;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, SystemTime};

use rustix::fs::{OFlags, fcntl_setfl};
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
    let rlimits = rlimits(&command.limits, cgroup.is_some());
    let pty = matches!(command.stdio, Stdio::Pty(_));
    // A pre_exec hook or a user forces std to fork. Without them it can use
    // posix_spawn (vfork-style), which is several times cheaper per spawn.
    let forks = pty || cgroup.is_some() || !rlimits.is_empty() || command.user.is_some();
    let mut cmd = match search_path(program, &command.env, command.cwd.path()) {
        Some(found) if !forks => {
            let mut cmd = std::process::Command::new(found?);
            cmd.arg0(program);
            cmd
        }
        _ => std::process::Command::new(program),
    };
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

    let cgroup_procs = cgroup.as_ref().map(|cg| cg.procs_fd()).transpose()?;

    let (io, stdin) = match command.stdio {
        Stdio::Pipes { stdin } => {
            let (out_r, out_w) = pipe_pair()?;
            let (err_r, err_w) = pipe_pair()?;
            cmd.stdout(StdStdio::from(blocking(out_w)?)).stderr(StdStdio::from(blocking(err_w)?));
            let stdin_tx = if stdin {
                let (in_r, in_w) = pipe_pair()?;
                cmd.stdin(StdStdio::from(blocking(in_r)?));
                Some(in_w)
            } else {
                cmd.stdin(dev_null());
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

    if pty || cgroup_procs.is_some() || !rlimits.is_empty() {
        // SAFETY: the closure only makes async-signal-safe syscalls on values
        // prepared before fork.
        unsafe { install_hook(&mut cmd, pty, cgroup_procs, rlimits) };
    }

    let child = Reaper::global().spawn(&mut cmd).map_err(|e| spawn_error(program, e))?;
    let pid = child.pid;
    // Closes the cgroup.procs descriptor the hook holds.
    drop(cmd);
    let started_at = SystemTime::now();

    let attached = io.into_async().and_then(|(io, pty_master)| {
        let stdin = match (stdin, &pty_master) {
            (Some(fd), _) => Some(Stdin::Pipe(pipe::Sender::from_owned_fd(fd).context(|| "stdin".into())?)),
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
            Reaper::global().unless_reaped(&child.reaped, || {
                kill_group(pid);
                kill_process(pid);
            });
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
        pidfd: std::sync::Mutex::new(child.pidfd),
        command,
        started_at,
        output,
        stdin: AsyncMutex::new(StdinState { sink: stdin }),
        stdin_offset: AtomicU64::new(0),
        terminal: pty_master.is_some(),
        pty: std::sync::Mutex::new(pty_master),
        status: status_rx,
        reaped: child.reaped,
        cgroup,
    });

    tokio::spawn(monitor(Arc::clone(&process), io, child.exit, status_tx, keep, config.clone(), on_exit));
    Ok((process, reader))
}

/// # Safety
/// Runs in the child between fork and exec; everything it touches must be
/// async-signal-safe and prepared before fork.
unsafe fn install_hook(
    cmd: &mut std::process::Command,
    pty: bool,
    cgroup_procs: Option<OwnedFd>,
    rlimits: Vec<(rustix::process::Resource, rustix::process::Rlimit)>,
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
            for &(resource, lim) in &rlimits {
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

fn rlimits(limits: &Limits, cgroup: bool) -> Vec<(rustix::process::Resource, rustix::process::Rlimit)> {
    use rustix::process::{Resource, Rlimit};
    let both = |n: u64| Rlimit { current: Some(n), maximum: Some(n) };
    let mut out = Vec::new();
    if let Some(n) = limits.open_files {
        out.push((Resource::Nofile, both(n)));
    } else if let Some(n) = limits.open_files_soft {
        let hard = rustix::process::getrlimit(Resource::Nofile).maximum;
        out.push((Resource::Nofile, Rlimit { current: Some(hard.map_or(n, |h| n.min(h))), maximum: hard }));
    }
    if !cgroup {
        if let Some(m) = limits.memory_bytes {
            out.push((Resource::As, both(m)));
        }
        if let Some(t) = limits.max_tasks {
            out.push((Resource::Nproc, both(t as u64)));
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
                    stdout: pipe::Receiver::from_owned_fd(stdout).context(|| "stdout".into())?,
                    stderr: pipe::Receiver::from_owned_fd(stderr).context(|| "stderr".into())?,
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

/// A non-blocking pipe, as the engine's end needs. The child's end goes
/// through [`blocking`].
fn pipe_pair() -> Result<(OwnedFd, OwnedFd)> {
    use rustix::pipe::PipeFlags;
    rustix::pipe::pipe_with(PipeFlags::CLOEXEC | PipeFlags::NONBLOCK).context(|| "create pipe".into())
}

/// Clears `O_NONBLOCK` on a fresh pipe end, the only status flag it has,
/// so programs that expect blocking stdio get it.
fn blocking(fd: OwnedFd) -> Result<OwnedFd> {
    fcntl_setfl(&fd, OFlags::empty()).context(|| "fcntl".into())?;
    Ok(fd)
}

/// Stdin for a process without a stdin pipe: a duplicate of `/dev/null`
/// opened once, instead of opening it for every spawn.
fn dev_null() -> StdStdio {
    static NULL: OnceLock<Option<OwnedFd>> = OnceLock::new();
    let null = NULL
        .get_or_init(|| rustix::fs::open("/dev/null", OFlags::RDWR | OFlags::CLOEXEC, rustix::fs::Mode::empty()).ok());
    match null.as_ref().and_then(|fd| fd.try_clone().ok()) {
        Some(fd) => StdStdio::from(fd),
        None => StdStdio::null(),
    }
}

/// Finds `program` in the `PATH` the command's own environment sets, the
/// way `execvp` would: the first regular file with execute permission,
/// with empty and relative entries taken from `cwd`. std forks instead of
/// using `posix_spawn` when the command sets `PATH` and the program has no
/// slash; an absolute path keeps `posix_spawn` usable. `None` when there is
/// nothing to search.
#[allow(
    clippy::disallowed_methods,
    reason = "the same lookup execvp does in the child, with the child's own view of the filesystem"
)]
fn search_path(program: &str, env: &[(String, String)], cwd: &Path) -> Option<Result<PathBuf>> {
    if program.contains('/') {
        return None;
    }
    let (_, path) = env.iter().rev().find(|(k, _)| k == "PATH")?;
    let mut denied = false;
    for dir in path.split(':') {
        let candidate = cwd.join(dir).join(program);
        if !std::fs::metadata(&candidate).is_ok_and(|m| m.is_file()) {
            continue;
        }
        match rustix::fs::access(&candidate, rustix::fs::Access::EXEC_OK) {
            Ok(()) => return Some(Ok(candidate)),
            Err(_) => denied = true,
        }
    }
    let errno = if denied { libc::EACCES } else { libc::ENOENT };
    Some(Err(spawn_error(program, io::Error::from_raw_os_error(errno))))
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

#[cfg(test)]
#[allow(clippy::disallowed_methods, reason = "tests build their fixtures in temporary directories")]
mod tests {
    use std::os::unix::fs::PermissionsExt;

    use super::*;

    fn file(path: &Path, mode: u32) {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, "#!/bin/sh\n").unwrap();
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
    }

    fn env(path: &str) -> Vec<(String, String)> {
        vec![("PATH".into(), "/ignored".into()), ("PATH".into(), path.into())]
    }

    #[test]
    fn the_commands_path_is_searched_in_order_for_an_executable_file() {
        let tmp = tempfile::tempdir().unwrap();
        let t = tmp.path();
        file(&t.join("plain/prog"), 0o644);
        std::fs::create_dir_all(t.join("dir/prog")).unwrap();
        file(&t.join("rel/prog"), 0o755);
        file(&t.join("abs/prog"), 0o755);
        let path = format!("{0}/missing:{0}/plain:{0}/dir:rel:{0}/abs", t.display());
        let found = search_path("prog", &env(&path), t).unwrap().unwrap();
        assert_eq!(found, t.join("rel/prog"), "relative entries resolve against the working directory");
        let found = search_path("prog", &env(&format!("{}/abs:", t.display())), t).unwrap().unwrap();
        assert_eq!(found, t.join("abs/prog"));
        file(&t.join("prog"), 0o755);
        let found = search_path("prog", &env(":rel"), t).unwrap().unwrap();
        assert_eq!(found, t.join("prog"), "an empty entry is the working directory");
    }

    #[test]
    fn a_failed_search_reports_what_a_spawn_would() {
        let tmp = tempfile::tempdir().unwrap();
        let t = tmp.path();
        file(&t.join("plain/prog"), 0o644);
        let missing = search_path("nothing", &env(&t.display().to_string()), t).unwrap();
        assert!(matches!(missing, Err(Error::NotFound(_))), "{missing:?}");
        // Even root needs an execute bit.
        let denied = search_path("prog", &env(&t.join("plain").display().to_string()), t).unwrap();
        assert!(matches!(denied, Err(Error::PermissionDenied(_))), "{denied:?}");
    }

    #[test]
    fn nothing_is_searched_without_a_path_or_for_a_program_with_a_slash() {
        let t = Path::new("/");
        assert!(search_path("sh", &[], t).is_none());
        assert!(search_path("./sh", &env("/bin"), t).is_none());
        assert!(search_path("/bin/sh", &env("/bin"), t).is_none());
    }
}
