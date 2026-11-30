//! Launching a process: pipes or a PTY, the environment, and limits.

use std::ffi::{CString, OsStr, c_char, c_int};
use std::io;
use std::os::fd::{AsRawFd, OwnedFd};
use std::os::unix::ffi::OsStrExt;
use std::sync::atomic::AtomicU64;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, SystemTime};

use rustix::fs::{OFlags, fcntl_setfl};
use tokio::io::unix::AsyncFd;
use tokio::net::unix::pipe;
use tokio::sync::{Mutex as AsyncMutex, watch};

use super::clone::{self, Child};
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
    /// Written by each child to its own `oom_score_adj`.
    pub oom_score_adj: Option<String>,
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
    let exec = Exec::new(&command)?;
    let rlimits = rlimits(&command.limits, cgroup.is_some());

    let keep = opts.keep;
    let output = OutputLog::new(opts.retain_bytes);
    let reader = opts.attach.map(|delivery| output.reader(Some(0), delivery)).transpose()?;

    // The child's ends, open until the child has them.
    let mut child_fds = Vec::new();
    let mut keep_fd = |fd: OwnedFd| -> Result<c_int> {
        let fd = above_stdio(fd)?;
        let raw = fd.as_raw_fd();
        child_fds.push(fd);
        Ok(raw)
    };
    let (io, stdin, stdio) = match command.stdio {
        Stdio::Pipes { stdin } => {
            let (out_r, out_w) = pipe_pair()?;
            let (err_r, err_w) = pipe_pair()?;
            let out = keep_fd(blocking(out_w)?)?;
            let err = keep_fd(blocking(err_w)?)?;
            let (stdin_tx, input) = if stdin {
                let (in_r, in_w) = pipe_pair()?;
                (Some(in_w), keep_fd(blocking(in_r)?)?)
            } else {
                (None, dev_null()?)
            };
            (ChildIo::Pipes { stdout: out_r, stderr: err_r }, stdin_tx, [input, out, err])
        }
        Stdio::Pty(size) => {
            let (master, slave) = open_pty(size)?;
            let slave = keep_fd(slave)?;
            (ChildIo::Pty(master), None, [slave; 3])
        }
    };

    let child = Child {
        argv: &exec.argv,
        envp: &exec.envp,
        paths: &exec.paths,
        cwd: &exec.cwd,
        stdio,
        pty: matches!(command.stdio, Stdio::Pty(_)),
        user: command.user,
        drop_groups: rustix::process::getuid().is_root(),
        rlimits: &rlimits,
        oom_score_adj: config.oom_score_adj.as_deref().map(str::as_bytes),
    };
    let child = clone::spawn(&child, cgroup.as_ref()).map_err(|e| spawn_error(program, e))?;
    let pid = child.pid;
    drop(child_fds);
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
        cause: std::sync::OnceLock::new(),
        cgroup,
    });

    tokio::spawn(monitor(Arc::clone(&process), io, child.exit, status_tx, keep, config.clone(), on_exit));
    Ok((process, reader))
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

fn rlimits(limits: &Limits, cgroup: bool) -> Vec<(c_int, u64, u64)> {
    let mut out = Vec::new();
    if let Some(n) = limits.open_files {
        out.push((libc::RLIMIT_NOFILE as c_int, n, n));
    } else if let Some(n) = limits.open_files_soft {
        let hard = rustix::process::getrlimit(rustix::process::Resource::Nofile).maximum.unwrap_or(u64::MAX);
        out.push((libc::RLIMIT_NOFILE as c_int, n.min(hard), hard));
    }
    if !cgroup {
        if let Some(m) = limits.memory_bytes {
            out.push((libc::RLIMIT_AS as c_int, m, m));
        }
        if let Some(t) = limits.max_tasks {
            out.push((libc::RLIMIT_NPROC as c_int, t as u64, t as u64));
        }
    }
    out
}

/// What the child execs, as the kernel takes it.
struct Exec {
    /// Owns what the pointers below point into.
    _strings: Vec<CString>,
    argv: Vec<*const c_char>,
    envp: Vec<*const c_char>,
    paths: Vec<*const c_char>,
    cwd: CString,
}

impl Exec {
    fn new(command: &Command) -> Result<Exec> {
        let mut strings = Vec::new();
        let mut argv = Vec::with_capacity(command.argv.len() + 1);
        for arg in &command.argv {
            let arg = cstring(arg.as_bytes())?;
            argv.push(arg.as_ptr());
            strings.push(arg);
        }
        argv.push(std::ptr::null());

        let pty = matches!(command.stdio, Stdio::Pty(_));
        let mut envp = Vec::new();
        for entry in environment(&command.env, pty) {
            let entry = cstring(entry)?;
            envp.push(entry.as_ptr());
            strings.push(entry);
        }
        envp.push(std::ptr::null());

        let program = command.argv.first().map_or("", String::as_str);
        let mut paths = Vec::new();
        for path in search_path(program, &command.env) {
            let path = cstring(path)?;
            paths.push(path.as_ptr());
            strings.push(path);
        }
        let cwd = cstring(command.cwd.path().as_os_str().as_bytes())?;
        Ok(Exec { _strings: strings, argv, envp, paths, cwd })
    }
}

fn cstring(bytes: impl Into<Vec<u8>>) -> Result<CString> {
    CString::new(bytes).map_err(|_| Error::InvalidArgument("the command contains a NUL byte".into()))
}

/// The embedding process's environment with `env` applied on top, later
/// entries winning, and a `TERM` for a terminal that would have none.
fn environment(env: &[(String, String)], pty: bool) -> Vec<Vec<u8>> {
    let entry = |k: &OsStr, v: &OsStr| [k.as_bytes(), b"=", v.as_bytes()].concat();
    let mut out: Vec<Vec<u8>> = std::env::vars_os().map(|(k, v)| entry(&k, &v)).collect();
    for (k, v) in env {
        let prefix = [k.as_bytes(), b"="].concat();
        out.retain(|e| !e.starts_with(&prefix));
        out.push(entry(k.as_ref(), v.as_ref()));
    }
    if pty && !out.iter().any(|e| e.starts_with(b"TERM=")) {
        out.push(b"TERM=xterm-256color".to_vec());
    }
    out
}

/// Where `execvp` would look for `program`: the program itself if it has a
/// slash, otherwise each entry of the `PATH` the command sets, or else the
/// one this process has, with an empty entry meaning the working directory.
fn search_path(program: &str, env: &[(String, String)]) -> Vec<Vec<u8>> {
    if program.contains('/') {
        return vec![program.as_bytes().to_vec()];
    }
    let own = std::env::var_os("PATH");
    let path = match env.iter().rev().find(|(k, _)| k == "PATH") {
        Some((_, p)) => p.as_bytes(),
        None => own.as_deref().map_or(b"/usr/local/bin:/bin:/usr/bin".as_slice(), OsStr::as_bytes),
    };
    path.split(|&b| b == b':')
        .map(|dir| match dir {
            b"" => program.as_bytes().to_vec(),
            dir => [dir, b"/", program.as_bytes()].concat(),
        })
        .collect()
}

/// Moves a descriptor the child installs as stdio above 2, so installing
/// one never overwrites another. Only happens when this process runs with
/// a standard descriptor closed.
fn above_stdio(fd: OwnedFd) -> Result<OwnedFd> {
    if fd.as_raw_fd() > 2 {
        return Ok(fd);
    }
    rustix::io::fcntl_dupfd_cloexec(&fd, 3).context(|| "fcntl".into())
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

/// Stdin for a process without a stdin pipe: `/dev/null`, opened once.
fn dev_null() -> Result<c_int> {
    static NULL: OnceLock<Option<OwnedFd>> = OnceLock::new();
    NULL.get_or_init(|| {
        let null = rustix::fs::open("/dev/null", OFlags::RDWR | OFlags::CLOEXEC, rustix::fs::Mode::empty()).ok()?;
        above_stdio(null).ok()
    })
    .as_ref()
    .map(AsRawFd::as_raw_fd)
    .ok_or_else(|| Error::io("open /dev/null", io::Error::from(io::ErrorKind::NotFound)))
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
    use std::io::Read;
    use std::os::unix::fs::PermissionsExt;
    use std::path::{Path, PathBuf};

    use super::clone::Mode;
    use super::*;
    use crate::process::{User, WorkDir};
    use crate::reaper::ExitStatus;

    const MODES: [Mode; 3] = [Mode::Clone3, Mode::Clone, Mode::CloneNoPidfd];

    struct Ran {
        status: ExitStatus,
        out: String,
    }

    fn command(argv: &[&str], cwd: &Path) -> Command {
        Command::new(argv.iter().copied(), WorkDir::new(cwd.to_path_buf()))
    }

    /// Starts `command` in `mode`, with stdout and stderr on one pipe, and
    /// waits for it.
    fn run(mode: Mode, command: &Command, cgroup: Option<&crate::cgroup::Cgroup>) -> io::Result<Ran> {
        let exec = Exec::new(command).unwrap();
        let rlimits = rlimits(&command.limits, cgroup.is_some());
        let (r, w) = rustix::pipe::pipe_with(rustix::pipe::PipeFlags::CLOEXEC).unwrap();
        let w = above_stdio(w).unwrap();
        let child = Child {
            argv: &exec.argv,
            envp: &exec.envp,
            paths: &exec.paths,
            cwd: &exec.cwd,
            stdio: [dev_null().unwrap(), w.as_raw_fd(), w.as_raw_fd()],
            pty: false,
            user: command.user,
            drop_groups: rustix::process::getuid().is_root(),
            rlimits: &rlimits,
            oom_score_adj: None,
        };
        let spawned = clone::spawn_as(mode, &child, cgroup).map(|(s, _)| s).map_err(|e| match e {
            clone::Failure::Io(e) => e,
            clone::Failure::Refused => io::Error::other("refused"),
        });
        drop(w);
        let spawned = spawned?;
        let mut out = String::new();
        std::fs::File::from(r).read_to_string(&mut out).unwrap();
        let status = spawned.exit.blocking_recv().unwrap().status;
        Ok(Ran { status, out })
    }

    /// Runs `f` for every mode this kernel allows.
    fn each_mode(mut f: impl FnMut(Mode)) {
        for mode in MODES {
            match run(mode, &command(&["true"], Path::new("/")), None) {
                Err(e) if e.to_string() == "refused" => eprintln!("{mode:?} refused here"),
                _ => f(mode),
            }
        }
    }

    fn script(path: &Path, mode: u32, body: &str) {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, format!("#!/bin/sh\n{body}\n")).unwrap();
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
    }

    fn with_path(argv: &[&str], cwd: &Path, path: &str) -> Command {
        let mut c = command(argv, cwd);
        c.env = vec![("PATH".into(), "/ignored".into()), ("PATH".into(), path.into())];
        c
    }

    #[test]
    fn the_commands_path_is_searched_in_order_for_an_executable_file() {
        let tmp = tempfile::tempdir().unwrap();
        let t = tmp.path();
        script(&t.join("plain/prog"), 0o644, "echo plain");
        std::fs::create_dir_all(t.join("dir/prog")).unwrap();
        script(&t.join("rel/prog"), 0o755, "echo rel");
        script(&t.join("abs/prog"), 0o755, "echo abs");
        script(&t.join("prog"), 0o755, "echo cwd");
        each_mode(|mode| {
            let path = format!("{0}/missing:{0}/plain:{0}/dir:rel:{0}/abs", t.display());
            let ran = run(mode, &with_path(&["prog"], t, &path), None).unwrap();
            assert_eq!(ran.out, "rel\n", "{mode:?}: relative entries resolve against the working directory");
            let ran = run(mode, &with_path(&["prog"], t, &format!("{}/abs:", t.display())), None).unwrap();
            assert_eq!(ran.out, "abs\n", "{mode:?}");
            let ran = run(mode, &with_path(&["prog"], t, ":rel"), None).unwrap();
            assert_eq!(ran.out, "cwd\n", "{mode:?}: an empty entry is the working directory");
        });
    }

    #[test]
    fn a_failed_start_reports_why_and_leaves_no_child() {
        let tmp = tempfile::tempdir().unwrap();
        let t = tmp.path();
        script(&t.join("plain/prog"), 0o644, "");
        each_mode(|mode| {
            let errno = |c: &Command| run(mode, c, None).err().and_then(|e| e.raw_os_error());
            let plain = t.join("plain").display().to_string();
            assert_eq!(errno(&with_path(&["nothing"], t, &plain)), Some(libc::ENOENT), "{mode:?}");
            // Even root needs an execute bit.
            assert_eq!(errno(&with_path(&["prog"], t, &plain)), Some(libc::EACCES), "{mode:?}");
            assert_eq!(errno(&command(&["/nonexistent/x"], t)), Some(libc::ENOENT), "{mode:?}");
            let gone = PathBuf::from("/nonexistent");
            assert_eq!(errno(&command(&["true"], &gone)), Some(libc::ENOENT), "{mode:?}: chdir fails");
        });
        assert!(matches!(spawn_error("prog", io::Error::from_raw_os_error(libc::EACCES)), Error::PermissionDenied(_)));
        assert!(matches!(spawn_error("prog", io::Error::from_raw_os_error(libc::ENOENT)), Error::NotFound(_)));
    }

    #[test]
    fn the_child_gets_its_environment_directory_group_limits_and_default_signals() {
        let tmp = tempfile::tempdir().unwrap();
        let t = tmp.path();
        let probe = "echo \"$AXE_A $AXE_B\"; pwd; read -r line; echo \"stdin:$line.\"; \
                     set -- $(cut -d' ' -f5 /proc/$$/stat) $$; [ \"$1\" = \"$2\" ] && echo leader; ulimit -n; \
                     exec grep -E '^Sig(Blk|Ign)' /proc/self/status";
        each_mode(|mode| {
            let mut c = command(&["sh", "-c", probe], t);
            c.env = vec![("AXE_A".into(), "1".into()), ("AXE_B".into(), "2".into()), ("AXE_A".into(), "3".into())];
            c.limits.open_files = Some(77);
            let ran = run(mode, &c, None).unwrap();
            assert_eq!(ran.status, ExitStatus::Exited(0), "{mode:?}: {}", ran.out);
            let lines: Vec<_> = ran.out.lines().collect();
            assert_eq!(&lines[..5], ["3 2", &t.display().to_string(), "stdin:.", "leader", "77"], "{mode:?}");
            assert_eq!(lines[5], "SigBlk:\t0000000000000000", "{mode:?}: nothing blocked");
            let ignored = u64::from_str_radix(lines[6].trim_start_matches("SigIgn:\t"), 16).unwrap();
            assert_eq!(ignored & (1 << (libc::SIGPIPE - 1)), 0, "{mode:?}: SIGPIPE back to its default");
        });
    }

    #[test]
    fn the_child_runs_as_the_requested_user_without_extra_groups() {
        if !rustix::process::getuid().is_root() {
            eprintln!("skipping: needs root");
            return;
        }
        each_mode(|mode| {
            let mut c = command(&["sh", "-c", "id -u; id -G"], Path::new("/"));
            c.user = Some(User { uid: 65534, gid: 65533 });
            let ran = run(mode, &c, None).unwrap();
            assert_eq!(ran.out, "65534\n65533\n", "{mode:?}");
        });
    }

    #[test]
    fn the_child_starts_in_its_cgroup() {
        let Some(base) = test_cgroup() else { return };
        let cgroups = crate::cgroup::Cgroups::for_test(&base);
        each_mode(|mode| {
            let id = ProcessId::random();
            let cg = cgroups.create(id, &Limits::default()).unwrap();
            let ran = run(mode, &command(&["cat", "/proc/self/cgroup"], Path::new("/")), Some(&cg)).unwrap();
            let name = base.file_name().unwrap().to_str().unwrap();
            assert!(ran.out.trim_end().ends_with(&format!("/{name}/p{id}")), "{mode:?}: {}", ran.out);
            cg.destroy();
        });
        let _ = std::fs::remove_dir(&base);
    }

    /// A fresh cgroup under this process's own, or `None` without a
    /// writable cgroup v2 hierarchy.
    fn test_cgroup() -> Option<PathBuf> {
        let own = std::fs::read_to_string("/proc/self/cgroup").ok()?;
        let rel = own.lines().find_map(|l| l.strip_prefix("0::"))?;
        let dir = Path::new("/sys/fs/cgroup")
            .join(rel.trim_start_matches('/'))
            .join(format!("axe-spawn-test-{}", ProcessId::random()));
        match std::fs::create_dir(&dir) {
            Ok(()) => Some(dir),
            Err(e) => {
                eprintln!("skipping: no writable cgroup v2 ({e})");
                None
            }
        }
    }
}
