//! Launching a process: pipes or a PTY, the environment, and limits.

use std::collections::HashMap;
use std::ffi::{CString, OsStr, c_char, c_int};
use std::io;
use std::os::fd::{AsRawFd, OwnedFd};
use std::os::unix::ffi::{OsStrExt, OsStringExt};
use std::sync::atomic::AtomicU64;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, SystemTime};

use rustix::fs::{OFlags, fcntl_setfl};
use tokio::io::unix::AsyncFd;
use tokio::net::unix::pipe;
use tokio::sync::{Mutex as AsyncMutex, watch};

use super::clone::{self, Child, Step};
use super::handle::{Process, Stdin, StdinState, kill_group, kill_process};
use super::monitor::monitor;
use super::{Account, Command, Limits, ProcessId, Status, Stdio, WinSize, WorkDir};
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
        user: command.user.as_ref(),
        set_groups: rustix::process::getuid().is_root(),
        rlimits: &rlimits,
        oom_score_adj: config.oom_score_adj.as_deref().map(str::as_bytes),
    };
    let child = match clone::spawn(&child, cgroup.as_ref()) {
        Ok(child) => child,
        Err(failed) => {
            // The failed child has exited, so its cgroup is empty, except
            // where the kernel cannot wait on its pidfd: there it may not
            // have left yet, and a blocking thread retries.
            if let Some(cg) = cgroup
                && cg.remove().is_err()
            {
                tokio::task::spawn_blocking(move || cg.destroy());
            }
            return Err(spawn_error(program, &command.cwd, failed));
        }
    };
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
        cgroup: cgroup.map(Arc::new),
    });

    tokio::spawn(monitor(Arc::clone(&process), io, child.exit, status_tx, keep, config.clone(), on_exit));
    Ok((process, reader))
}

fn spawn_error(program: &str, cwd: &WorkDir, failed: clone::Failed) -> Error {
    let e = failed.error;
    let missing = e.kind() == io::ErrorKind::NotFound || e.raw_os_error() == Some(libc::ENOTDIR);
    match failed.step {
        Step::Exec if missing => Error::NotFound(format!("command or path not found: {program}: {e}")),
        Step::Cwd if missing => Error::NotFound(format!("working directory not found: {}: {e}", cwd.path().display())),
        Step::Cwd if e.kind() == io::ErrorKind::PermissionDenied => {
            Error::PermissionDenied(format!("working directory {}: {e}", cwd.path().display()))
        }
        Step::Exec if e.kind() == io::ErrorKind::PermissionDenied => Error::PermissionDenied(format!("{program}: {e}")),
        step if e.kind() == io::ErrorKind::PermissionDenied => {
            Error::PermissionDenied(format!("{program}: {}: {e}", step.name()))
        }
        Step::Exec if e.raw_os_error() == Some(libc::E2BIG) => {
            Error::InvalidArgument(format!("{program}: arguments and environment are too long: {e}"))
        }
        // The sandbox is out of processes, memory or descriptors, which
        // frees up once processes exit.
        step if matches!(e.raw_os_error(), Some(libc::EAGAIN | libc::ENOMEM | libc::EMFILE | libc::ENFILE)) => {
            Error::ResourceExhausted(format!("failed to start {program}: {}: {e}", step.name()))
        }
        step => Error::io(format!("failed to start {program}: {}", step.name()), e),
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
        let own_uid = rustix::process::getuid().as_raw();
        let account = command.user.as_ref().filter(|u| u.uid != own_uid).and_then(|u| u.account.as_deref());
        let mut envp = Vec::new();
        for entry in environment(&command.env, account, pty) {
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

/// The embedding process's environment, then the `HOME`, `USER` and
/// `LOGNAME` a login as `account` sets, then `env`, later entries winning,
/// and a `TERM` for a terminal that would have none.
fn environment(env: &[(String, String)], account: Option<&Account>, pty: bool) -> Vec<Vec<u8>> {
    let inherited = std::env::vars_os().map(|(k, v)| (k.into_vec(), v.into_vec()));
    let login = account.into_iter().flat_map(|a| {
        [("HOME", &a.home), ("USER", &a.name), ("LOGNAME", &a.name)]
            .map(|(k, v)| (k.as_bytes().to_vec(), v.as_bytes().to_vec()))
    });
    let given = env.iter().map(|(k, v)| (k.as_bytes().to_vec(), v.as_bytes().to_vec()));
    let mut out: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
    let mut at: HashMap<Vec<u8>, usize> = HashMap::new();
    for (k, v) in inherited.chain(login).chain(given) {
        match at.get(&k) {
            Some(&i) => out[i].1 = v,
            None => {
                at.insert(k.clone(), out.len());
                out.push((k, v));
            }
        }
    }
    if pty && !at.contains_key(b"TERM".as_slice()) {
        out.push((b"TERM".to_vec(), b"xterm-256color".to_vec()));
    }
    out.into_iter().map(|(k, v)| [k.as_slice(), b"=", &v].concat()).collect()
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
    static NULL: OnceLock<OwnedFd> = OnceLock::new();
    opened_once(&NULL, || {
        let null = rustix::fs::open("/dev/null", OFlags::RDWR | OFlags::CLOEXEC, rustix::fs::Mode::empty())
            .context(|| "open /dev/null".into())?;
        above_stdio(null)
    })
}

/// The descriptor in `cell`, opened with `open` the first time that works:
/// a failure, such as running out of descriptors, is not kept.
fn opened_once(cell: &OnceLock<OwnedFd>, open: impl FnOnce() -> Result<OwnedFd>) -> Result<c_int> {
    if let Some(fd) = cell.get() {
        return Ok(fd.as_raw_fd());
    }
    let fd = open()?;
    Ok(cell.get_or_init(|| fd).as_raw_fd())
}

fn open_pty(size: Option<WinSize>) -> Result<(OwnedFd, OwnedFd)> {
    use rustix::pty::{OpenptFlags, grantpt, openpt, ptsname, unlockpt};
    let master = openpt(OpenptFlags::RDWR | OpenptFlags::NOCTTY | OpenptFlags::CLOEXEC).map_err(|e| match e {
        // The kernel's pseudo-terminal limit, not a full disk.
        rustix::io::Errno::NOSPC => Error::ResourceExhausted(format!("no pseudo-terminal left: {e}")),
        e => Error::io("openpt", e.into()),
    })?;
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
    use std::path::Path;

    use super::clone::Mode;
    use super::*;
    use crate::cgroup::tests::test_cgroup;
    use crate::process::{Account, User, WorkDir};
    use crate::reaper::ExitStatus;

    const MODES: [Mode; 4] = [Mode::Clone3, Mode::Clone3Procs, Mode::Clone, Mode::CloneNoPidfd];

    struct Ran {
        status: ExitStatus,
        out: String,
    }

    fn command(argv: &[&str], cwd: &Path) -> Command {
        Command::new(argv.iter().copied(), WorkDir::new(cwd.to_path_buf()))
    }

    /// Starts `command` in `mode`, with stdout and stderr on one pipe, and
    /// waits for it.
    fn run(
        mode: Mode,
        command: &Command,
        cgroup: Option<&crate::cgroup::Cgroup>,
    ) -> std::result::Result<Ran, clone::Failure> {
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
            user: command.user.as_ref(),
            set_groups: rustix::process::getuid().is_root(),
            rlimits: &rlimits,
            oom_score_adj: None,
        };
        let spawned = clone::spawn_as(mode, &child, cgroup).map(|(s, _)| s);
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
                Err(clone::Failure::Refused) => eprintln!("{mode:?} refused here"),
                _ => f(mode),
            }
        }
    }

    /// The step that failed and its errno.
    fn failure(r: std::result::Result<Ran, clone::Failure>) -> Option<(Step, i32)> {
        match r {
            Err(clone::Failure::Failed(f)) => Some((f.step, f.error.raw_os_error()?)),
            _ => None,
        }
    }

    fn each_mode_collect<T>(mut f: impl FnMut(Mode) -> T) -> Vec<(Mode, T)> {
        let mut out = Vec::new();
        each_mode(|mode| out.push((mode, f(mode))));
        out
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
    fn a_program_another_process_has_open_for_writing_for_a_moment_still_starts() {
        // A child another thread is starting holds copies of the parent's
        // descriptors until it execs, including one that just wrote the
        // program; meanwhile execve of the program says ETXTBSY.
        let tmp = tempfile::tempdir().unwrap();
        let prog = tmp.path().join("prog");
        script(&prog, 0o755, "echo ran");
        let prog_arg = prog.to_str().unwrap();
        let held = tmp.path().join("held");
        each_mode(|mode| {
            let _ = std::fs::remove_file(&held);
            let holder =
                command(&["sh", "-c", "exec 3>>\"$0\"; : >\"${0%/*}/held\"; sleep 0.05", prog_arg], tmp.path());
            let holding = std::thread::spawn(move || run(mode, &holder, None).map(|r| r.status));
            while !held.exists() && !holding.is_finished() {
                std::thread::yield_now();
            }
            let ran = run(mode, &command(&[prog_arg], tmp.path()), None);
            assert!(matches!(holding.join().unwrap(), Ok(ExitStatus::Exited(0))), "{mode:?}");
            assert_eq!(ran.map(|r| r.out).ok().as_deref(), Some("ran\n"), "{mode:?}");
        });
    }

    #[test]
    fn a_failed_start_reports_why_and_leaves_no_child() {
        let tmp = tempfile::tempdir().unwrap();
        let t = tmp.path();
        script(&t.join("plain/prog"), 0o644, "");
        each_mode(|mode| {
            let errno = |c: &Command| failure(run(mode, c, None));
            let plain = t.join("plain").display().to_string();
            assert_eq!(errno(&with_path(&["nothing"], t, &plain)), Some((Step::Exec, libc::ENOENT)), "{mode:?}");
            // Even root needs an execute bit.
            assert_eq!(errno(&with_path(&["prog"], t, &plain)), Some((Step::Exec, libc::EACCES)), "{mode:?}");
            assert_eq!(errno(&command(&["/nonexistent/x"], t)), Some((Step::Exec, libc::ENOENT)), "{mode:?}");
        });
        let failed = |step, errno| clone::Failed { step, error: io::Error::from_raw_os_error(errno) };
        let cwd = command(&["prog"], t).cwd;
        let err = |step, errno| spawn_error("prog", &cwd, failed(step, errno));
        assert!(matches!(err(Step::Exec, libc::EACCES), Error::PermissionDenied(_)));
        assert!(matches!(err(Step::Exec, libc::ENOENT), Error::NotFound(m) if m.contains("command or path not found")));
        assert!(matches!(err(Step::User, libc::EPERM), Error::PermissionDenied(m) if m.contains("change user")));
    }

    #[test]
    fn a_removed_working_directory_is_reported_as_the_problem() {
        let tmp = tempfile::tempdir().unwrap();
        let gone = tmp.path().join("gone");
        std::fs::create_dir(&gone).unwrap();
        let c = command(&["true"], &gone);
        std::fs::remove_dir(&gone).unwrap();
        each_mode(|mode| {
            assert_eq!(failure(run(mode, &c, None)), Some((Step::Cwd, libc::ENOENT)), "{mode:?}");
        });
        let failed = clone::Failed { step: Step::Cwd, error: io::Error::from_raw_os_error(libc::ENOENT) };
        let err = spawn_error("true", &c.cwd, failed);
        assert!(
            matches!(&err, Error::NotFound(m) if m.contains(&*gone.to_string_lossy()) && !m.contains("command")),
            "{err:?}"
        );
    }

    #[test]
    fn a_failure_to_open_dev_null_is_not_kept() {
        let cell = OnceLock::new();
        let emfile = || Err(Error::io("open /dev/null", io::Error::from_raw_os_error(libc::EMFILE)));
        assert!(opened_once(&cell, emfile).is_err());
        let null =
            || Ok(rustix::fs::open("/dev/null", OFlags::RDONLY | OFlags::CLOEXEC, rustix::fs::Mode::empty()).unwrap());
        let fd = opened_once(&cell, null).expect("opened once it can be");
        assert_eq!(opened_once(&cell, emfile).unwrap(), fd, "and kept from then on");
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
    fn the_child_runs_as_the_requested_user_with_its_groups_only() {
        if !rustix::process::getuid().is_root() {
            eprintln!("skipping: needs root");
            return;
        }
        let groups = vec![65533, 4242, 4243];
        let account = Account { name: "sandbox".into(), home: "/".into(), groups };
        let with_account = User { uid: 65534, gid: 65533, account: Some(Arc::new(account)) };
        each_mode(|mode| {
            let mut c = command(&["sh", "-c", "id -u; id -G"], Path::new("/"));
            c.user = Some(User::ids(65534, 65533));
            assert_eq!(run(mode, &c, None).unwrap().out, "65534\n65533\n", "{mode:?}: no account, no groups");
            c.user = Some(with_account.clone());
            assert_eq!(run(mode, &c, None).unwrap().out, "65534\n65533 4242 4243\n", "{mode:?}");
        });
    }

    #[test]
    fn a_user_with_an_account_gets_its_login_environment() {
        let print = "echo ${HOME-unset} ${USER-unset} ${LOGNAME-unset}";
        let var = |k| std::env::var(k).unwrap_or_else(|_| "unset".into());
        let inherited = format!("{} {} {}\n", var("HOME"), var("USER"), var("LOGNAME"));
        let account = Some(Arc::new(Account { name: "sandbox".into(), home: "/home/sandbox".into(), groups: vec![] }));
        let run_as = |user: User, env: &[(&str, &str)]| {
            let mut c = command(&["sh", "-c", print], Path::new("/"));
            c.user = Some(user);
            c.env = env.iter().map(|&(k, v)| (k.into(), v.into())).collect();
            run(Mode::CloneNoPidfd, &c, None).unwrap().out
        };
        let (uid, gid) = (rustix::process::getuid().as_raw(), rustix::process::getgid().as_raw());
        let own = User { uid, gid, account: account.clone() };
        assert_eq!(run_as(own, &[]), inherited, "running as axed's own user changes nothing");
        if !rustix::process::getuid().is_root() {
            eprintln!("skipping the rest: needs root");
            return;
        }
        let other = User { uid: 65534, gid: 65534, account };
        assert_eq!(run_as(other.clone(), &[]), "/home/sandbox sandbox sandbox\n");
        assert_eq!(run_as(other, &[("HOME", "/work")]), "/work sandbox sandbox\n", "the request's own wins");
        assert_eq!(run_as(User::ids(65534, 65534), &[]), inherited, "no account, nothing to set");
    }

    /// Without a session of its own, a child shares axed's controlling
    /// terminal, if axed has one, and stops on reading from it.
    #[test]
    fn the_child_leads_its_own_session() {
        each_mode(|mode| {
            let ran = run(mode, &command(&["sh", "-c", "echo $$; cut -d' ' -f6 /proc/$$/stat"], Path::new("/")), None);
            let out = ran.unwrap().out;
            let mut ids = out.lines();
            assert_eq!(ids.next(), ids.next(), "{mode:?}: pid, then session");
        });
    }

    #[test]
    fn the_child_starts_with_no_signal_ignored() {
        // SAFETY: nothing in this test process handles SIGQUIT.
        unsafe { libc::signal(libc::SIGQUIT, libc::SIG_IGN) };
        each_mode(|mode| {
            let ran = run(mode, &command(&["grep", "SigIgn", "/proc/self/status"], Path::new("/")), None).unwrap();
            assert_eq!(ran.out.trim(), "SigIgn:\t0000000000000000", "{mode:?}");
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

    /// A child that fails before `execve` wakes the parent before it has
    /// left its cgroup; until it has, the cgroup cannot be removed.
    #[test]
    fn a_failed_start_returns_once_the_child_has_left_its_cgroup() {
        let Some(base) = test_cgroup() else { return };
        let cgroups = crate::cgroup::Cgroups::for_test(&base);
        // The child closes its copy of each descriptor on its way out, after
        // waking the parent and before leaving its cgroup.
        let null = std::fs::File::open("/dev/null").unwrap();
        let held: Vec<_> = (0..20_000).map_while(|_| null.try_clone().ok()).collect();
        each_mode(|mode| {
            let id = ProcessId::random();
            let cg = cgroups.create(id, &Limits::default()).unwrap();
            let started = run(mode, &command(&["/nonexistent/prog"], Path::new("/")), Some(&cg));
            assert_eq!(failure(started), Some((Step::Exec, libc::ENOENT)));
            let events = std::fs::read_to_string(base.join(format!("p{id}/cgroup.events"))).unwrap();
            assert!(events.lines().any(|l| l == "populated 0"), "{mode:?}: {events}");
            cg.destroy();
        });
        drop(held);
        let _ = std::fs::remove_dir(&base);
    }

    /// Raising a hard limit takes privilege the requested user lacks.
    #[test]
    fn limits_are_set_before_the_user_is_changed() {
        // Restoring this process's own hard limit afterwards takes
        // CAP_SYS_RESOURCE (bit 24), which root lacks in an unprivileged
        // container.
        let status = std::fs::read_to_string("/proc/self/status").unwrap();
        let effective = status.lines().find_map(|l| l.strip_prefix("CapEff:\t")).unwrap();
        let sys_resource = u64::from_str_radix(effective, 16).unwrap() & (1 << 24) != 0;
        if !rustix::process::getuid().is_root() || !sys_resource {
            eprintln!("skipping: needs root with CAP_SYS_RESOURCE");
            return;
        }
        use rustix::process::{Resource, Rlimit, getrlimit, setrlimit};
        let own = getrlimit(Resource::Nofile);
        let hard = own.maximum.unwrap_or(1 << 20).min(1 << 20);
        let lowered = Rlimit { current: own.current.map(|c| c.min(hard - 1)), maximum: Some(hard - 1) };
        setrlimit(Resource::Nofile, lowered).unwrap();
        let ran = each_mode_collect(|mode| {
            let mut c = command(&["sh", "-c", "ulimit -Hn"], Path::new("/"));
            c.user = Some(User::ids(65534, 65534));
            c.limits.open_files = Some(hard);
            run(mode, &c, None).map(|r| r.out)
        });
        setrlimit(Resource::Nofile, own).unwrap();
        for (mode, out) in ran {
            assert_eq!(out.unwrap(), format!("{hard}\n"), "{mode:?}");
        }
    }

    #[test]
    fn a_large_environment_is_built_in_linear_time() {
        let env: Vec<_> = (0..100_000).map(|i| (format!("AXE_VAR_{i}"), "x".to_string())).collect();
        let started = std::time::Instant::now();
        let built = environment(&env, None, false);
        assert!(started.elapsed() < Duration::from_secs(2), "took {:?}", started.elapsed());
        assert!(built.len() >= env.len());
    }
}
