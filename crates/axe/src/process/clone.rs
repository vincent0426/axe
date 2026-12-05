//! Starting a child the way `posix_spawn` does, with `clone`.
//!
//! The child shares the parent's memory (`CLONE_VM`) and the parent sleeps
//! until the child has called `execve` or exited (`CLONE_VFORK`), so a spawn
//! copies no page tables. Between `clone` and `execve` the child makes raw
//! system calls on values prepared beforehand and nothing else: no
//! allocation, no locks, no libc, nothing another thread of the parent
//! could be holding.
//!
//! `clone3` (Linux 5.7) also starts the child in its cgroup
//! (`CLONE_INTO_CGROUP`), hands back a pidfd (`CLONE_PIDFD`) and resets
//! handled signals (`CLONE_CLEAR_SIGHAND`). Where only `CLONE_INTO_CGROUP`
//! is refused, the child writes itself into `cgroup.procs`. Where `clone3`
//! is refused (older kernels, seccomp profiles that block it, gVisor),
//! plain `clone` does the same. Either way the child then puts every signal
//! back to its default and starts a session of its own.
//! Where `clone` hands back no pidfd either, or `waitid` cannot wait on one
//! (before Linux 5.4), the reaper's lock is held across the spawn instead.

#[cfg(not(any(target_arch = "x86_64", target_arch = "aarch64")))]
compile_error!("AXE starts processes with clone, implemented for x86_64 and aarch64");

use std::ffi::{CStr, c_char, c_int, c_long};
use std::io;
use std::mem::MaybeUninit;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::sync::atomic::{AtomicI32, AtomicU8, Ordering};

use crate::cgroup::Cgroup;
use crate::reaper::{self, Reaper, Spawned};

/// What the child does between `clone` and `execve`, all prepared.
pub(super) struct Child<'a> {
    /// Null-terminated.
    pub argv: &'a [*const c_char],
    /// Null-terminated.
    pub envp: &'a [*const c_char],
    /// Where to look for the program, in order, as `execvp` would.
    pub paths: &'a [*const c_char],
    pub cwd: &'a CStr,
    /// Descriptors for stdin, stdout and stderr, each above 2 so that
    /// installing one never overwrites another.
    pub stdio: [RawFd; 3],
    /// Start a session with stdin as its controlling terminal, instead of
    /// a process group.
    pub pty: bool,
    pub user: Option<&'a super::User>,
    /// Replace the supplementary groups with the user's along with the
    /// user, which takes root.
    pub set_groups: bool,
    /// `RLIMIT_*`, the soft limit and the hard limit.
    pub rlimits: &'a [(c_int, u64, u64)],
    /// Written to the child's own `oom_score_adj`, best effort.
    pub oom_score_adj: Option<&'a [u8]>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Mode {
    Clone3 = 0,
    /// `clone3` without `CLONE_INTO_CGROUP`: the child joins its cgroup
    /// itself.
    Clone3Procs = 1,
    Clone = 2,
    CloneNoPidfd = 3,
}

impl Mode {
    fn from_u8(n: u8) -> Mode {
        match n {
            0 => Mode::Clone3,
            1 => Mode::Clone3Procs,
            2 => Mode::Clone,
            _ => Mode::CloneNoPidfd,
        }
    }

    /// Whether `errno` from the clone call means this mode is unavailable
    /// (an old kernel, or a seccomp profile that blocks it) rather than that
    /// this one spawn failed.
    fn refuses(self, errno: c_int) -> bool {
        match self {
            Mode::Clone3 | Mode::Clone3Procs => {
                matches!(errno, libc::ENOSYS | libc::EPERM | libc::E2BIG | libc::EINVAL)
            }
            Mode::Clone | Mode::CloneNoPidfd => matches!(errno, libc::ENOSYS | libc::EPERM | libc::EINVAL),
        }
    }

    /// The mode to try once this one is refused. A `clone3` refused along
    /// with `CLONE_INTO_CGROUP` is tried once without it.
    fn next(self, cgroup: bool) -> Mode {
        match self {
            Mode::Clone3 if cgroup => Mode::Clone3Procs,
            Mode::Clone3 | Mode::Clone3Procs => Mode::Clone,
            Mode::Clone | Mode::CloneNoPidfd => Mode::CloneNoPidfd,
        }
    }
}

/// The best mode the kernel has not refused yet.
static MODE: AtomicU8 = AtomicU8::new(Mode::Clone3 as u8);

/// Where starting a child failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Step {
    Clone = 0,
    Stdio,
    Cgroup,
    Limits,
    Groups,
    User,
    Cwd,
    Session,
    Exec,
}

impl Step {
    fn from_u8(n: u8) -> Step {
        [
            Step::Clone,
            Step::Stdio,
            Step::Cgroup,
            Step::Limits,
            Step::Groups,
            Step::User,
            Step::Cwd,
            Step::Session,
            Step::Exec,
        ]
        .get(usize::from(n))
        .copied()
        .unwrap_or(Step::Exec)
    }

    pub fn name(self) -> &'static str {
        match self {
            Step::Clone => "clone",
            Step::Stdio => "set up stdio",
            Step::Cgroup => "join the cgroup",
            Step::Limits => "set rlimits",
            Step::Groups => "set supplementary groups",
            Step::User => "change user",
            Step::Cwd => "change to the working directory",
            Step::Session => "start a session",
            Step::Exec => "execve",
        }
    }
}

/// A child that could not be started, and the step that failed.
#[derive(Debug)]
pub(super) struct Failed {
    pub step: Step,
    pub error: io::Error,
}

/// Starts `child`, in `cgroup` if given, and registers it with the reaper.
/// Returns once the child has called `execve`; a failure in the child
/// before that comes back with the step that failed.
pub(super) fn spawn(child: &Child<'_>, cgroup: Option<&Cgroup>) -> Result<Spawned, Failed> {
    let mut mode = Mode::from_u8(MODE.load(Ordering::Relaxed));
    if !reaper::pidfd_waits() {
        mode = Mode::CloneNoPidfd;
    }
    loop {
        match spawn_as(mode, child, cgroup) {
            Err(Failure::Refused) => {
                mode = mode.next(cgroup.is_some());
                MODE.fetch_max(mode as u8, Ordering::Relaxed);
            }
            Err(Failure::Failed(f)) => return Err(f),
            Ok((spawned, settled)) => {
                if let Some(next) = settled {
                    MODE.fetch_max(next as u8, Ordering::Relaxed);
                }
                return Ok(spawned);
            }
        }
    }
}

#[derive(Debug)]
pub(super) enum Failure {
    /// This mode is not available; a lesser one may be.
    Refused,
    Failed(Failed),
}

impl From<io::Error> for Failure {
    fn from(error: io::Error) -> Self {
        Failure::Failed(Failed { step: Step::Clone, error })
    }
}

const STACK_SIZE: usize = 16 << 10;

/// The child's stack, in the parent's frame: the parent sleeps for as long
/// as the child uses it.
#[repr(C, align(16))]
struct Stack([u8; STACK_SIZE]);

const CLONE_VM: u64 = 0x100;
const CLONE_VFORK: u64 = 0x4000;
const CLONE_PIDFD: u64 = 0x1000;
const CLONE_CLEAR_SIGHAND: u64 = 0x1_0000_0000;
const CLONE_INTO_CGROUP: u64 = 0x2_0000_0000;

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

/// `CLONE_ARGS_SIZE_VER0`, the size before `set_tid` and `cgroup`.
const CLONE_ARGS_SIZE_VER0: usize = 64;

/// Spawns in exactly `mode`. Also returns a lesser mode for later spawns
/// when this one worked only partly.
pub(super) fn spawn_as(
    mode: Mode,
    child: &Child<'_>,
    cgroup: Option<&Cgroup>,
) -> Result<(Spawned, Option<Mode>), Failure> {
    let procs = match mode {
        Mode::Clone3 => None,
        _ => cgroup.map(Cgroup::procs_fd).transpose()?,
    };
    let clone3 = matches!(mode, Mode::Clone3 | Mode::Clone3Procs);
    let groups = child.user.and_then(|u| u.account.as_deref()).map_or(&[][..], |a| &a.groups[..]);
    let ctx = Ctx {
        argv: child.argv.as_ptr(),
        envp: child.envp.as_ptr(),
        paths: child.paths.as_ptr(),
        n_paths: child.paths.len(),
        cwd: child.cwd.as_ptr(),
        stdio: child.stdio,
        procs: procs.as_ref().map_or(-1, AsRawFd::as_raw_fd),
        pty: child.pty,
        user: child.user.map(|u| (u.uid, u.gid)),
        set_groups: child.set_groups,
        groups: groups.as_ptr(),
        n_groups: groups.len(),
        rlimits: child.rlimits.as_ptr(),
        n_rlimits: child.rlimits.len(),
        oom_score_adj: child.oom_score_adj.map_or(std::ptr::null(), <[u8]>::as_ptr),
        n_oom_score_adj: child.oom_score_adj.map_or(0, <[u8]>::len),
        err: AtomicI32::new(0),
        step: AtomicU8::new(0),
    };
    let mut stack = MaybeUninit::<Stack>::uninit();
    let base = stack.as_mut_ptr() as usize;
    let mut pidfd: c_int = -1;
    let pidfd_at = &raw mut pidfd as usize;
    let sigchld = libc::SIGCHLD as u64;

    let reaper = Reaper::global();
    let (spawned, settled) = if mode == Mode::CloneNoPidfd {
        let flags = (CLONE_VM | CLONE_VFORK | sigchld) as usize;
        let start = || {
            // SAFETY: `ctx` and the stack outlive the child's use of them,
            // since the parent sleeps until the child execs or exits.
            let r = unsafe { clone_raw(libc::SYS_clone, [flags, base + STACK_SIZE, 0, 0, 0], &ctx) };
            if r < 0 { Err(io::Error::from_raw_os_error(-r as i32)) } else { Ok(r as i32) }
        };
        (reaper.spawn_locked(|| with_signals_blocked(start))?, None)
    } else {
        let ticket = reaper.ticket();
        let r = with_signals_blocked(|| match clone3 {
            true => {
                let mut args = CloneArgs {
                    flags: CLONE_VM | CLONE_VFORK | CLONE_PIDFD | CLONE_CLEAR_SIGHAND,
                    pidfd: pidfd_at as u64,
                    exit_signal: sigchld,
                    stack: base as u64,
                    stack_size: STACK_SIZE as u64,
                    ..CloneArgs::default()
                };
                let mut size = CLONE_ARGS_SIZE_VER0;
                if let Some(cg) = cgroup.filter(|_| mode == Mode::Clone3) {
                    args.flags |= CLONE_INTO_CGROUP;
                    args.cgroup = cg.dir().as_raw_fd() as u64;
                    size = size_of::<CloneArgs>();
                }
                // SAFETY: as above; `args` lives across the call.
                unsafe { clone_raw(libc::SYS_clone3, [&raw mut args as usize, size, 0, 0, 0], &ctx) }
            }
            false => {
                let flags = (CLONE_VM | CLONE_VFORK | CLONE_PIDFD | sigchld) as usize;
                // SAFETY: as above; with CLONE_PIDFD the kernel writes the
                // pidfd where the parent tid would go.
                unsafe { clone_raw(libc::SYS_clone, [flags, base + STACK_SIZE, pidfd_at, 0, 0], &ctx) }
            }
        });
        if r < 0 {
            let errno = -r as i32;
            return Err(if mode.refuses(errno) {
                Failure::Refused
            } else {
                io::Error::from_raw_os_error(errno).into()
            });
        }
        // SAFETY: the kernel just created this descriptor for us.
        let pidfd = (pidfd >= 0).then(|| unsafe { OwnedFd::from_raw_fd(pidfd) });
        // A kernel that ignored CLONE_PIDFD gets the locked spawn next time.
        let settled = pidfd.is_none().then_some(Mode::CloneNoPidfd);
        (reaper.register(ticket, r as i32, pidfd), settled)
    };
    match ctx.err.load(Ordering::Relaxed) {
        0 => Ok((spawned, settled)),
        errno => {
            // The child is exiting; the reaper collects it and nobody
            // listens. It woke this thread before leaving its cgroup, which
            // cannot be removed until it has.
            if let Some(pidfd) = spawned.pidfd.as_ref().filter(|_| reaper::pidfd_waits()) {
                reaper::wait_exited(pidfd);
            }
            let step = Step::from_u8(ctx.step.load(Ordering::Relaxed));
            Err(Failure::Failed(Failed { step, error: io::Error::from_raw_os_error(errno) }))
        }
    }
}

/// Runs `f` with every signal blocked in this thread, so the child starts
/// with them blocked until it has reset their handlers.
/// The system call, not `pthread_sigmask`, which leaves libc's own signals
/// (thread cancellation, setxid) unblocked, as `posix_spawn` does.
fn with_signals_blocked<R>(f: impl FnOnce() -> R) -> R {
    let all = u64::MAX;
    let mut old = 0u64;
    let mask = |set: *const u64, old: *mut u64| {
        // SAFETY: the kernel reads and writes one 8-byte signal set.
        unsafe { sys(libc::SYS_rt_sigprocmask, [libc::SIG_SETMASK as usize, set as usize, old as usize, 8, 0, 0]) }
    };
    mask(&all, &mut old);
    let r = f();
    mask(&old, std::ptr::null_mut());
    r
}

/// [`Child`] as the child reads it.
#[repr(C)]
struct Ctx {
    argv: *const *const c_char,
    envp: *const *const c_char,
    paths: *const *const c_char,
    n_paths: usize,
    cwd: *const c_char,
    stdio: [RawFd; 3],
    /// `cgroup.procs` to write the child into, or -1.
    procs: RawFd,
    pty: bool,
    user: Option<(u32, u32)>,
    set_groups: bool,
    groups: *const u32,
    n_groups: usize,
    rlimits: *const (c_int, u64, u64),
    n_rlimits: usize,
    oom_score_adj: *const u8,
    n_oom_score_adj: usize,
    /// Set by the child when it fails before `execve`: the errno, and the
    /// [`Step`] that failed.
    err: AtomicI32,
    step: AtomicU8,
}

/// The child's side: from `clone` to `execve`, or to `exit` with its errno
/// in `ctx.err`.
///
/// # Safety
/// Runs on its own stack in the parent's memory, while the parent sleeps.
/// Everything it touches was prepared before `clone`, and it makes raw
/// system calls only.
unsafe extern "C" fn child_main(ctx: *const Ctx) -> ! {
    // SAFETY: the parent keeps `ctx` alive until this child execs or exits.
    let ctx = unsafe { &*ctx };
    // SAFETY: per this function's contract.
    if let Err((step, errno)) = unsafe { exec(ctx) } {
        ctx.step.store(step as u8, Ordering::Relaxed);
        ctx.err.store(errno, Ordering::Relaxed);
    }
    // SAFETY: ends this child only.
    unsafe { sys(libc::SYS_exit_group, [127, 0, 0, 0, 0, 0]) };
    #[allow(clippy::empty_loop, reason = "exit_group does not return")]
    loop {}
}

/// `struct sigaction` as the kernel takes it, the same on x86_64 and
/// aarch64.
#[repr(C)]
#[derive(Default)]
struct KernelSigaction {
    handler: usize,
    flags: u64,
    restorer: usize,
    mask: u64,
}

fn check(r: isize, step: Step) -> Result<isize, (Step, c_int)> {
    if r < 0 { Err((step, r.wrapping_neg() as c_int)) } else { Ok(r) }
}

/// # Safety
/// See [`child_main`].
unsafe fn exec(ctx: &Ctx) -> Result<(), (Step, c_int)> {
    let default = KernelSigaction::default();
    let dfl = &raw const default as usize;
    // SAFETY (whole function): raw system calls on prepared values.
    unsafe {
        // Every signal to its default, as systemd gives its services: a
        // handler is code in the parent's memory that must not run here
        // before execve, and ignored signals, such as SIGPIPE, which Rust
        // ignores, or ones axed inherited ignored, would stay ignored.
        for sig in 1..=64 {
            if sig != libc::SIGKILL as usize && sig != libc::SIGSTOP as usize {
                sys(libc::SYS_rt_sigaction, [sig, dfl, 0, 8, 0, 0]);
            }
        }
        for (target, &fd) in ctx.stdio.iter().enumerate() {
            check(sys(libc::SYS_dup3, [fd as usize, target, 0, 0, 0, 0]), Step::Stdio)?;
        }
        if ctx.procs >= 0 {
            check(sys(libc::SYS_write, [ctx.procs as usize, b"0".as_ptr() as usize, 1, 0, 0, 0]), Step::Cgroup)?;
        }
        // Before the user changes: a process that switched users can no
        // longer write its own /proc files. A vfork child sets only its
        // own value, not that of the parent whose memory it shares.
        if ctx.n_oom_score_adj > 0 {
            let path = c"/proc/self/oom_score_adj";
            let flags = (libc::O_WRONLY | libc::O_CLOEXEC) as usize;
            let fd = sys(libc::SYS_openat, [libc::AT_FDCWD as isize as usize, path.as_ptr() as usize, flags, 0, 0, 0]);
            if fd >= 0 {
                sys(libc::SYS_write, [fd as usize, ctx.oom_score_adj as usize, ctx.n_oom_score_adj, 0, 0, 0]);
                sys(libc::SYS_close, [fd as usize, 0, 0, 0, 0, 0]);
            }
        }
        // While still privileged: raising a hard limit takes it.
        for i in 0..ctx.n_rlimits {
            let (resource, soft, hard) = *ctx.rlimits.add(i);
            let limit = [soft, hard];
            let r = sys(libc::SYS_prlimit64, [0, resource as usize, limit.as_ptr() as usize, 0, 0, 0]);
            check(r, Step::Limits)?;
        }
        if let Some((uid, gid)) = ctx.user {
            // As std does: EPERM means groups cannot be changed here at all.
            if ctx.set_groups {
                let r = sys(libc::SYS_setgroups, [ctx.n_groups, ctx.groups as usize, 0, 0, 0, 0]);
                match check(r, Step::Groups) {
                    Err((_, libc::EPERM)) | Ok(_) => {}
                    Err(e) => return Err(e),
                }
            }
            check(sys(libc::SYS_setgid, [gid as usize, 0, 0, 0, 0, 0]), Step::User)?;
            check(sys(libc::SYS_setuid, [uid as usize, 0, 0, 0, 0, 0]), Step::User)?;
        }
        check(sys(libc::SYS_chdir, [ctx.cwd as usize, 0, 0, 0, 0, 0]), Step::Cwd)?;
        // A session of its own, so the child never shares axed's
        // controlling terminal and stops reading from it.
        check(sys(libc::SYS_setsid, [0; 6]), Step::Session)?;
        if ctx.pty {
            check(sys(libc::SYS_ioctl, [0, libc::TIOCSCTTY as usize, 0, 0, 0, 0]), Step::Session)?;
        }
        let empty: u64 = 0;
        let r = sys(libc::SYS_rt_sigprocmask, [libc::SIG_SETMASK as usize, &raw const empty as usize, 0, 8, 0, 0]);
        check(r, Step::Exec)?;
        // execvp's search: a missing or unusable candidate moves on to the
        // next; any other failure stops it.
        let (mut errno, mut denied) = (libc::ENOENT, false);
        for i in 0..ctx.n_paths {
            let path = *ctx.paths.add(i) as usize;
            let mut r = sys(libc::SYS_execve, [path, ctx.argv as usize, ctx.envp as usize, 0, 0, 0]);
            // ETXTBSY: something still has the program open for writing.
            // Often that is a copy of the descriptor that wrote it, held by
            // a child another thread is starting until that child execs, so
            // wait for it: 1 ms doubling to 64 ms, 127 ms in all.
            let mut wait_ms = 1;
            while r.wrapping_neg() as c_int == libc::ETXTBSY && wait_ms <= 64 {
                let pause = libc::timespec { tv_sec: 0, tv_nsec: wait_ms * 1_000_000 };
                sys(libc::SYS_nanosleep, [&raw const pause as usize, 0, 0, 0, 0, 0]);
                wait_ms *= 2;
                r = sys(libc::SYS_execve, [path, ctx.argv as usize, ctx.envp as usize, 0, 0, 0]);
            }
            match r.wrapping_neg() as c_int {
                libc::EACCES => denied = true,
                e @ (libc::ENOENT | libc::ENOTDIR) => errno = e,
                e => return Err((Step::Exec, e)),
            }
        }
        Err((Step::Exec, if denied { libc::EACCES } else { errno }))
    }
}

/// A raw system call. Returns the result, or minus the errno.
#[cfg(target_arch = "x86_64")]
#[inline(always)]
unsafe fn sys(nr: c_long, a: [usize; 6]) -> isize {
    let r: isize;
    // SAFETY: the caller passes a valid system call.
    unsafe {
        std::arch::asm!(
            "syscall",
            inlateout("rax") nr as isize => r,
            in("rdi") a[0], in("rsi") a[1], in("rdx") a[2], in("r10") a[3], in("r8") a[4], in("r9") a[5],
            lateout("rcx") _, lateout("r11") _,
            options(nostack),
        );
    }
    r
}

#[cfg(target_arch = "aarch64")]
#[inline(always)]
unsafe fn sys(nr: c_long, a: [usize; 6]) -> isize {
    let r: isize;
    // SAFETY: the caller passes a valid system call.
    unsafe {
        std::arch::asm!(
            "svc 0",
            in("x8") nr,
            inlateout("x0") a[0] as isize => r,
            in("x1") a[1], in("x2") a[2], in("x3") a[3], in("x4") a[4], in("x5") a[5],
            options(nostack),
        );
    }
    r
}

/// `clone` or `clone3` with arguments `a`. In the parent it returns the
/// child's pid or minus the errno; the child starts on the stack the
/// arguments give and runs [`child_main`], which never returns, so the
/// child never touches the parent's stack.
///
/// # Safety
/// The arguments must give the child a stack of its own and include
/// `CLONE_VFORK`, so `ctx` and the stack outlive the child's use of them.
#[cfg(target_arch = "x86_64")]
unsafe fn clone_raw(nr: c_long, a: [usize; 5], ctx: *const Ctx) -> isize {
    let r: isize;
    // SAFETY: per the contract above.
    unsafe {
        std::arch::asm!(
            "syscall",
            "test rax, rax",
            "jnz 2f",
            "mov rdi, r12",
            "call {main}",
            "ud2",
            "2:",
            main = sym child_main,
            inlateout("rax") nr as isize => r,
            in("rdi") a[0], in("rsi") a[1], in("rdx") a[2], in("r10") a[3], in("r8") a[4],
            in("r12") ctx,
            lateout("rcx") _, lateout("r11") _,
            options(nostack),
        );
    }
    r
}

#[cfg(target_arch = "aarch64")]
unsafe fn clone_raw(nr: c_long, a: [usize; 5], ctx: *const Ctx) -> isize {
    let r: isize;
    // SAFETY: per the contract above.
    unsafe {
        std::arch::asm!(
            "svc 0",
            "cbnz x0, 2f",
            "mov x0, x9",
            "bl {main}",
            "brk #1",
            "2:",
            main = sym child_main,
            in("x8") nr,
            inlateout("x0") a[0] as isize => r,
            in("x1") a[1], in("x2") a[2], in("x3") a[3], in("x4") a[4],
            in("x9") ctx,
            options(nostack),
        );
    }
    r
}

#[cfg(test)]
mod tests {
    use super::*;

    /// libc keeps signals of its own (for thread cancellation and setxid)
    /// out of `pthread_sigmask`; their handlers must not run in the child
    /// either.
    #[test]
    fn every_signal_is_blocked_around_clone() {
        let blocked = with_signals_blocked(|| {
            #[allow(clippy::disallowed_methods, reason = "the kernel's own status file")]
            let status = std::fs::read_to_string("/proc/thread-self/status").unwrap();
            status.lines().find_map(|l| l.strip_prefix("SigBlk:\t")).unwrap().to_string()
        });
        // The kernel never blocks SIGKILL and SIGSTOP.
        let unblockable = (1u64 << (libc::SIGKILL - 1)) | (1u64 << (libc::SIGSTOP - 1));
        assert_eq!(blocked, format!("{:016x}", !unblockable));
    }

    /// Seccomp profiles refuse system calls with EPERM or ENOSYS, and a
    /// kernel may refuse only `CLONE_INTO_CGROUP`.
    #[test]
    fn a_refused_mode_falls_back_one_step_at_a_time() {
        for errno in [libc::ENOSYS, libc::EPERM, libc::EINVAL] {
            assert!(Mode::Clone3.refuses(errno) && Mode::Clone.refuses(errno), "{errno}");
        }
        assert!(!Mode::Clone.refuses(libc::EAGAIN) && !Mode::Clone3.refuses(libc::ENOMEM));
        assert_eq!(Mode::Clone3.next(true), Mode::Clone3Procs, "clone3 is kept without CLONE_INTO_CGROUP");
        assert_eq!(Mode::Clone3Procs.next(true), Mode::Clone);
        assert_eq!(Mode::Clone3.next(false), Mode::Clone, "without a cgroup clone3 itself was refused");
        assert_eq!(Mode::Clone.next(true), Mode::CloneNoPidfd);
    }
}
