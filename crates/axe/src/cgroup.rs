//! Optional cgroup v2 integration: one leaf cgroup per supervised process.
//!
//! A cgroup gives AXE what process groups cannot: a kill that reaches every
//! descendant (`cgroup.kill`), memory/CPU/task limits for the whole tree, and
//! accounting that includes reparented grandchildren. It needs a writable,
//! delegated cgroup v2 hierarchy; without one AXE falls back to process
//! groups and rlimits.
#![allow(clippy::disallowed_methods, reason = "paths here are the engine's own cgroup v2 files, never client-supplied")]

use std::collections::HashSet;
use std::fs;
use std::io;
use std::os::fd::OwnedFd;
use std::path::{Path, PathBuf};
use std::time::Duration;

use rustix::process::Pid;

use crate::error::{Error, IoContext, Result};
use crate::process::{Limits, ProcessId};
use crate::reaper::Usage;

const CONTROLLERS: [&str; 3] = ["cpu", "memory", "pids"];
const CPU_PERIOD_USEC: u64 = 100_000;
/// Passes over `cgroup.procs` a kill without `cgroup.kill` makes, to catch
/// tasks forked before the freeze took hold.
const KILL_ROUNDS: usize = 20;

/// The delegated subtree AXE manages.
#[derive(Debug)]
pub struct Cgroups {
    base: PathBuf,
    /// Whether the kernel has `cgroup.kill` (Linux 5.14).
    has_kill: bool,
}

impl Cgroups {
    /// Takes over the cgroup this process runs in, under the cgroup v2
    /// `mount`. This process moves itself into a child named `leaf` so the
    /// base can delegate controllers to per-process children. Refuses when
    /// other processes share the cgroup, unless this is PID 1, because
    /// moving them would surprise their owner.
    pub fn setup(mount: &Path, leaf: &str) -> Result<Self> {
        if leaf.is_empty() || leaf.contains('/') || leaf == "." || leaf == ".." {
            return Err(Error::InvalidArgument(format!("cgroup leaf {leaf:?} must be a plain directory name")));
        }
        let own = fs::read_to_string("/proc/self/cgroup").context(|| "read /proc/self/cgroup".into())?;
        let rel = own
            .lines()
            .find_map(|l| l.strip_prefix("0::"))
            .ok_or_else(|| Error::FailedPrecondition("cgroup v2 is not mounted in unified mode".into()))?;
        let base = mount.join(rel.trim_start_matches('/'));
        let leaf_path = base.join(leaf);

        let me = std::process::id();
        let procs = read_pids(&base.join("cgroup.procs"))?;
        if me != 1 && procs.iter().any(|&p| p != me) {
            return Err(Error::FailedPrecondition(format!(
                "cgroup {} is shared with other processes; run this process in its own cgroup or as PID 1",
                base.display()
            )));
        }
        mkdir(&leaf_path)?;
        remove_stale(&base, leaf);
        for pid in procs {
            // Kernel threads and exiting tasks cannot move; ignore them.
            let _ = fs::write(leaf_path.join("cgroup.procs"), pid.to_string());
        }
        let available =
            fs::read_to_string(base.join("cgroup.controllers")).context(|| "read cgroup.controllers".into())?;
        // One write per controller: a kernel can refuse one (the cpu
        // controller, under some real-time scheduling configurations) and the
        // others still work.
        let control = base.join("cgroup.subtree_control");
        for c in CONTROLLERS.iter().filter(|c| available.split_whitespace().any(|a| a == **c)) {
            if let Err(e) = fs::write(&control, format!("+{c}")) {
                tracing::warn!(controller = c, error = %e, "cgroup controller unavailable; limits that need it will fail");
            }
        }
        let has_kill = leaf_path.join("cgroup.kill").exists();
        if !has_kill {
            tracing::info!("no cgroup.kill; trees are killed by freezing them and killing each task");
        }
        Ok(Cgroups { base, has_kill })
    }

    pub fn base(&self) -> &Path {
        &self.base
    }

    pub(crate) fn create(&self, id: ProcessId, limits: &Limits) -> Result<Cgroup> {
        let path = self.base.join(format!("p{id}"));
        // A directory already there carries someone else's limits and tasks.
        fs::create_dir(&path).context(|| format!("create cgroup {}", path.display()))?;
        let cg = Cgroup { path, has_kill: self.has_kill };
        let apply = || -> Result<()> {
            if let Some(m) = limits.memory_bytes {
                cg.set("memory.max", &m.to_string())?;
                cg.set("memory.oom.group", "1")?;
                // Without this the kernel swaps past memory.max instead of
                // enforcing it. The file is absent without swap accounting.
                if cg.path.join("memory.swap.max").exists() {
                    cg.set("memory.swap.max", "0")?;
                }
            }
            if let Some(c) = limits.cpu_millis {
                let quota = (c as u64 * CPU_PERIOD_USEC / 1000).max(1000);
                cg.set("cpu.max", &format!("{quota} {CPU_PERIOD_USEC}"))?;
            }
            if let Some(t) = limits.max_tasks {
                cg.set("pids.max", &t.to_string())?;
            }
            Ok(())
        };
        apply()?;
        Ok(cg)
    }
}

#[derive(Debug)]
pub(crate) struct Cgroup {
    path: PathBuf,
    has_kill: bool,
}

#[derive(Debug)]
pub(crate) struct Stats {
    pub usage: Option<Usage>,
    pub oom_killed: bool,
}

impl Cgroup {
    fn set(&self, file: &str, value: &str) -> Result<()> {
        fs::write(self.path.join(file), value).context(|| format!("write {file}={value}"))
    }

    /// Opened before fork so the child can join with a single write.
    pub fn procs_fd(&self) -> Result<OwnedFd> {
        let f = fs::OpenOptions::new()
            .write(true)
            .open(self.path.join("cgroup.procs"))
            .context(|| "open cgroup.procs".into())?;
        Ok(f.into())
    }

    fn request_frozen(&self, frozen: bool) -> io::Result<()> {
        fs::write(self.path.join("cgroup.freeze"), if frozen { "1" } else { "0" })
    }

    pub fn is_frozen(&self) -> bool {
        fs::read_to_string(self.path.join("cgroup.events")).is_ok_and(|e| e.lines().any(|l| l.trim() == "frozen 1"))
    }

    /// Kills every task in the cgroup. Without `cgroup.kill` the cgroup is
    /// frozen, so nothing forks behind the kill, and each listed task is
    /// killed once, until the freeze has taken hold and no new task shows
    /// up, or a few rounds have passed.
    pub fn kill(&self) -> io::Result<()> {
        if self.has_kill {
            return fs::write(self.path.join("cgroup.kill"), "1");
        }
        self.request_frozen(true)?;
        let mut killed = HashSet::new();
        for _ in 0..KILL_ROUNDS {
            let procs = fs::read_to_string(self.path.join("cgroup.procs"))?;
            let pids: Vec<i32> = procs.lines().filter_map(|l| l.trim().parse().ok()).collect();
            let fresh: Vec<_> = pids.iter().filter(|&&p| killed.insert(p)).filter_map(|&p| Pid::from_raw(p)).collect();
            if pids.is_empty() || (fresh.is_empty() && self.is_frozen()) {
                break;
            }
            for pid in fresh {
                let _ = rustix::process::kill_process(pid, rustix::process::Signal::KILL);
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        self.request_frozen(false)
    }

    pub fn stats(&self) -> Stats {
        let read = |f: &str| fs::read_to_string(self.path.join(f)).unwrap_or_default();
        let field = |text: &str, key: &str| text.lines().find_map(|l| l.strip_prefix(key)?.trim().parse::<u64>().ok());
        let cpu = read("cpu.stat");
        let usage = match (field(&cpu, "user_usec "), field(&cpu, "system_usec ")) {
            (Some(user), Some(system)) => Some(Usage {
                user_cpu: Duration::from_micros(user),
                system_cpu: Duration::from_micros(system),
                peak_memory_bytes: read("memory.peak").trim().parse().unwrap_or(0),
            }),
            _ => None,
        };
        let oom_killed = field(&read("memory.events"), "oom_kill ").is_some_and(|n| n > 0);
        Stats { usage, oom_killed }
    }

    pub fn remove_if_empty(&self) {
        let _ = fs::remove_dir(&self.path);
    }

    /// Kills whatever is left and removes the cgroup. Waits for killed tasks
    /// to leave, so call it from a blocking thread, never under a lock.
    pub fn destroy(&self) {
        let mut killed = false;
        for _ in 0..200 {
            match fs::remove_dir(&self.path) {
                Err(e) if e.raw_os_error() == Some(libc::EBUSY) => {
                    if !killed {
                        let _ = self.kill();
                        killed = true;
                    }
                    std::thread::sleep(Duration::from_millis(5));
                }
                _ => return,
            }
        }
        tracing::warn!(cgroup = %self.path.display(), "cgroup still busy after cgroup.kill; leaving it");
    }
}

impl Drop for Cgroup {
    fn drop(&mut self) {
        self.remove_if_empty();
    }
}

/// Asks each cgroup to freeze or thaw and returns those that took the
/// request. A cgroup that is gone, because its process just exited, is
/// skipped. On any other failure the cgroups this call froze are thawed.
pub(crate) fn request_frozen_all<'a>(cgroups: &[&'a Cgroup], frozen: bool) -> Result<Vec<&'a Cgroup>> {
    let mut done = Vec::new();
    for cg in cgroups {
        match cg.request_frozen(frozen) {
            Ok(()) => done.push(*cg),
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => {
                if frozen {
                    for cg in &done {
                        let _ = cg.request_frozen(false);
                    }
                }
                return Err(Error::io(format!("write {}/cgroup.freeze", cg.path.display()), e));
            }
        }
    }
    Ok(done)
}

/// Removes per-process cgroups (`p` and a process id) left by an earlier
/// run, with whatever still runs in them. `leaf` is never one of them.
fn remove_stale(base: &Path, leaf: &str) {
    let Ok(entries) = fs::read_dir(base) else { return };
    for e in entries.flatten() {
        let name = e.file_name();
        let stale = name
            .to_str()
            .filter(|n| *n != leaf)
            .and_then(|n| n.strip_prefix('p'))
            .is_some_and(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)));
        if stale && e.file_type().is_ok_and(|t| t.is_dir()) {
            tracing::warn!(cgroup = %e.path().display(), "removing a stale per-process cgroup");
            Cgroup { path: e.path(), has_kill: base.join("cgroup.kill").exists() }.destroy();
        }
    }
}

fn mkdir(path: &Path) -> Result<()> {
    match fs::create_dir(path) {
        Err(e) if e.kind() != io::ErrorKind::AlreadyExists => Err(Error::io(format!("mkdir {}", path.display()), e)),
        _ => Ok(()),
    }
}

fn read_pids(path: &Path) -> Result<Vec<u32>> {
    let text = fs::read_to_string(path).context(|| format!("read {}", path.display()))?;
    Ok(text.lines().filter_map(|l| l.trim().parse().ok()).collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_existing_per_process_cgroup_is_never_reused() {
        let base = tempfile::tempdir().unwrap();
        let taken = ProcessId::random();
        fs::create_dir(base.path().join(format!("p{taken}"))).unwrap();
        let cgroups = Cgroups { base: base.path().to_path_buf(), has_kill: true };
        assert!(cgroups.create(taken, &Limits::default()).is_err());
        let fresh = ProcessId::random();
        let _cg = cgroups.create(fresh, &Limits::default()).expect("a fresh id gets a fresh cgroup");
        assert!(base.path().join(format!("p{fresh}")).is_dir(), "the cgroup is named after the process id");
    }

    #[test]
    fn setup_removes_only_stale_per_process_cgroups() {
        let base = tempfile::tempdir().unwrap();
        let id = format!("p{}", ProcessId::random());
        for d in ["p1", "p23", id.as_str(), "axed", "p", "px1", "other", "pab12"] {
            fs::create_dir(base.path().join(d)).unwrap();
        }
        remove_stale(base.path(), "pab12");
        let mut left: Vec<_> =
            fs::read_dir(base.path()).unwrap().map(|e| e.unwrap().file_name().into_string().unwrap()).collect();
        left.sort();
        assert_eq!(
            left,
            ["axed", "other", "p", "pab12", "px1"],
            "the leaf survives even when it looks like a process's"
        );
    }

    #[test]
    fn freezing_skips_vanished_cgroups_and_thaws_on_failure() {
        let base = tempfile::tempdir().unwrap();
        let cg = |name: &str| Cgroup { path: base.path().join(name), has_kill: true };
        let (live, gone, broken) = (cg("live"), cg("gone"), cg("broken"));
        fs::create_dir(&live.path).unwrap();
        fs::create_dir_all(broken.path.join("cgroup.freeze")).unwrap();
        let freeze_state = || fs::read_to_string(live.path.join("cgroup.freeze")).unwrap();

        let done = request_frozen_all(&[&live, &gone], true).unwrap();
        assert_eq!(done.len(), 1);
        assert_eq!(freeze_state(), "1");

        fs::write(live.path.join("cgroup.freeze"), "0").unwrap();
        assert!(request_frozen_all(&[&live, &broken], true).is_err());
        assert_eq!(freeze_state(), "0", "a failed freeze thaws what it froze");
    }

    #[test]
    fn without_cgroup_kill_each_task_is_killed_while_the_cgroup_is_frozen() {
        let dir = tempfile::tempdir().unwrap();
        let mut sleep = std::process::Command::new("sleep");
        sleep.arg("30");
        let child = crate::reaper::Reaper::global().spawn(&mut sleep).unwrap();
        fs::write(dir.path().join("cgroup.procs"), format!("{}\n", child.pid)).unwrap();
        let cg = Cgroup { path: dir.path().to_path_buf(), has_kill: false };
        cg.kill().unwrap();
        let exit = child.exit.blocking_recv().unwrap();
        assert_eq!(exit.status, crate::ExitStatus::Signaled(libc::SIGKILL));
        assert_eq!(fs::read_to_string(dir.path().join("cgroup.freeze")).unwrap(), "0", "thawed afterwards");
        assert!(!dir.path().join("cgroup.kill").exists(), "the missing file was never written");
    }
}
