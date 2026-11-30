//! Optional cgroup v2 integration: one leaf cgroup per supervised process.
//!
//! A cgroup gives AXE what process groups cannot: a kill that reaches every
//! descendant (`cgroup.kill`), memory/CPU/task limits for the whole tree, and
//! accounting that includes reparented grandchildren. It needs a writable,
//! delegated cgroup v2 hierarchy; without one AXE falls back to process
//! groups and rlimits.

use std::fs;
use std::io;
use std::os::fd::OwnedFd;
use std::path::{Path, PathBuf};
use std::time::Duration;

use crate::error::{Error, IoContext, Result};
use crate::process::{Limits, ProcessId};
use crate::reaper::Usage;

const CONTROLLERS: [&str; 3] = ["cpu", "memory", "pids"];
const CPU_PERIOD_USEC: u64 = 100_000;

/// The delegated subtree AXE manages.
#[derive(Debug)]
pub struct Cgroups {
    base: PathBuf,
}

impl Cgroups {
    /// Takes over the cgroup this process runs in. The daemon moves itself
    /// into a `axed` leaf so the base can delegate controllers to per-process
    /// children. Refuses when other processes share the cgroup, unless this
    /// is PID 1, because moving them would surprise their owner.
    pub fn setup(mount: &Path) -> Result<Self> {
        let own = fs::read_to_string("/proc/self/cgroup").context(|| "read /proc/self/cgroup".into())?;
        let rel = own
            .lines()
            .find_map(|l| l.strip_prefix("0::"))
            .ok_or_else(|| Error::FailedPrecondition("cgroup v2 is not mounted in unified mode".into()))?;
        let base = mount.join(rel.trim_start_matches('/'));
        let leaf = base.join("axed");

        let me = std::process::id();
        let procs = read_pids(&base.join("cgroup.procs"))?;
        if me != 1 && procs.iter().any(|&p| p != me) {
            return Err(Error::FailedPrecondition(format!(
                "cgroup {} is shared with other processes; run this process in its own cgroup or as PID 1",
                base.display()
            )));
        }
        mkdir(&leaf)?;
        for pid in procs {
            // Kernel threads and exiting tasks cannot move; ignore them.
            let _ = fs::write(leaf.join("cgroup.procs"), pid.to_string());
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
        Ok(Cgroups { base })
    }

    pub fn base(&self) -> &Path {
        &self.base
    }

    pub(crate) fn create(&self, id: ProcessId, limits: &Limits) -> Result<Cgroup> {
        let path = self.base.join(format!("p{id}"));
        mkdir(&path)?;
        let cg = Cgroup { path };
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
}

#[derive(Debug, Default)]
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

    pub fn request_frozen(&self, frozen: bool) -> Result<()> {
        self.set("cgroup.freeze", if frozen { "1" } else { "0" })
    }

    pub fn is_frozen(&self) -> bool {
        fs::read_to_string(self.path.join("cgroup.events")).is_ok_and(|e| e.lines().any(|l| l.trim() == "frozen 1"))
    }

    pub fn kill(&self) -> io::Result<()> {
        fs::write(self.path.join("cgroup.kill"), "1")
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
