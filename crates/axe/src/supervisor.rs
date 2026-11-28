//! The registry of supervised processes and the policy around them.

use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use std::time::Duration;

use crate::cgroup::Cgroups;
use crate::error::{Error, Result};
use crate::output::Reader;
use crate::process::{self, Command, LaunchConfig, Process, ProcessId, Status};
use crate::reaper::Reaper;

#[derive(Debug, Clone)]
pub struct Config {
    /// Output retained per process when the caller does not choose.
    pub default_retain_bytes: usize,
    /// Upper bound a caller may request.
    pub max_retain_bytes: usize,
    /// Finished processes kept for reattach before the oldest is forgotten.
    pub max_finished: usize,
    /// Largest single read from a process's output.
    pub chunk_size: usize,
    /// How long to wait for output descriptors held open by descendants
    /// after the leader exits.
    pub drain_grace: Duration,
}

impl Default for Config {
    fn default() -> Self {
        Config {
            default_retain_bytes: 1 << 20,
            max_retain_bytes: 64 << 20,
            max_finished: 256,
            chunk_size: 64 << 10,
            drain_grace: Duration::from_secs(5),
        }
    }
}

/// How a spawn relates to its caller.
#[derive(Debug, Clone, Copy, Default)]
pub struct SpawnOptions {
    /// Bytes of output to retain; 0 selects the default.
    pub retain_bytes: usize,
    /// Keep the record after exit so clients can reattach and read the exit.
    /// Records that are not kept vanish as soon as the process finishes.
    pub keep: bool,
    /// Return a reader positioned at the first byte of output. `Some(true)`
    /// makes it lossless.
    pub attach: Option<bool>,
}

#[derive(Debug)]
pub struct Supervisor {
    config: Config,
    launch: LaunchConfig,
    cgroups: Option<Cgroups>,
    registry: Mutex<Registry>,
    this: Weak<Supervisor>,
}

#[derive(Debug, Default)]
struct Registry {
    next_id: i32,
    processes: BTreeMap<ProcessId, Entry>,
    finished: VecDeque<ProcessId>,
    closed: bool,
}

#[derive(Debug)]
struct Entry {
    process: Arc<Process>,
    keep: bool,
    retired: bool,
}

impl Supervisor {
    pub fn new(config: Config, cgroups: Option<Cgroups>) -> Arc<Self> {
        let config = Config {
            default_retain_bytes: config.default_retain_bytes.max(config.chunk_size),
            max_retain_bytes: config.max_retain_bytes.max(config.default_retain_bytes).max(config.chunk_size),
            ..config
        };
        Reaper::global();
        Arc::new_cyclic(|this| Supervisor {
            launch: LaunchConfig { chunk_size: config.chunk_size, drain_grace: config.drain_grace },
            config,
            cgroups,
            registry: Mutex::default(),
            this: this.clone(),
        })
    }

    pub fn config(&self) -> &Config {
        &self.config
    }

    pub fn cgroups(&self) -> Option<&Cgroups> {
        self.cgroups.as_ref()
    }

    fn lock(&self) -> MutexGuard<'_, Registry> {
        self.registry.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub fn spawn(&self, command: Command, opts: SpawnOptions) -> Result<(Arc<Process>, Option<Reader>)> {
        let retain = match opts.retain_bytes {
            0 => self.config.default_retain_bytes,
            n if n > self.config.max_retain_bytes => {
                return Err(Error::InvalidArgument(format!(
                    "retain_bytes {n} exceeds the daemon maximum {}",
                    self.config.max_retain_bytes
                )));
            }
            n => n.max(self.config.chunk_size),
        };
        if command.limits.cpu_millis.is_some() && self.cgroups.is_none() {
            return Err(Error::FailedPrecondition("CPU limits require cgroup v2 delegation".into()));
        }

        let id = {
            let mut reg = self.lock();
            if reg.closed {
                return Err(Error::FailedPrecondition("supervisor is shutting down".into()));
            }
            loop {
                reg.next_id = reg.next_id.checked_add(1).unwrap_or(1);
                let id = ProcessId(reg.next_id);
                if !reg.processes.contains_key(&id) {
                    break id;
                }
            }
        };
        let cgroup = self.cgroups.as_ref().map(|c| c.create(id, &command.limits)).transpose()?;
        let this = self.this.clone();
        let (process, reader) = process::launch(id, command, retain, opts.attach, cgroup, &self.launch, move |id| {
            if let Some(sup) = this.upgrade() {
                sup.finished(id);
            }
        })?;

        let mut reg = self.lock();
        let finished_early = !matches!(process.status(), Status::Running);
        if finished_early && !opts.keep {
            return Ok((process, reader));
        }
        reg.processes.insert(id, Entry { process: Arc::clone(&process), keep: opts.keep, retired: false });
        if finished_early {
            self.retire(&mut reg, id);
        }
        Ok((process, reader))
    }

    fn finished(&self, id: ProcessId) {
        let mut reg = self.lock();
        self.retire(&mut reg, id);
    }

    /// Runs once per finished process, whichever of spawn and the exit
    /// callback sees the exit first.
    fn retire(&self, reg: &mut Registry, id: ProcessId) {
        match reg.processes.get_mut(&id) {
            Some(e) if e.retired => {}
            Some(e) if !e.keep => {
                reg.processes.remove(&id);
            }
            Some(e) => {
                e.retired = true;
                reg.finished.push_back(id);
                while reg.finished.len() > self.config.max_finished {
                    let old = reg.finished.pop_front().expect("non-empty");
                    if let Some(e) = reg.processes.remove(&old) {
                        if let Some(cg) = &e.process.cgroup {
                            cg.destroy();
                        }
                    }
                }
            }
            None => {}
        }
    }

    pub fn get(&self, id: ProcessId) -> Option<Arc<Process>> {
        self.lock().processes.get(&id).map(|e| Arc::clone(&e.process))
    }

    pub fn list(&self) -> Vec<Arc<Process>> {
        self.lock().processes.values().map(|e| Arc::clone(&e.process)).collect()
    }

    /// Forgets a finished process. With `kill`, a running one is killed and
    /// forgotten once it exits.
    pub async fn remove(&self, id: ProcessId, kill: bool) -> Result<()> {
        let process = self.get(id).ok_or_else(|| Error::NotFound(format!("process {id} not found")))?;
        if matches!(process.status(), Status::Running) {
            if !kill {
                return Err(Error::FailedPrecondition(format!("process {id} is still running")));
            }
            process.kill_tree();
            process.wait().await;
        }
        let mut reg = self.lock();
        reg.processes.remove(&id);
        reg.finished.retain(|&p| p != id);
        drop(reg);
        if let Some(cg) = &process.cgroup {
            cg.destroy();
        }
        Ok(())
    }

    /// Stops accepting work, asks every process group to terminate, and
    /// kills whatever is left after `grace`.
    pub async fn shutdown(&self, grace: Duration) {
        let running: Vec<_> = {
            let mut reg = self.lock();
            reg.closed = true;
            reg.processes
                .values()
                .filter(|e| matches!(e.process.status(), Status::Running))
                .map(|e| Arc::clone(&e.process))
                .collect()
        };
        for p in &running {
            let _ = p.signal(libc::SIGTERM, false);
        }
        let all_exited = futures_join_all(running.iter().map(|p| p.wait()));
        if tokio::time::timeout(grace, all_exited).await.is_err() {
            for p in &running {
                p.kill_tree();
            }
            futures_join_all(running.iter().map(|p| p.wait())).await;
        }
        for e in self.lock().processes.values() {
            if let Some(cg) = &e.process.cgroup {
                cg.destroy();
            }
        }
    }
}

async fn futures_join_all<F: std::future::Future>(futs: impl Iterator<Item = F>) {
    for f in futs {
        f.await;
    }
}
