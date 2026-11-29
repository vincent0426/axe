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
    /// Ceiling on the sum of every tracked process's retention, so output
    /// memory is bounded no matter how many processes clients start. A
    /// spawn evicts the oldest finished records to fit, and fails with
    /// `ResourceExhausted` when running processes alone fill the budget.
    pub output_budget_bytes: usize,
    /// Most processes tracked at once, running or finished.
    pub max_processes: usize,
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
            output_budget_bytes: 256 << 20,
            max_processes: 1024,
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
    /// Retention reserved by every process from spawn until it is forgotten.
    reserved_bytes: usize,
    reserved_slots: usize,
}

impl Registry {
    fn release(&mut self, retain: usize) {
        self.reserved_bytes -= retain;
        self.reserved_slots -= 1;
    }

    /// Forgets the oldest finished record. Returns false if there is none.
    fn evict_oldest(&mut self) -> bool {
        while let Some(old) = self.finished.pop_front() {
            if let Some(e) = self.processes.remove(&old) {
                self.release(e.retain);
                if let Some(cg) = &e.process.cgroup {
                    cg.destroy();
                }
                return true;
            }
        }
        false
    }
}

#[derive(Debug)]
struct Entry {
    process: Arc<Process>,
    keep: bool,
    retired: bool,
    retain: usize,
}

impl Supervisor {
    pub fn new(config: Config, cgroups: Option<Cgroups>) -> Arc<Self> {
        let config = Config {
            default_retain_bytes: config.default_retain_bytes.max(config.chunk_size),
            max_retain_bytes: config.max_retain_bytes.max(config.default_retain_bytes).max(config.chunk_size),
            output_budget_bytes: config.output_budget_bytes.max(config.max_retain_bytes),
            ..config
        };
        Reaper::global();
        Arc::new_cyclic(|this| Supervisor {
            launch: LaunchConfig {
                chunk_size: config.chunk_size,
                drain_grace: config.drain_grace,
                lifecycle: crate::lifecycle::Lifecycle::start(),
            },
            config,
            cgroups,
            registry: Mutex::default(),
            this: this.clone(),
        })
    }

    pub fn config(&self) -> &Config {
        &self.config
    }

    pub fn lifecycle(&self) -> &crate::lifecycle::Lifecycle {
        &self.launch.lifecycle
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
            while reg.reserved_bytes + retain > self.config.output_budget_bytes
                || reg.reserved_slots >= self.config.max_processes
            {
                if !reg.evict_oldest() {
                    return Err(Error::ResourceExhausted(format!(
                        "running processes hold the whole budget ({} processes, {} output bytes reserved)",
                        reg.reserved_slots, reg.reserved_bytes
                    )));
                }
            }
            reg.reserved_bytes += retain;
            reg.reserved_slots += 1;
            loop {
                reg.next_id = reg.next_id.checked_add(1).unwrap_or(1);
                let id = ProcessId(reg.next_id);
                if !reg.processes.contains_key(&id) {
                    break id;
                }
            }
        };
        let launched = self.cgroups.as_ref().map(|c| c.create(id, &command.limits)).transpose().and_then(|cgroup| {
            let this = self.this.clone();
            process::launch(id, command, retain, opts.attach, cgroup, &self.launch, move |id| {
                if let Some(sup) = this.upgrade() {
                    sup.finished(id);
                }
            })
        });
        let (process, reader) = match launched {
            Ok(l) => l,
            Err(e) => {
                self.lock().release(retain);
                return Err(e);
            }
        };

        let mut reg = self.lock();
        let finished_early = !matches!(process.status(), Status::Running);
        if finished_early && !opts.keep {
            reg.release(retain);
            return Ok((process, reader));
        }
        reg.processes.insert(id, Entry { process: Arc::clone(&process), keep: opts.keep, retired: false, retain });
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
                let retain = e.retain;
                reg.processes.remove(&id);
                reg.release(retain);
            }
            Some(e) => {
                e.retired = true;
                reg.finished.push_back(id);
                while reg.finished.len() > self.config.max_finished {
                    reg.evict_oldest();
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
        if let Some(e) = reg.processes.remove(&id) {
            reg.release(e.retain);
        }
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
