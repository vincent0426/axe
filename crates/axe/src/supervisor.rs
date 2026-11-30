//! The registry of supervised processes and the policy around them.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use std::time::Duration;

use tokio::sync::Semaphore;

use crate::cgroup::Cgroups;
use crate::error::{Error, Result};
use crate::output::{Delivery, Reader};
use crate::process::{self, Command, LaunchConfig, Process, ProcessId, SignalTarget, Status};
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
    /// Ceiling on the output every concurrent [`Supervisor::capture`] keeps
    /// at once. Separate from `output_budget_bytes`, which reserves whole
    /// retention windows up front, while captures grow with actual output.
    pub capture_budget_bytes: usize,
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
            capture_budget_bytes: 256 << 20,
        }
    }
}

/// How the supervisor tracks a spawn, and how it relates to its caller.
#[derive(Debug, Clone, Default)]
pub struct SpawnOptions {
    /// Bytes of output to retain; 0 selects the default.
    pub retain_bytes: usize,
    /// Keep the record after exit so clients can reattach and read the exit.
    /// Records that are not kept vanish as soon as the process finishes.
    pub keep: bool,
    /// Return a reader positioned at the first byte of output, with this
    /// delivery. `None` returns no reader.
    pub attach: Option<Delivery>,
    /// Unique among running processes; after exit it still finds the most
    /// recent process kept under it.
    pub name: Option<String>,
    /// Idempotency key: spawning again with the same key returns the
    /// process the first spawn created.
    pub request_id: Option<String>,
    pub labels: BTreeMap<String, String>,
}

/// What [`Supervisor::remove`] does with a process that is still running.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IfRunning {
    /// Refuse with `FailedPrecondition`.
    Fail,
    /// Kill the tree and forget the process once it exits.
    Kill,
}

#[derive(Debug)]
pub struct Supervisor {
    config: Config,
    launch: LaunchConfig,
    cgroups: Option<Cgroups>,
    registry: Mutex<Registry>,
    pub(crate) capture_budget: Arc<Semaphore>,
    this: Weak<Supervisor>,
}

#[derive(Debug, Default)]
struct Registry {
    /// Spawn order, so listings come out oldest first.
    next_seq: u64,
    processes: HashMap<ProcessId, Entry>,
    /// Names of running processes only: a name is free again once its
    /// process exits.
    by_name: HashMap<String, ProcessId>,
    by_request: HashMap<String, ProcessId>,
    finished: VecDeque<ProcessId>,
    closed: bool,
    /// Retention reserved by every process from spawn until it is forgotten.
    reserved_bytes: usize,
    reserved_slots: usize,
}

impl Registry {
    fn process_for(&self, index: &HashMap<String, ProcessId>, key: &str) -> Option<Arc<Process>> {
        index.get(key).and_then(|id| self.processes.get(id)).map(|e| Arc::clone(&e.process))
    }

    fn insert(&mut self, mut entry: Entry) {
        let p = &entry.process;
        let id = p.id();
        if let Some(n) = p.name() {
            self.by_name.insert(n.to_string(), id);
        }
        if let Some(r) = p.request_id() {
            self.by_request.insert(r.to_string(), id);
        }
        self.next_seq += 1;
        entry.seq = self.next_seq;
        self.processes.insert(id, entry);
    }

    /// Forgets a record entirely and returns its reservation.
    fn forget(&mut self, id: ProcessId) -> Option<Entry> {
        let e = self.processes.remove(&id)?;
        self.unname(&e.process);
        if let Some(r) = e.process.request_id() {
            self.by_request.remove(r);
        }
        self.release(e.retain);
        Some(e)
    }

    fn unname(&mut self, p: &Process) {
        if let Some(n) = p.name()
            && self.by_name.get(n) == Some(&p.id())
        {
            self.by_name.remove(n);
        }
    }

    fn release(&mut self, retain: usize) {
        self.reserved_bytes -= retain;
        self.reserved_slots -= 1;
    }

    /// Forgets the oldest finished record and returns its process, whose
    /// leftovers the caller buries once the lock is released.
    fn evict_oldest(&mut self) -> Option<Leftover> {
        while let Some(old) = self.finished.pop_front() {
            if let Some(e) = self.forget(old) {
                return Some(Leftover(e.process));
            }
        }
        None
    }
}

/// A forgotten process whose cgroup, and whatever still runs in it, may
/// remain.
#[derive(Debug)]
struct Leftover(Arc<Process>);

impl Leftover {
    fn bury(self) {
        self.0.bury();
    }
}

/// Buries leftovers on a blocking thread: emptying a cgroup waits for killed
/// tasks to exit, which must not stall an async worker or the registry.
fn bury(mut leftovers: Vec<Leftover>) {
    // Without a cgroup there is nothing to wait for; skip the thread hop.
    leftovers.retain(|l| l.0.cgroup.is_some());
    if !leftovers.is_empty() {
        tokio::task::spawn_blocking(move || leftovers.into_iter().for_each(Leftover::bury));
    }
}

#[derive(Debug)]
struct Entry {
    process: Arc<Process>,
    seq: u64,
    keep: bool,
    retired: bool,
    retain: usize,
}

impl Supervisor {
    /// Creates the supervisor and starts the process-wide reaper thread.
    /// `cgroups` is the delegated cgroup v2 tree to place each process in,
    /// from [`Cgroups::setup`]; with `None`, processes run in their own
    /// process groups under rlimits, and CPU limits and freezing are refused.
    /// Creating the supervisor needs no runtime, but [`Supervisor::spawn`]
    /// must be called from inside a Tokio runtime, which then drives every
    /// process it starts.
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
            capture_budget: Arc::new(Semaphore::new(config.capture_budget_bytes.min(Semaphore::MAX_PERMITS))),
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

    /// Starts `command`. Returns the process and, when `opts.attach` is set,
    /// a reader from its first byte of output. The process keeps running
    /// whether or not anyone reads it; [`Process::reader`] opens more readers
    /// later, from any retained offset. To tie the process to its caller,
    /// wrap it in [`Owned`](crate::Owned).
    pub fn spawn(&self, command: Command, opts: SpawnOptions) -> Result<(Arc<Process>, Option<Reader>)> {
        let retain = match opts.retain_bytes {
            0 => self.config.default_retain_bytes,
            n if n > self.config.max_retain_bytes => {
                return Err(Error::InvalidArgument(format!(
                    "retain_bytes {n} exceeds the maximum {}",
                    self.config.max_retain_bytes
                )));
            }
            n => n.max(self.config.chunk_size),
        };
        if command.limits.cpu_millis.is_some() && self.cgroups.is_none() {
            return Err(Error::FailedPrecondition("CPU limits require cgroup v2 delegation".into()));
        }

        let mut evicted = Vec::new();
        let id = {
            let mut reg = self.lock();
            if reg.closed {
                return Err(Error::FailedPrecondition("supervisor is shutting down".into()));
            }
            if let Some(existing) = opts.request_id.as_ref().and_then(|r| reg.process_for(&reg.by_request, r)) {
                let reader = opts.attach.map(|delivery| existing.reader(Some(0), delivery)).transpose()?;
                return Ok((existing, reader));
            }
            if let Some(owner) = opts.name.as_ref().and_then(|n| reg.process_for(&reg.by_name, n)) {
                return Err(Error::Conflict(format!(
                    "name {:?} belongs to running process {}",
                    opts.name.as_deref().unwrap_or_default(),
                    owner.id()
                )));
            }
            while reg.reserved_bytes + retain > self.config.output_budget_bytes
                || reg.reserved_slots >= self.config.max_processes
            {
                match reg.evict_oldest() {
                    Some(l) => evicted.push(l),
                    None => {
                        let err = Error::ResourceExhausted(format!(
                            "running processes hold the whole budget ({} processes, {} output bytes reserved)",
                            reg.reserved_slots, reg.reserved_bytes
                        ));
                        drop(reg);
                        bury(evicted);
                        return Err(err);
                    }
                }
            }
            reg.reserved_bytes += retain;
            reg.reserved_slots += 1;
            loop {
                let id = ProcessId::random();
                if !reg.processes.contains_key(&id) {
                    break id;
                }
            }
        };
        bury(evicted);
        let keep = opts.keep;
        let opts = SpawnOptions { retain_bytes: retain, ..opts };
        let launched = self.cgroups.as_ref().map(|c| c.create(id, &command.limits)).transpose().and_then(|cgroup| {
            let this = self.this.clone();
            process::launch(id, command, opts, cgroup, &self.launch, move |id| {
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
        if finished_early && !keep {
            reg.release(retain);
            drop(reg);
            process.kill_leftover_group();
            bury(vec![Leftover(Arc::clone(&process))]);
            return Ok((process, reader));
        }
        reg.insert(Entry { process: Arc::clone(&process), seq: 0, keep, retired: false, retain });
        let leftovers = if finished_early { self.retire(&mut reg, id) } else { Vec::new() };
        drop(reg);
        bury(leftovers);
        Ok((process, reader))
    }

    fn finished(&self, id: ProcessId) {
        let leftovers = self.retire(&mut self.lock(), id);
        bury(leftovers);
    }

    /// Runs once per finished process, whichever of spawn and the exit
    /// callback sees the exit first. A record that is not kept is forgotten
    /// with everything its process left running; a kept one may evict older
    /// records. Returns what to bury once the lock is released.
    fn retire(&self, reg: &mut Registry, id: ProcessId) -> Vec<Leftover> {
        let mut leftovers = Vec::new();
        match reg.processes.get_mut(&id) {
            Some(e) if e.retired => {}
            Some(e) if !e.keep => {
                if let Some(e) = reg.forget(id) {
                    e.process.kill_leftover_group();
                    leftovers.push(Leftover(e.process));
                }
            }
            Some(e) => {
                e.retired = true;
                let p = Arc::clone(&e.process);
                reg.unname(&p);
                reg.finished.push_back(id);
                while reg.finished.len() > self.config.max_finished {
                    leftovers.extend(reg.evict_oldest());
                }
            }
            None => {}
        }
        leftovers
    }

    pub fn get(&self, id: ProcessId) -> Option<Arc<Process>> {
        self.lock().processes.get(&id).map(|e| Arc::clone(&e.process))
    }

    /// The running process with this name, or else the most recently
    /// finished one still kept.
    pub fn get_by_name(&self, name: &str) -> Option<Arc<Process>> {
        let reg = self.lock();
        reg.process_for(&reg.by_name, name).or_else(|| {
            reg.finished
                .iter()
                .rev()
                .filter_map(|id| reg.processes.get(id))
                .find(|e| e.process.name() == Some(name))
                .map(|e| Arc::clone(&e.process))
        })
    }

    /// Freezes (or thaws) every running process tree through its cgroup, as
    /// a quiesce point before a snapshot. Returns how many trees changed
    /// state before `timeout`.
    pub async fn set_frozen(&self, frozen: bool, timeout: Duration) -> Result<usize> {
        if self.cgroups.is_none() {
            return Err(Error::FailedPrecondition("freezing processes requires cgroup v2 delegation".into()));
        }
        let running: Vec<_> = self.list().into_iter().filter(|p| matches!(p.status(), Status::Running)).collect();
        let cgroups: Vec<_> = running.iter().filter_map(|p| p.cgroup.as_ref()).collect();
        let requested = crate::cgroup::request_frozen_all(&cgroups, frozen)?;
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let done = requested.iter().filter(|cg| cg.is_frozen() == frozen).count();
            if done == requested.len() || tokio::time::Instant::now() >= deadline {
                return Ok(done);
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    /// Every tracked process, running or finished, oldest first.
    pub fn list(&self) -> Vec<Arc<Process>> {
        let reg = self.lock();
        let mut entries: Vec<_> = reg.processes.values().collect();
        entries.sort_unstable_by_key(|e| e.seq);
        entries.into_iter().map(|e| Arc::clone(&e.process)).collect()
    }

    /// Forgets a finished process; `if_running` says what to do with one
    /// that is still running.
    pub async fn remove(&self, id: ProcessId, if_running: IfRunning) -> Result<()> {
        let process = self.get(id).ok_or_else(|| Error::NotFound("process not found".into()))?;
        if matches!(process.status(), Status::Running) {
            if if_running == IfRunning::Fail {
                return Err(Error::FailedPrecondition("the process is still running".into()));
            }
            process.kill_tree();
            process.wait().await;
        }
        {
            let mut reg = self.lock();
            reg.forget(id);
            reg.finished.retain(|&p| p != id);
        }
        if process.cgroup.is_some() {
            let leftover = Leftover(process);
            let _ = tokio::task::spawn_blocking(move || leftover.bury()).await;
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
            let _ = p.signal(libc::SIGTERM, SignalTarget::Group);
        }
        let all_exited = wait_all(running.iter().map(|p| p.wait()));
        if tokio::time::timeout(grace, all_exited).await.is_err() {
            for p in &running {
                p.kill_tree();
            }
            wait_all(running.iter().map(|p| p.wait())).await;
        }
        let leftovers: Vec<_> = self.lock().processes.values().map(|e| Leftover(Arc::clone(&e.process))).collect();
        let _ = tokio::task::spawn_blocking(move || leftovers.into_iter().for_each(Leftover::bury)).await;
    }
}

async fn wait_all<F: std::future::Future>(futs: impl Iterator<Item = F>) {
    for f in futs {
        f.await;
    }
}
