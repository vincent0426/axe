//! The registry of supervised processes and the policy around them.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, Weak};
use std::time::Duration;

use tokio::sync::Semaphore;

use crate::cgroup::{Cgroup, Cgroups};
use crate::error::{Error, Result};
use crate::output::{Delivery, Reader};
use crate::process::{self, Command, ExitReason, LaunchConfig, Leftovers, Process, ProcessId, SignalTarget, Status};
use crate::reaper::Reaper;

/// Expired request ids remembered, beyond which the oldest is forgotten and
/// a retry with it starts the command again.
const MAX_EXPIRED: usize = 4096;
/// How often the cgroups of trees left running are checked for emptiness.
const LINGER_POLL: Duration = Duration::from_secs(1);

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
    /// `BudgetExhausted` when running processes alone fill the budget.
    pub output_budget_bytes: usize,
    /// Most processes tracked at once, running or finished.
    pub max_processes: usize,
    /// Largest single read from a process's output.
    pub chunk_size: usize,
    /// How long to wait for output descriptors held open by descendants
    /// after the leader exits. Only time spent waiting for output counts:
    /// a lossless reader that holds back the output never runs it down.
    pub drain_grace: Duration,
    /// Ceiling on the output every concurrent [`Supervisor::capture`] keeps
    /// at once. Separate from `output_budget_bytes`, which reserves whole
    /// retention windows up front, while captures grow with actual output.
    pub capture_budget_bytes: usize,
    /// `oom_score_adj` each child sets for itself before it execs, from
    /// -1000 to 1000. A higher value makes the kernel's OOM killer pick
    /// the child before the embedding process. Raising it needs no
    /// privilege; lowering it below the embedding process's own value
    /// needs `CAP_SYS_RESOURCE`. `None` leaves children with the embedding
    /// process's value. Best effort: a kernel that refuses keeps the
    /// inherited value.
    pub child_oom_score_adj: Option<i32>,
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
            child_oom_score_adj: None,
        }
    }
}

impl Config {
    /// Refuses settings that cannot work, then raises retention to hold at
    /// least one chunk and the budget to hold at least one maximal window.
    fn validated(self) -> Result<Config> {
        let invalid = |what: String| Err(Error::InvalidArgument(what));
        if self.chunk_size == 0 {
            return invalid("chunk_size must be at least 1".into());
        }
        if self.max_processes == 0 {
            return invalid("max_processes must be at least 1".into());
        }
        if let Some(adj) = self.child_oom_score_adj.filter(|a| !(-1000..=1000).contains(a)) {
            return invalid(format!("child_oom_score_adj {adj} is outside -1000..=1000"));
        }
        if self.default_retain_bytes > self.max_retain_bytes {
            return invalid(format!(
                "default_retain_bytes {} exceeds max_retain_bytes {}",
                self.default_retain_bytes, self.max_retain_bytes
            ));
        }
        let default_retain_bytes = self.default_retain_bytes.max(self.chunk_size);
        let max_retain_bytes = self.max_retain_bytes.max(default_retain_bytes);
        Ok(Config {
            default_retain_bytes,
            max_retain_bytes,
            output_budget_bytes: self.output_budget_bytes.max(max_retain_bytes),
            ..self
        })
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
    /// process the first spawn created, even while that spawn is launching.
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
    /// Signalled whenever a spawn stops launching, so a spawn with the same
    /// request id can wait for its outcome.
    launched: Condvar,
    pub(crate) capture_budget: Arc<Semaphore>,
    /// Cgroups of forgotten processes whose trees were left running
    /// ([`Leftovers::Leave`]), oldest first, removed once they empty.
    lingering: Mutex<VecDeque<Arc<Cgroup>>>,
    this: Weak<Supervisor>,
}

#[derive(Debug, Default)]
struct Registry {
    /// Spawn order, so listings come out oldest first.
    next_seq: u64,
    processes: HashMap<ProcessId, Entry>,
    /// Ids of spawns still launching. Their names, request ids and budget
    /// are already taken.
    starting: HashSet<ProcessId>,
    /// Names of running or launching processes only: a name is free again
    /// once its process exits.
    by_name: HashMap<String, ProcessId>,
    /// Each request id's process and the fingerprint of the spawn that
    /// started it.
    by_request: HashMap<String, (ProcessId, u64)>,
    /// Request ids whose processes were evicted, newest last, so a retry
    /// learns the outcome is gone instead of starting the command again.
    expired: VecDeque<String>,
    finished: VecDeque<ProcessId>,
    closed: bool,
    /// Set while every running tree is frozen; spawns are refused.
    frozen: bool,
    /// Retention reserved by every process from spawn until it is forgotten.
    reserved_bytes: usize,
    reserved_slots: usize,
}

impl Registry {
    fn insert(&mut self, mut entry: Entry) {
        self.next_seq += 1;
        entry.seq = self.next_seq;
        self.processes.insert(entry.process.id(), entry);
    }

    /// Takes `name` and `request_id` for `id`.
    fn index(&mut self, id: ProcessId, name: Option<&str>, request_id: Option<&str>, fingerprint: u64) {
        if let Some(n) = name {
            self.by_name.insert(n.to_string(), id);
        }
        if let Some(r) = request_id {
            self.expired.retain(|e| e != r);
            self.by_request.insert(r.to_string(), (id, fingerprint));
        }
    }

    /// Frees `name` and `request_id` if they still refer to `id`; a newer
    /// process may hold them by now.
    fn unindex(&mut self, id: ProcessId, name: Option<&str>, request_id: Option<&str>) {
        if let Some(n) = name
            && self.by_name.get(n) == Some(&id)
        {
            self.by_name.remove(n);
        }
        if let Some(r) = request_id
            && self.by_request.get(r).is_some_and(|(holder, _)| *holder == id)
        {
            self.by_request.remove(r);
        }
    }

    /// Forgets a record entirely and returns its reservation.
    fn forget(&mut self, id: ProcessId) -> Option<Entry> {
        let e = self.processes.remove(&id)?;
        self.unindex(id, e.process.name(), e.process.request_id());
        self.release(e.retain);
        Some(e)
    }

    fn release(&mut self, retain: usize) {
        self.reserved_bytes -= retain;
        self.reserved_slots -= 1;
    }

    /// Forgets the oldest finished record and returns its process, for the
    /// caller to bury once the lock is released. Its request id expires.
    fn evict_oldest(&mut self) -> Option<Arc<Process>> {
        while let Some(old) = self.finished.pop_front() {
            if let Some(e) = self.forget(old) {
                if let Some(r) = e.process.request_id()
                    && !self.by_request.contains_key(r)
                {
                    if self.expired.len() >= MAX_EXPIRED {
                        self.expired.pop_front();
                    }
                    self.expired.push_back(r.to_string());
                }
                return Some(e.process);
            }
        }
        None
    }
}

/// Kills whatever is left in `cgroups` and removes them. Emptying a cgroup
/// waits for killed tasks to exit, which must not stall an async worker or
/// the registry, so it runs on a blocking thread.
fn destroy(cgroups: Vec<Arc<Cgroup>>) -> Option<tokio::task::JoinHandle<()>> {
    if cgroups.is_empty() {
        return None;
    }
    Some(tokio::task::spawn_blocking(move || {
        for cg in cgroups {
            cg.destroy();
        }
    }))
}

/// Removes the cgroups that trees left running linger in, once they empty.
/// Runs while any linger.
async fn sweep(sup: Weak<Supervisor>) {
    loop {
        tokio::time::sleep(LINGER_POLL).await;
        let Some(sup) = sup.upgrade() else { return };
        let done = tokio::task::spawn_blocking(move || {
            let mut lingering = sup.lingering();
            lingering.retain(|cg| matches!(cg.remove(), Err(rustix::io::Errno::BUSY)));
            lingering.is_empty()
        })
        .await
        .unwrap_or(false);
        if done {
            return;
        }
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
    /// Fails with `InvalidArgument` on a configuration that cannot work.
    /// Creating the supervisor needs no runtime, but [`Supervisor::spawn`]
    /// must be called from inside a Tokio runtime, which then drives every
    /// process it starts.
    pub fn new(config: Config, cgroups: Option<Cgroups>) -> Result<Arc<Self>> {
        let config = config.validated()?;
        Reaper::global();
        Ok(Arc::new_cyclic(|this| Supervisor {
            launch: LaunchConfig {
                chunk_size: config.chunk_size,
                drain_grace: config.drain_grace,
                oom_score_adj: config.child_oom_score_adj.map(|a| a.to_string()),
                lifecycle: crate::lifecycle::Lifecycle::start(),
            },
            capture_budget: Arc::new(Semaphore::new(config.capture_budget_bytes.min(Semaphore::MAX_PERMITS))),
            config,
            cgroups,
            registry: Mutex::default(),
            launched: Condvar::new(),
            lingering: Mutex::default(),
            this: this.clone(),
        }))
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

    /// Disposes of the cgroups of forgotten processes: a tree left running
    /// lingers in its cgroup until it empties, and any other cgroup is
    /// destroyed with what is left in it. Without cgroups there is nothing
    /// left to do: an unkept process's group is killed, if at all, as soon
    /// as its leader is reaped.
    fn bury(&self, processes: Vec<Arc<Process>>) -> Option<tokio::task::JoinHandle<()>> {
        let mut doomed = Vec::new();
        for p in processes {
            let Some(cg) = p.cgroup.clone() else { continue };
            if p.command().leftovers == Leftovers::Leave {
                self.linger(cg);
            } else {
                doomed.push(cg);
            }
        }
        destroy(doomed)
    }

    /// Keeps `cgroup` until it empties. Past `max_processes` lingering
    /// cgroups, the oldest is destroyed.
    fn linger(&self, cgroup: Arc<Cgroup>) {
        let mut lingering = self.lingering();
        let sweeping = !lingering.is_empty();
        lingering.push_back(cgroup);
        if lingering.len() > self.config.max_processes {
            destroy(lingering.pop_front().into_iter().collect());
        }
        if !sweeping {
            tokio::spawn(sweep(self.this.clone()));
        }
    }

    fn lingering(&self) -> MutexGuard<'_, VecDeque<Arc<Cgroup>>> {
        self.lingering.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn lock(&self) -> MutexGuard<'_, Registry> {
        self.registry.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Starts `command`. Returns the process and, when `opts.attach` is set,
    /// a reader from its first byte of output. The process keeps running
    /// whether or not anyone reads it; [`Process::reader`] opens more readers
    /// later, from any retained offset. To tie the process to its caller,
    /// wrap it in [`Owned`](crate::Owned).
    ///
    /// A spawn that repeats a request id gets the process the first spawn
    /// started, or `RequestIdConflict` if the command or options differ,
    /// or `RequestExpired` once that process was evicted. While processes
    /// are frozen ([`Supervisor::set_frozen`]) new spawns fail with
    /// `Frozen`.
    pub fn spawn(&self, command: Command, opts: SpawnOptions) -> Result<(Arc<Process>, Option<Reader>)> {
        let fingerprint = fingerprint(&command, &opts);
        let retain = match opts.retain_bytes {
            0 => self.config.default_retain_bytes,
            n if n > self.config.max_retain_bytes => {
                return Err(Error::LimitExceeded(format!(
                    "retain_bytes {n} exceeds the maximum {}",
                    self.config.max_retain_bytes
                )));
            }
            n => n.max(self.config.chunk_size),
        };
        if command.limits.cpu_millis.is_some() && self.cgroups.is_none() {
            return Err(Error::FailedPrecondition("CPU limits require cgroup v2 delegation".into()));
        }

        let (name, request_id) = (opts.name.clone(), opts.request_id.clone());
        let mut evicted = Vec::new();
        let id = {
            let mut reg = self.lock();
            loop {
                if reg.closed {
                    return Err(Error::FailedPrecondition("supervisor is shutting down".into()));
                }
                let Some(r) = request_id.as_deref() else { break };
                let Some(&(id, first)) = reg.by_request.get(r) else {
                    if reg.expired.iter().any(|e| e == r) {
                        return Err(Error::RequestExpired(format!(
                            "the process request id {r:?} started was evicted; its outcome is gone"
                        )));
                    }
                    break;
                };
                if first != fingerprint {
                    return Err(Error::RequestIdConflict(format!(
                        "request id {r:?} was used for a different command or options"
                    )));
                }
                if let Some(e) = reg.processes.get(&id) {
                    let existing = Arc::clone(&e.process);
                    drop(reg);
                    let reader = opts.attach.map(|delivery| existing.reader(Some(0), delivery)).transpose()?;
                    return Ok((existing, reader));
                }
                // The first spawn with this request id is still launching,
                // which takes milliseconds. Its outcome decides whether this
                // call returns its process or starts one itself.
                reg = self.launched.wait(reg).unwrap_or_else(|e| e.into_inner());
            }
            if reg.frozen {
                return Err(Error::Frozen("processes are frozen; thaw them before starting another".into()));
            }
            if let Some(owner) = name.as_ref().and_then(|n| reg.by_name.get(n)) {
                return Err(Error::NameInUse(format!(
                    "name {:?} belongs to running process {owner}",
                    name.as_deref().unwrap_or_default()
                )));
            }
            while reg.reserved_bytes + retain > self.config.output_budget_bytes
                || reg.reserved_slots >= self.config.max_processes
            {
                match reg.evict_oldest() {
                    Some(p) => evicted.push(p),
                    None => {
                        let err = Error::BudgetExhausted(format!(
                            "running processes hold the whole budget ({} processes, {} output bytes reserved)",
                            reg.reserved_slots, reg.reserved_bytes
                        ));
                        drop(reg);
                        self.bury(evicted);
                        return Err(err);
                    }
                }
            }
            reg.reserved_bytes += retain;
            reg.reserved_slots += 1;
            let id = loop {
                let id = ProcessId::random();
                if !reg.processes.contains_key(&id) && !reg.starting.contains(&id) {
                    break id;
                }
            };
            reg.starting.insert(id);
            reg.index(id, name.as_deref(), request_id.as_deref(), fingerprint);
            id
        };
        self.bury(evicted);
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

        let mut reg = self.lock();
        reg.starting.remove(&id);
        self.launched.notify_all();
        let (process, reader) = match launched {
            Ok(l) => l,
            Err(e) => {
                reg.unindex(id, name.as_deref(), request_id.as_deref());
                reg.release(retain);
                return Err(e);
            }
        };
        let finished_early = !matches!(process.status(), Status::Running);
        if finished_early && !keep {
            reg.unindex(id, name.as_deref(), request_id.as_deref());
            reg.release(retain);
            drop(reg);
            self.bury(vec![Arc::clone(&process)]);
            return Ok((process, reader));
        }
        reg.insert(Entry { process: Arc::clone(&process), seq: 0, keep, retired: false, retain });
        let forgotten = if finished_early { self.retire(&mut reg, id) } else { Vec::new() };
        drop(reg);
        self.bury(forgotten);
        Ok((process, reader))
    }

    fn finished(&self, id: ProcessId) {
        let forgotten = self.retire(&mut self.lock(), id);
        self.bury(forgotten);
    }

    /// Runs once per finished process, whichever of spawn and the exit
    /// callback sees the exit first. A record that is not kept is forgotten;
    /// a kept one may evict older records. Returns the forgotten processes,
    /// to bury once the lock is released.
    fn retire(&self, reg: &mut Registry, id: ProcessId) -> Vec<Arc<Process>> {
        let mut forgotten = Vec::new();
        match reg.processes.get_mut(&id) {
            Some(e) if e.retired => {}
            Some(e) if !e.keep => forgotten.extend(reg.forget(id).map(|e| e.process)),
            Some(e) => {
                e.retired = true;
                let p = Arc::clone(&e.process);
                reg.unindex(id, p.name(), None);
                reg.finished.push_back(id);
                while reg.finished.len() > self.config.max_finished {
                    forgotten.extend(reg.evict_oldest());
                }
            }
            None => {}
        }
        forgotten
    }

    pub fn get(&self, id: ProcessId) -> Option<Arc<Process>> {
        self.lock().processes.get(&id).map(|e| Arc::clone(&e.process))
    }

    /// The running process with this name, or else the most recently
    /// finished one still kept.
    pub fn get_by_name(&self, name: &str) -> Option<Arc<Process>> {
        let reg = self.lock();
        reg.by_name.get(name).and_then(|id| reg.processes.get(id)).map(|e| Arc::clone(&e.process)).or_else(|| {
            reg.finished
                .iter()
                .rev()
                .filter_map(|id| reg.processes.get(id))
                .find(|e| e.process.name() == Some(name))
                .map(|e| Arc::clone(&e.process))
        })
    }

    /// Freezes (or thaws) every process tree through its cgroup, as a
    /// quiesce point before a snapshot: running processes, and what
    /// finished ones left running ([`Leftovers::Leave`]). Returns how many
    /// trees changed state before `timeout`, and how many there were. From
    /// a freeze until the thaw, spawns fail with `Frozen`, so no process
    /// runs while the rest are stopped.
    pub async fn set_frozen(&self, frozen: bool, timeout: Duration) -> Result<(usize, usize)> {
        if self.cgroups.is_none() {
            return Err(Error::FailedPrecondition("freezing processes requires cgroup v2 delegation".into()));
        }
        // Spawns already launching finish first, so none escapes the freeze.
        let mut trees: Vec<Arc<Cgroup>> = loop {
            {
                let mut reg = self.lock();
                reg.frozen = frozen;
                if reg.starting.is_empty() {
                    break reg.processes.values().filter_map(|e| e.process.cgroup.clone()).collect();
                }
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        };
        trees.extend(self.lingering().iter().cloned());
        let trees: Vec<_> = trees.iter().map(|cg| &**cg).filter(|cg| cg.is_populated()).collect();
        let requested = crate::cgroup::request_frozen_all(&trees, frozen).inspect_err(|_| {
            if frozen {
                self.lock().frozen = false;
            }
        })?;
        let changed = || requested.iter().filter(|cg| cg.is_frozen() == frozen).count();
        let settled = async {
            while changed() < requested.len() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        };
        let _ = tokio::time::timeout(timeout, settled).await;
        Ok((changed(), requested.len()))
    }

    /// Whether processes are frozen: from [`Supervisor::set_frozen`] with
    /// `true` until the thaw.
    pub fn is_frozen(&self) -> bool {
        self.lock().frozen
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
        if let Some(done) = self.bury(vec![process]) {
            let _ = done.await;
        }
        Ok(())
    }

    /// Stops accepting work, asks every process group to terminate, and
    /// kills whatever is left after `grace`, then kills the trees that
    /// finished processes left running in their cgroups.
    pub async fn shutdown(&self, grace: Duration) {
        // Spawns already launching finish first, so none escapes the signal.
        let running: Vec<_> = loop {
            {
                let mut reg = self.lock();
                reg.closed = true;
                if reg.starting.is_empty() {
                    break reg
                        .processes
                        .values()
                        .filter(|e| matches!(e.process.status(), Status::Running))
                        .map(|e| Arc::clone(&e.process))
                        .collect();
                }
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        };
        for p in &running {
            p.mark(ExitReason::Shutdown);
            let _ = p.signal(libc::SIGTERM, SignalTarget::Group);
        }
        let all_exited = wait_all(running.iter().map(|p| p.wait()));
        if tokio::time::timeout(grace, all_exited).await.is_err() {
            for p in &running {
                p.kill_for(ExitReason::Shutdown);
            }
            wait_all(running.iter().map(|p| p.wait())).await;
        }
        let all = self.lock().processes.values().map(|e| Arc::clone(&e.process)).collect();
        if let Some(done) = self.bury(all) {
            let _ = done.await;
        }
        let lingering = self.lingering().drain(..).collect();
        if let Some(done) = destroy(lingering) {
            let _ = done.await;
        }
    }
}

/// What makes two spawns the same request: the command and the options
/// that shape the process. The environment is compared in key order, as
/// protocols carry it in maps; a stable sort keeps the order of repeated
/// keys, which decides the value.
fn fingerprint(command: &Command, opts: &SpawnOptions) -> u64 {
    use std::hash::{Hash, Hasher};
    let mut env: Vec<_> = command.env.iter().collect();
    env.sort_by(|a, b| a.0.cmp(&b.0));
    let mut h = std::collections::hash_map::DefaultHasher::new();
    (&command.argv, env, &command.cwd, &command.stdio, &command.limits, &command.user, command.leftovers).hash(&mut h);
    (&opts.name, &opts.labels, opts.retain_bytes, opts.keep).hash(&mut h);
    h.finish()
}

async fn wait_all<F: std::future::Future>(futs: impl Iterator<Item = F>) {
    for f in futs {
        f.await;
    }
}

#[cfg(test)]
#[allow(clippy::disallowed_methods, reason = "tests remove the cgroup they made")]
mod tests {
    use super::*;
    use crate::cgroup::tests::test_cgroup;
    use crate::process::{Leftovers, WorkDir};

    /// A background job whose leader exited ([`Leftovers::Leave`]) must stop
    /// with everything else, or it keeps changing state during a snapshot.
    #[tokio::test]
    async fn freezing_stops_trees_that_finished_processes_left_running() {
        let Some(base) = test_cgroup() else { return };
        let sup = Supervisor::new(Config::default(), Some(Cgroups::for_test(&base))).unwrap();
        let mut command = Command::new(["sh", "-c", "sleep 30 >/dev/null 2>&1 &"], WorkDir::new("/".into()));
        command.leftovers = Leftovers::Leave;
        let (process, _) = sup.spawn(command, SpawnOptions::default()).unwrap();
        process.wait().await;
        while sup.lingering().is_empty() {
            tokio::task::yield_now().await;
        }
        let job = Arc::clone(&sup.lingering()[0]);

        assert_eq!(sup.set_frozen(true, Duration::MAX).await.unwrap(), (1, 1), "an unbounded wait is allowed");
        assert!(job.is_frozen());
        assert_eq!(sup.set_frozen(false, Duration::from_secs(5)).await.unwrap(), (1, 1));
        assert!(!job.is_frozen());

        sup.shutdown(Duration::ZERO).await;
        let _ = std::fs::remove_dir(&base);
    }
}
