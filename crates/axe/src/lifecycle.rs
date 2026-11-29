//! Continuity of the execution environment across suspend and restore.
//!
//! Sandbox platforms snapshot whole sandboxes without telling the guest:
//! gVisor `runsc checkpoint`, microVM snapshots (Cloud Hypervisor,
//! Firecracker), CRIU. Inside the snapshot everything AXE holds survives,
//! but the world around it moves: client connections are cut, and clocks
//! jump in ways that differ by platform. gVisor's `CLOCK_MONOTONIC` excludes
//! the suspended time while `CLOCK_BOOTTIME` includes it; a VMM that catches
//! the guest clock up advances both.
//!
//! [`Lifecycle`] notices those jumps by sampling all three clocks, counts
//! each detected resume in a generation number, and keeps a running total of
//! frozen monotonic time so timeouts measure time the sandbox actually ran,
//! the same on every platform.
//!
//! The instance id names one in-memory process table. It survives memory
//! restores, because the processes do; a cold boot (including a platform's
//! fallback from a memory snapshot to a disk-only one) starts a new
//! instance, so ids from before it can never be mistaken for current ones.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use std::time::{Duration, SystemTime};

/// How often the background sampler looks at the clocks.
const TICK: Duration = Duration::from_secs(1);
/// A sampler that slept this much longer than [`TICK`] was frozen, not
/// merely late. Scheduler stalls this long are rare; snapshots last longer.
const FREEZE_THRESHOLD: Duration = Duration::from_secs(5);
/// Wall-clock steps beyond this, with no matching monotonic time, mean the
/// guest clock was repaired after a restore (an NTP slew never gets here).
const REALTIME_STEP: Duration = Duration::from_secs(30);
const HISTORY: usize = 16;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Resume {
    /// Wall-clock time when the resume was noticed.
    pub at: SystemTime,
    /// Best estimate of how long the sandbox was frozen.
    pub gap: Duration,
}

#[derive(Debug, Clone, Copy)]
struct Sample {
    monotonic: Duration,
    boottime: Duration,
    realtime: Duration,
}

impl Sample {
    fn now() -> Self {
        Sample {
            monotonic: clock(libc::CLOCK_MONOTONIC),
            boottime: clock(libc::CLOCK_BOOTTIME),
            realtime: clock(libc::CLOCK_REALTIME),
        }
    }
}

fn clock(id: libc::clockid_t) -> Duration {
    let mut ts = libc::timespec { tv_sec: 0, tv_nsec: 0 };
    // SAFETY: clock_gettime writes into the provided timespec.
    unsafe { libc::clock_gettime(id, &mut ts) };
    Duration::new(ts.tv_sec as u64, ts.tv_nsec as u32)
}

#[derive(Debug)]
struct State {
    last: Sample,
    generation: u64,
    frozen: Duration,
    resumes: VecDeque<Resume>,
}

#[derive(Debug)]
pub struct Lifecycle {
    instance: String,
    state: Mutex<State>,
}

/// A point on the running clock: monotonic time minus detected freezes.
#[derive(Debug, Clone, Copy)]
pub struct RunInstant {
    monotonic: Duration,
    frozen: Duration,
}

impl Lifecycle {
    /// Creates the lifecycle tracker and starts its sampler thread, which
    /// stops when the tracker is dropped.
    pub fn start() -> Arc<Self> {
        let lifecycle = Arc::new(Lifecycle {
            instance: random_id(),
            state: Mutex::new(State {
                last: Sample::now(),
                generation: 0,
                frozen: Duration::ZERO,
                resumes: VecDeque::new(),
            }),
        });
        let weak: Weak<Lifecycle> = Arc::downgrade(&lifecycle);
        std::thread::Builder::new()
            .name("axe-clock".into())
            .spawn(move || {
                loop {
                    std::thread::sleep(TICK);
                    match weak.upgrade() {
                        Some(l) => {
                            l.observe();
                        }
                        None => return,
                    }
                }
            })
            .expect("spawn clock sampler");
        lifecycle
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Random id of this in-memory process table.
    pub fn instance(&self) -> &str {
        &self.instance
    }

    /// Number of resumes noticed so far.
    pub fn generation(&self) -> u64 {
        self.lock().generation
    }

    /// The most recent resumes, oldest first.
    pub fn resumes(&self) -> Vec<Resume> {
        self.lock().resumes.iter().copied().collect()
    }

    /// Samples the clocks now and records a resume if they jumped. Callers
    /// about to act on elapsed time call this first, so a timer that fires
    /// the instant a VM resumes still sees the freeze.
    pub fn observe(&self) -> Option<Resume> {
        // Sampled under the lock, so a step made by `step_wall_clock` lands
        // wholly before or after this sample.
        let mut s = self.lock();
        let now = Sample::now();
        let last = std::mem::replace(&mut s.last, now);
        let mono = now.monotonic.saturating_sub(last.monotonic);
        let boot = now.boottime.saturating_sub(last.boottime);
        let real = now.realtime.abs_diff(last.realtime);

        // gVisor: suspended time shows in BOOTTIME but not MONOTONIC, so
        // timers are unaffected and nothing joins `frozen`.
        let hidden = boot.saturating_sub(mono);
        // VMMs that catch the guest up advance MONOTONIC too: the sampler
        // appears to have slept through the freeze.
        let overslept = mono.saturating_sub(TICK);
        let gap = if hidden > FREEZE_THRESHOLD {
            hidden
        } else if overslept > FREEZE_THRESHOLD {
            s.frozen += overslept;
            overslept
        } else if real.abs_diff(mono) > REALTIME_STEP {
            real.abs_diff(mono)
        } else {
            return None;
        };
        Some(s.record(gap))
    }

    /// Records a resume reported by the platform, for runtimes whose clocks
    /// do not reveal it.
    pub fn resumed(&self) -> Resume {
        let mut s = self.lock();
        s.last = Sample::now();
        s.record(Duration::ZERO)
    }

    /// Runs `step`, which sets the wall clock, without the step itself
    /// looking like a resume.
    pub fn step_wall_clock<T>(&self, step: impl FnOnce() -> T) -> T {
        let mut s = self.lock();
        let r = step();
        s.last = Sample::now();
        r
    }

    pub fn run_now(&self) -> RunInstant {
        RunInstant { monotonic: clock(libc::CLOCK_MONOTONIC), frozen: self.lock().frozen }
    }

    /// Time the sandbox ran since `since`, excluding detected freezes.
    pub fn ran_since(&self, since: RunInstant) -> Duration {
        self.observe();
        let now = self.run_now();
        now.monotonic.saturating_sub(since.monotonic).saturating_sub(now.frozen.saturating_sub(since.frozen))
    }
}

impl State {
    fn record(&mut self, gap: Duration) -> Resume {
        self.generation += 1;
        let r = Resume { at: SystemTime::now(), gap };
        self.resumes.push_back(r);
        if self.resumes.len() > HISTORY {
            self.resumes.pop_front();
        }
        tracing::info!(generation = self.generation, gap_ms = gap.as_millis() as u64, "sandbox resumed");
        r
    }
}

/// 128 random bits as lowercase hex.
pub(crate) fn random_id() -> String {
    let mut buf = [0u8; 16];
    // SAFETY: getrandom fills the provided buffer.
    let n = unsafe { libc::getrandom(buf.as_mut_ptr().cast(), buf.len(), 0) };
    assert_eq!(n, buf.len() as isize, "getrandom failed");
    buf.iter().map(|b| format!("{b:02x}")).collect()
}
