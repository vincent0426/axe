//! Continuity of the execution environment across suspend and restore.
//!
//! Sandbox platforms snapshot whole sandboxes without telling the guest:
//! gVisor `runsc checkpoint` and microVM snapshots (Cloud Hypervisor,
//! Firecracker). Inside the snapshot everything AXE holds survives,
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

use crate::{Error, Result};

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

/// How far [`Lifecycle::set_wall_clock`] moved the clock.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClockStep {
    pub by: Duration,
    pub forward: bool,
}

/// Credits `bytes` to the kernel entropy pool, so clones of one snapshot
/// stop sharing random state on kernels without VM generation ids. Needs
/// `CAP_SYS_ADMIN`.
pub fn add_entropy(bytes: &[u8]) -> Result<()> {
    // struct rand_pool_info { int entropy_count; int buf_size; __u32 buf[]; }
    let mut info = Vec::with_capacity(8 + bytes.len());
    info.extend_from_slice(&((bytes.len() * 8) as i32).to_ne_bytes());
    info.extend_from_slice(&(bytes.len() as i32).to_ne_bytes());
    info.extend_from_slice(bytes);
    info.resize(info.len().next_multiple_of(4), 0);
    let random =
        std::fs::OpenOptions::new().write(true).open("/dev/random").map_err(|e| Error::io("open /dev/random", e))?;
    const RNDADDENTROPY: libc::c_ulong = 0x4008_5203;
    // SAFETY: the buffer is a well-formed rand_pool_info for this ioctl.
    let rc = unsafe { libc::ioctl(std::os::fd::AsRawFd::as_raw_fd(&random), RNDADDENTROPY as _, info.as_ptr()) };
    if rc != 0 {
        let e = std::io::Error::last_os_error();
        return Err(match e.raw_os_error() {
            Some(libc::EPERM) => Error::PermissionDenied("adding entropy needs CAP_SYS_ADMIN".into()),
            _ => Error::io("RNDADDENTROPY", e),
        });
    }
    Ok(())
}

#[derive(Debug)]
pub struct Lifecycle {
    instance: String,
    state: Mutex<State>,
}

/// A point on the running clock: monotonic time minus detected freezes.
#[derive(Debug, Clone, Copy)]
pub(crate) struct RunInstant {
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
    pub(crate) fn observe(&self) -> Option<Resume> {
        // Sampled under the lock, so a step made by `set_wall_clock` lands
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

    /// Steps `CLOCK_REALTIME` to `to` if it is off by more than `tolerance`,
    /// without the step itself looking like a resume. After a restore the
    /// guest clock is wherever the snapshot left it; the platform knows the
    /// real time. Needs `CAP_SYS_TIME`.
    pub fn set_wall_clock(&self, to: SystemTime, tolerance: Duration) -> Result<Option<ClockStep>> {
        let mut s = self.lock();
        let step = match to.duration_since(SystemTime::now()) {
            Ok(by) => ClockStep { by, forward: true },
            Err(e) => ClockStep { by: e.duration(), forward: false },
        };
        if step.by <= tolerance {
            return Ok(None);
        }
        let since = to
            .duration_since(SystemTime::UNIX_EPOCH)
            .map_err(|_| Error::InvalidArgument("wall time precedes 1970".into()))?;
        let ts = rustix::time::Timespec { tv_sec: since.as_secs() as i64, tv_nsec: since.subsec_nanos().into() };
        rustix::time::clock_settime(rustix::time::ClockId::Realtime, ts).map_err(|e| match e {
            rustix::io::Errno::PERM => Error::PermissionDenied("setting the clock needs CAP_SYS_TIME".into()),
            e => Error::io("clock_settime", e.into()),
        })?;
        s.last = Sample::now();
        tracing::info!(step_ms = step.by.as_millis() as u64, forward = step.forward, "wall clock stepped");
        Ok(Some(step))
    }

    pub(crate) fn run_now(&self) -> RunInstant {
        RunInstant { monotonic: clock(libc::CLOCK_MONOTONIC), frozen: self.lock().frozen }
    }

    /// Time the sandbox ran since `since`, excluding detected freezes.
    pub(crate) fn ran_since(&self, since: RunInstant) -> Duration {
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
