//! `axe.v1.System`: health, capabilities, and the hooks a platform uses
//! around snapshots.

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, SystemTime};

use axe_proto::axe::v1 as pb;
use tonic::{Request, Response, Status};

use crate::Daemon;
use crate::errors::status;

/// Clock error tolerated before Configure steps the wall clock.
const CLOCK_TOLERANCE: Duration = Duration::from_millis(50);

pub struct System {
    daemon: Arc<Daemon>,
}

impl System {
    pub fn new(daemon: Arc<Daemon>) -> Self {
        System { daemon }
    }
}

#[tonic::async_trait]
impl pb::system_server::System for System {
    async fn health(&self, _: Request<pb::HealthRequest>) -> Result<Response<pb::HealthResponse>, Status> {
        Ok(Response::new(pb::HealthResponse {
            ready: self.daemon.ready.load(Ordering::SeqCst),
            eviction_pending: self.daemon.eviction_pending.load(Ordering::SeqCst),
        }))
    }

    async fn info(&self, _: Request<pb::InfoRequest>) -> Result<Response<pb::InfoResponse>, Status> {
        let sup = &self.daemon.supervisor;
        let life = sup.lifecycle();
        let cfg = sup.config();
        Ok(Response::new(pb::InfoResponse {
            version: env!("CARGO_PKG_VERSION").into(),
            instance_id: life.instance().to_string(),
            generation: life.generation(),
            resumed_at: life.resumes().into_iter().map(|r| prost_types::Timestamp::from(r.at)).collect(),
            pid1: std::process::id() == 1,
            subreaper: axe::reaper::Reaper::global().is_subreaper(),
            cgroup: sup.cgroups().map(|c| c.base().display().to_string()).unwrap_or_default(),
            root_dir: self.daemon.root.path().display().to_string(),
            default_retain_bytes: cfg.default_retain_bytes as u64,
            max_retain_bytes: cfg.max_retain_bytes as u64,
            output_budget_bytes: cfg.output_budget_bytes as u64,
            max_processes: cfg.max_processes as u32,
        }))
    }

    async fn configure(&self, req: Request<pb::ConfigureRequest>) -> Result<Response<pb::ConfigureResponse>, Status> {
        let req = req.into_inner();
        let life = self.daemon.supervisor.lifecycle();
        let mut correction = None;
        if let Some(t) = req.wall_time {
            let host = SystemTime::try_from(t).map_err(|_| Status::invalid_argument("wall_time is out of range"))?;
            correction = life.step_wall_clock(|| step_clock(host))?;
        }
        if !req.entropy.is_empty() {
            add_entropy(&req.entropy)?;
        }
        if req.resumed {
            life.resumed();
        }
        Ok(Response::new(pb::ConfigureResponse {
            clock_correction: correction.and_then(|(d, forward)| {
                let mut d = prost_types::Duration::try_from(d).ok()?;
                if !forward {
                    d.seconds = -d.seconds;
                    d.nanos = -d.nanos;
                }
                Some(d)
            }),
            generation: life.generation(),
        }))
    }

    async fn freeze(&self, req: Request<pb::FreezeRequest>) -> Result<Response<pb::FreezeResponse>, Status> {
        let req = req.into_inner();
        let timeout = req.timeout.and_then(|d| Duration::try_from(d).ok()).filter(|d| !d.is_zero());
        let sup = &self.daemon.supervisor;
        let total = sup.list().iter().filter(|p| matches!(p.status(), axe::Status::Running)).count() as u32;
        let changed =
            sup.set_frozen(req.frozen, timeout.unwrap_or(Duration::from_secs(5))).await.map_err(status)? as u32;
        Ok(Response::new(pb::FreezeResponse { changed, total }))
    }
}

/// Steps CLOCK_REALTIME to `host` if it is off by more than the tolerance.
/// Returns the size of the step and whether it went forward.
fn step_clock(host: SystemTime) -> Result<Option<(Duration, bool)>, Status> {
    let now = SystemTime::now();
    let (off, forward) = match host.duration_since(now) {
        Ok(d) => (d, true),
        Err(e) => (e.duration(), false),
    };
    if off <= CLOCK_TOLERANCE {
        return Ok(None);
    }
    let since =
        host.duration_since(SystemTime::UNIX_EPOCH).map_err(|_| Status::invalid_argument("wall_time precedes 1970"))?;
    let ts = libc::timespec { tv_sec: since.as_secs() as libc::time_t, tv_nsec: since.subsec_nanos() as libc::c_long };
    // SAFETY: clock_settime reads the provided timespec.
    if unsafe { libc::clock_settime(libc::CLOCK_REALTIME, &ts) } != 0 {
        let e = std::io::Error::last_os_error();
        return Err(match e.raw_os_error() {
            Some(libc::EPERM) => Status::permission_denied("setting the clock needs CAP_SYS_TIME"),
            _ => Status::internal(format!("clock_settime: {e}")),
        });
    }
    tracing::info!(step_ms = off.as_millis() as u64, "wall clock stepped by Configure");
    Ok(Some((off, forward)))
}

/// Credits `bytes` to the kernel entropy pool, so snapshot clones stop
/// sharing random state on kernels without VM generation ids.
fn add_entropy(bytes: &[u8]) -> Result<(), Status> {
    // struct rand_pool_info { int entropy_count; int buf_size; __u32 buf[]; }
    let mut info = Vec::with_capacity(8 + bytes.len());
    info.extend_from_slice(&((bytes.len() * 8) as i32).to_ne_bytes());
    info.extend_from_slice(&(bytes.len() as i32).to_ne_bytes());
    info.extend_from_slice(bytes);
    info.resize(info.len().next_multiple_of(4), 0);
    let random = std::fs::OpenOptions::new()
        .write(true)
        .open("/dev/random")
        .map_err(|e| Status::internal(format!("open /dev/random: {e}")))?;
    const RNDADDENTROPY: libc::c_ulong = 0x4008_5203;
    // SAFETY: the buffer is a well-formed rand_pool_info for this ioctl.
    let rc = unsafe { libc::ioctl(std::os::fd::AsRawFd::as_raw_fd(&random), RNDADDENTROPY as _, info.as_ptr()) };
    if rc != 0 {
        let e = std::io::Error::last_os_error();
        return Err(match e.raw_os_error() {
            Some(libc::EPERM) => Status::permission_denied("adding entropy needs CAP_SYS_ADMIN"),
            _ => Status::internal(format!("RNDADDENTROPY: {e}")),
        });
    }
    Ok(())
}
