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
        let wall_time = req
            .wall_time
            .map(|t| {
                SystemTime::try_from(t)
                    .ok()
                    .filter(|t| *t >= SystemTime::UNIX_EPOCH)
                    .ok_or_else(|| Status::invalid_argument("wall_time is out of range"))
            })
            .transpose()?;
        let correction = match wall_time {
            Some(host) => life.set_wall_clock(host, CLOCK_TOLERANCE).map_err(status)?,
            None => None,
        };
        // The kernel pool already has its own entropy; what the host adds
        // is a bonus that needs CAP_SYS_ADMIN, so it never fails the request.
        let entropy_added = !req.entropy.is_empty()
            && axe::lifecycle::add_entropy(&req.entropy)
                .inspect_err(|e| tracing::warn!(error = %e, "could not add the host's entropy"))
                .is_ok();
        if req.resumed {
            life.resumed();
        }
        Ok(Response::new(pb::ConfigureResponse {
            clock_correction: correction.and_then(|step| {
                let mut d = prost_types::Duration::try_from(step.by).ok()?;
                if !step.forward {
                    d.seconds = -d.seconds;
                    d.nanos = -d.nanos;
                }
                Some(d)
            }),
            generation: life.generation(),
            entropy_added,
        }))
    }

    async fn freeze(&self, req: Request<pb::FreezeRequest>) -> Result<Response<pb::FreezeResponse>, Status> {
        let req = req.into_inner();
        let timeout = req.timeout.map(|d| crate::exec::duration(d, "timeout")).transpose()?.unwrap_or_default();
        let timeout = if timeout.is_zero() { Duration::from_secs(5) } else { timeout };
        let sup = &self.daemon.supervisor;
        let total = sup.list().iter().filter(|p| matches!(p.status(), axe::Status::Running)).count() as u32;
        let changed = sup.set_frozen(req.frozen, timeout).await.map_err(status)? as u32;
        Ok(Response::new(pb::FreezeResponse { changed, total }))
    }
}
