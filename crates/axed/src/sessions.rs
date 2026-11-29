//! `axe.v1.Sessions`: detached processes that clients attach to, replay,
//! and detach from without affecting the process.

use std::collections::BTreeMap;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use futures::Stream;
use axe::output::{Item, Stream as OutStream};
use axe::{Limits, Process, ProcessId, SpawnOptions, Status as ProcStatus, Stdio, WinSize};
use axe_proto::axe::v1 as pb;
use tonic::{Request, Response, Status};

use crate::Daemon;
use crate::errors::status;
use crate::process_service::{async_stream, command, lookup};

pub struct Sessions {
    daemon: Arc<Daemon>,
}

impl Sessions {
    pub fn new(daemon: Arc<Daemon>) -> Self {
        Sessions { daemon }
    }
}

fn timestamp(t: std::time::SystemTime) -> Option<prost_types::Timestamp> {
    Some(prost_types::Timestamp::from(t))
}

fn duration(d: Duration) -> Option<prost_types::Duration> {
    prost_types::Duration::try_from(d).ok()
}

pub fn describe(p: &Process, instance: &str) -> pb::Process {
    let window = p.output().window();
    let cmd = p.command();
    let mut out = pb::Process {
        process_id: p.id().0,
        pid: p.pid(),
        command: cmd.argv.clone(),
        labels: cmd.labels.iter().map(|(k, v)| (k.clone(), v.clone())).collect(),
        state: pb::State::Running as i32,
        pty: p.has_pty(),
        started_at: timestamp(p.started_at()),
        output_start: window.start,
        output_end: window.end,
        instance_id: instance.to_string(),
        ..pb::Process::default()
    };
    if let ProcStatus::Exited(exit) = p.status() {
        out.state = pb::State::Exited as i32;
        out.pid = 0;
        out.exited_at = timestamp(exit.at);
        out.exit = Some(pb::Exit {
            exit_code: exit.status.code(),
            signal: exit.status.signal(),
            timed_out: exit.timed_out,
            oom_killed: exit.oom_killed,
        });
        out.usage = Some(pb::Usage {
            user_cpu: duration(exit.usage.user_cpu),
            system_cpu: duration(exit.usage.system_cpu),
            peak_memory_bytes: exit.usage.peak_memory_bytes,
        });
    }
    out
}

fn limits(l: Option<pb::Limits>) -> Result<Limits, Status> {
    let Some(l) = l else { return Ok(Limits::default()) };
    let timeout = match l.timeout {
        None => None,
        Some(d) => Some(
            Duration::try_from(d)
                .ok()
                .filter(|d| !d.is_zero())
                .ok_or_else(|| Status::invalid_argument("timeout must be positive"))?,
        ),
    };
    let positive = |name: &str, v: Option<u64>| match v {
        Some(0) => Err(Status::invalid_argument(format!("{name} must be positive"))),
        v => Ok(v),
    };
    Ok(Limits {
        memory_bytes: positive("memory_bytes", l.memory_bytes)?,
        cpu_millis: positive("cpu_millis", l.cpu_millis.map(u64::from))?.map(|v| v as u32),
        max_tasks: positive("max_tasks", l.max_tasks.map(u64::from))?.map(|v| v as u32),
        open_files: positive("open_files", l.open_files)?,
        timeout,
    })
}

type AttachStream = Pin<Box<dyn Stream<Item = Result<pb::AttachEvent, Status>> + Send>>;

fn event(e: pb::attach_event::Event) -> pb::AttachEvent {
    pb::AttachEvent { event: Some(e) }
}

#[tonic::async_trait]
impl pb::sessions_server::Sessions for Sessions {
    type AttachStream = AttachStream;

    async fn spawn(&self, req: Request<pb::SpawnRequest>) -> Result<Response<pb::Process>, Status> {
        let req = req.into_inner();
        let mut cmd = command(&self.daemon, req.config.as_ref())?;
        cmd.stdio = match req.pty {
            Some(p) if p.cols > 0 && p.rows > 0 => {
                Stdio::Pty(Some(WinSize { cols: p.cols as u16, rows: p.rows as u16 }))
            }
            Some(_) => Stdio::Pty(None),
            None => Stdio::Pipes { stdin: req.stdin },
        };
        cmd.limits = limits(req.limits)?;
        cmd.labels = req.labels.into_iter().collect::<BTreeMap<_, _>>();
        let retain_bytes =
            usize::try_from(req.retain_bytes).map_err(|_| Status::invalid_argument("retain_bytes too large"))?;
        let (process, _) = self
            .daemon
            .supervisor
            .spawn(cmd, SpawnOptions { retain_bytes, keep: true, attach: None })
            .map_err(status)?;
        Ok(Response::new(describe(&process, self.daemon.supervisor.lifecycle().instance())))
    }

    async fn attach(&self, req: Request<pb::AttachRequest>) -> Result<Response<AttachStream>, Status> {
        let req = req.into_inner();
        let process = lookup(&self.daemon, req.process_id)?;
        let mut reader = process.reader(req.from_offset, !req.lossy);
        let instance = self.daemon.supervisor.lifecycle().instance().to_string();
        let stream = async_stream(move |tx| async move {
            tx.send(event(pb::attach_event::Event::Process(describe(&process, &instance)))).await?;
            loop {
                let item = if req.no_follow {
                    match reader.try_next() {
                        Some(item) => item,
                        None => break,
                    }
                } else {
                    match tx.until(reader.next()).await? {
                        Some(item) => item,
                        None => break,
                    }
                };
                let e = match item {
                    Item::Chunk(c) => pb::attach_event::Event::Output(pb::OutputEvent {
                        offset: c.offset,
                        stream: match c.stream {
                            OutStream::Stdout => pb::OutputStream::Stdout,
                            OutStream::Stderr => pb::OutputStream::Stderr,
                        } as i32,
                        data: c.data,
                    }),
                    Item::Gap { from, to } => {
                        pb::attach_event::Event::Gap(pb::GapEvent { from_offset: from, to_offset: to })
                    }
                };
                tx.send(event(e)).await?;
            }
            drop(reader);
            if req.no_follow && matches!(process.status(), ProcStatus::Running) {
                return Ok(());
            }
            tx.until(process.wait()).await?;
            tx.send(event(pb::attach_event::Event::Exit(describe(&process, &instance)))).await
        });
        Ok(Response::new(stream))
    }

    async fn list(&self, req: Request<pb::ListRequest>) -> Result<Response<pb::ListResponse>, Status> {
        let want = req.into_inner().labels;
        let processes = self
            .daemon
            .supervisor
            .list()
            .iter()
            .filter(|p| want.iter().all(|(k, v)| p.command().labels.get(k) == Some(v)))
            .map(|p| describe(p, self.daemon.supervisor.lifecycle().instance()))
            .collect();
        Ok(Response::new(pb::ListResponse { processes }))
    }

    async fn signal(&self, req: Request<pb::SignalRequest>) -> Result<Response<pb::SignalResponse>, Status> {
        let req = req.into_inner();
        let process = lookup(&self.daemon, req.process_id)?;
        if req.signal <= 0 {
            return Err(Status::invalid_argument("signal must be positive"));
        }
        process.signal(req.signal, req.leader_only).map_err(status)?;
        Ok(Response::new(pb::SignalResponse {}))
    }

    async fn remove(&self, req: Request<pb::RemoveRequest>) -> Result<Response<pb::RemoveResponse>, Status> {
        let req = req.into_inner();
        self.daemon.supervisor.remove(ProcessId(req.process_id), req.kill).await.map_err(status)?;
        Ok(Response::new(pb::RemoveResponse {}))
    }

    async fn info(&self, _: Request<pb::InfoRequest>) -> Result<Response<pb::InfoResponse>, Status> {
        let sup = &self.daemon.supervisor;
        Ok(Response::new(pb::InfoResponse {
            version: env!("CARGO_PKG_VERSION").into(),
            pid1: std::process::id() == 1,
            subreaper: axe::reaper::Reaper::global().is_subreaper(),
            cgroup: sup.cgroups().map(|c| c.base().display().to_string()).unwrap_or_default(),
            root_dir: self.daemon.root.path().display().to_string(),
            default_retain_bytes: sup.config().default_retain_bytes as u64,
            max_retain_bytes: sup.config().max_retain_bytes as u64,
            instance_id: sup.lifecycle().instance().to_string(),
            generation: sup.lifecycle().generation(),
            resumed_at: sup.lifecycle().resumes().into_iter().filter_map(|r| timestamp(r.at)).collect(),
        }))
    }
}
