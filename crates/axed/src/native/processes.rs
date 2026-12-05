//! `axe.v1.Processes`.

use std::collections::BTreeMap;
use std::num::NonZeroU16;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use axe::output::{Delivery, Item, Stream as OutStream};
use axe::{
    CaptureLimits, Command, ExitReason, IfRunning, Limits, Owned, Process, ProcessId, Ready, ReadyOutput, Replay,
    SignalTarget, SpawnOptions, Status as ProcStatus, UsageScope, WinSize,
};
use axe_proto::axe::v1 as pb;
use futures::StreamExt;
use tonic::{Code, Request, Response, Status, Streaming};

use crate::Daemon;
use crate::errors::{status, with_reason};
use crate::exec::{self, EventStream, async_stream};
use crate::native::{heartbeat_interval, with_heartbeats};

pub struct Processes {
    daemon: Arc<Daemon>,
}

impl Processes {
    pub fn new(daemon: Arc<Daemon>) -> Self {
        Processes { daemon }
    }

    fn lookup(&self, r: Option<&pb::ProcessRef>) -> Result<Arc<Process>, Status> {
        let sup = &self.daemon.supervisor;
        let instance = sup.lifecycle().instance();
        if let Some(r) = r.filter(|r| !r.instance_id.is_empty() && r.instance_id != instance) {
            return Err(with_reason(
                Code::NotFound,
                format!("process ids from instance {} are unknown to instance {instance}", r.instance_id),
                "INSTANCE_CHANGED",
            ));
        }
        match r.and_then(|r| r.r#ref.as_ref()) {
            Some(pb::process_ref::Ref::Id(id)) => id
                .parse::<ProcessId>()
                .ok()
                .and_then(|p| sup.get(p))
                .ok_or_else(|| Status::not_found(format!("process {id} not found"))),
            Some(pb::process_ref::Ref::Name(n)) => {
                sup.get_by_name(n).ok_or_else(|| Status::not_found(format!("no process named {n:?}")))
            }
            None => Err(Status::invalid_argument("process id or name is required")),
        }
    }

    async fn command(&self, spec: Option<pb::Spec>) -> Result<Command, Status> {
        let spec =
            spec.filter(|s| !s.command.is_empty()).ok_or_else(|| Status::invalid_argument("command is required"))?;
        let mut cmd = Command::new(spec.command, exec::cwd(&self.daemon.root, &spec.cwd)?);
        cmd.env = spec.env.into_iter().collect();
        cmd.limits = self.daemon.child_limits(limits(spec.limits)?).map_err(status)?;
        cmd.user = self.daemon.user(spec.user).await?;
        cmd.stdio = exec::stdio(spec.terminal.map(|t| (t.cols, t.rows)), spec.stdin);
        Ok(cmd)
    }

    async fn start_command(&self, req: pb::StartRequest) -> Result<(Command, SpawnOptions), Status> {
        let cmd = self.command(req.spec).await?;
        let retain_bytes =
            usize::try_from(req.retain_bytes).map_err(|_| Status::invalid_argument("retain_bytes too large"))?;
        let opts = SpawnOptions {
            retain_bytes,
            keep: true,
            attach: None,
            name: Some(req.name).filter(|n| !n.is_empty()),
            request_id: Some(req.request_id).filter(|r| !r.is_empty()),
            labels: req.labels.into_iter().collect::<BTreeMap<_, _>>(),
        };
        Ok((cmd, opts))
    }

    fn describe(&self, p: &Process) -> pb::Process {
        describe(p, self.daemon.supervisor.lifecycle().instance())
    }
}

fn limits(l: Option<pb::Limits>) -> Result<Limits, Status> {
    let Some(l) = l else { return Ok(Limits::default()) };
    let positive = |name: &str, v: Option<u64>| match v {
        Some(0) => Err(Status::invalid_argument(format!("{name} must be positive"))),
        v => Ok(v),
    };
    let timeout = l
        .timeout
        .map(|d| {
            Duration::try_from(d)
                .ok()
                .filter(|d| !d.is_zero())
                .ok_or_else(|| Status::invalid_argument("timeout must be positive"))
        })
        .transpose()?;
    Ok(Limits {
        memory_bytes: positive("memory_bytes", l.memory_bytes)?,
        cpu_millis: positive("cpu_millis", l.cpu_millis.map(u64::from))?.map(|v| v as u32),
        max_tasks: positive("max_tasks", l.max_tasks.map(u64::from))?.map(|v| v as u32),
        open_files: positive("open_files", l.open_files)?,
        timeout,
        ..Limits::default()
    })
}

fn ready(ready: pb::wait_request::Ready) -> Result<Ready, Status> {
    match ready {
        pb::wait_request::Ready::ReadyPort(port) => u16::try_from(port)
            .ok()
            .and_then(NonZeroU16::new)
            .map(Ready::Port)
            .ok_or_else(|| Status::invalid_argument(format!("ready_port {port} is not a TCP port"))),
        pb::wait_request::Ready::ReadyOutput(text) => ReadyOutput::new(text).map(Ready::Output).map_err(status),
    }
}

fn timestamp(t: SystemTime) -> Option<prost_types::Timestamp> {
    Some(prost_types::Timestamp::from(t))
}

fn duration(d: Duration) -> Option<prost_types::Duration> {
    prost_types::Duration::try_from(d).ok()
}

fn exit(e: &axe::Exit) -> pb::Exit {
    let reason = match e.reason {
        ExitReason::Exited => pb::ExitReason::Exited,
        ExitReason::Signaled => pb::ExitReason::Signaled,
        ExitReason::TimedOut => pb::ExitReason::TimedOut,
        ExitReason::OomKilled => pb::ExitReason::OomKilled,
        ExitReason::Killed => pb::ExitReason::Killed,
        ExitReason::OwnerGone => pb::ExitReason::OwnerGone,
        ExitReason::Shutdown => pb::ExitReason::Shutdown,
        ExitReason::Unknown => pb::ExitReason::Unknown,
        _ => pb::ExitReason::Unspecified,
    };
    pb::Exit { exit_code: e.status.code(), signal: e.status.signal(), reason: reason as i32 }
}

fn scope(tree: bool) -> i32 {
    (if tree { pb::UsageScope::Tree } else { pb::UsageScope::Leader }) as i32
}

fn describe(p: &Process, instance: &str) -> pb::Process {
    let window = p.output().window();
    let mut out = pb::Process {
        id: p.id().to_string(),
        name: p.name().unwrap_or_default().to_string(),
        pid: p.pid(),
        command: p.command().argv.clone(),
        labels: p.labels().iter().map(|(k, v)| (k.clone(), v.clone())).collect(),
        state: pb::State::Running as i32,
        terminal: p.has_pty(),
        started_at: timestamp(p.started_at()),
        output_start: window.start,
        output_end: window.end,
        instance_id: instance.to_string(),
        stdin_offset: p.stdin_offset(),
        ..pb::Process::default()
    };
    match p.status() {
        ProcStatus::Exited(e) => {
            out.state = pb::State::Exited as i32;
            out.pid = 0;
            out.exited_at = timestamp(e.at);
            out.exit = Some(exit(&e));
            out.usage = Some(pb::Usage {
                user_cpu: duration(e.usage.user_cpu),
                system_cpu: duration(e.usage.system_cpu),
                peak_memory_bytes: e.usage.peak_memory_bytes,
                scope: scope(p.has_cgroup()),
                ..pb::Usage::default()
            });
        }
        ProcStatus::Running => {
            out.usage = p.usage().map(|u| pb::Usage {
                user_cpu: duration(u.user_cpu),
                system_cpu: duration(u.system_cpu),
                peak_memory_bytes: u.peak_memory_bytes.unwrap_or(0),
                memory_bytes: u.memory_bytes,
                tasks: u32::try_from(u.tasks).unwrap_or(u32::MAX),
                scope: scope(u.scope == UsageScope::Tree),
            });
        }
    }
    out
}

fn event(e: pb::process_event::Event) -> pb::ProcessEvent {
    pb::ProcessEvent { event: Some(e) }
}

fn output_event(item: Item) -> pb::ProcessEvent {
    event(match item {
        Item::Chunk(c) => pb::process_event::Event::Output(pb::Output {
            offset: c.offset,
            stream: match c.stream {
                OutStream::Stdout => pb::OutputStream::Stdout,
                OutStream::Stderr => pb::OutputStream::Stderr,
            } as i32,
            data: c.data,
        }),
        Item::Gap { from, to } => pb::process_event::Event::Gap(pb::Gap { from_offset: from, to_offset: to }),
    })
}

/// Streams a process's events from `reader` until it exits.
fn follow(
    process: Arc<Process>,
    reader: axe::output::Reader,
    instance: String,
    replay: Replay,
    owner: Option<Owned>,
    heartbeat: Option<Duration>,
) -> EventStream<pb::ProcessEvent> {
    let events = async_stream(move |tx| async move {
        let _owner = owner;
        tx.send(event(pb::process_event::Event::Started(describe(&process, &instance)))).await?;
        let exited = |_| event(pb::process_event::Event::Exited(describe(&process, &instance)));
        exec::replay(&tx, process.events(reader, replay), |item| Some(output_event(item)), exited).await
    });
    with_heartbeats(events, heartbeat, || event(pb::process_event::Event::Heartbeat(pb::Heartbeat {})))
}

#[tonic::async_trait]
impl pb::processes_server::Processes for Processes {
    type RunStream = EventStream<pb::ProcessEvent>;
    type AttachStream = EventStream<pb::ProcessEvent>;

    async fn start(&self, req: Request<pb::StartRequest>) -> Result<Response<pb::Process>, Status> {
        let (cmd, opts) = self.start_command(req.into_inner()).await?;
        let (process, _) = self.daemon.supervisor.spawn(cmd, opts).map_err(status)?;
        Ok(Response::new(self.describe(&process)))
    }

    async fn run(&self, req: Request<pb::RunRequest>) -> Result<Response<Self::RunStream>, Status> {
        let req = req.into_inner();
        let heartbeat = heartbeat_interval(req.heartbeat_interval)?;
        let (cmd, opts) = self.start_command(req.start.unwrap_or_default()).await?;
        let opts = SpawnOptions { attach: Some(Delivery::Lossless), ..opts };
        let (process, reader) = self.daemon.supervisor.spawn(cmd, opts).map_err(status)?;
        let owner = (!req.detach).then(|| Owned::new(Arc::clone(&process)));
        let instance = self.daemon.supervisor.lifecycle().instance().to_string();
        #[allow(clippy::expect_used, reason = "an invariant of this function; a failure is a bug, not input")]
        Ok(Response::new(follow(process, reader.expect("attached"), instance, Replay::Follow, owner, heartbeat)))
    }

    async fn exec(&self, req: Request<pb::ExecRequest>) -> Result<Response<pb::ExecResponse>, Status> {
        let req = req.into_inner();
        let cmd = self.command(req.spec).await?;
        let limits = CaptureLimits { stdout_bytes: req.stdout_limit_bytes, stderr_bytes: req.stderr_limit_bytes };
        let sup = &self.daemon.supervisor;
        let r = if req.request_id.is_empty() {
            sup.capture(cmd, limits).await
        } else {
            let retain =
                usize::try_from(req.retain_bytes).map_err(|_| Status::invalid_argument("retain_bytes too large"))?;
            sup.capture_once(cmd, limits, req.request_id, retain).await
        }
        .map_err(status)?;
        Ok(Response::new(pb::ExecResponse {
            exit: Some(exit(&r.exit)),
            stdout_truncated: r.stdout.truncated,
            stderr_truncated: r.stderr.truncated,
            stdout: r.stdout.data,
            stderr: r.stderr.data,
            elapsed: duration(r.elapsed),
        }))
    }

    async fn attach(&self, req: Request<pb::AttachRequest>) -> Result<Response<Self::AttachStream>, Status> {
        let req = req.into_inner();
        let heartbeat = heartbeat_interval(req.heartbeat_interval)?;
        let process = self.lookup(req.process.as_ref())?;
        let delivery = if req.lossy { Delivery::Lossy } else { Delivery::Lossless };
        let reader = process.reader(req.from_offset, delivery).map_err(status)?;
        let instance = self.daemon.supervisor.lifecycle().instance().to_string();
        let replay = if req.no_follow { Replay::Snapshot } else { Replay::Follow };
        Ok(Response::new(follow(process, reader, instance, replay, None, heartbeat)))
    }

    async fn wait(&self, req: Request<pb::WaitRequest>) -> Result<Response<pb::Process>, Status> {
        let req = req.into_inner();
        let process = self.lookup(req.process.as_ref())?;
        match req.ready.map(ready).transpose()? {
            None => {
                process.wait().await;
            }
            // The client's deadline bounds the wait.
            Some(ready) => {
                process.wait_ready(&ready, Duration::MAX).await.map_err(status)?;
            }
        }
        Ok(Response::new(self.describe(&process)))
    }

    async fn get(&self, req: Request<pb::GetRequest>) -> Result<Response<pb::Process>, Status> {
        let process = self.lookup(req.into_inner().process.as_ref())?;
        Ok(Response::new(self.describe(&process)))
    }

    async fn list(&self, req: Request<pb::ListRequest>) -> Result<Response<pb::ListResponse>, Status> {
        let want = req.into_inner().labels;
        let processes = self
            .daemon
            .supervisor
            .list()
            .iter()
            .filter(|p| want.iter().all(|(k, v)| p.labels().get(k) == Some(v)))
            .map(|p| self.describe(p))
            .collect();
        Ok(Response::new(pb::ListResponse { processes }))
    }

    async fn write_input(
        &self,
        req: Request<pb::WriteInputRequest>,
    ) -> Result<Response<pb::WriteInputResponse>, Status> {
        let req = req.into_inner();
        let process = self.lookup(req.process.as_ref())?;
        let offset = write_input(&process, &req.data, req.offset, req.eof).await?;
        Ok(Response::new(pb::WriteInputResponse { offset }))
    }

    async fn stream_input(
        &self,
        req: Request<Streaming<pb::InputChunk>>,
    ) -> Result<Response<pb::WriteInputResponse>, Status> {
        let mut chunks = req.into_inner();
        let first = chunks.next().await.ok_or_else(|| Status::invalid_argument("empty input stream"))??;
        let process = self.lookup(first.process.as_ref())?;
        let mut offset = write_input(&process, &first.data, None, first.eof).await?;
        while let Some(chunk) = chunks.next().await {
            let chunk = chunk?;
            offset = write_input(&process, &chunk.data, None, chunk.eof).await?;
        }
        Ok(Response::new(pb::WriteInputResponse { offset }))
    }

    async fn signal(&self, req: Request<pb::SignalRequest>) -> Result<Response<pb::SignalResponse>, Status> {
        let req = req.into_inner();
        let process = self.lookup(req.process.as_ref())?;
        if req.signal <= 0 {
            return Err(Status::invalid_argument("signal must be positive"));
        }
        let target = if req.leader_only { SignalTarget::Leader } else { SignalTarget::Group };
        process.signal(req.signal, target).map_err(status)?;
        Ok(Response::new(pb::SignalResponse {}))
    }

    async fn resize(&self, req: Request<pb::ResizeRequest>) -> Result<Response<pb::ResizeResponse>, Status> {
        let req = req.into_inner();
        let process = self.lookup(req.process.as_ref())?;
        process.resize(WinSize::saturating(req.cols, req.rows)).map_err(status)?;
        Ok(Response::new(pb::ResizeResponse {}))
    }

    async fn remove(&self, req: Request<pb::RemoveRequest>) -> Result<Response<pb::RemoveResponse>, Status> {
        let req = req.into_inner();
        let process = self.lookup(req.process.as_ref())?;
        let if_running = if req.kill { IfRunning::Kill } else { IfRunning::Fail };
        self.daemon.supervisor.remove(process.id(), if_running).await.map_err(status)?;
        Ok(Response::new(pb::RemoveResponse {}))
    }
}

/// Writes stdin and optionally ends input. Both steps are idempotent, so a
/// retried write that names its offset neither repeats data nor ends input
/// twice.
async fn write_input(process: &Process, data: &[u8], offset: Option<u64>, eof: bool) -> Result<u64, Status> {
    let at = process.write_stdin(data, offset).await.map_err(status)?;
    if eof {
        process.end_input().await.map_err(status)?;
    }
    Ok(at)
}
