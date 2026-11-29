//! `axe.v1.Processes`.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};

use futures::StreamExt;
use axe::output::{Item, Stream as OutStream};
use axe::{Command, Limits, Process, SpawnOptions, Status as ProcStatus, Stdio, WinSize};
use axe_proto::axe::v1 as pb;
use tonic::{Request, Response, Status, Streaming};

use crate::Daemon;
use crate::errors::status;
use crate::exec::{self, EXECUTE_HARD_LIMIT, EventStream, KillOnDrop, async_stream};

pub struct Processes {
    daemon: Arc<Daemon>,
}

impl Processes {
    pub fn new(daemon: Arc<Daemon>) -> Self {
        Processes { daemon }
    }

    fn lookup(&self, r: Option<&pb::ProcessRef>) -> Result<Arc<Process>, Status> {
        let sup = &self.daemon.supervisor;
        match r.and_then(|r| r.r#ref.as_ref()) {
            Some(pb::process_ref::Ref::Id(id)) => {
                sup.get_by_handle(id).ok_or_else(|| Status::not_found(format!("process {id} not found")))
            }
            Some(pb::process_ref::Ref::Name(n)) => {
                sup.get_by_name(n).ok_or_else(|| Status::not_found(format!("no running process named {n:?}")))
            }
            None => Err(Status::invalid_argument("process id or name is required")),
        }
    }

    fn command(&self, spec: Option<pb::Spec>) -> Result<Command, Status> {
        let spec =
            spec.filter(|s| !s.command.is_empty()).ok_or_else(|| Status::invalid_argument("command is required"))?;
        let mut cmd = Command::new(spec.command, exec::cwd(&self.daemon, &spec.cwd)?);
        cmd.env = spec.env.into_iter().collect();
        cmd.user = exec::user(&spec.user)?;
        cmd.limits = limits(spec.limits)?;
        cmd.stdio = match spec.terminal {
            Some(t) if t.cols > 0 && t.rows > 0 => {
                Stdio::Pty(Some(WinSize { cols: t.cols as u16, rows: t.rows as u16 }))
            }
            Some(_) => Stdio::Pty(None),
            None => Stdio::Pipes { stdin: spec.stdin },
        };
        Ok(cmd)
    }

    fn start_command(&self, req: pb::StartRequest) -> Result<(Command, usize), Status> {
        let mut cmd = self.command(req.spec)?;
        cmd.labels = req.labels.into_iter().collect::<BTreeMap<_, _>>();
        cmd.name = Some(req.name).filter(|n| !n.is_empty());
        cmd.request_id = Some(req.request_id).filter(|r| !r.is_empty());
        let retain =
            usize::try_from(req.retain_bytes).map_err(|_| Status::invalid_argument("retain_bytes too large"))?;
        Ok((cmd, retain))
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
    })
}

fn timestamp(t: SystemTime) -> Option<prost_types::Timestamp> {
    Some(prost_types::Timestamp::from(t))
}

fn duration(d: Duration) -> Option<prost_types::Duration> {
    prost_types::Duration::try_from(d).ok()
}

fn exit(e: &axe::Exit) -> pb::Exit {
    pb::Exit { exit_code: e.status.code(), signal: e.status.signal(), timed_out: e.timed_out, oom_killed: e.oom_killed }
}

pub fn describe(p: &Process, instance: &str) -> pb::Process {
    let window = p.output().window();
    let cmd = p.command();
    let mut out = pb::Process {
        id: p.handle().to_string(),
        name: cmd.name.clone().unwrap_or_default(),
        pid: p.pid(),
        command: cmd.argv.clone(),
        labels: cmd.labels.iter().map(|(k, v)| (k.clone(), v.clone())).collect(),
        state: pb::State::Running as i32,
        terminal: p.has_pty(),
        started_at: timestamp(p.started_at()),
        output_start: window.start,
        output_end: window.end,
        instance_id: instance.to_string(),
        ..pb::Process::default()
    };
    if let ProcStatus::Exited(e) = p.status() {
        out.state = pb::State::Exited as i32;
        out.pid = 0;
        out.exited_at = timestamp(e.at);
        out.exit = Some(exit(&e));
        out.usage = Some(pb::Usage {
            user_cpu: duration(e.usage.user_cpu),
            system_cpu: duration(e.usage.system_cpu),
            peak_memory_bytes: e.usage.peak_memory_bytes,
        });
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

/// Streams a process's events from `reader` until it exits. The stdin
/// offset is filled in on the way out, since it can only be read async.
fn follow(
    process: Arc<Process>,
    mut reader: axe::output::Reader,
    instance: String,
    follow: bool,
    owner: Option<KillOnDrop>,
) -> EventStream<pb::ProcessEvent> {
    async_stream(move |tx| async move {
        let _owner = owner;
        let mut started = describe(&process, &instance);
        started.stdin_offset = process.stdin_offset().await;
        tx.send(event(pb::process_event::Event::Started(started))).await?;
        loop {
            let item = if follow { tx.until(reader.next()).await? } else { reader.try_next() };
            match item {
                Some(item) => tx.send(output_event(item)).await?,
                None => break,
            }
        }
        drop(reader);
        if !follow && matches!(process.status(), ProcStatus::Running) {
            return Ok(());
        }
        tx.until(process.wait()).await?;
        let mut exited = describe(&process, &instance);
        exited.stdin_offset = process.stdin_offset().await;
        tx.send(event(pb::process_event::Event::Exited(exited))).await
    })
}

#[tonic::async_trait]
impl pb::processes_server::Processes for Processes {
    type RunStream = EventStream<pb::ProcessEvent>;
    type AttachStream = EventStream<pb::ProcessEvent>;

    async fn start(&self, req: Request<pb::StartRequest>) -> Result<Response<pb::Process>, Status> {
        let (cmd, retain_bytes) = self.start_command(req.into_inner())?;
        let (process, _) = self
            .daemon
            .supervisor
            .spawn(cmd, SpawnOptions { retain_bytes, keep: true, attach: None })
            .map_err(status)?;
        let mut p = self.describe(&process);
        p.stdin_offset = process.stdin_offset().await;
        Ok(Response::new(p))
    }

    async fn run(&self, req: Request<pb::RunRequest>) -> Result<Response<Self::RunStream>, Status> {
        let req = req.into_inner();
        let (cmd, retain_bytes) = self.start_command(req.start.unwrap_or_default())?;
        let (process, reader) = self
            .daemon
            .supervisor
            .spawn(cmd, SpawnOptions { retain_bytes, keep: true, attach: Some(true) })
            .map_err(status)?;
        let owner = (!req.detach).then(|| KillOnDrop(Arc::clone(&process)));
        let instance = self.daemon.supervisor.lifecycle().instance().to_string();
        Ok(Response::new(follow(process, reader.expect("attached"), instance, true, owner)))
    }

    async fn exec(&self, req: Request<pb::ExecRequest>) -> Result<Response<pb::ExecResponse>, Status> {
        let req = req.into_inner();
        let cmd = self.command(req.spec)?;
        let started = Instant::now();
        let (process, reader) = self
            .daemon
            .supervisor
            .spawn(cmd, SpawnOptions { attach: Some(true), ..SpawnOptions::default() })
            .map_err(status)?;
        let _owner = KillOnDrop(Arc::clone(&process));
        let cap = |n: u64| if n == 0 || n > EXECUTE_HARD_LIMIT { EXECUTE_HARD_LIMIT } else { n } as usize;
        let (out, err) =
            exec::capture(reader.expect("attached"), cap(req.stdout_limit_bytes), cap(req.stderr_limit_bytes)).await;
        let e = process.wait().await;
        Ok(Response::new(pb::ExecResponse {
            exit: Some(exit(&e)),
            stdout: out.data.into(),
            stderr: err.data.into(),
            stdout_truncated: out.truncated,
            stderr_truncated: err.truncated,
            elapsed: duration(started.elapsed()),
        }))
    }

    async fn attach(&self, req: Request<pb::AttachRequest>) -> Result<Response<Self::AttachStream>, Status> {
        let req = req.into_inner();
        let process = self.lookup(req.process.as_ref())?;
        let reader = process.reader(req.from_offset, !req.lossy);
        let instance = self.daemon.supervisor.lifecycle().instance().to_string();
        Ok(Response::new(follow(process, reader, instance, !req.no_follow, None)))
    }

    async fn wait(&self, req: Request<pb::ProcessRef>) -> Result<Response<pb::Process>, Status> {
        let process = self.lookup(Some(&req.into_inner()))?;
        process.wait().await;
        let mut p = self.describe(&process);
        p.stdin_offset = process.stdin_offset().await;
        Ok(Response::new(p))
    }

    async fn get(&self, req: Request<pb::ProcessRef>) -> Result<Response<pb::Process>, Status> {
        let process = self.lookup(Some(&req.into_inner()))?;
        let mut p = self.describe(&process);
        p.stdin_offset = process.stdin_offset().await;
        Ok(Response::new(p))
    }

    async fn list(&self, req: Request<pb::ListRequest>) -> Result<Response<pb::ListResponse>, Status> {
        let want = req.into_inner().labels;
        let mut processes = Vec::new();
        for p in self.daemon.supervisor.list() {
            if want.iter().all(|(k, v)| p.command().labels.get(k) == Some(v)) {
                let mut d = self.describe(&p);
                d.stdin_offset = p.stdin_offset().await;
                processes.push(d);
            }
        }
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
        process.signal(req.signal, req.leader_only).map_err(status)?;
        Ok(Response::new(pb::SignalResponse {}))
    }

    async fn resize(&self, req: Request<pb::ResizeRequest>) -> Result<Response<pb::ResizeResponse>, Status> {
        let req = req.into_inner();
        let process = self.lookup(req.process.as_ref())?;
        process.resize(WinSize { cols: req.cols as u16, rows: req.rows as u16 }).map_err(status)?;
        Ok(Response::new(pb::ResizeResponse {}))
    }

    async fn remove(&self, req: Request<pb::RemoveRequest>) -> Result<Response<pb::RemoveResponse>, Status> {
        let req = req.into_inner();
        let process = self.lookup(req.process.as_ref())?;
        self.daemon.supervisor.remove(process.id(), req.kill).await.map_err(status)?;
        Ok(Response::new(pb::RemoveResponse {}))
    }
}

/// Writes stdin and optionally ends it. A terminal has no stdin to close, so
/// end-of-file there is the terminal's EOF character.
async fn write_input(process: &Process, data: &[u8], offset: Option<u64>, eof: bool) -> Result<u64, Status> {
    let mut at = process.write_stdin(data, offset).await.map_err(status)?;
    if eof {
        if process.has_pty() {
            at = process.write_stdin(b"\x04", None).await.map_err(status)?;
        } else {
            process.close_stdin().await.map_err(status)?;
        }
    }
    Ok(at)
}
