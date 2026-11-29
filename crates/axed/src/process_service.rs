//! `process.v1.ProcessService`, the Agent Sandbox process API.
//!
//! Semantics follow sandboxd: a `Start` stream owns its process, and the
//! process tree is killed if the client goes away before it exits. Process
//! ids are shared with `axe.v1.Sessions`, so `WriteStdin`, `SendSignal`
//! and `ResizeTTY` also reach detached processes.

use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures::Stream;
use axe::output::{Item, Stream as OutStream};
use axe::{Command, Limits, Process, ProcessId, SpawnOptions, Status as ProcStatus, Stdio, WinSize};
use axe_proto::process::v1 as pb;
use tonic::{Request, Response, Status};

use crate::Daemon;
use crate::errors::status;

/// Bytes Execute buffers per stream when no limit is configured: the API
/// promises complete output, but an unbounded buffer would let one command
/// exhaust the daemon's memory.
const EXECUTE_HARD_LIMIT: u64 = 256 << 20;

#[derive(Debug, Clone, Default)]
pub struct ExecutionPolicy {
    pub default_time_limit: Option<Duration>,
    pub max_time_limit: Option<Duration>,
    pub default_stdout: u64,
    pub max_stdout: u64,
    pub default_stderr: u64,
    pub max_stderr: u64,
}

#[derive(Debug, Clone, Copy)]
struct ExecLimits {
    time: Option<Duration>,
    stdout: u64,
    stderr: u64,
}

impl ExecutionPolicy {
    pub fn validate(&self) -> Result<(), String> {
        if let (Some(d), Some(m)) = (self.default_time_limit, self.max_time_limit)
            && d > m
        {
            return Err("default execution time limit exceeds its maximum".into());
        }
        for (name, d, m) in
            [("stdout", self.default_stdout, self.max_stdout), ("stderr", self.default_stderr, self.max_stderr)]
        {
            if m > 0 && d > m {
                return Err(format!("default {name} byte limit exceeds its maximum"));
            }
        }
        Ok(())
    }

    fn resolve(&self, req: Option<&pb::ExecuteWithLimitsRequest>) -> Result<ExecLimits, Status> {
        let requested = match req.and_then(|r| r.time_limit.as_ref()) {
            None => None,
            Some(d) => {
                let d = Duration::try_from(*d)
                    .ok()
                    .filter(|d| !d.is_zero())
                    .ok_or_else(|| Status::invalid_argument("time_limit must be positive"))?;
                Some(d)
            }
        };
        if let (Some(r), Some(m)) = (requested, self.max_time_limit)
            && r > m
        {
            return Err(Status::invalid_argument("time_limit exceeds deployment maximum"));
        }
        let time = requested.or(self.default_time_limit).or(self.max_time_limit);
        let bytes = |name: &str, requested: Option<u64>, def: u64, max: u64| -> Result<u64, Status> {
            match requested {
                Some(0) => Err(Status::invalid_argument(format!("{name} must be positive"))),
                Some(r) if max > 0 && r > max => {
                    Err(Status::invalid_argument(format!("{name} exceeds deployment maximum")))
                }
                Some(r) => Ok(r),
                None if def != 0 => Ok(def),
                None => Ok(max),
            }
        };
        Ok(ExecLimits {
            time,
            stdout: bytes(
                "stdout_limit_bytes",
                req.and_then(|r| r.stdout_limit_bytes),
                self.default_stdout,
                self.max_stdout,
            )?,
            stderr: bytes(
                "stderr_limit_bytes",
                req.and_then(|r| r.stderr_limit_bytes),
                self.default_stderr,
                self.max_stderr,
            )?,
        })
    }
}

pub struct ProcessService {
    daemon: Arc<Daemon>,
}

impl ProcessService {
    pub fn new(daemon: Arc<Daemon>) -> Self {
        ProcessService { daemon }
    }
}

/// Builds an engine command from the wire config, confining the working
/// directory to the sandbox root.
pub fn command(daemon: &Daemon, config: Option<&pb::ProcessConfig>) -> Result<Command, Status> {
    let config =
        config.filter(|c| !c.command.is_empty()).ok_or_else(|| Status::invalid_argument("command is required"))?;
    let cwd = match config.cwd.as_deref().filter(|c| !c.is_empty()) {
        Some(cwd) => daemon.root.dir_path(cwd).map_err(|e| match e {
            axe::Error::PermissionDenied(m) => Status::permission_denied(format!("cwd: {m}")),
            axe::Error::NotFound(_) => Status::not_found(format!("cwd: path does not exist: {cwd}")),
            axe::Error::InvalidArgument(_) | axe::Error::Conflict(_) => {
                Status::invalid_argument(format!("cwd is not a directory: {cwd}"))
            }
            e => status(e),
        })?,
        None => daemon.root.path().to_path_buf(),
    };
    let mut cmd = Command::new(config.command.iter().cloned(), cwd);
    cmd.env = config.env_vars.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
    Ok(cmd)
}

pub fn lookup(daemon: &Daemon, id: i32) -> Result<Arc<Process>, Status> {
    daemon.supervisor.get(ProcessId(id)).ok_or_else(|| Status::not_found(format!("process {id} not found")))
}

/// Kills the process tree when dropped before the process finished. Ties a
/// process's lifetime to the RPC that owns it.
struct KillOnDrop(Arc<Process>);

impl Drop for KillOnDrop {
    fn drop(&mut self) {
        if matches!(self.0.status(), ProcStatus::Running) {
            self.0.kill_tree();
        }
    }
}

type StartStream = Pin<Box<dyn Stream<Item = Result<pb::StartResponse, Status>> + Send>>;

fn event(e: pb::start_response::Event) -> pb::StartResponse {
    pb::StartResponse { event: Some(e) }
}

#[tonic::async_trait]
impl pb::process_service_server::ProcessService for ProcessService {
    type StartStream = StartStream;

    async fn start(&self, req: Request<pb::StartRequest>) -> Result<Response<StartStream>, Status> {
        let req = req.into_inner();
        let mut cmd = command(&self.daemon, req.config.as_ref())?;
        cmd.stdio = match req.pty {
            Some(p) if p.cols > 0 && p.rows > 0 => {
                Stdio::Pty(Some(WinSize { cols: p.cols as u16, rows: p.rows as u16 }))
            }
            Some(_) => Stdio::Pty(None),
            None => Stdio::Pipes { stdin: true },
        };
        let (process, reader) = self
            .daemon
            .supervisor
            .spawn(cmd, SpawnOptions { attach: Some(true), ..SpawnOptions::default() })
            .map_err(status)?;
        let mut reader = reader.expect("attached spawn returns a reader");
        let guard = KillOnDrop(Arc::clone(&process));
        let stream = async_stream(move |tx| async move {
            let _guard = guard;
            tx.send(event(pb::start_response::Event::Init(pb::InitEvent { process_id: process.id().0 }))).await?;
            while let Some(item) = tx.until(reader.next()).await? {
                let Item::Chunk(c) = item else { continue };
                let e = match c.stream {
                    OutStream::Stdout => pb::start_response::Event::Stdout(c.data),
                    OutStream::Stderr => pb::start_response::Event::Stderr(c.data),
                };
                tx.send(event(e)).await?;
            }
            let exit = tx.until(process.wait()).await?;
            tx.send(event(pb::start_response::Event::Exit(pb::ExitEvent { exit_code: exit.status.code() }))).await
        });
        Ok(Response::new(stream))
    }

    async fn execute(&self, req: Request<pb::ExecuteRequest>) -> Result<Response<pb::ExecuteResponse>, Status> {
        let limits = self.daemon.policy.resolve(None)?;
        let r = self.run(req.into_inner().config, limits).await?;
        if r.termination_reason == pb::ExecuteTerminationReason::TimeLimitExceeded as i32 {
            return Err(Status::resource_exhausted(
                "Execute exceeded its execution time limit; ExecuteWithLimits reports structured outcomes",
            ));
        }
        if r.stdout_truncated || r.stderr_truncated {
            return Err(Status::resource_exhausted(
                "Execute output was truncated by deployment policy; ExecuteWithLimits reports retained output",
            ));
        }
        Ok(Response::new(pb::ExecuteResponse { exit_code: r.exit_code, stdout: r.stdout, stderr: r.stderr }))
    }

    async fn execute_with_limits(
        &self,
        req: Request<pb::ExecuteWithLimitsRequest>,
    ) -> Result<Response<pb::ExecuteWithLimitsResponse>, Status> {
        let req = req.into_inner();
        let limits = self.daemon.policy.resolve(Some(&req))?;
        Ok(Response::new(self.run(req.config, limits).await?))
    }

    async fn write_stdin(
        &self,
        req: Request<pb::WriteStdinRequest>,
    ) -> Result<Response<pb::WriteStdinResponse>, Status> {
        let req = req.into_inner();
        let process = lookup(&self.daemon, req.process_id)?;
        match req.payload {
            Some(pb::write_stdin_request::Payload::Eof(())) => process.close_stdin().await.map_err(status)?,
            Some(pb::write_stdin_request::Payload::Input(data)) if !data.is_empty() => {
                process.write_stdin(&data, None).await.map(drop).map_err(status)?
            }
            _ => {}
        }
        Ok(Response::new(pb::WriteStdinResponse {}))
    }

    async fn send_signal(
        &self,
        req: Request<pb::SendSignalRequest>,
    ) -> Result<Response<pb::SendSignalResponse>, Status> {
        let req = req.into_inner();
        let process = lookup(&self.daemon, req.process_id)?;
        let signal = match pb::Signal::try_from(req.signal) {
            Ok(pb::Signal::Sigint) => libc::SIGINT,
            Ok(pb::Signal::Sigterm) => libc::SIGTERM,
            Ok(pb::Signal::Sigkill) => libc::SIGKILL,
            _ => return Err(Status::invalid_argument(format!("unsupported or unspecified signal: {}", req.signal))),
        };
        process.signal(signal, false).map_err(status)?;
        Ok(Response::new(pb::SendSignalResponse {}))
    }

    async fn resize_tty(&self, req: Request<pb::ResizeTtyRequest>) -> Result<Response<pb::ResizeTtyResponse>, Status> {
        let req = req.into_inner();
        let process = lookup(&self.daemon, req.process_id)?;
        process
            .resize(WinSize { cols: req.cols as u16, rows: req.rows as u16 })
            .map_err(|e| Status::failed_precondition(format!("failed to resize TTY: {e}")))?;
        Ok(Response::new(pb::ResizeTtyResponse {}))
    }
}

impl ProcessService {
    async fn run(
        &self,
        config: Option<pb::ProcessConfig>,
        limits: ExecLimits,
    ) -> Result<pb::ExecuteWithLimitsResponse, Status> {
        let mut cmd = command(&self.daemon, config.as_ref())?;
        cmd.limits = Limits { timeout: limits.time, ..Limits::default() };
        let started = Instant::now();
        let (process, reader) = self
            .daemon
            .supervisor
            .spawn(cmd, SpawnOptions { attach: Some(true), ..SpawnOptions::default() })
            .map_err(status)?;
        let _guard = KillOnDrop(Arc::clone(&process));
        let mut reader = reader.expect("attached spawn returns a reader");
        let cap = |limit: u64| if limit == 0 { EXECUTE_HARD_LIMIT } else { limit } as usize;
        let mut out = Capture::new(cap(limits.stdout));
        let mut err = Capture::new(cap(limits.stderr));
        while let Some(item) = reader.next().await {
            if let Item::Chunk(c) = item {
                match c.stream {
                    OutStream::Stdout => out.push(&c.data),
                    OutStream::Stderr => err.push(&c.data),
                }
            }
        }
        let exit = process.wait().await;
        let reason = if exit.timed_out {
            pb::ExecuteTerminationReason::TimeLimitExceeded
        } else {
            pb::ExecuteTerminationReason::Exited
        };
        Ok(pb::ExecuteWithLimitsResponse {
            exit_code: exit.status.code(),
            stdout: out.data.into(),
            stderr: err.data.into(),
            termination_reason: reason as i32,
            elapsed_duration: prost_types::Duration::try_from(started.elapsed()).ok(),
            stdout_truncated: out.truncated,
            stderr_truncated: err.truncated,
        })
    }
}

/// Keeps a prefix of a stream and remembers whether anything was dropped.
struct Capture {
    data: Vec<u8>,
    limit: usize,
    truncated: bool,
}

impl Capture {
    fn new(limit: usize) -> Self {
        Capture { data: Vec::new(), limit, truncated: false }
    }

    fn push(&mut self, chunk: &[u8]) {
        let room = self.limit - self.data.len();
        if chunk.len() > room {
            self.truncated = true;
        }
        self.data.extend_from_slice(&chunk[..chunk.len().min(room)]);
    }
}

/// A response stream driven by an async producer, with backpressure: the
/// producer waits until the transport takes each message. The producer stops
/// when the client goes away.
pub fn async_stream<T, F, Fut>(produce: F) -> Pin<Box<dyn Stream<Item = Result<T, Status>> + Send>>
where
    T: Send + 'static,
    F: FnOnce(Sender<T>) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = Result<(), Gone>> + Send + 'static,
{
    let (tx, rx) = tokio::sync::mpsc::channel(1);
    tokio::spawn(async move {
        let _ = produce(Sender(tx)).await;
    });
    Box::pin(tokio_stream::wrappers::ReceiverStream::new(rx))
}

/// The client hung up.
pub struct Gone;

pub struct Sender<T>(tokio::sync::mpsc::Sender<Result<T, Status>>);

impl<T> Sender<T> {
    pub async fn send(&self, item: T) -> Result<(), Gone> {
        self.0.send(Ok(item)).await.map_err(|_| Gone)
    }

    pub async fn fail(&self, status: Status) {
        let _ = self.0.send(Err(status)).await;
    }

    /// Runs `fut` unless the client hangs up first.
    pub async fn until<F: std::future::Future>(&self, fut: F) -> Result<F::Output, Gone> {
        tokio::select! {
            biased;
            v = fut => Ok(v),
            () = self.0.closed() => Err(Gone),
        }
    }
}
