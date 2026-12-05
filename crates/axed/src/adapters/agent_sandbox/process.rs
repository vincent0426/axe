//! `process.v1.ProcessService`, the Agent Sandbox process API.
//!
//! A thin translation onto the engine. Semantics follow sandboxd: a `Start`
//! stream owns its process, and the process tree is killed if the client
//! goes away before it exits. This protocol carries small integer process
//! ids, which the adapter assigns and maps to the engine's.

use std::collections::HashMap;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axe::output::{Delivery, Item, Stream as OutStream};
use axe::{
    CaptureLimits, Command, ExitReason, Leftovers, Limits, Owned, Process, ProcessId, Replay, SignalTarget,
    SpawnOptions, WinSize,
};
use axe_proto::process::v1 as pb;
use futures::Stream;
use tonic::{Request, Response, Status};

use crate::Daemon;
use crate::errors::status;
use crate::exec::{self, async_stream};

/// The integer ids this protocol addresses processes by. Each process
/// started through `Start` gets the next unused number, which then names it
/// for as long as the engine tracks it.
#[derive(Debug, Default)]
pub struct Numbers(Mutex<NumberTable>);

#[derive(Debug, Default)]
struct NumberTable {
    last: i32,
    ids: HashMap<i32, ProcessId>,
    /// Table size that triggers the next sweep for forgotten processes.
    sweep_at: usize,
}

/// The table is swept no more often than every this many numbers.
const MIN_SWEEP: usize = 64;

impl Numbers {
    /// Numbers `id`. Numbers of processes the engine no longer tracks
    /// (`is_live` false) are swept out once the table doubles since the last
    /// sweep, so it stays within twice the engine's table and each number
    /// costs O(1) amortized.
    pub fn assign(&self, id: ProcessId, is_live: impl Fn(ProcessId) -> bool) -> i32 {
        let mut t = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if t.ids.len() >= t.sweep_at {
            t.ids.retain(|_, id| is_live(*id));
            t.sweep_at = (2 * t.ids.len()).max(MIN_SWEEP);
        }
        loop {
            t.last = t.last.checked_add(1).unwrap_or(1);
            let n = t.last;
            if let std::collections::hash_map::Entry::Vacant(slot) = t.ids.entry(n) {
                slot.insert(id);
                return n;
            }
        }
    }

    pub fn get(&self, number: i32) -> Option<ProcessId> {
        self.0.lock().unwrap_or_else(|e| e.into_inner()).ids.get(&number).copied()
    }
}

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
        let requested = req.and_then(|r| r.time_limit).map(time_limit).transpose()?;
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

/// A requested `time_limit`, refused as sandboxd refuses it: a duration the
/// protobuf spec calls invalid, or one that is not positive or does not fit
/// in a Go `time.Duration` (an int64 of nanoseconds).
fn time_limit(d: prost_types::Duration) -> Result<Duration, Status> {
    const MAX_SECONDS: i64 = 315_576_000_000;
    let valid = d.seconds.abs() <= MAX_SECONDS
        && d.nanos.abs() < 1_000_000_000
        && !(d.seconds < 0 && d.nanos > 0 || d.seconds > 0 && d.nanos < 0);
    if !valid {
        return Err(Status::invalid_argument(format!(
            "invalid time_limit: duration (seconds:{} nanos:{}) is not a valid protobuf duration",
            d.seconds, d.nanos
        )));
    }
    let nanos = i128::from(d.seconds) * 1_000_000_000 + i128::from(d.nanos);
    match u64::try_from(nanos) {
        Ok(n) if n > 0 && nanos <= i128::from(i64::MAX) => Ok(Duration::from_nanos(n)),
        _ => Err(Status::invalid_argument("time_limit must be positive and fit in a Go duration")),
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
fn command(daemon: &Daemon, config: Option<&pb::ProcessConfig>, timeout: Option<Duration>) -> Result<Command, Status> {
    let config =
        config.filter(|c| !c.command.is_empty()).ok_or_else(|| Status::invalid_argument("command is required"))?;
    let cwd = exec::cwd(&daemon.agent_sandbox.root, config.cwd.as_deref().unwrap_or(""))?;
    let mut cmd = Command::new(config.command.iter().cloned(), cwd);
    cmd.env = config.env_vars.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
    cmd.limits = daemon.child_limits(Limits { timeout, ..Limits::default() }).map_err(status)?;
    cmd.user = daemon.default_user.clone();
    // sandboxd leaves background jobs running once the command exits.
    cmd.leftovers = Leftovers::Leave;
    Ok(cmd)
}

pub fn lookup(daemon: &Daemon, id: i32) -> Result<Arc<Process>, Status> {
    daemon
        .agent_sandbox
        .processes
        .get(id)
        .and_then(|p| daemon.supervisor.get(p))
        .ok_or_else(|| Status::not_found(format!("process {id} not found")))
}

type StartStream = Pin<Box<dyn Stream<Item = Result<pb::StartResponse, Status>> + Send>>;

fn event(e: pb::start_response::Event) -> pb::StartResponse {
    pb::StartResponse { event: Some(e) }
}

#[tonic::async_trait]
impl pb::process_service_server::ProcessService for ProcessService {
    type StartStream = StartStream;

    #[allow(clippy::expect_used, reason = "an attached spawn always returns a reader")]
    async fn start(&self, req: Request<pb::StartRequest>) -> Result<Response<StartStream>, Status> {
        let req = req.into_inner();
        let mut cmd = command(&self.daemon, req.config.as_ref(), None)?;
        cmd.stdio = exec::stdio(req.pty.map(|p| (p.cols, p.rows)), true);
        let (process, reader) = self
            .daemon
            .supervisor
            .spawn(cmd, SpawnOptions { attach: Some(Delivery::Lossless), ..SpawnOptions::default() })
            .map_err(status)?;
        let supervisor = &self.daemon.supervisor;
        let process_id = self.daemon.agent_sandbox.processes.assign(process.id(), |id| supervisor.get(id).is_some());
        let events = process.events(reader.expect("attached spawn returns a reader"), Replay::Follow);
        let owner = Owned::new(process);
        let stream = async_stream(move |tx| async move {
            let _owner = owner;
            tx.send(event(pb::start_response::Event::Init(pb::InitEvent { process_id }))).await?;
            let emit = |item| {
                let Item::Chunk(c) = item else { return None };
                Some(event(match c.stream {
                    OutStream::Stdout => pb::start_response::Event::Stdout(c.data),
                    OutStream::Stderr => pb::start_response::Event::Stderr(c.data),
                }))
            };
            let exited = |exit: axe::Exit| {
                event(pb::start_response::Event::Exit(pb::ExitEvent { exit_code: exit.status.code() }))
            };
            exec::replay(&tx, events, emit, exited).await
        });
        Ok(Response::new(stream))
    }

    async fn execute(&self, req: Request<pb::ExecuteRequest>) -> Result<Response<pb::ExecuteResponse>, Status> {
        let limits = self.daemon.agent_sandbox.policy.resolve(None)?;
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
        let limits = self.daemon.agent_sandbox.policy.resolve(Some(&req))?;
        Ok(Response::new(self.run(req.config, limits).await?))
    }

    async fn write_stdin(
        &self,
        req: Request<pb::WriteStdinRequest>,
    ) -> Result<Response<pb::WriteStdinResponse>, Status> {
        let req = req.into_inner();
        let process = lookup(&self.daemon, req.process_id)?;
        match req.payload {
            // sandboxd refuses to end a terminal's input, and its clients
            // and conformance suite expect that.
            Some(pb::write_stdin_request::Payload::Eof(())) if process.has_pty() => {
                return Err(Status::failed_precondition(format!(
                    "process {} has a PTY; write 0x04 (Ctrl-D) at the start of a line to end input, or use SendSignal",
                    req.process_id
                )));
            }
            Some(pb::write_stdin_request::Payload::Eof(())) => process.end_input().await.map_err(status)?,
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
        process.signal(signal, SignalTarget::Group).map_err(status)?;
        Ok(Response::new(pb::SendSignalResponse {}))
    }

    async fn resize_tty(&self, req: Request<pb::ResizeTtyRequest>) -> Result<Response<pb::ResizeTtyResponse>, Status> {
        let req = req.into_inner();
        let process = lookup(&self.daemon, req.process_id)?;
        process
            .resize(WinSize::saturating(req.cols, req.rows))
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
        let cmd = command(&self.daemon, config.as_ref(), limits.time)?;
        let capture = CaptureLimits { stdout_bytes: limits.stdout, stderr_bytes: limits.stderr };
        let r = self.daemon.supervisor.capture(cmd, capture).await.map_err(status)?;
        let reason = if r.exit.reason == ExitReason::TimedOut {
            pb::ExecuteTerminationReason::TimeLimitExceeded
        } else {
            pb::ExecuteTerminationReason::Exited
        };
        Ok(pb::ExecuteWithLimitsResponse {
            exit_code: r.exit.status.code(),
            termination_reason: reason as i32,
            elapsed_duration: prost_types::Duration::try_from(r.elapsed).ok(),
            stdout_truncated: r.stdout.truncated,
            stderr_truncated: r.stderr.truncated,
            stdout: r.stdout.data,
            stderr: r.stderr.data,
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    fn id(n: u32) -> ProcessId {
        format!("{n:032x}").parse().unwrap()
    }

    /// Numbering one more process must not look at every live one.
    #[test]
    fn numbering_costs_constant_amortized_time() {
        let numbers = Numbers::default();
        let checks = AtomicUsize::new(0);
        const N: u32 = 10_000;
        for n in 0..N {
            numbers.assign(id(n), |_| checks.fetch_add(1, Ordering::Relaxed) < usize::MAX);
        }
        let checks = checks.into_inner();
        assert!(checks <= 2 * N as usize, "{checks} liveness checks for {N} numbers");
        assert_eq!(numbers.get(1), Some(id(0)));
    }

    /// sandboxd refuses these instead of normalizing or saturating them.
    #[test]
    fn time_limits_are_refused_as_sandboxd_refuses_them() {
        let d = |seconds, nanos| prost_types::Duration { seconds, nanos };
        for bad in [d(1, -1), d(-1, 1), d(0, 1_000_000_000), d(9_300_000_000, 0), d(-1, 0), d(0, 0)] {
            let err = time_limit(bad).unwrap_err();
            assert_eq!(err.code(), tonic::Code::InvalidArgument, "{bad:?}");
        }
        assert_eq!(time_limit(d(1, 500)).unwrap(), Duration::new(1, 500));
        assert_eq!(time_limit(d(9_223_372_036, 854_775_807)).unwrap(), Duration::from_nanos(i64::MAX as u64));
    }

    #[test]
    fn forgotten_processes_lose_their_numbers() {
        let numbers = Numbers::default();
        for n in 0..1000 {
            numbers.assign(id(n), |_| false);
        }
        let len = numbers.0.lock().unwrap().ids.len();
        assert!(len <= MIN_SWEEP, "{len} numbers kept for forgotten processes");
        assert_eq!(numbers.get(1), None);
    }
}
