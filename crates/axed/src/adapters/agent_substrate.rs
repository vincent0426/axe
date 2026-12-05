//! Agent Substrate's guest API (`ateenv.v1alpha`, from agent-substrate/env),
//! a thin translation onto the engine so axed can serve as the guest
//! daemon inside Substrate actors.
//!
//! The protocol addresses stdout and stderr with separate offsets; the
//! engine's log records each chunk's position within its own stream, so
//! replay from any pair of offsets is exact while the bytes are retained.

use std::io::{Seek, SeekFrom};
use std::sync::Arc;

use axe::fs::{Opened, WriteMode};
use axe::output::{Delivery, Item, Stream as OutStream};
use axe::{Command, Limits, Process, ProcessId, Replay, SignalTarget, SpawnOptions, Status as ProcStatus, Stdio};
use axe_proto::ateenv::v1alpha as pb;
use futures::StreamExt;
use tonic::{Request, Response, Status, Streaming};

use crate::Daemon;
use crate::errors::status;
use crate::exec::{self, EventStream, async_stream};
use crate::fileio::{self, Sink};

const CHUNK: usize = 64 << 10;

pub struct ProcessService {
    daemon: Arc<Daemon>,
}

impl ProcessService {
    pub fn new(daemon: Arc<Daemon>) -> Self {
        ProcessService { daemon }
    }

    fn lookup(&self, id: &str) -> Result<Arc<Process>, Status> {
        if id.is_empty() {
            return Err(Status::invalid_argument("process_id is required"));
        }
        id.parse::<ProcessId>()
            .ok()
            .and_then(|p| self.daemon.supervisor.get(p))
            .ok_or_else(|| Status::not_found(format!("process {id} not found")))
    }
}

fn describe(p: &Process) -> pb::Process {
    let mut out = pb::Process {
        process_id: p.id().to_string(),
        command: p.command().argv.clone(),
        pid: p.pid(),
        state: pb::ProcessState::Running as i32,
        exit_code: 0,
        started_at: Some(prost_types::Timestamp::from(p.started_at())),
        finished_at: None,
    };
    if let ProcStatus::Exited(e) = p.status() {
        out.state = pb::ProcessState::Exited as i32;
        out.exit_code = e.status.code();
        out.finished_at = Some(prost_types::Timestamp::from(e.at));
    }
    out
}

fn output(o: pb::process_output::Output) -> pb::ProcessOutput {
    pb::ProcessOutput { output: Some(o) }
}

#[tonic::async_trait]
impl pb::process_service_server::ProcessService for ProcessService {
    type StreamProcessOutputStream = EventStream<pb::ProcessOutput>;

    async fn start_process(&self, req: Request<pb::StartProcessRequest>) -> Result<Response<pb::Process>, Status> {
        let req = req.into_inner();
        if req.command.is_empty() {
            return Err(Status::invalid_argument("command is required"));
        }
        let mut cmd = Command::new(req.command, exec::cwd(&self.daemon.root, &req.cwd)?);
        cmd.env = req.env.into_iter().collect();
        cmd.stdio = Stdio::Pipes { stdin: req.stdin };
        let timeout = req.timeout.map(|d| exec::duration(d, "timeout")).transpose()?.filter(|d| !d.is_zero());
        cmd.limits = self.daemon.child_limits(Limits { timeout, ..Limits::default() }).map_err(status)?;
        cmd.user = self.daemon.default_user.clone();
        let (process, _) = self
            .daemon
            .supervisor
            .spawn(cmd, SpawnOptions { keep: true, ..SpawnOptions::default() })
            .map_err(status)?;
        Ok(Response::new(describe(&process)))
    }

    async fn get_process(&self, req: Request<pb::GetProcessRequest>) -> Result<Response<pb::Process>, Status> {
        Ok(Response::new(describe(&*self.lookup(&req.into_inner().process_id)?)))
    }

    async fn stream_process_output(
        &self,
        req: Request<pb::StreamProcessOutputRequest>,
    ) -> Result<Response<Self::StreamProcessOutputStream>, Status> {
        let req = req.into_inner();
        let process = self.lookup(&req.process_id)?;
        let want = |s: OutStream| match s {
            OutStream::Stdout => req.stdout_offset.max(0) as u64,
            OutStream::Stderr => req.stderr_offset.max(0) as u64,
        };
        let (from_out, from_err) = (want(OutStream::Stdout), want(OutStream::Stderr));
        // A follower reads losslessly; a snapshot takes what is retained.
        let (delivery, replay) =
            if req.follow { (Delivery::Lossless, Replay::Follow) } else { (Delivery::Lossy, Replay::Snapshot) };
        let events = process.events(process.reader(None, delivery).map_err(status)?, replay);
        Ok(Response::new(async_stream(move |tx| async move {
            let emit = |item| {
                // This protocol has no gap notion: evicted bytes are simply
                // not delivered.
                let Item::Chunk(c) = item else { return None };
                let from = if c.stream == OutStream::Stdout { from_out } else { from_err };
                let skip = from.saturating_sub(c.stream_offset).min(c.data.len() as u64) as usize;
                let data = c.data.slice(skip..);
                if data.is_empty() {
                    return None;
                }
                Some(output(match c.stream {
                    OutStream::Stdout => pb::process_output::Output::Stdout(data),
                    OutStream::Stderr => pb::process_output::Output::Stderr(data),
                }))
            };
            let exited = |_| output(pb::process_output::Output::Exit(describe(&process)));
            exec::replay(&tx, events, emit, exited).await
        })))
    }

    async fn write_process_input(
        &self,
        req: Request<Streaming<pb::WriteProcessInputRequest>>,
    ) -> Result<Response<pb::WriteProcessInputResponse>, Status> {
        let mut msgs = req.into_inner();
        let first = msgs.next().await.ok_or_else(|| Status::invalid_argument("empty input stream"))??;
        let process = self.lookup(&first.process_id)?;
        let mut written = 0i64;
        let mut msg = Some(first);
        while let Some(m) = msg.take() {
            if !m.data.is_empty() {
                process.write_stdin(&m.data, None).await.map_err(status)?;
                written += m.data.len() as i64;
            }
            if m.close {
                process.end_input().await.map_err(status)?;
                break;
            }
            msg = msgs.next().await.transpose()?;
        }
        Ok(Response::new(pb::WriteProcessInputResponse { bytes_written: written }))
    }

    async fn signal_process(&self, req: Request<pb::SignalProcessRequest>) -> Result<Response<pb::Process>, Status> {
        let req = req.into_inner();
        let process = self.lookup(&req.process_id)?;
        if req.signal <= 0 {
            return Err(Status::invalid_argument("signal is required"));
        }
        // One snapshot decides and answers, so a reply never contradicts the
        // refusal. A process that exits after it is like a zombie: the engine
        // ignores the signal, as kill(2) does, and the call succeeds.
        let snapshot = describe(&process);
        if snapshot.state != pb::ProcessState::Running as i32 {
            return Err(Status::failed_precondition(format!("process {} has exited", req.process_id)));
        }
        process.signal(req.signal, SignalTarget::Group).map_err(status)?;
        Ok(Response::new(snapshot))
    }
}

pub struct FileSystemService {
    daemon: Arc<Daemon>,
}

impl FileSystemService {
    pub fn new(daemon: Arc<Daemon>) -> Self {
        FileSystemService { daemon }
    }
}

#[tonic::async_trait]
impl pb::file_system_service_server::FileSystemService for FileSystemService {
    type ReadFileStream = EventStream<pb::ReadFileResponse>;

    async fn read_file(&self, req: Request<pb::ReadFileRequest>) -> Result<Response<Self::ReadFileStream>, Status> {
        let req = req.into_inner();
        if req.path.is_empty() {
            return Err(Status::invalid_argument("path is required"));
        }
        let root = Arc::clone(&self.daemon.root);
        let opened = fileio::blocking(&root, move |root| -> axe::Result<Option<std::fs::File>> {
            match root.open(&req.path) {
                Ok(Opened::File(f, _)) => Ok(Some(f)),
                Ok(Opened::Directory(_)) => Err(axe::Error::FailedPrecondition("path is a directory".into())),
                // With a mode, a missing file is created empty and read as such.
                Err(axe::Error::NotFound(_)) if req.mode != 0 => {
                    root.create(&req.path, req.mode & 0o7777, WriteMode::CreateOnly)?.commit()?;
                    Ok(None)
                }
                Err(e) => Err(e),
            }
        })
        .await
        .map_err(status)?;
        let Some(file) = opened else {
            return Ok(Response::new(async_stream(|_| async { Ok(()) })));
        };
        let chunks = fileio::read_at(Arc::new(file), 0, u64::MAX, CHUNK)
            .map(|r| r.map(|chunk| pb::ReadFileResponse { chunk }).map_err(|e| Status::internal(format!("read: {e}"))));
        Ok(Response::new(Box::pin(chunks)))
    }

    async fn write_file(
        &self,
        req: Request<Streaming<pb::WriteFileRequest>>,
    ) -> Result<Response<pb::WriteFileResponse>, Status> {
        let mut msgs = req.into_inner();
        let first = msgs.next().await.ok_or_else(|| Status::invalid_argument("empty write stream"))??;
        if first.path.is_empty() {
            return Err(Status::invalid_argument("path is required"));
        }
        if first.seek_offset < 0 {
            return Err(Status::invalid_argument("seek_offset must not be negative"));
        }
        let mode = fileio::mode_or(first.mode, 0o644);
        let (path, offset) = (first.path.clone(), first.seek_offset as u64);
        let root = Arc::clone(&self.daemon.root);
        // Offset zero replaces the file: written to an unnamed file and
        // linked into place when the stream ends, so readers never see it
        // half written. A positive offset edits the existing file in place.
        let sink = fileio::blocking(&root, move |root| -> axe::Result<Sink> {
            if offset == 0 {
                return Ok(Sink::Replace(root.create(&path, mode, WriteMode::Replace)?));
            }
            let mut f = root.open_write(&path, mode)?;
            f.seek(SeekFrom::Start(offset)).map_err(|e| axe::Error::io("seek", e))?;
            Ok(Sink::InPlace(f))
        })
        .await
        .map_err(status)?;
        let data = futures::stream::once(async { Ok(first.chunk) }).chain(msgs.map(|m| m.map(|m| m.chunk)));
        let (sink, written) = sink.write_all(data, "write", status).await?;
        sink.finish().await.map_err(status)?;
        Ok(Response::new(pb::WriteFileResponse { bytes_written: written as i64 }))
    }
}
