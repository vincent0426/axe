//! Agent Substrate's guest API (`ateenv.v1alpha`, from agent-substrate/env),
//! a thin translation onto the engine so axed can serve as the guest
//! daemon inside Substrate actors.
//!
//! The protocol addresses stdout and stderr with separate offsets; the
//! engine's log records each chunk's position within its own stream, so
//! replay from any pair of offsets is exact while the bytes are retained.

use std::io::{Read, Seek, SeekFrom, Write};
use std::sync::Arc;
use std::time::Duration;

use axe::fs::{Opened, WriteMode};
use axe::output::{Item, Stream as OutStream};
use axe::{Command, Limits, Process, SpawnOptions, Status as ProcStatus, Stdio};
use axe_proto::ateenv::v1alpha as pb;
use futures::StreamExt;
use tonic::{Request, Response, Status, Streaming};

use crate::Daemon;
use crate::errors::status;
use crate::exec::{self, EventStream, async_stream};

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
        self.daemon.supervisor.get_by_handle(id).ok_or_else(|| Status::not_found(format!("process {id} not found")))
    }
}

fn describe(p: &Process) -> pb::Process {
    let mut out = pb::Process {
        process_id: p.handle().to_string(),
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
        let mut cmd = Command::new(req.command, exec::cwd(&self.daemon, &req.cwd)?);
        cmd.env = req.env.into_iter().collect();
        cmd.stdio = Stdio::Pipes { stdin: req.stdin };
        let timeout = req.timeout.and_then(|d| Duration::try_from(d).ok()).filter(|d| !d.is_zero());
        cmd.limits = Limits { timeout, ..Limits::default() };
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
        let mut reader = process.reader(None, req.follow);
        let follow = req.follow;
        Ok(Response::new(async_stream(move |tx| async move {
            loop {
                let item = if follow { tx.until(reader.next()).await? } else { reader.try_next() };
                let Some(item) = item else { break };
                // This protocol has no gap notion: evicted bytes are simply
                // not delivered.
                let Item::Chunk(c) = item else { continue };
                let from = if c.stream == OutStream::Stdout { from_out } else { from_err };
                let skip = from.saturating_sub(c.stream_offset).min(c.data.len() as u64) as usize;
                let data = c.data.slice(skip..);
                if data.is_empty() {
                    continue;
                }
                let o = match c.stream {
                    OutStream::Stdout => pb::process_output::Output::Stdout(data),
                    OutStream::Stderr => pb::process_output::Output::Stderr(data),
                };
                tx.send(output(o)).await?;
            }
            drop(reader);
            if !follow && matches!(process.status(), ProcStatus::Running) {
                return Ok(());
            }
            tx.until(process.wait()).await?;
            tx.send(output(pb::process_output::Output::Exit(describe(&process)))).await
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
                process.close_stdin().await.map_err(status)?;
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
        if !matches!(process.status(), ProcStatus::Running) {
            return Err(Status::failed_precondition(format!("process {} has exited", req.process_id)));
        }
        process.signal(req.signal, false).map_err(status)?;
        Ok(Response::new(describe(&process)))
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
        self.daemon.root.reject_outside(&req.path).map_err(status)?;
        let root = Arc::clone(&self.daemon.root);
        let opened = tokio::task::spawn_blocking(move || -> axe::Result<Option<std::fs::File>> {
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
        .map_err(|e| Status::internal(e.to_string()))?
        .map_err(status)?;
        let Some(mut file) = opened else {
            return Ok(Response::new(async_stream(|_| async { Ok(()) })));
        };
        Ok(Response::new(async_stream(move |tx| async move {
            loop {
                let read = tokio::task::spawn_blocking(move || {
                    let mut buf = vec![0u8; CHUNK];
                    let n = file.read(&mut buf)?;
                    buf.truncate(n);
                    Ok::<_, std::io::Error>((file, buf))
                })
                .await;
                let (f, buf) = match read {
                    Ok(Ok(r)) => r,
                    Ok(Err(e)) => {
                        tx.fail(Status::internal(format!("read: {e}"))).await;
                        return Ok(());
                    }
                    Err(e) => {
                        tx.fail(Status::internal(e.to_string())).await;
                        return Ok(());
                    }
                };
                if buf.is_empty() {
                    return Ok(());
                }
                file = f;
                tx.send(pb::ReadFileResponse { chunk: buf.into() }).await?;
            }
        })))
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
        self.daemon.root.reject_outside(&first.path).map_err(status)?;
        let mode = if first.mode == 0 { 0o644 } else { first.mode & 0o7777 };
        let (path, offset) = (first.path.clone(), first.seek_offset as u64);
        let root = Arc::clone(&self.daemon.root);
        // Offset zero replaces the file: written to an unnamed file and
        // linked into place when the stream ends, so readers never see it
        // half written. A positive offset edits the existing file in place.
        let mut sink = tokio::task::spawn_blocking(move || -> axe::Result<Sink> {
            if offset == 0 {
                return Ok(Sink::Replace(root.create(&path, mode, WriteMode::Replace)?));
            }
            let mut f = root.open_write(&path, mode)?;
            f.seek(SeekFrom::Start(offset)).map_err(|e| axe::Error::io("seek", e))?;
            Ok(Sink::InPlace(f))
        })
        .await
        .map_err(|e| Status::internal(e.to_string()))?
        .map_err(status)?;
        let mut written = 0i64;
        let mut chunk = first.chunk;
        loop {
            if !chunk.is_empty() {
                let data = chunk.clone();
                sink = tokio::task::spawn_blocking(move || {
                    sink.file().write_all(&data).map(|()| sink).map_err(|e| axe::Error::io("write", e))
                })
                .await
                .map_err(|e| Status::internal(e.to_string()))?
                .map_err(status)?;
                written += chunk.len() as i64;
            }
            match msgs.next().await.transpose()? {
                Some(m) => chunk = m.chunk,
                None => break,
            }
        }
        tokio::task::spawn_blocking(move || sink.finish())
            .await
            .map_err(|e| Status::internal(e.to_string()))?
            .map_err(status)?;
        Ok(Response::new(pb::WriteFileResponse { bytes_written: written }))
    }
}

enum Sink {
    Replace(axe::fs::PendingWrite),
    InPlace(std::fs::File),
}

impl Sink {
    fn file(&mut self) -> &mut std::fs::File {
        match self {
            Sink::Replace(p) => p.file(),
            Sink::InPlace(f) => f,
        }
    }

    fn finish(self) -> axe::Result<()> {
        match self {
            Sink::Replace(p) => p.commit(),
            Sink::InPlace(_) => Ok(()),
        }
    }
}
