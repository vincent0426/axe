//! Protocol-neutral helpers every API surface shares: resolving what to run,
//! tying a process to an RPC, collecting bounded output, and driving
//! response streams.

use std::path::PathBuf;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, Instant};

use axe::output::{Item, Reader, Stream as OutStream};
use axe::{Command, Exit, Process, SpawnOptions, Status as ProcStatus, User};
use bytes::Bytes;
use futures::Stream;
use tonic::Status;

use crate::Daemon;
use crate::errors::status;

/// Bytes unary execution buffers per stream at most. The APIs promise
/// complete output, but an unbounded buffer would let one command exhaust
/// the daemon's memory.
pub const EXECUTE_HARD_LIMIT: u64 = 256 << 20;

/// Resolves a working directory inside the sandbox root. Empty means the
/// root itself.
pub fn cwd(daemon: &Daemon, cwd: &str) -> Result<PathBuf, Status> {
    if cwd.is_empty() {
        return Ok(daemon.root.path().to_path_buf());
    }
    daemon.root.dir_path(cwd).map_err(|e| match e {
        axe::Error::PermissionDenied(m) => Status::permission_denied(format!("cwd: {m}")),
        axe::Error::NotFound(_) => Status::not_found(format!("cwd: path does not exist: {cwd}")),
        axe::Error::InvalidArgument(_) | axe::Error::Conflict(_) => {
            Status::invalid_argument(format!("cwd is not a directory: {cwd}"))
        }
        e => status(e),
    })
}

/// Resolves "name", "uid" or "uid:gid" against /etc/passwd.
pub fn user(spec: &str) -> Result<Option<User>, Status> {
    if spec.is_empty() {
        return Ok(None);
    }
    let numeric = |s: &str| s.parse::<u32>().ok();
    if let Some((u, g)) = spec.split_once(':') {
        return match (numeric(u), numeric(g)) {
            (Some(uid), Some(gid)) => Ok(Some(User { uid, gid })),
            _ => Err(Status::invalid_argument(format!("user {spec:?} must be a name, uid, or uid:gid"))),
        };
    }
    let passwd = std::fs::read_to_string("/etc/passwd").unwrap_or_default();
    let entry = passwd
        .lines()
        .map(|l| l.split(':').collect::<Vec<_>>())
        .find(|f| f.len() >= 4 && (f[0] == spec || numeric(spec).is_some_and(|uid| f[2].parse() == Ok(uid))));
    match (entry, numeric(spec)) {
        (Some(f), _) => match (numeric(f[2]), numeric(f[3])) {
            (Some(uid), Some(gid)) => Ok(Some(User { uid, gid })),
            _ => Err(Status::internal(format!("malformed /etc/passwd entry for {spec:?}"))),
        },
        (None, Some(uid)) => Ok(Some(User { uid, gid: uid })),
        (None, None) => Err(Status::not_found(format!("no such user {spec:?}"))),
    }
}

/// Kills the process tree when dropped before the process finished, tying
/// a process's lifetime to the RPC that owns it.
pub struct KillOnDrop(pub Arc<Process>);

impl Drop for KillOnDrop {
    fn drop(&mut self) {
        if matches!(self.0.status(), ProcStatus::Running) {
            self.0.kill_tree();
        }
    }
}

/// Keeps a prefix of a stream and remembers whether anything was dropped.
pub struct Capture {
    data: Vec<u8>,
    limit: usize,
    pub truncated: bool,
}

impl Capture {
    /// A limit of 0, or one above `EXECUTE_HARD_LIMIT`, keeps the hard limit.
    fn new(limit: u64) -> Self {
        let limit = if limit == 0 { EXECUTE_HARD_LIMIT } else { limit.min(EXECUTE_HARD_LIMIT) };
        Capture { data: Vec::new(), limit: limit as usize, truncated: false }
    }

    fn push(&mut self, chunk: &[u8]) {
        let room = self.limit - self.data.len();
        if chunk.len() > room {
            self.truncated = true;
        }
        self.data.extend_from_slice(&chunk[..chunk.len().min(room)]);
    }

    pub fn into_bytes(self) -> Bytes {
        self.data.into()
    }
}

/// Reads a process's whole output into two bounded captures.
async fn capture(mut reader: Reader, stdout_limit: u64, stderr_limit: u64) -> (Capture, Capture) {
    let mut out = Capture::new(stdout_limit);
    let mut err = Capture::new(stderr_limit);
    while let Some(item) = reader.next().await {
        if let Item::Chunk(c) = item {
            match c.stream {
                OutStream::Stdout => out.push(&c.data),
                OutStream::Stderr => err.push(&c.data),
            }
        }
    }
    (out, err)
}

/// The outcome of a unary execution.
pub struct Executed {
    pub exit: Exit,
    pub stdout: Capture,
    pub stderr: Capture,
    pub elapsed: Duration,
}

/// Runs `cmd` to completion on behalf of one RPC and collects its output,
/// killing the tree if the RPC goes away first.
pub async fn execute(daemon: &Daemon, cmd: Command, stdout_limit: u64, stderr_limit: u64) -> Result<Executed, Status> {
    let started = Instant::now();
    let (process, reader) =
        daemon.supervisor.spawn(cmd, SpawnOptions { attach: Some(true), ..SpawnOptions::default() }).map_err(status)?;
    let _owner = KillOnDrop(Arc::clone(&process));
    let reader = reader.expect("attached spawn returns a reader");
    let (stdout, stderr) = capture(reader, stdout_limit, stderr_limit).await;
    let exit = process.wait().await;
    Ok(Executed { exit, stdout, stderr, elapsed: started.elapsed() })
}

pub type EventStream<T> = Pin<Box<dyn Stream<Item = Result<T, Status>> + Send>>;

/// A response stream driven by an async producer, with backpressure: the
/// producer waits until the transport takes each message, and stops when
/// the client goes away.
pub fn async_stream<T, F, Fut>(produce: F) -> EventStream<T>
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
