//! Protocol-neutral helpers every API surface shares: resolving what to run,
//! tying a process to an RPC, collecting bounded output, and driving
//! response streams.

use std::path::PathBuf;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, Instant};

use axe::output::{Item, Reader, Stream as OutStream};
use axe::{Command, Exit, Process, SpawnOptions, Status as ProcStatus, Stdio, User, WinSize};
use bytes::Bytes;
use futures::Stream;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tonic::Status;

use crate::Daemon;
use crate::errors::status;

/// Bytes unary execution buffers per stream at most. The APIs promise
/// complete output, but an unbounded buffer would let one command exhaust
/// the daemon's memory.
pub const EXECUTE_HARD_LIMIT: u64 = 256 << 20;

/// Resolves a working directory inside the sandbox root, refusing an
/// absolute path outside it as the file APIs do.
pub fn strict_cwd(daemon: &Daemon, cwd: &str) -> Result<PathBuf, Status> {
    daemon.root.reject_outside(cwd).map_err(|e| Status::permission_denied(format!("cwd: {e}")))?;
    self::cwd(daemon, cwd)
}

/// Resolves a working directory inside the sandbox root. Empty means the
/// root itself, and an absolute path outside the root is taken relative to
/// it, as sandboxd does.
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

/// Pipes, or a terminal of `cols` x `rows` (the default size if either is 0).
pub fn stdio(terminal: Option<(u32, u32)>, stdin: bool) -> Stdio {
    match terminal {
        Some((cols, rows)) if cols > 0 && rows > 0 => Stdio::Pty(Some(WinSize::saturating(cols, rows))),
        Some(_) => Stdio::Pty(None),
        None => Stdio::Pipes { stdin },
    }
}

/// Bytes all concurrent unary executions may buffer together, sized from
/// the output budget. It is separate from the supervisor's retention
/// budget, which reserves whole retention windows up front, while captures
/// grow with actual output.
pub fn buffer_budget(output_budget_bytes: usize) -> Arc<Semaphore> {
    Arc::new(Semaphore::new(output_budget_bytes.min(Semaphore::MAX_PERMITS)))
}

/// Keeps a prefix of a stream and remembers whether anything was dropped.
/// Every byte kept holds a permit from the shared buffer budget until the
/// response carrying it is gone.
pub struct Capture {
    data: Vec<u8>,
    limit: usize,
    budget: Arc<Semaphore>,
    permit: Option<OwnedSemaphorePermit>,
    pub truncated: bool,
}

struct Buffered {
    data: Vec<u8>,
    _permit: Option<OwnedSemaphorePermit>,
}

impl AsRef<[u8]> for Buffered {
    fn as_ref(&self) -> &[u8] {
        &self.data
    }
}

impl Capture {
    /// A limit of 0, or one above `EXECUTE_HARD_LIMIT`, keeps the hard limit.
    fn new(limit: u64, budget: Arc<Semaphore>) -> Self {
        let limit = if limit == 0 { EXECUTE_HARD_LIMIT } else { limit.min(EXECUTE_HARD_LIMIT) };
        Capture { data: Vec::new(), limit: limit as usize, budget, permit: None, truncated: false }
    }

    /// Output past the limit, or past what the shared budget has left, is
    /// dropped. Dropping instead of waiting keeps concurrent executions from
    /// deadlocking on each other's buffers. Once anything is dropped nothing
    /// more is kept, so the capture is always a prefix of the stream.
    fn push(&mut self, chunk: &[u8]) {
        if self.truncated {
            return;
        }
        let room = (self.limit - self.data.len()).min(chunk.len()).min(self.budget.available_permits());
        let granted = u32::try_from(room)
            .ok()
            .filter(|n| *n > 0)
            .and_then(|n| Arc::clone(&self.budget).try_acquire_many_owned(n).ok());
        let kept = match granted {
            Some(p) => {
                match self.permit.as_mut() {
                    Some(held) => held.merge(p),
                    None => self.permit = Some(p),
                }
                room
            }
            None => 0,
        };
        if kept < chunk.len() {
            self.truncated = true;
        }
        self.data.extend_from_slice(&chunk[..kept]);
    }

    pub fn into_bytes(self) -> Bytes {
        Bytes::from_owner(Buffered { data: self.data, _permit: self.permit })
    }
}

/// Reads a process's whole output into two bounded captures.
async fn capture(daemon: &Daemon, mut reader: Reader, stdout_limit: u64, stderr_limit: u64) -> (Capture, Capture) {
    let mut out = Capture::new(stdout_limit, Arc::clone(&daemon.buffered));
    let mut err = Capture::new(stderr_limit, Arc::clone(&daemon.buffered));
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
    let (stdout, stderr) = capture(daemon, reader, stdout_limit, stderr_limit).await;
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

/// Sends `process`'s output from `reader`, then `exited` once it exits.
/// `emit` turns each item into a message, or skips it with `None`; whether
/// gaps appear at all is the reader's lossless setting.
///
/// With `follow`, waits for output until the log ends. Without it, sends
/// only what is buffered: a snapshot that ends without the exit message if
/// the process is still running.
pub async fn replay<T>(
    tx: &Sender<T>,
    process: &Process,
    mut reader: Reader,
    follow: bool,
    mut emit: impl FnMut(Item) -> Option<T>,
    exited: impl std::future::Future<Output = T>,
) -> Result<(), Gone> {
    loop {
        let item = if follow { tx.until(reader.next()).await? } else { reader.try_next() };
        let Some(item) = item else { break };
        if let Some(message) = emit(item) {
            tx.send(message).await?;
        }
    }
    drop(reader);
    if !follow && matches!(process.status(), ProcStatus::Running) {
        return Ok(());
    }
    tx.until(process.wait()).await?;
    tx.send(exited.await).await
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_capture_cut_short_by_the_budget_stays_a_prefix() {
        let mut c = Capture::new(0, Arc::new(Semaphore::new(10)));
        c.push(b"01234567");
        c.push(b"89abc");
        c.push(b"d");
        assert_eq!(c.data, b"0123456789");
        assert!(c.truncated);
    }
}
