//! Protocol-neutral helpers every API surface shares: resolving what to run
//! and driving response streams.

use std::pin::Pin;

use axe::fs::Root;
use axe::output::Item;
use axe::{Event, Events, Exit, Stdio, User, WinSize, WorkDir};
use futures::Stream;
use tonic::Status;

use crate::errors::status;

/// Resolves a working directory inside `root`, whose mode decides what an
/// absolute path outside it means. Empty means the root itself.
pub fn cwd(root: &Root, cwd: &str) -> Result<WorkDir, Status> {
    let request = if cwd.is_empty() { "." } else { cwd };
    root.dir(request).map_err(|e| match e {
        axe::Error::PermissionDenied(m) => Status::permission_denied(format!("cwd: {m}")),
        axe::Error::NotFound(_) => Status::not_found(format!("cwd: path does not exist: {cwd}")),
        axe::Error::InvalidArgument(_) | axe::Error::Conflict(_) => {
            Status::invalid_argument(format!("cwd is not a directory: {cwd}"))
        }
        e => status(e),
    })
}

/// A wire duration, refusing negative ones, which no API gives a meaning.
pub fn duration(d: prost_types::Duration, name: &str) -> Result<std::time::Duration, Status> {
    std::time::Duration::try_from(d).map_err(|_| Status::invalid_argument(format!("{name} must not be negative")))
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

/// Pipes, or a terminal of `cols` x `rows` (the default size if either is 0).
pub fn stdio(terminal: Option<(u32, u32)>, stdin: bool) -> Stdio {
    match terminal {
        Some((cols, rows)) if cols > 0 && rows > 0 => Stdio::Pty(Some(WinSize::saturating(cols, rows))),
        Some(_) => Stdio::Pty(None),
        None => Stdio::Pipes { stdin },
    }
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

/// Sends `events`: each output item through `emit`, which may skip it with
/// `None`, then the exit through `exited`. A snapshot of a running process
/// ends without the exit message.
pub async fn replay<T, F>(
    tx: &Sender<T>,
    mut events: Events,
    mut emit: impl FnMut(Item) -> Option<T>,
    exited: impl FnOnce(Exit) -> F,
) -> Result<(), Gone>
where
    F: std::future::Future<Output = T>,
{
    while let Some(event) = tx.until(events.next()).await? {
        match event {
            Event::Output(item) => {
                if let Some(message) = emit(item) {
                    tx.send(message).await?;
                }
            }
            Event::Exited(exit) => return tx.send(exited(exit).await).await,
        }
    }
    Ok(())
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
