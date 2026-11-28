//! `watcher.v1.FileWatcherService`.

use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use futures::Stream;
use axe::watch::{ChangeKind, Event, Watcher};
use axe_proto::watcher::v1 as pb;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tonic::{Request, Response, Status};

use crate::Daemon;
use crate::errors::status;
use crate::process_service::async_stream;

const BATCH_WINDOW: Duration = Duration::from_millis(250);

pub struct WatchSlots {
    slots: Arc<Semaphore>,
    limit: usize,
}

impl WatchSlots {
    pub fn new(limit: usize) -> Self {
        WatchSlots { slots: Arc::new(Semaphore::new(limit)), limit }
    }

    fn acquire(&self) -> Result<OwnedSemaphorePermit, Status> {
        Arc::clone(&self.slots)
            .try_acquire_owned()
            .map_err(|_| Status::resource_exhausted(format!("too many concurrent file watches (limit {})", self.limit)))
    }
}

pub struct WatcherService {
    daemon: Arc<Daemon>,
}

impl WatcherService {
    pub fn new(daemon: Arc<Daemon>) -> Self {
        WatcherService { daemon }
    }
}

fn to_wire(e: Event) -> pb::FileEvent {
    match e {
        Event::Change { kind, path } => pb::FileEvent {
            r#type: match kind {
                ChangeKind::Create => pb::FileEventType::Create,
                ChangeKind::Write => pb::FileEventType::Write,
                ChangeKind::Remove => pb::FileEventType::Remove,
                ChangeKind::Rename => pb::FileEventType::Rename,
                ChangeKind::Chmod => pb::FileEventType::Chmod,
            } as i32,
            path,
            error: String::new(),
        },
        Event::Error { message, .. } => {
            pb::FileEvent { r#type: pb::FileEventType::Error as i32, path: String::new(), error: message }
        }
    }
}

type WatchStream = Pin<Box<dyn Stream<Item = Result<pb::FileEvent, Status>> + Send>>;

#[tonic::async_trait]
impl pb::file_watcher_service_server::FileWatcherService for WatcherService {
    type WatchDirStream = WatchStream;

    async fn watch_dir(&self, req: Request<pb::WatchDirRequest>) -> Result<Response<WatchStream>, Status> {
        let req = req.into_inner();
        let root = Arc::clone(&self.daemon.root);
        let path = req.path.clone();
        let mut watcher = match Watcher::new(&root, &path, req.recursive) {
            Ok(w) => w,
            Err(axe::Error::NotFound(_)) => {
                return Err(Status::not_found(format!("watch path does not exist: {path}")));
            }
            Err(axe::Error::InvalidArgument(_)) => {
                return Err(Status::invalid_argument(format!("watch path is not a directory: {path}")));
            }
            Err(axe::Error::PermissionDenied(m)) => return Err(Status::permission_denied(format!("watch path: {m}"))),
            Err(e) => return Err(status(e)),
        };
        let permit = self.daemon.watches.acquire()?;
        let mut shutdown = self.daemon.shutdown.clone();
        let stream = async_stream(move |tx| async move {
            let _permit = permit;
            loop {
                let batch = tokio::select! {
                    b = tx.until(watcher.next_batch(BATCH_WINDOW)) => b?,
                    _ = shutdown.wait_for(|s| *s) => return Ok(()),
                };
                let batch = match batch {
                    Ok(b) => b,
                    Err(e) => {
                        tx.fail(Status::internal(format!("watch failed: {e}"))).await;
                        return Ok(());
                    }
                };
                if batch.is_empty() {
                    return Ok(());
                }
                for e in batch {
                    tx.send(to_wire(e)).await?;
                }
            }
        });
        Ok(Response::new(stream))
    }
}
