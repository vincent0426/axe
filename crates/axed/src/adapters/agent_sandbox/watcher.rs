//! `watcher.v1.FileWatcherService`.

use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use axe::watch::{ChangeKind, Event, Watcher};
use axe_proto::watcher::v1 as pb;
use futures::Stream;
use tonic::{Request, Response, Status};

use crate::Daemon;
use crate::errors::status;
use crate::fileio;
use crate::watching;

const BATCH_WINDOW: Duration = Duration::from_millis(250);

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
        let path = req.path.clone();
        let (p, recursive) = (path.clone(), req.recursive);
        let watcher = match fileio::blocking(&self.daemon.root, move |r| Watcher::new(r, &p, recursive)).await {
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
        let slot = self.daemon.watches.acquire()?;
        let stream = watching::stream(watcher, BATCH_WINDOW, slot, self.daemon.shutdown.clone(), None, to_wire);
        Ok(Response::new(stream))
    }
}
