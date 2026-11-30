//! `watcher.v1.FileWatcherService`.

use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use axe::watch::{ChangeKind, Event};
use axe_proto::watcher::v1 as pb;
use futures::Stream;
use tonic::{Request, Response, Status};

use crate::Daemon;
use crate::errors::{is_not_a_directory, status};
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
        let (watcher, slot) = self
            .daemon
            .watches
            .open(&self.daemon.agent_sandbox.root, req.path, req.recursive, |e| match e {
                axe::Error::NotFound(_) => Status::not_found(format!("watch path does not exist: {path}")),
                e if is_not_a_directory(&e) => {
                    Status::invalid_argument(format!("watch path is not a directory: {path}"))
                }
                axe::Error::PermissionDenied(m) => Status::permission_denied(format!("watch path: {m}")),
                e => status(e),
            })
            .await?;
        let stream = watching::stream(watcher, BATCH_WINDOW, slot, self.daemon.shutdown.clone(), None, to_wire);
        Ok(Response::new(stream))
    }
}
