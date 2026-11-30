//! `axe.v1.Files`.

use std::io::{Seek, SeekFrom, Write};
use std::sync::Arc;
use std::time::Duration;

use axe::fs::{Entry, Kind, Opened, Root, Transfer, WriteMode};
use axe::watch::{ChangeKind, Event, Watcher};
use axe_proto::axe::v1 as pb;
use futures::StreamExt;
use tonic::{Request, Response, Status, Streaming};

use crate::Daemon;
use crate::errors::status;
use crate::exec::{EventStream, async_stream};
use crate::fileio::{self, Sink, blocking};
use crate::watching;

const CHUNK: usize = 256 << 10;
const LIST_LIMIT: usize = 100_000;
const WATCH_BATCH: Duration = Duration::from_millis(50);

pub struct Files {
    daemon: Arc<Daemon>,
}

impl Files {
    pub fn new(daemon: Arc<Daemon>) -> Self {
        Files { daemon }
    }
}

fn info(e: Entry) -> pb::FileInfo {
    pb::FileInfo {
        name: e.name,
        kind: match e.kind {
            Kind::File => pb::FileKind::File,
            Kind::Directory => pb::FileKind::Directory,
            Kind::Other => pb::FileKind::Other,
        } as i32,
        size: e.size,
        mode: e.mode,
        modified: Some(prost_types::Timestamp::from(e.modified)),
    }
}

/// Native paths are relative to the root, or absolute under it.
fn inside(root: &Root, path: &str) -> Result<(), Status> {
    root.reject_outside(path).map_err(status)
}

#[tonic::async_trait]
impl pb::files_server::Files for Files {
    type ListStream = EventStream<pb::FileInfo>;
    type ReadStream = EventStream<pb::FileChunk>;
    type WatchStream = EventStream<pb::WatchEvent>;

    async fn stat(&self, req: Request<pb::StatRequest>) -> Result<Response<pb::FileInfo>, Status> {
        let path = req.into_inner().path;
        inside(&self.daemon.root, &path)?;
        Ok(Response::new(info(blocking(&self.daemon.root, move |r| r.stat(&path)).await.map_err(status)?)))
    }

    async fn list(&self, req: Request<pb::ListDirRequest>) -> Result<Response<Self::ListStream>, Status> {
        let req = req.into_inner();
        inside(&self.daemon.root, &req.path)?;
        let depth = (req.depth != 0).then_some(req.depth as usize);
        let entries =
            blocking(&self.daemon.root, move |r| r.list(&req.path, depth, LIST_LIMIT)).await.map_err(status)?;
        Ok(Response::new(async_stream(move |tx| async move {
            for e in entries {
                tx.send(info(e)).await?;
            }
            Ok(())
        })))
    }

    async fn make_dir(&self, req: Request<pb::MakeDirRequest>) -> Result<Response<pb::FileInfo>, Status> {
        let req = req.into_inner();
        inside(&self.daemon.root, &req.path)?;
        let mode = if req.mode == 0 { 0o755 } else { req.mode & 0o7777 };
        let e = blocking(&self.daemon.root, move |r| {
            r.mkdir(&req.path, mode, req.parents)?;
            r.stat(&req.path)
        })
        .await
        .map_err(status)?;
        Ok(Response::new(info(e)))
    }

    async fn r#move(&self, req: Request<pb::TransferRequest>) -> Result<Response<pb::TransferResponse>, Status> {
        let req = req.into_inner();
        inside(&self.daemon.root, &req.source)?;
        inside(&self.daemon.root, &req.destination)?;
        blocking(&self.daemon.root, move |r| r.transfer(&req.source, &req.destination, Transfer::Move, req.overwrite))
            .await
            .map_err(status)?;
        Ok(Response::new(pb::TransferResponse {}))
    }

    async fn copy(&self, req: Request<pb::TransferRequest>) -> Result<Response<pb::TransferResponse>, Status> {
        let req = req.into_inner();
        inside(&self.daemon.root, &req.source)?;
        inside(&self.daemon.root, &req.destination)?;
        blocking(&self.daemon.root, move |r| r.transfer(&req.source, &req.destination, Transfer::Copy, req.overwrite))
            .await
            .map_err(status)?;
        Ok(Response::new(pb::TransferResponse {}))
    }

    async fn remove(&self, req: Request<pb::RemovePathRequest>) -> Result<Response<pb::RemovePathResponse>, Status> {
        let req = req.into_inner();
        inside(&self.daemon.root, &req.path)?;
        blocking(&self.daemon.root, move |r| r.remove(&req.path, req.recursive)).await.map_err(status)?;
        Ok(Response::new(pb::RemovePathResponse {}))
    }

    async fn read(&self, req: Request<pb::ReadRequest>) -> Result<Response<Self::ReadStream>, Status> {
        let req = req.into_inner();
        inside(&self.daemon.root, &req.path)?;
        let path = req.path.clone();
        let (mut file, entry) = match blocking(&self.daemon.root, move |r| r.open(&path)).await.map_err(status)? {
            Opened::File(f, e) => (f, e),
            Opened::Directory(_) => return Err(Status::failed_precondition("path is a directory, not a file")),
        };
        let len = if req.length == 0 { entry.size.saturating_sub(req.offset) } else { req.length };
        if req.offset > 0 {
            file.seek(SeekFrom::Start(req.offset)).map_err(|e| Status::internal(format!("seek: {e}")))?;
        }
        let head = futures::stream::once(async move {
            Ok(pb::FileChunk { chunk: Some(pb::file_chunk::Chunk::Info(info(entry))) })
        });
        let data = fileio::chunks(file, len, CHUNK).map(|r| {
            r.map(|b| pb::FileChunk { chunk: Some(pb::file_chunk::Chunk::Data(b)) })
                .map_err(|e| Status::internal(format!("read: {e}")))
        });
        Ok(Response::new(Box::pin(head.chain(data))))
    }

    async fn write(&self, req: Request<Streaming<pb::WriteChunk>>) -> Result<Response<pb::FileInfo>, Status> {
        let mut chunks = req.into_inner();
        let header = match chunks.next().await {
            Some(Ok(pb::WriteChunk { chunk: Some(pb::write_chunk::Chunk::Header(h)) })) => h,
            Some(Err(e)) => return Err(e),
            _ => return Err(Status::invalid_argument("the first message must be a header")),
        };
        inside(&self.daemon.root, &header.path)?;
        let mode = if header.mode == 0 { 0o644 } else { header.mode & 0o7777 };
        let path = header.path.clone();
        let sink = match pb::WriteMode::try_from(header.write_mode).unwrap_or(pb::WriteMode::Replace) {
            pb::WriteMode::Append => {
                Sink::InPlace(blocking(&self.daemon.root, move |r| r.append(&path, mode)).await.map_err(status)?)
            }
            m => {
                let wm = if m == pb::WriteMode::CreateOnly { WriteMode::CreateOnly } else { WriteMode::Replace };
                Sink::Replace(blocking(&self.daemon.root, move |r| r.create(&path, mode, wm)).await.map_err(status)?)
            }
        };
        // The writer commits only if the stream was marked complete. A failed
        // stream, or a handler dropped because the client vanished, leaves
        // the pending file uncommitted, so a broken upload leaves nothing.
        let in_place = matches!(sink, Sink::InPlace(_));
        let complete = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let (tx, mut rx) = tokio::sync::mpsc::channel::<bytes::Bytes>(4);
        let done = Arc::clone(&complete);
        let writer = tokio::task::spawn_blocking(move || -> axe::Result<bool> {
            let mut sink = sink;
            while let Some(data) = rx.blocking_recv() {
                sink.file().write_all(&data).map_err(|e| axe::Error::io("write", e))?;
            }
            if !done.load(std::sync::atomic::Ordering::SeqCst) {
                return Ok(false);
            }
            sink.finish().map(|()| true)
        });
        let mut failure = None;
        let mut received = 0u64;
        let mut committed = false;
        while let Some(chunk) = chunks.next().await {
            let chunk = match chunk.map(|c| c.chunk) {
                Ok(c) => c,
                Err(e) => {
                    failure = Some(e);
                    break;
                }
            };
            match chunk {
                Some(pb::write_chunk::Chunk::Data(d)) if !committed => {
                    received += d.len() as u64;
                    if tx.send(d).await.is_err() {
                        break;
                    }
                }
                Some(pb::write_chunk::Chunk::Commit(c)) if !committed => match c.size {
                    Some(size) if size != received => {
                        failure = Some(Status::failed_precondition(format!(
                            "commit expected {size} bytes but {received} arrived"
                        )));
                        break;
                    }
                    _ => committed = true,
                },
                _ => {
                    failure = Some(Status::invalid_argument("expected data chunks followed by one commit"));
                    break;
                }
            }
        }
        if failure.is_none() && !committed {
            failure = Some(Status::aborted(if in_place {
                "the write ended without a commit; appended bytes stay in the file"
            } else {
                "the write ended without a commit; nothing was written"
            }));
        }
        if failure.is_none() {
            complete.store(true, std::sync::atomic::Ordering::SeqCst);
        }
        drop(tx);
        let written = writer.await.map_err(|e| Status::internal(e.to_string()))?.map_err(status)?;
        if let Some(e) = failure {
            return Err(e);
        }
        if !written {
            return Err(Status::aborted("write was abandoned"));
        }
        let path = header.path;
        Ok(Response::new(info(blocking(&self.daemon.root, move |r| r.stat(&path)).await.map_err(status)?)))
    }

    async fn watch(&self, req: Request<pb::WatchRequest>) -> Result<Response<Self::WatchStream>, Status> {
        let req = req.into_inner();
        inside(&self.daemon.root, &req.path)?;
        // Covering a large tree takes a while; keep it off the async workers.
        let watcher =
            blocking(&self.daemon.root, move |r| Watcher::new(r, &req.path, req.recursive)).await.map_err(status)?;
        let slot = self.daemon.watches.acquire()?;
        let event = |e| pb::WatchEvent { event: Some(e) };
        let started = event(pb::watch_event::Event::Started(pb::watch_event::Started {}));
        Ok(Response::new(watching::stream(
            watcher,
            WATCH_BATCH,
            slot,
            self.daemon.shutdown.clone(),
            Some(started),
            move |e| {
                event(match e {
                    Event::Change { kind, path } => pb::watch_event::Event::Change(pb::watch_event::Change {
                        kind: match kind {
                            ChangeKind::Create => pb::ChangeKind::Create,
                            ChangeKind::Write => pb::ChangeKind::Write,
                            ChangeKind::Remove => pb::ChangeKind::Remove,
                            ChangeKind::Rename => pb::ChangeKind::Rename,
                            ChangeKind::Chmod => pb::ChangeKind::Chmod,
                        } as i32,
                        path,
                    }),
                    Event::Error { message, terminal } => {
                        pb::watch_event::Event::Error(pb::watch_event::Error { message, terminal })
                    }
                })
            },
        )))
    }
}
