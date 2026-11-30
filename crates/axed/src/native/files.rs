//! `axe.v1.Files`.

use std::io::{Seek, SeekFrom};
use std::sync::Arc;
use std::time::Duration;

use axe::fs::{Entry, Kind, Opened, Root, Transfer, WriteMode};
use axe::watch::{ChangeKind, Event};
use axe_proto::axe::v1 as pb;
use bytes::Bytes;
use futures::{Stream, StreamExt};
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

/// The data of a write, ending at its commit. The stream fails on anything
/// but data chunks followed by one commit, or if it ends without a commit.
fn until_commit(chunks: Streaming<pb::WriteChunk>, in_place: bool) -> impl Stream<Item = Result<Bytes, Status>> {
    futures::stream::unfold(Some((chunks, 0u64, false)), move |state| async move {
        let (mut chunks, mut received, mut committed) = state?;
        let failure = loop {
            let chunk = match chunks.next().await {
                Some(Ok(c)) => c.chunk,
                Some(Err(e)) => break e,
                None if committed => return None,
                None => {
                    break Status::aborted(if in_place {
                        "the write ended without a commit; appended bytes stay in the file"
                    } else {
                        "the write ended without a commit; nothing was written"
                    });
                }
            };
            match chunk {
                Some(pb::write_chunk::Chunk::Data(d)) if !committed => {
                    received += d.len() as u64;
                    return Some((Ok(d), Some((chunks, received, committed))));
                }
                Some(pb::write_chunk::Chunk::Commit(c)) if !committed => match c.size {
                    Some(size) if size != received => {
                        break Status::failed_precondition(format!(
                            "commit expected {size} bytes but {received} arrived"
                        ));
                    }
                    _ => committed = true,
                },
                _ => break Status::invalid_argument("expected data chunks followed by one commit"),
            }
        };
        Some((Err(failure), None))
    })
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
        let mode = fileio::mode_or(req.mode, 0o755);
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
        let mode = fileio::mode_or(header.mode, 0o644);
        let path = header.path.clone();
        let write_mode = pb::WriteMode::try_from(header.write_mode)
            .map_err(|_| Status::invalid_argument(format!("unknown write_mode {}", header.write_mode)))?;
        let sink = match write_mode {
            pb::WriteMode::Append => {
                Sink::InPlace(blocking(&self.daemon.root, move |r| r.append(&path, mode)).await.map_err(status)?)
            }
            m => {
                let wm = if m == pb::WriteMode::CreateOnly { WriteMode::CreateOnly } else { WriteMode::Replace };
                Sink::Replace(blocking(&self.daemon.root, move |r| r.create(&path, mode, wm)).await.map_err(status)?)
            }
        };
        // Only an explicit commit finishes the sink. A failed stream, or a
        // handler dropped because the client vanished, leaves the pending
        // file uncommitted, so a broken upload leaves nothing.
        let in_place = matches!(sink, Sink::InPlace(_));
        let (sink, _) = sink.write_all(until_commit(chunks, in_place), "write", status).await?;
        sink.finish().await.map_err(status)?;
        let path = header.path;
        Ok(Response::new(info(blocking(&self.daemon.root, move |r| r.stat(&path)).await.map_err(status)?)))
    }

    async fn watch(&self, req: Request<pb::WatchRequest>) -> Result<Response<Self::WatchStream>, Status> {
        let req = req.into_inner();
        inside(&self.daemon.root, &req.path)?;
        let (watcher, slot) = self.daemon.watches.open(&self.daemon.root, req.path, req.recursive, status).await?;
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
