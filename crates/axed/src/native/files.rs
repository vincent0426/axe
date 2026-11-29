//! `axe.v1.Files`.

use std::io::{Read, Seek, SeekFrom, Write};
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

/// Runs a blocking filesystem call off the async runtime.
async fn blocking<T: Send + 'static>(
    root: &Arc<Root>,
    f: impl FnOnce(&Root) -> axe::Result<T> + Send + 'static,
) -> Result<T, Status> {
    let root = Arc::clone(root);
    tokio::task::spawn_blocking(move || f(&root)).await.map_err(|e| Status::internal(e.to_string()))?.map_err(status)
}

#[tonic::async_trait]
impl pb::files_server::Files for Files {
    type ListStream = EventStream<pb::FileInfo>;
    type ReadStream = EventStream<pb::FileChunk>;
    type WatchStream = EventStream<pb::WatchEvent>;

    async fn stat(&self, req: Request<pb::StatRequest>) -> Result<Response<pb::FileInfo>, Status> {
        let path = req.into_inner().path;
        inside(&self.daemon.root, &path)?;
        Ok(Response::new(info(blocking(&self.daemon.root, move |r| r.stat(&path)).await?)))
    }

    async fn list(&self, req: Request<pb::ListDirRequest>) -> Result<Response<Self::ListStream>, Status> {
        let req = req.into_inner();
        inside(&self.daemon.root, &req.path)?;
        let depth = (req.depth != 0).then_some(req.depth as usize);
        let entries = blocking(&self.daemon.root, move |r| r.list(&req.path, depth, LIST_LIMIT)).await?;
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
        .await?;
        Ok(Response::new(info(e)))
    }

    async fn r#move(&self, req: Request<pb::TransferRequest>) -> Result<Response<pb::TransferResponse>, Status> {
        let req = req.into_inner();
        inside(&self.daemon.root, &req.source)?;
        inside(&self.daemon.root, &req.destination)?;
        blocking(&self.daemon.root, move |r| r.transfer(&req.source, &req.destination, Transfer::Move, req.overwrite))
            .await?;
        Ok(Response::new(pb::TransferResponse {}))
    }

    async fn copy(&self, req: Request<pb::TransferRequest>) -> Result<Response<pb::TransferResponse>, Status> {
        let req = req.into_inner();
        inside(&self.daemon.root, &req.source)?;
        inside(&self.daemon.root, &req.destination)?;
        blocking(&self.daemon.root, move |r| r.transfer(&req.source, &req.destination, Transfer::Copy, req.overwrite))
            .await?;
        Ok(Response::new(pb::TransferResponse {}))
    }

    async fn remove(&self, req: Request<pb::RemovePathRequest>) -> Result<Response<pb::RemovePathResponse>, Status> {
        let req = req.into_inner();
        inside(&self.daemon.root, &req.path)?;
        blocking(&self.daemon.root, move |r| r.remove(&req.path, req.recursive)).await?;
        Ok(Response::new(pb::RemovePathResponse {}))
    }

    async fn read(&self, req: Request<pb::ReadRequest>) -> Result<Response<Self::ReadStream>, Status> {
        let req = req.into_inner();
        inside(&self.daemon.root, &req.path)?;
        let path = req.path.clone();
        let (mut file, entry) = match blocking(&self.daemon.root, move |r| r.open(&path)).await? {
            Opened::File(f, e) => (f, e),
            Opened::Directory(_) => return Err(Status::failed_precondition("path is a directory, not a file")),
        };
        let mut remaining = if req.length == 0 { entry.size.saturating_sub(req.offset) } else { req.length };
        let offset = req.offset;
        Ok(Response::new(async_stream(move |tx| async move {
            tx.send(pb::FileChunk { chunk: Some(pb::file_chunk::Chunk::Info(info(entry))) }).await?;
            if offset > 0 && file.seek(SeekFrom::Start(offset)).is_err() {
                tx.fail(Status::internal("seek failed")).await;
                return Ok(());
            }
            while remaining > 0 {
                let want = remaining.min(CHUNK as u64) as usize;
                let read = tokio::task::spawn_blocking(move || {
                    let mut buf = vec![0u8; want];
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
                file = f;
                if buf.is_empty() {
                    break;
                }
                remaining -= buf.len() as u64;
                tx.send(pb::FileChunk { chunk: Some(pb::file_chunk::Chunk::Data(buf.into())) }).await?;
            }
            Ok(())
        })))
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
            pb::WriteMode::Append => Sink::Append(blocking(&self.daemon.root, move |r| r.append(&path, mode)).await?),
            m => {
                let wm = if m == pb::WriteMode::CreateOnly { WriteMode::CreateOnly } else { WriteMode::Replace };
                Sink::Pending(blocking(&self.daemon.root, move |r| r.create(&path, mode, wm)).await?)
            }
        };
        // The writer commits only if the stream was marked complete. A failed
        // stream, or a handler dropped because the client vanished, leaves
        // the pending file uncommitted, so a broken upload leaves nothing.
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
            failure = Some(Status::aborted("the write ended without a commit; nothing was written"));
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
        Ok(Response::new(info(blocking(&self.daemon.root, move |r| r.stat(&path)).await?)))
    }

    async fn watch(&self, req: Request<pb::WatchRequest>) -> Result<Response<Self::WatchStream>, Status> {
        let req = req.into_inner();
        inside(&self.daemon.root, &req.path)?;
        let mut watcher = Watcher::new(&self.daemon.root, &req.path, req.recursive).map_err(status)?;
        let mut shutdown = self.daemon.shutdown.clone();
        Ok(Response::new(async_stream(move |tx| async move {
            let event = |e| pb::WatchEvent { event: Some(e) };
            tx.send(event(pb::watch_event::Event::Started(pb::watch_event::Started {}))).await?;
            loop {
                let batch = tokio::select! {
                    b = tx.until(watcher.next_batch(WATCH_BATCH)) => b?,
                    _ = shutdown.wait_for(|s| *s) => return Ok(()),
                };
                let batch = match batch {
                    Ok(b) if b.is_empty() => return Ok(()),
                    Ok(b) => b,
                    Err(e) => {
                        tx.fail(Status::internal(format!("watch failed: {e}"))).await;
                        return Ok(());
                    }
                };
                for e in batch {
                    let e = match e {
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
                    };
                    tx.send(event(e)).await?;
                }
            }
        })))
    }
}

enum Sink {
    Pending(axe::fs::PendingWrite),
    Append(std::fs::File),
}

impl Sink {
    fn file(&mut self) -> &mut std::fs::File {
        match self {
            Sink::Pending(p) => p.file(),
            Sink::Append(f) => f,
        }
    }

    fn finish(self) -> axe::Result<()> {
        match self {
            Sink::Pending(p) => p.commit(),
            Sink::Append(_) => Ok(()),
        }
    }
}
