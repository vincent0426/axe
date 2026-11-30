//! File plumbing shared by every protocol that moves file contents.

use std::io::{self, Write};
use std::sync::Arc;

use axe::fs::{PendingWrite, Root};
use bytes::Bytes;
use futures::{Stream, StreamExt};
use tokio::io::AsyncReadExt;

/// Runs a blocking filesystem call off the async runtime.
pub async fn blocking<T: Send + 'static>(
    root: &Arc<Root>,
    f: impl FnOnce(&Root) -> axe::Result<T> + Send + 'static,
) -> axe::Result<T> {
    let root = Arc::clone(root);
    off_runtime("filesystem task", move || f(&root)).await
}

async fn off_runtime<T: Send + 'static>(
    what: &'static str,
    f: impl FnOnce() -> axe::Result<T> + Send + 'static,
) -> axe::Result<T> {
    tokio::task::spawn_blocking(f).await.map_err(|e| axe::Error::io(what, io::Error::other(e)))?
}

/// The permission bits of a client-supplied `mode`, or `default` for 0.
pub fn mode_or(mode: u32, default: u32) -> u32 {
    if mode == 0 { default } else { mode & 0o7777 }
}

/// Up to `len` bytes from `file`'s current position, in chunks of up to
/// `chunk` bytes. Each read is one hop to the blocking pool, so large chunks
/// keep a big file to few hops.
pub fn chunks(file: std::fs::File, len: u64, chunk: usize) -> impl Stream<Item = io::Result<Bytes>> + Send {
    let mut file = tokio::fs::File::from_std(file);
    file.set_max_buf_size(chunk);
    tokio_util::io::ReaderStream::with_capacity(file.take(len), chunk)
}

/// Where a streamed write goes: a new file committed atomically by
/// [`Sink::finish`], or an existing file written in place.
pub enum Sink {
    Replace(PendingWrite),
    InPlace(std::fs::File),
}

impl Sink {
    fn file(&mut self) -> &mut std::fs::File {
        match self {
            Sink::Replace(p) => p.file(),
            Sink::InPlace(f) => f,
        }
    }

    /// Links a replacement into place. A sink dropped unfinished leaves a
    /// replaced file untouched, but bytes written in place stay.
    pub async fn finish(self) -> axe::Result<()> {
        match self {
            Sink::Replace(p) => off_runtime("filesystem task", move || p.commit()).await,
            Sink::InPlace(_) => Ok(()),
        }
    }

    /// Writes every chunk of `data` and returns the sink, unfinished, with
    /// the number of bytes written. The first error, from `data` or from a
    /// write (mapped by `error`), stops the write.
    ///
    /// Each chunk is copied into a reused buffer and dropped before it is
    /// written on the blocking pool, and the next chunk is read only after
    /// that. hyper reads the next chunk while this one is written, and
    /// reuses its read buffer only if the last chunk is gone. Otherwise every
    /// read allocates afresh, which musl maps straight from the kernel: about
    /// 3,000 page faults and half again as long per 64 MiB.
    pub async fn write_all<E>(
        self,
        data: impl Stream<Item = Result<Bytes, E>>,
        what: &'static str,
        error: impl Fn(axe::Error) -> E,
    ) -> Result<(Sink, u64), E> {
        let mut data = std::pin::pin!(data);
        let mut state = (self, Vec::new());
        let mut written = 0u64;
        while let Some(chunk) = data.next().await {
            let chunk = chunk?;
            if chunk.is_empty() {
                continue;
            }
            let (mut sink, mut buf) = state;
            buf.clear();
            buf.extend_from_slice(&chunk);
            drop(chunk);
            state = off_runtime(what, move || {
                sink.file().write_all(&buf).map_err(|e| axe::Error::io(what, e))?;
                Ok((sink, buf))
            })
            .await
            .map_err(&error)?;
            written += state.1.len() as u64;
        }
        Ok((state.0, written))
    }
}
