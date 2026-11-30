//! File plumbing shared by every protocol that moves file contents.

use std::io;
use std::sync::Arc;

use axe::fs::{PendingWrite, Root};
use bytes::Bytes;
use futures::Stream;
use tokio::io::AsyncReadExt;

/// Runs a blocking filesystem call off the async runtime.
pub async fn blocking<T: Send + 'static>(
    root: &Arc<Root>,
    f: impl FnOnce(&Root) -> axe::Result<T> + Send + 'static,
) -> axe::Result<T> {
    let root = Arc::clone(root);
    tokio::task::spawn_blocking(move || f(&root))
        .await
        .map_err(|e| axe::Error::io("filesystem task", io::Error::other(e)))?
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

/// Where a streamed write goes: a new file committed atomically at the end,
/// or an existing file written in place.
pub enum Sink {
    Replace(PendingWrite),
    InPlace(std::fs::File),
}

impl Sink {
    pub fn file(&mut self) -> &mut std::fs::File {
        match self {
            Sink::Replace(p) => p.file(),
            Sink::InPlace(f) => f,
        }
    }

    pub fn finish(self) -> axe::Result<()> {
        match self {
            Sink::Replace(p) => p.commit(),
            Sink::InPlace(_) => Ok(()),
        }
    }
}
