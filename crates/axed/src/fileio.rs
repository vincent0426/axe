//! File plumbing shared by every protocol that moves file contents.

use std::collections::VecDeque;
use std::fs::File;
use std::io::{self, Write};
use std::os::unix::fs::FileExt;
use std::sync::Arc;

use axe::fs::{PendingWrite, Root};
use bytes::{Bytes, BytesMut};
use futures::{FutureExt, Stream, StreamExt};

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

/// Buffers a download keeps for reuse once the transport drops them. The
/// next read must not wait for the chunk being sent, so it takes two.
const SPARE_BUFFERS: usize = 2;

/// Up to `len` bytes of `file` from `start`, in chunks of up to `chunk`
/// bytes, ending early at end of file. Reads use `pread`, so the file's
/// offset is not involved, and the next chunk is read on the blocking pool
/// while the current one is sent. Buffers come back for reuse once the
/// transport drops them, so a large download does not fault in fresh memory
/// for every chunk.
pub fn read_at(file: Arc<File>, start: u64, len: u64, chunk: usize) -> impl Stream<Item = io::Result<Bytes>> + Send {
    struct State {
        file: Arc<File>,
        at: u64,
        left: u64,
        chunk: usize,
        next: Option<tokio::task::JoinHandle<io::Result<BytesMut>>>,
        sent: VecDeque<Bytes>,
    }
    impl State {
        /// Starts reading the next chunk, unless the range is done.
        fn read_ahead(&mut self) {
            let n = self.left.min(self.chunk as u64) as usize;
            if n == 0 {
                return;
            }
            let mut buf = self.spare().unwrap_or_default();
            let (file, at) = (Arc::clone(&self.file), self.at);
            self.next = Some(tokio::task::spawn_blocking(move || {
                buf.resize(n, 0);
                let got = file.read_at(&mut buf, at)?;
                buf.truncate(got);
                Ok(buf)
            }));
        }

        /// The oldest sent buffer if the transport is done with it.
        fn spare(&mut self) -> Option<BytesMut> {
            if self.sent.len() < SPARE_BUFFERS {
                return None;
            }
            let oldest = self.sent.pop_front()?;
            match oldest.try_into_mut() {
                Ok(mut buf) => {
                    buf.clear();
                    Some(buf)
                }
                Err(_) => None,
            }
        }
    }
    let state = State { file, at: start, left: len, chunk, next: None, sent: VecDeque::new() };
    futures::stream::try_unfold(state, |mut state| async move {
        if state.next.is_none() {
            state.read_ahead();
        }
        let Some(next) = state.next.take() else { return Ok(None) };
        let buf = next.await.map_err(io::Error::other)??;
        if buf.is_empty() {
            return Ok(None);
        }
        state.at += buf.len() as u64;
        state.left -= buf.len() as u64;
        state.read_ahead();
        let data = buf.freeze();
        state.sent.push_back(data.clone());
        Ok(Some((data, state)))
    })
}

/// The bytes of `reader` in chunks of `chunk` bytes, the last one shorter.
/// Each chunk is read on the blocking pool once the transport has taken the
/// one before, so a client that stops reading holds no thread. An error
/// ends the stream, keeping the category of an [`axe::Error`] the reader
/// carries as its inner error.
pub fn read_chunks<R: io::Read + Send + 'static>(
    reader: R,
    chunk: usize,
) -> impl Stream<Item = axe::Result<Bytes>> + Send {
    futures::stream::try_unfold(Some(reader), move |reader| async move {
        let Some(mut reader) = reader else { return Ok(None) };
        let (reader, buf) = off_runtime("read", move || {
            let mut buf = BytesMut::zeroed(chunk);
            let mut n = 0;
            while n < chunk {
                match reader.read(&mut buf[n..]) {
                    Ok(0) => break,
                    Ok(got) => n += got,
                    Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                    Err(e) => return Err(e.downcast::<axe::Error>().unwrap_or_else(|e| axe::Error::io("read", e))),
                }
            }
            buf.truncate(n);
            Ok((reader, buf))
        })
        .await?;
        if buf.is_empty() {
            return Ok(None);
        }
        let more = (buf.len() == chunk).then_some(reader);
        Ok(Some((buf.freeze(), more)))
    })
}

/// The most a streamed write gathers into one write.
const GATHER: usize = 1 << 20;

/// Where a streamed write goes: a new file committed atomically by
/// [`Sink::finish`], or an existing file written in place.
pub enum Sink {
    Replace(PendingWrite),
    InPlace(File),
}

impl Sink {
    fn file(&mut self) -> &mut File {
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

    /// Whether writes only copy into memory: a file on tmpfs or ramfs,
    /// which a write never waits on a disk for.
    fn in_memory(&mut self) -> bool {
        const TMPFS_MAGIC: u32 = 0x0102_1994;
        const RAMFS_MAGIC: u32 = 0x8584_58f6;
        rustix::fs::fstatfs(&*self.file()).is_ok_and(|s| matches!(s.f_type as u32, TMPFS_MAGIC | RAMFS_MAGIC))
    }

    /// Writes every chunk of `data` and returns the sink, unfinished, with
    /// the number of bytes written. The first error, from `data` or from a
    /// write (mapped by `error`), stops the write; bytes that arrived before
    /// it are written first.
    ///
    /// A file in memory is written on the runtime as each chunk arrives.
    /// Otherwise each write is a hop to the blocking pool, so the chunks
    /// already waiting are gathered into one write of up to 1 MiB; a chunk
    /// that is not ready yet is not waited for. Chunks are copied into a
    /// reused buffer and dropped before the write, and the next chunk is
    /// read only after it. hyper reads the next chunk while this one is
    /// written, and reuses its read buffer only if the last chunk is gone.
    /// Otherwise every read allocates afresh, which musl maps straight from
    /// the kernel: about 3,000 page faults and half again as long per 64 MiB.
    pub async fn write_all<E>(
        mut self,
        data: impl Stream<Item = Result<Bytes, E>>,
        what: &'static str,
        error: impl Fn(axe::Error) -> E,
    ) -> Result<(Sink, u64), E> {
        let mut data = std::pin::pin!(data);
        let mut written = 0u64;
        if self.in_memory() {
            while let Some(chunk) = data.next().await {
                let chunk = chunk?;
                self.file().write_all(&chunk).map_err(|e| error(axe::Error::io(what, e)))?;
                written += chunk.len() as u64;
            }
            return Ok((self, written));
        }
        let mut state = (self, Vec::new());
        let mut pending = data.next().await;
        loop {
            let (mut sink, mut buf) = state;
            buf.clear();
            let (mut failure, mut ended, mut waiting) = (None, false, false);
            loop {
                match pending.take() {
                    None => {
                        ended = true;
                        break;
                    }
                    Some(Err(e)) => {
                        failure = Some(e);
                        break;
                    }
                    Some(Ok(chunk)) if !buf.is_empty() && buf.len() + chunk.len() > GATHER => {
                        pending = Some(Ok(chunk));
                        break;
                    }
                    Some(Ok(chunk)) => buf.extend_from_slice(&chunk),
                }
                match data.next().now_or_never() {
                    Some(item) => pending = item,
                    None => {
                        waiting = true;
                        break;
                    }
                }
            }
            state = if buf.is_empty() {
                (sink, buf)
            } else {
                let state = off_runtime(what, move || {
                    sink.file().write_all(&buf).map_err(|e| axe::Error::io(what, e))?;
                    Ok((sink, buf))
                })
                .await
                .map_err(&error)?;
                written += state.1.len() as u64;
                state
            };
            if let Some(e) = failure {
                return Err(e);
            }
            if ended {
                return Ok((state.0, written));
            }
            if waiting {
                pending = data.next().await;
            }
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::disallowed_methods, reason = "test code with its own temporary files")]
mod tests {
    use super::*;

    fn file_in(dir: &std::path::Path, content: &[u8]) -> std::path::PathBuf {
        let path = dir.join("f");
        std::fs::write(&path, content).unwrap();
        path
    }

    async fn read_all(path: &std::path::Path, start: u64, len: u64, chunk: usize) -> Vec<Bytes> {
        let file = Arc::new(File::open(path).unwrap());
        read_at(file, start, len, chunk).map(|r| r.unwrap()).collect().await
    }

    #[tokio::test]
    async fn reads_a_range_in_chunks_and_stops_at_the_end_of_the_file() {
        let dir = tempfile::tempdir().unwrap();
        let content: Vec<u8> = (0..10_000u32).map(|i| i as u8).collect();
        let path = file_in(dir.path(), &content);
        let chunks = read_all(&path, 100, 5000, 1024).await;
        assert!(chunks.iter().all(|c| c.len() <= 1024));
        assert_eq!(chunks.concat(), &content[100..5100]);
        assert_eq!(read_all(&path, 9000, u64::MAX, 4096).await.concat(), &content[9000..]);
        assert!(read_all(&path, 20_000, 10, 4096).await.is_empty());
    }

    /// Buffers are reused only once the transport has dropped them, so a
    /// chunk still held is never overwritten.
    #[tokio::test]
    async fn chunks_still_held_are_not_reused() {
        let dir = tempfile::tempdir().unwrap();
        let content: Vec<u8> = (0..64 * 1024u32).map(|i| (i / 1024) as u8).collect();
        let path = file_in(dir.path(), &content);
        let mut stream = std::pin::pin!(read_at(Arc::new(File::open(&path).unwrap()), 0, u64::MAX, 1024));
        let (mut held, mut copies) = (Vec::new(), Vec::new());
        let mut n = 0;
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.unwrap();
            copies.push(chunk.to_vec());
            if n % 3 == 0 {
                held.push(chunk);
            }
            n += 1;
        }
        assert_eq!(copies.concat(), content);
        for (i, chunk) in held.iter().enumerate() {
            assert_eq!(chunk.as_ref(), copies[i * 3].as_slice());
        }
    }

    fn chunks(parts: Vec<Result<&'static [u8], &'static str>>) -> impl Stream<Item = Result<Bytes, String>> {
        futures::stream::iter(parts.into_iter().map(|p| p.map(Bytes::from_static).map_err(String::from)))
    }

    async fn writes_in_order_and_before_an_error(dir: &std::path::Path) {
        let path = file_in(dir, b"");
        let sink = Sink::InPlace(std::fs::OpenOptions::new().append(true).open(&path).unwrap());
        let big: &'static [u8] = Box::leak(vec![b'z'; GATHER].into_boxed_slice());
        let data = chunks(vec![Ok(b"ab"), Ok(b""), Ok(big), Ok(b"cd")]);
        let (sink, written) = sink.write_all(data, "write", |e| e.to_string()).await.unwrap();
        assert_eq!(written, GATHER as u64 + 4);
        let mut want = b"ab".to_vec();
        want.extend_from_slice(big);
        want.extend_from_slice(b"cd");
        assert_eq!(std::fs::read(&path).unwrap(), want);

        let failed = sink.write_all(chunks(vec![Ok(b"ef"), Err("broken"), Ok(b"gh")]), "write", |e| e.to_string());
        assert_eq!(failed.await.err().unwrap(), "broken");
        want.extend_from_slice(b"ef");
        assert_eq!(std::fs::read(&path).unwrap(), want);
    }

    #[tokio::test]
    async fn streamed_writes_keep_order_and_write_what_came_before_an_error() {
        writes_in_order_and_before_an_error(tempfile::tempdir().unwrap().path()).await;
        if let Ok(shm) = tempfile::tempdir_in("/dev/shm") {
            writes_in_order_and_before_an_error(shm.path()).await;
        }
    }
}
