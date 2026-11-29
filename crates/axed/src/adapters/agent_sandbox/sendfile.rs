//! Zero-copy file downloads over HTTP/1.
//!
//! hyper writes a response body by handing its chunks to the socket by
//! pointer, so a download body yields slices of [`PLACEHOLDER`] and records
//! which file bytes each one stands for. [`Conn`] recognises those slices
//! when hyper writes them and sends the file bytes with `sendfile(2)`
//! instead, so page-cache pages go straight to the socket.

use std::collections::VecDeque;
use std::fs::File;
use std::io::{self, IoSlice};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, ready};
use std::time::Duration;

use axum::body::Body;
use bytes::Bytes;
use tokio::io::{AsyncRead, AsyncWrite, Interest, ReadBuf};
use tokio::net::{TcpListener, TcpStream};

use crate::listen::{ConnectionLimit, Guarded, Timeout};

const CHUNK: usize = 1 << 20;

/// Never sent: its address marks a body chunk as file bytes. A `static`, not
/// a `const`, so the address is unique.
static PLACEHOLDER: [u8; CHUNK] = [0; CHUNK];

fn is_placeholder(s: &[u8]) -> bool {
    PLACEHOLDER.as_ptr_range().contains(&s.as_ptr())
}

struct Region {
    file: Arc<File>,
    offset: u64,
    len: usize,
}

/// The file regions a connection's queued placeholder chunks stand for, in
/// the order hyper will write them.
#[derive(Clone, Default)]
pub struct Regions(Arc<Mutex<VecDeque<Region>>>);

/// A body of `len` bytes of `file` from `start`. Only for an HTTP/1 response
/// on the connection that owns `regions`.
pub fn body(regions: Regions, file: File, start: u64, len: u64) -> Body {
    let file = Arc::new(file);
    let chunks = futures::stream::unfold((start, len), move |(offset, left)| {
        let (regions, file) = (regions.clone(), file.clone());
        async move {
            if left == 0 {
                return None;
            }
            let n = left.min(CHUNK as u64) as usize;
            // Recorded when hyper takes the chunk, so a body it never polls
            // (a HEAD response) leaves nothing behind.
            regions.0.lock().expect("regions lock").push_back(Region { file, offset, len: n });
            Some((Ok::<_, io::Error>(Bytes::from_static(&PLACEHOLDER[..n])), (offset + n as u64, left - n as u64)))
        }
    });
    Body::from_stream(chunks)
}

pub struct Listener {
    pub tcp: TcpListener,
    pub limit: ConnectionLimit,
    pub idle: Option<Duration>,
}

impl Listener {
    /// The next connection and the regions its download bodies record into.
    pub async fn accept(&self) -> (Guarded<Conn>, Regions) {
        loop {
            let slot = self.limit.acquire().await;
            match self.tcp.accept().await {
                Ok((tcp, _)) => {
                    drop(tcp.set_nodelay(true));
                    let regions = Regions::default();
                    let conn = Conn { tcp, regions: regions.clone() };
                    return (Guarded::new(conn, slot, Timeout::Http(self.idle)), regions);
                }
                Err(e) => {
                    tracing::debug!(error = %e, "accept failed");
                    if matches!(e.raw_os_error(), Some(libc::EMFILE | libc::ENFILE)) {
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                }
            }
        }
    }
}

pub struct Conn {
    tcp: TcpStream,
    regions: Regions,
}

impl Conn {
    fn poll_sendfile(&self, cx: &mut Context<'_>, want: usize) -> Poll<io::Result<usize>> {
        loop {
            ready!(self.tcp.poll_write_ready(cx))?;
            match self.tcp.try_io(Interest::WRITABLE, || self.sendfile(want)) {
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => continue,
                r => return Poll::Ready(r),
            }
        }
    }

    fn sendfile(&self, want: usize) -> io::Result<usize> {
        let mut regions = self.regions.0.lock().expect("regions lock");
        let region = regions
            .front_mut()
            .ok_or_else(|| io::Error::other("placeholder chunk with no file region; refusing to send it"))?;
        let mut offset = region.offset;
        let n = rustix::fs::sendfile(&self.tcp, &*region.file, Some(&mut offset), want.min(region.len))?;
        if n == 0 {
            return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "file shrank while being sent"));
        }
        region.offset = offset;
        region.len -= n;
        if region.len == 0 {
            regions.pop_front();
        }
        Ok(n)
    }
}

impl AsyncRead for Conn {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.tcp).poll_read(cx, buf)
    }
}

impl AsyncWrite for Conn {
    fn poll_write(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
        self.poll_write_vectored(cx, &[IoSlice::new(buf)])
    }

    /// Writes the leading run of ordinary slices, or sends the file bytes
    /// behind a leading placeholder slice.
    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let bufs = &bufs[bufs.iter().take_while(|b| b.is_empty()).count()..];
        match bufs.first() {
            None => Poll::Ready(Ok(0)),
            Some(first) if is_placeholder(first) => self.poll_sendfile(cx, first.len()),
            Some(_) => {
                let run = bufs.iter().take_while(|b| !is_placeholder(b)).count();
                Pin::new(&mut self.tcp).poll_write_vectored(cx, &bufs[..run])
            }
        }
    }

    fn is_write_vectored(&self) -> bool {
        true
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.tcp).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.tcp).poll_shutdown(cx)
    }
}
