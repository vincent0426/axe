//! Where axed accepts connections.
//!
//! Sandboxes reach their guest daemon in different ways: TCP for containers,
//! gVisor and networked microVMs; vsock for Kata and Firecracker guests
//! without guest networking; a Unix socket for a supervisor or a bind-mounted
//! host socket; an inherited descriptor for socket activation or a socket a
//! provider's init already bound. All of them serve the same gRPC API.

use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use futures::Stream;
use tokio::io::unix::AsyncFd;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpListener, TcpStream, UnixListener, UnixStream};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::time::Sleep;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Endpoint {
    Tcp(SocketAddr),
    Unix(PathBuf),
    /// `cid` u32::MAX (`VMADDR_CID_ANY`) accepts from any context.
    Vsock {
        cid: u32,
        port: u32,
    },
    /// A listening socket inherited from the parent.
    Fd(RawFd),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Listen {
    pub endpoint: Endpoint,
    /// Require the bearer token on this listener. Off only by explicit
    /// `?auth=none`, for channels that are themselves the trust boundary.
    pub auth: bool,
}

impl std::str::FromStr for Listen {
    type Err = String;

    /// Parses `tcp://host:port`, `unix:///path`, `vsock://cid:port` (cid may
    /// be `any`) or `fd://N`, optionally followed by `?auth=none`.
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let (addr, query) = s.split_once('?').unwrap_or((s, ""));
        let auth = match query {
            "" => true,
            "auth=none" => false,
            q => return Err(format!("unknown listener option {q:?} (only auth=none)")),
        };
        let (scheme, rest) = addr.split_once("://").ok_or_else(|| format!("{s:?} needs a scheme such as tcp://"))?;
        let endpoint = match scheme {
            "tcp" => Endpoint::Tcp(rest.parse().map_err(|e| format!("{rest:?}: {e}"))?),
            "unix" => Endpoint::Unix(PathBuf::from(rest)),
            "vsock" => {
                let (cid, port) = rest.split_once(':').ok_or_else(|| format!("{rest:?} must be cid:port"))?;
                let cid = match cid {
                    "any" | "-1" => u32::MAX,
                    c => c.parse().map_err(|e| format!("vsock cid {c:?}: {e}"))?,
                };
                Endpoint::Vsock { cid, port: port.parse().map_err(|e| format!("vsock port {port:?}: {e}"))? }
            }
            "fd" => Endpoint::Fd(rest.parse().map_err(|e| format!("fd {rest:?}: {e}"))?),
            other => return Err(format!("unknown scheme {other:?}; use tcp, unix, vsock or fd")),
        };
        if !auth && matches!(endpoint, Endpoint::Tcp(_)) {
            return Err("auth=none is not allowed on TCP listeners".into());
        }
        Ok(Listen { endpoint, auth })
    }
}

impl std::fmt::Display for Endpoint {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Endpoint::Tcp(a) => write!(f, "tcp://{a}"),
            Endpoint::Unix(p) => write!(f, "unix://{}", p.display()),
            Endpoint::Vsock { cid: u32::MAX, port } => write!(f, "vsock://any:{port}"),
            Endpoint::Vsock { cid, port } => write!(f, "vsock://{cid}:{port}"),
            Endpoint::Fd(n) => write!(f, "fd://{n}"),
        }
    }
}

/// A bound listener producing connections.
pub enum Acceptor {
    Tcp(TcpListener),
    Unix(UnixListener),
    Raw(AsyncFd<OwnedFd>),
}

impl Endpoint {
    #[allow(clippy::disallowed_methods, reason = "the socket path comes from the operator's --listen flag")]
    pub async fn bind(&self) -> io::Result<Acceptor> {
        Ok(match self {
            Endpoint::Tcp(addr) => Acceptor::Tcp(TcpListener::bind(addr).await?),
            Endpoint::Unix(path) => {
                // A socket left by a previous run blocks bind; remove only sockets.
                if std::fs::symlink_metadata(path)
                    .is_ok_and(|m| std::os::unix::fs::FileTypeExt::is_socket(&m.file_type()))
                {
                    std::fs::remove_file(path)?;
                }
                Acceptor::Unix(UnixListener::bind(path)?)
            }
            Endpoint::Vsock { cid, port } => Acceptor::Raw(register(bind_vsock(*cid, *port)?)?),
            Endpoint::Fd(fd) => {
                if *fd <= 2 {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "descriptors 0-2 are stdio, not a listener",
                    ));
                }
                if !is_listening(*fd)? {
                    return Err(io::Error::new(io::ErrorKind::InvalidInput, "not a listening socket"));
                }
                // SAFETY: the operator handed this descriptor to us, it is open, and
                // `check_unique` ensured no other listener claims it; we own it now.
                let owned = unsafe { OwnedFd::from_raw_fd(*fd) };
                set_nonblocking(&owned)?;
                // Inherited descriptors stay open across exec; without this
                // every supervised process could accept our clients.
                rustix::io::fcntl_setfd(&owned, rustix::io::FdFlags::CLOEXEC)?;
                Acceptor::Raw(register(owned)?)
            }
        })
    }
}

/// Refuses an `fd://` descriptor listed twice, which would be owned, and
/// closed, twice.
pub fn check_unique(listens: &[Listen]) -> Result<(), String> {
    let mut fds: Vec<RawFd> = listens
        .iter()
        .filter_map(|l| match l.endpoint {
            Endpoint::Fd(fd) => Some(fd),
            _ => None,
        })
        .collect();
    fds.sort_unstable();
    match fds.windows(2).find(|w| w[0] == w[1]) {
        Some(w) => Err(format!("fd://{} is listed more than once", w[0])),
        None => Ok(()),
    }
}

/// Whether `fd` is a socket in the listening state (`SO_ACCEPTCONN`).
fn is_listening(fd: RawFd) -> io::Result<bool> {
    let mut on: libc::c_int = 0;
    let mut len = std::mem::size_of::<libc::c_int>() as libc::socklen_t;
    // SAFETY: getsockopt writes at most `len` bytes into `on`; it fails on a
    // descriptor that is closed or not a socket.
    let rc = unsafe { libc::getsockopt(fd, libc::SOL_SOCKET, libc::SO_ACCEPTCONN, (&raw mut on).cast(), &raw mut len) };
    match rc {
        0 => Ok(on != 0),
        _ => match io::Error::last_os_error() {
            e if e.raw_os_error() == Some(libc::ENOTSOCK) => Ok(false),
            e => Err(e),
        },
    }
}

fn register(fd: OwnedFd) -> io::Result<AsyncFd<OwnedFd>> {
    // SAFETY: OwnedFd always returns the descriptor it owns.
    unsafe { AsyncFd::register(fd) }.map_err(|e| e.into_parts().1)
}

fn set_nonblocking(fd: &OwnedFd) -> io::Result<()> {
    let flags = rustix::fs::fcntl_getfl(fd)?;
    rustix::fs::fcntl_setfl(fd, flags | rustix::fs::OFlags::NONBLOCK)?;
    Ok(())
}

fn bind_vsock(cid: u32, port: u32) -> io::Result<OwnedFd> {
    // SAFETY: plain socket syscalls; the fd is owned immediately.
    unsafe {
        let fd = libc::socket(libc::AF_VSOCK, libc::SOCK_STREAM | libc::SOCK_CLOEXEC | libc::SOCK_NONBLOCK, 0);
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        let owned = OwnedFd::from_raw_fd(fd);
        let mut addr: libc::sockaddr_vm = std::mem::zeroed();
        addr.svm_family = libc::AF_VSOCK as libc::sa_family_t;
        addr.svm_cid = cid;
        addr.svm_port = port;
        let len = std::mem::size_of::<libc::sockaddr_vm>() as libc::socklen_t;
        if libc::bind(fd, (&raw const addr).cast(), len) < 0 || libc::listen(fd, 1024) < 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(owned)
    }
}

impl Acceptor {
    pub async fn accept(&self) -> io::Result<Conn> {
        match self {
            Acceptor::Tcp(l) => {
                let (s, _) = l.accept().await?;
                // Without this every small response waits on delayed ACKs.
                s.set_nodelay(true)?;
                Ok(Conn::Tcp(s))
            }
            Acceptor::Unix(l) => Ok(Conn::Unix(l.accept().await?.0)),
            Acceptor::Raw(l) => loop {
                let mut guard = l.readable().await?;
                let accepted = guard.try_io(|fd| {
                    // SAFETY: accept4 on a listening socket we own.
                    let c = unsafe {
                        libc::accept4(
                            fd.as_raw_fd(),
                            std::ptr::null_mut(),
                            std::ptr::null_mut(),
                            libc::SOCK_CLOEXEC | libc::SOCK_NONBLOCK,
                        )
                    };
                    if c < 0 { Err(io::Error::last_os_error()) } else { Ok(c) }
                });
                match accepted {
                    // Tokio drives any stream socket the same way through its
                    // Unix stream type: plain read, write and shutdown calls.
                    // SAFETY: accept4 returned a new descriptor we now own.
                    Ok(Ok(c)) => {
                        let std = unsafe { std::os::unix::net::UnixStream::from_raw_fd(c) };
                        return Ok(Conn::Unix(UnixStream::from_std(std)?));
                    }
                    Ok(Err(e)) => return Err(e),
                    Err(_would_block) => continue,
                }
            },
        }
    }

    /// Connections as a stream, each holding a slot of `limit` and closed
    /// unless it opens HTTP/2 within `HANDSHAKE_TIMEOUT`.
    pub fn incoming(self, limit: ConnectionLimit) -> impl Stream<Item = io::Result<Guarded<Conn>>> + Send {
        futures::stream::unfold((self, limit), |(acceptor, limit)| async move {
            let (c, slot) = limit.accept(|| acceptor.accept()).await;
            Some((Ok(Guarded::new(c, slot, Timeout::Http2Handshake(HANDSHAKE_TIMEOUT))), (acceptor, limit)))
        })
    }
}

pub enum Conn {
    Tcp(TcpStream),
    Unix(UnixStream),
}

impl tonic::transport::server::Connected for Guarded<Conn> {
    type ConnectInfo = ();
    fn connect_info(&self) -> Self::ConnectInfo {}
}

/// How long a gRPC client has to complete the opening of HTTP/2: the
/// connection preface and its first SETTINGS frame. HTTP/2 keepalive pings
/// cover the connection after that.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

/// Pause after a failed accept, so an error that repeats (descriptors
/// exhausted, a broken listener) cannot spin a CPU.
const ACCEPT_BACKOFF: Duration = Duration::from_millis(50);

/// Caps one listener's open client connections, so clients cannot take the
/// descriptors that spawning processes and opening files need. Connections
/// beyond it wait in the kernel's accept backlog.
#[derive(Clone)]
pub struct ConnectionLimit(Arc<Semaphore>);

impl ConnectionLimit {
    /// One limit per listener, sharing half the descriptor limit equally
    /// (the rest is for processes and files), so clients of one listener
    /// cannot lock out another's.
    pub fn split_rlimit(listeners: usize) -> Vec<Self> {
        let soft = rustix::process::getrlimit(rustix::process::Resource::Nofile).current.unwrap_or(1 << 16);
        let total = (soft / 2).clamp(16, 1 << 16) as usize;
        let each = (total / listeners.max(1)).max(1);
        (0..listeners).map(|_| Self::new(each)).collect()
    }

    pub fn new(connections: usize) -> Self {
        Self(Arc::new(Semaphore::new(connections)))
    }

    #[allow(clippy::expect_used, reason = "the connection semaphore is never closed")]
    async fn acquire(&self) -> OwnedSemaphorePermit {
        Arc::clone(&self.0).acquire_owned().await.expect("the connection semaphore is never closed")
    }

    /// The next connection from `accept`, with its slot. Failed accepts are
    /// skipped, so one bad client cannot stop the listener.
    pub async fn accept<C, F>(&self, mut accept: impl FnMut() -> F) -> (C, OwnedSemaphorePermit)
    where
        F: Future<Output = io::Result<C>>,
    {
        loop {
            let slot = self.acquire().await;
            match accept().await {
                Ok(c) => return (c, slot),
                Err(e) => {
                    tracing::debug!(error = %e, "accept failed");
                    drop(slot);
                    tokio::time::sleep(ACCEPT_BACKOFF).await;
                }
            }
        }
    }
}

pub enum Timeout {
    /// gRPC: the HTTP/2 preface and first frame must arrive within this
    /// long. Counting bytes, not activity, so trickling them does not help.
    Http2Handshake(Duration),
    /// REST: the first byte must arrive within this long (hyper times each
    /// request head after that), and writes may not stay stuck longer, which
    /// means the client stopped reading. `None` for no limit.
    Http(Option<Duration>),
}

const PREFACE: usize = 24;
const FRAME_HEADER: usize = 9;

/// A connection holding a slot of its listener's [`ConnectionLimit`], closed
/// with `TimedOut` when its [`Timeout`] passes.
pub struct Guarded<C> {
    inner: C,
    _slot: OwnedSemaphorePermit,
    /// Until the connection has opened: the first byte, or the HTTP/2 handshake.
    opening: Option<Pin<Box<Sleep>>>,
    handshake: bool,
    seen: usize,
    frame_len: [u8; 3],
    write_stall: Option<Duration>,
    stalled: Option<Pin<Box<Sleep>>>,
}

impl<C> Guarded<C> {
    pub fn new(inner: C, slot: OwnedSemaphorePermit, timeout: Timeout) -> Self {
        let (open_within, handshake, write_stall) = match timeout {
            Timeout::Http2Handshake(d) => (Some(d), true, None),
            Timeout::Http(d) => (d, false, d),
        };
        Self {
            inner,
            _slot: slot,
            opening: open_within.map(|d| Box::pin(tokio::time::sleep(d))),
            handshake,
            seen: 0,
            frame_len: [0; 3],
            write_stall,
            stalled: None,
        }
    }

    /// Counts bytes read while opening and disarms the deadline once the
    /// connection has opened: any byte for HTTP, or the preface and the whole
    /// first frame for HTTP/2, whose length is bytes 0..3 of its header.
    fn opened(&mut self, bytes: &[u8]) {
        if !self.handshake {
            if !bytes.is_empty() {
                self.opening = None;
            }
            return;
        }
        for (i, b) in bytes.iter().enumerate() {
            if let Some(slot) = (self.seen + i).checked_sub(PREFACE).filter(|at| *at < 3) {
                self.frame_len[slot] = *b;
            }
        }
        self.seen += bytes.len();
        let [a, b, c] = self.frame_len.map(usize::from);
        if self.seen >= PREFACE + FRAME_HEADER + (a << 16 | b << 8 | c) {
            self.opening = None;
        }
    }
}

fn timed_out() -> io::Error {
    io::Error::new(io::ErrorKind::TimedOut, "connection timed out")
}

impl<C: AsyncRead + Unpin> AsyncRead for Guarded<C> {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        let before = buf.filled().len();
        match Pin::new(&mut self.inner).poll_read(cx, buf) {
            Poll::Ready(r) => {
                if self.opening.is_some() {
                    self.opened(&buf.filled()[before..]);
                }
                Poll::Ready(r)
            }
            Poll::Pending => {
                let expired = self.opening.as_mut().is_some_and(|sleep| sleep.as_mut().poll(cx).is_ready());
                if expired { Poll::Ready(Err(timed_out())) } else { Poll::Pending }
            }
        }
    }
}

impl<C: AsyncWrite + Unpin> Guarded<C> {
    fn track(&mut self, cx: &mut Context<'_>, r: Poll<io::Result<usize>>) -> Poll<io::Result<usize>> {
        let Some(limit) = self.write_stall else { return r };
        match r {
            Poll::Pending => {
                let sleep = self.stalled.get_or_insert_with(|| Box::pin(tokio::time::sleep(limit)));
                if sleep.as_mut().poll(cx).is_ready() { Poll::Ready(Err(timed_out())) } else { Poll::Pending }
            }
            r => {
                self.stalled = None;
                r
            }
        }
    }
}

impl<C: AsyncWrite + Unpin> AsyncWrite for Guarded<C> {
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
        let r = Pin::new(&mut self.inner).poll_write(cx, buf);
        self.track(cx, r)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let r = Pin::new(&mut self.inner).poll_write_vectored(cx, bufs);
        self.track(cx, r)
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

impl AsyncRead for Conn {
    fn poll_read(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Conn::Tcp(s) => Pin::new(s).poll_read(cx, buf),
            Conn::Unix(s) => Pin::new(s).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for Conn {
    fn poll_write(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
        match self.get_mut() {
            Conn::Tcp(s) => Pin::new(s).poll_write(cx, buf),
            Conn::Unix(s) => Pin::new(s).poll_write(cx, buf),
        }
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        match self.get_mut() {
            Conn::Tcp(s) => Pin::new(s).poll_write_vectored(cx, bufs),
            Conn::Unix(s) => Pin::new(s).poll_write_vectored(cx, bufs),
        }
    }

    fn is_write_vectored(&self) -> bool {
        true
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Conn::Tcp(s) => Pin::new(s).poll_flush(cx),
            Conn::Unix(s) => Pin::new(s).poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Conn::Tcp(s) => Pin::new(s).poll_shutdown(cx),
            Conn::Unix(s) => Pin::new(s).poll_shutdown(cx),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_listener_uris() {
        let l: Listen = "vsock://any:1024?auth=none".parse().unwrap();
        assert_eq!(l, Listen { endpoint: Endpoint::Vsock { cid: u32::MAX, port: 1024 }, auth: false });
        let l: Listen = "unix:///run/axe.sock".parse().unwrap();
        assert_eq!(l.endpoint, Endpoint::Unix("/run/axe.sock".into()));
        assert!(l.auth);
        assert!("tcp://0.0.0.0:9090?auth=none".parse::<Listen>().is_err(), "TCP listeners cannot opt out of the token");
        assert!("http://x".parse::<Listen>().is_err());
    }

    #[tokio::test]
    async fn failing_accepts_back_off() {
        let limit = ConnectionLimit::new(1);
        let calls = std::sync::atomic::AtomicUsize::new(0);
        let accept = limit.accept(|| {
            calls.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            std::future::ready(Err::<(), _>(io::Error::from_raw_os_error(libc::EINVAL)))
        });
        assert!(tokio::time::timeout(Duration::from_millis(300), accept).await.is_err());
        let calls = calls.into_inner();
        assert!(calls <= 10, "{calls} accepts in 300 ms");
    }

    #[tokio::test]
    async fn fd_listeners_must_be_inherited_listening_sockets() {
        let fd = |s: &str| s.parse::<Listen>().unwrap();
        for stdio in ["fd://0", "fd://2"] {
            assert!(fd(stdio).endpoint.bind().await.is_err(), "{stdio} accepted");
        }
        let file = tempfile::tempfile().unwrap();
        let err = fd(&format!("fd://{}", file.as_raw_fd())).endpoint.bind().await.err().expect("a file is refused");
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
        let connected = std::os::unix::net::UnixStream::pair().unwrap().0;
        let err =
            fd(&format!("fd://{}", connected.as_raw_fd())).endpoint.bind().await.err().expect("a stream is refused");
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
        assert!(check_unique(&[fd("fd://7"), fd("unix:///x"), fd("fd://7")]).is_err());
        assert!(check_unique(&[fd("fd://7"), fd("fd://8")]).is_ok());
    }
}
