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
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use futures::Stream;
use tokio::io::unix::AsyncFd;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpListener, TcpStream, UnixListener, UnixStream};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::time::{Instant, Sleep};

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
    Raw {
        fd: AsyncFd<OwnedFd>,
        /// Refuse vsock peers inside this guest: the loopback CID, or the
        /// guest's own.
        host_only: bool,
    },
}

impl Listen {
    /// Binds the endpoint. Without auth only the channel's other end may
    /// connect: a Unix socket is created for its owner alone, and a vsock
    /// listener refuses peers inside the guest.
    pub async fn bind(&self) -> io::Result<Acceptor> {
        Ok(match &self.endpoint {
            Endpoint::Tcp(addr) => Acceptor::Tcp(TcpListener::bind(addr).await?),
            Endpoint::Unix(path) => {
                remove_stale_socket(path)?;
                Acceptor::Unix(bind_unix(path, (!self.auth).then_some(0o600))?)
            }
            Endpoint::Vsock { cid, port } => {
                Acceptor::Raw { fd: register(bind_vsock(*cid, *port)?)?, host_only: !self.auth }
            }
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
                Acceptor::Raw { fd: register(owned)?, host_only: false }
            }
        })
    }
}

/// Removes a socket a previous run left at `path`, which would block bind.
/// A socket something still answers on belongs to a live server and is
/// left alone, as is anything that is not a socket.
#[allow(clippy::disallowed_methods, reason = "the socket path comes from the operator's --listen flag, not a client")]
fn remove_stale_socket(path: &std::path::Path) -> io::Result<()> {
    let is_socket =
        std::fs::symlink_metadata(path).is_ok_and(|m| std::os::unix::fs::FileTypeExt::is_socket(&m.file_type()));
    if !is_socket {
        return Ok(());
    }
    match std::os::unix::net::UnixStream::connect(path) {
        Ok(_) => Err(io::Error::new(io::ErrorKind::AddrInUse, "another server is listening on this socket")),
        Err(e) if e.raw_os_error() == Some(libc::ECONNREFUSED) => std::fs::remove_file(path),
        Err(e) => Err(io::Error::new(e.kind(), format!("check whether the existing socket is live: {e}"))),
    }
}

/// Binds a Unix stream socket, setting the socket file's permissions to
/// `mode` before it listens, so no one else can connect in between.
#[allow(clippy::disallowed_methods, reason = "the socket path comes from the operator's --listen flag, not a client")]
fn bind_unix(path: &std::path::Path, mode: Option<u32>) -> io::Result<UnixListener> {
    use std::os::unix::ffi::OsStrExt;
    let bytes = path.as_os_str().as_bytes();
    // SAFETY: plain socket syscalls; the fd is owned immediately and the
    // address is a zeroed sockaddr_un with a NUL-terminated path that fits.
    unsafe {
        let mut addr: libc::sockaddr_un = std::mem::zeroed();
        if bytes.len() >= addr.sun_path.len() || bytes.contains(&0) {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "socket path is too long"));
        }
        addr.sun_family = libc::AF_UNIX as libc::sa_family_t;
        for (dst, src) in addr.sun_path.iter_mut().zip(bytes) {
            *dst = *src as libc::c_char;
        }
        let fd = libc::socket(libc::AF_UNIX, libc::SOCK_STREAM | libc::SOCK_CLOEXEC | libc::SOCK_NONBLOCK, 0);
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        let owned = OwnedFd::from_raw_fd(fd);
        let len = std::mem::size_of::<libc::sockaddr_un>() as libc::socklen_t;
        if libc::bind(fd, (&raw const addr).cast(), len) < 0 {
            return Err(io::Error::last_os_error());
        }
        if let Some(mode) = mode {
            std::fs::set_permissions(path, std::os::unix::fs::PermissionsExt::from_mode(mode))?;
        }
        if libc::listen(fd, 1024) < 0 {
            return Err(io::Error::last_os_error());
        }
        UnixListener::from_std(std::os::unix::net::UnixListener::from(owned))
    }
}

/// Refuses an `fd://` descriptor listed twice, which would be owned, and
/// closed, twice, and a Unix socket path listed twice, whose second bind
/// would take the first's socket away.
pub fn check_unique(listens: &[Listen]) -> Result<(), String> {
    let mut fds: Vec<RawFd> = listens
        .iter()
        .filter_map(|l| match l.endpoint {
            Endpoint::Fd(fd) => Some(fd),
            _ => None,
        })
        .collect();
    fds.sort_unstable();
    if let Some(w) = fds.windows(2).find(|w| w[0] == w[1]) {
        return Err(format!("fd://{} is listed more than once", w[0]));
    }
    let mut paths: Vec<&PathBuf> = listens
        .iter()
        .filter_map(|l| match &l.endpoint {
            Endpoint::Unix(p) => Some(p),
            _ => None,
        })
        .collect();
    paths.sort_unstable();
    match paths.windows(2).find(|w| w[0] == w[1]) {
        Some(w) => Err(format!("unix://{} is listed more than once", w[0].display())),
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

/// Whether a vsock connection comes from inside this guest: over the
/// loopback CID, or from the guest's own CID.
fn vsock_peer_is_local(conn: &impl AsRawFd) -> io::Result<bool> {
    let cid = |get: unsafe extern "C" fn(i32, *mut libc::sockaddr, *mut libc::socklen_t) -> i32| {
        // SAFETY: the call writes at most `len` bytes into `addr`.
        unsafe {
            let mut addr: libc::sockaddr_vm = std::mem::zeroed();
            let mut len = std::mem::size_of::<libc::sockaddr_vm>() as libc::socklen_t;
            if get(conn.as_raw_fd(), (&raw mut addr).cast(), &raw mut len) < 0 {
                return Err(io::Error::last_os_error());
            }
            Ok(addr.svm_cid)
        }
    };
    let peer = cid(libc::getpeername)?;
    Ok(peer == libc::VMADDR_CID_LOCAL || peer == cid(libc::getsockname)?)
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
            Acceptor::Raw { fd: l, host_only } => loop {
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
                        // Not an accept failure: the next accept must not
                        // back off, or code in the guest could stall the
                        // host's connections by connecting over and over.
                        if *host_only && vsock_peer_is_local(&std)? {
                            tracing::debug!(
                                "refused a vsock connection from inside the guest on an auth=none listener"
                            );
                            continue;
                        }
                        return Ok(Conn::Unix(UnixStream::from_std(std)?));
                    }
                    Ok(Err(e)) => return Err(e),
                    Err(_would_block) => continue,
                }
            },
        }
    }

    /// Connections as a stream, each holding a slot of `limit`, closed
    /// unless it opens HTTP/2 within `HANDSHAKE_TIMEOUT`, and closed once it
    /// sits `idle` with no open stream.
    pub fn incoming(
        self,
        limit: ConnectionLimit,
        idle: Option<Duration>,
    ) -> impl Stream<Item = io::Result<Guarded<Conn>>> + Send {
        futures::stream::unfold((self, limit), move |(acceptor, limit)| async move {
            let (c, slot) = limit.accept(|| acceptor.accept()).await;
            Some((Ok(Guarded::new(c, slot, Timeout::Http2Handshake(HANDSHAKE_TIMEOUT), idle)), (acceptor, limit)))
        })
    }
}

pub enum Conn {
    Tcp(TcpStream),
    Unix(UnixStream),
}

/// Each request finds its connection's [`Streams`] among its extensions.
impl tonic::transport::server::Connected for Guarded<Conn> {
    type ConnectInfo = Streams;
    fn connect_info(&self) -> Self::ConnectInfo {
        self.streams()
    }
}

/// How long a gRPC client has to complete the opening of HTTP/2: the
/// connection preface and its first SETTINGS frame. The idle timeout and
/// HTTP/2 keepalive pings cover the connection after that.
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

/// The requests open on one connection. A connection is idle only while
/// none is, however long a quiet stream lasts.
#[derive(Clone, Default)]
pub struct Streams(Arc<StreamsState>);

#[derive(Default)]
struct StreamsState {
    open: AtomicUsize,
    /// The connection's reader, woken when its last stream ends so the
    /// idle timer starts then.
    reader: Mutex<Option<Waker>>,
}

impl Streams {
    /// Counts a request as open until the returned guard drops.
    pub fn open(&self) -> StreamGuard {
        self.0.open.fetch_add(1, Ordering::SeqCst);
        StreamGuard(self.clone())
    }

    fn any_open(&self, reader: &Waker) -> bool {
        let mut slot = self.0.reader.lock().unwrap_or_else(|e| e.into_inner());
        if !slot.as_ref().is_some_and(|w| w.will_wake(reader)) {
            *slot = Some(reader.clone());
        }
        self.0.open.load(Ordering::SeqCst) > 0
    }
}

pub struct StreamGuard(Streams);

impl Drop for StreamGuard {
    fn drop(&mut self) {
        let state = &self.0.0;
        if state.open.fetch_sub(1, Ordering::SeqCst) == 1
            && let Some(w) = state.reader.lock().unwrap_or_else(|e| e.into_inner()).as_ref()
        {
            w.wake_by_ref();
        }
    }
}

/// A response body that keeps its request counted as open until it is
/// sent or dropped.
pub struct Tracked<B> {
    inner: B,
    _open: Option<StreamGuard>,
}

impl<B> Tracked<B> {
    pub fn new(inner: B, open: Option<StreamGuard>) -> Self {
        Tracked { inner, _open: open }
    }
}

impl<B: http_body::Body + Unpin> http_body::Body for Tracked<B> {
    type Data = B::Data;
    type Error = B::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<http_body::Frame<B::Data>, B::Error>>> {
        Pin::new(&mut self.inner).poll_frame(cx)
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> http_body::SizeHint {
        self.inner.size_hint()
    }
}

/// Counts each gRPC request as open on its connection's [`Streams`].
#[derive(Clone)]
pub struct TrackStreams<S>(S);

#[derive(Clone)]
pub struct TrackStreamsLayer;

impl<S> tower::Layer<S> for TrackStreamsLayer {
    type Service = TrackStreams<S>;

    fn layer(&self, inner: S) -> TrackStreams<S> {
        TrackStreams(inner)
    }
}

impl<S, B, R> tower::Service<axum::http::Request<B>> for TrackStreams<S>
where
    S: tower::Service<axum::http::Request<B>, Response = axum::http::Response<R>>,
    S::Future: Send + 'static,
{
    type Response = axum::http::Response<Tracked<R>>;
    type Error = S::Error;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, S::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), S::Error>> {
        self.0.poll_ready(cx)
    }

    fn call(&mut self, req: axum::http::Request<B>) -> Self::Future {
        let open = req.extensions().get::<Streams>().map(Streams::open);
        let response = self.0.call(req);
        Box::pin(async move { Ok(response.await?.map(|body| Tracked::new(body, open))) })
    }
}

const H2_PREFACE: &[u8; 24] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";
const FRAME_HEADER: usize = 9;
const PING: u8 = 6;

/// Follows the bytes a client sends: the HTTP/2 preface and the frame
/// headers after it, or anything else, which is taken for HTTP/1.
#[derive(Default)]
struct Frames {
    preface: usize,
    http2: Option<bool>,
    header: [u8; FRAME_HEADER],
    header_len: usize,
    payload_left: usize,
    complete: u64,
}

impl Frames {
    /// Takes the next bytes read. Returns whether they show the client
    /// doing anything but answering keepalive: any HTTP/1 byte, or an
    /// HTTP/2 frame other than PING.
    fn feed(&mut self, mut bytes: &[u8]) -> bool {
        let mut active = false;
        while !bytes.is_empty() {
            match self.http2 {
                Some(false) => return true,
                None => {
                    let want = &H2_PREFACE[self.preface..];
                    let n = want.len().min(bytes.len());
                    if bytes[..n] != want[..n] {
                        self.http2 = Some(false);
                        return true;
                    }
                    self.preface += n;
                    bytes = &bytes[n..];
                    active = true;
                    if self.preface == H2_PREFACE.len() {
                        self.http2 = Some(true);
                    }
                }
                Some(true) if self.header_len < FRAME_HEADER => {
                    let n = (FRAME_HEADER - self.header_len).min(bytes.len());
                    self.header[self.header_len..self.header_len + n].copy_from_slice(&bytes[..n]);
                    self.header_len += n;
                    bytes = &bytes[n..];
                    if self.header_len == FRAME_HEADER {
                        let [a, b, c] = [self.header[0], self.header[1], self.header[2]].map(usize::from);
                        self.payload_left = a << 16 | b << 8 | c;
                        active |= self.header[3] != PING;
                        if self.payload_left == 0 {
                            self.frame_done();
                        }
                    }
                }
                Some(true) => {
                    let n = self.payload_left.min(bytes.len());
                    self.payload_left -= n;
                    bytes = &bytes[n..];
                    if self.payload_left == 0 {
                        self.frame_done();
                    }
                }
            }
        }
        active
    }

    fn frame_done(&mut self) {
        self.header_len = 0;
        self.complete += 1;
    }

    /// Whether the HTTP/2 preface and the whole first frame have arrived.
    fn handshaken(&self) -> bool {
        self.complete > 0
    }
}

struct Idle {
    after: Duration,
    sleep: Pin<Box<Sleep>>,
    /// A stream was open when the reader last looked.
    busy: bool,
}

/// A connection holding a slot of its listener's [`ConnectionLimit`], closed
/// with `TimedOut` when its [`Timeout`] passes, or once no request has been
/// open and the client has sent nothing but keepalive for its idle time.
pub struct Guarded<C> {
    inner: C,
    _slot: OwnedSemaphorePermit,
    /// Until the connection has opened: the first byte, or the HTTP/2 handshake.
    opening: Option<Pin<Box<Sleep>>>,
    handshake: bool,
    frames: Frames,
    streams: Streams,
    idle: Option<Idle>,
    write_stall: Option<Duration>,
    stalled: Option<Pin<Box<Sleep>>>,
}

impl<C> Guarded<C> {
    pub fn new(inner: C, slot: OwnedSemaphorePermit, timeout: Timeout, idle: Option<Duration>) -> Self {
        let (open_within, handshake, write_stall) = match timeout {
            Timeout::Http2Handshake(d) => (Some(d), true, None),
            Timeout::Http(d) => (d, false, d),
        };
        Self {
            inner,
            _slot: slot,
            opening: open_within.map(|d| Box::pin(tokio::time::sleep(d))),
            handshake,
            frames: Frames::default(),
            streams: Streams::default(),
            idle: idle.map(|after| Idle { after, sleep: Box::pin(tokio::time::sleep(after)), busy: false }),
            write_stall,
            stalled: None,
        }
    }

    /// The requests open on this connection, for whoever serves it to count.
    pub fn streams(&self) -> Streams {
        self.streams.clone()
    }

    /// Notes bytes read: disarms the opening deadline once the connection
    /// has opened (any byte for HTTP, the preface and the whole first frame
    /// for HTTP/2), and restarts the idle timer on anything but keepalive.
    fn received(&mut self, bytes: &[u8]) {
        let active = self.frames.feed(bytes);
        let opened = if self.handshake { self.frames.handshaken() } else { !bytes.is_empty() };
        if opened {
            self.opening = None;
        }
        if active && let Some(idle) = &mut self.idle {
            idle.sleep.as_mut().reset(Instant::now() + idle.after);
        }
    }

    /// Whether the connection sat idle too long. The timer starts over
    /// whenever the last open stream ends.
    fn idled_out(&mut self, cx: &mut Context<'_>) -> bool {
        let Some(idle) = &mut self.idle else { return false };
        if self.streams.any_open(cx.waker()) {
            idle.busy = true;
            return false;
        }
        if std::mem::take(&mut idle.busy) {
            idle.sleep.as_mut().reset(Instant::now() + idle.after);
        }
        idle.sleep.as_mut().poll(cx).is_ready()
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
                self.received(&buf.filled()[before..]);
                Poll::Ready(r)
            }
            Poll::Pending => {
                let expired = self.opening.as_mut().is_some_and(|sleep| sleep.as_mut().poll(cx).is_ready());
                if expired || self.idled_out(cx) { Poll::Ready(Err(timed_out())) } else { Poll::Pending }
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
            assert!(fd(stdio).bind().await.is_err(), "{stdio} accepted");
        }
        let file = tempfile::tempfile().unwrap();
        let err = fd(&format!("fd://{}", file.as_raw_fd())).bind().await.err().expect("a file is refused");
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
        let connected = std::os::unix::net::UnixStream::pair().unwrap().0;
        let err = fd(&format!("fd://{}", connected.as_raw_fd())).bind().await.err().expect("a stream is refused");
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
        assert!(check_unique(&[fd("fd://7"), fd("unix:///x"), fd("fd://7")]).is_err());
        assert!(check_unique(&[fd("fd://7"), fd("fd://8")]).is_ok());
        assert!(check_unique(&[fd("unix:///a"), fd("unix:///a?auth=none")]).is_err());
        assert!(check_unique(&[fd("unix:///a"), fd("unix:///b")]).is_ok());
    }
}
