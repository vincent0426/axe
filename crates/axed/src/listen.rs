//! Where axed accepts connections.
//!
//! Sandboxes reach their guest daemon in different ways: TCP for containers,
//! gVisor and networked microVMs; vsock for Kata and Firecracker guests
//! without guest networking; a Unix socket for a supervisor or a bind-mounted
//! host socket; an inherited descriptor for socket activation or a socket a
//! provider's init already bound. All of them serve the same gRPC API.

use std::io;
use std::net::SocketAddr;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::path::PathBuf;
use std::pin::Pin;
use std::task::{Context, Poll};

use futures::Stream;
use tokio::io::unix::AsyncFd;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpListener, TcpStream, UnixListener, UnixStream};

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
                // SAFETY: the operator handed this descriptor to us; we own it now.
                let owned = unsafe { OwnedFd::from_raw_fd(*fd) };
                set_nonblocking(&owned)?;
                Acceptor::Raw(register(owned)?)
            }
        })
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

    /// Connections as a stream, skipping per-connection accept errors so one
    /// bad client cannot stop the listener.
    pub fn incoming(self) -> impl Stream<Item = io::Result<Conn>> + Send {
        futures::stream::unfold(self, |acceptor| async move {
            loop {
                match acceptor.accept().await {
                    Ok(c) => return Some((Ok(c), acceptor)),
                    Err(e) => {
                        tracing::debug!(error = %e, "accept failed");
                        if matches!(e.raw_os_error(), Some(libc::EMFILE | libc::ENFILE)) {
                            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                        }
                    }
                }
            }
        })
    }
}

pub enum Conn {
    Tcp(TcpStream),
    Unix(UnixStream),
}

impl tonic::transport::server::Connected for Conn {
    type ConnectInfo = ();
    fn connect_info(&self) -> Self::ConnectInfo {}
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
        assert!("tcp://0.0.0.0:9090?auth=none".parse::<Listen>().is_err(), "TCP always authenticates");
        assert!("http://x".parse::<Listen>().is_err());
    }
}
