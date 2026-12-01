//! Dialing axed over TCP, a Unix socket, or vsock.

use std::io;
use std::os::fd::{FromRawFd, OwnedFd};
use std::time::Duration;

use hyper_util::rt::TokioIo;
use tonic::transport::{Channel, Endpoint};

const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

pub async fn channel(addr: &str) -> Result<Channel, String> {
    if let Some(path) = addr.strip_prefix("unix://") {
        let path = path.to_string();
        return dial(move || {
            let path = path.clone();
            async move { tokio::net::UnixStream::connect(path).await }
        })
        .await
        .map_err(|e| format!("connect {addr}: {}", with_causes(&e)));
    }
    if let Some(rest) = addr.strip_prefix("vsock://") {
        let (cid, port) = rest.split_once(':').ok_or_else(|| format!("{addr}: expected vsock://cid:port"))?;
        let cid: u32 = cid.parse().map_err(|e| format!("vsock cid: {e}"))?;
        let port: u32 = port.parse().map_err(|e| format!("vsock port: {e}"))?;
        return dial(move || async move {
            tokio::task::spawn_blocking(move || vsock_connect(cid, port)).await.map_err(io::Error::other)?
        })
        .await
        .map_err(|e| format!("connect {addr}: {}", with_causes(&e)));
    }
    let url = if addr.contains("://") { addr.to_string() } else { format!("http://{addr}") };
    Endpoint::from_shared(url)
        .map_err(|e| format!("invalid address {addr}: {e}"))?
        .connect_timeout(CONNECT_TIMEOUT)
        .tcp_nodelay(true)
        .http2_keep_alive_interval(Duration::from_secs(20))
        .connect()
        .await
        .map_err(|e| {
            let e = with_causes(&e);
            format!("connect {addr}: {e}; is axed listening there? axectl uses its gRPC port, 9090 by default")
        })
}

/// `e` and its sources: tonic's transport error alone says only "transport
/// error", and the cause, such as a refused connection, is in a source.
fn with_causes(e: &(dyn std::error::Error + 'static)) -> String {
    let mut out = e.to_string();
    let mut source = e.source();
    while let Some(s) = source {
        out.push_str(": ");
        out.push_str(&s.to_string());
        source = s.source();
    }
    out
}

async fn dial<F, Fut>(connect: F) -> Result<Channel, tonic::transport::Error>
where
    F: Fn() -> Fut + Send + Clone + 'static,
    Fut: std::future::Future<Output = io::Result<tokio::net::UnixStream>> + Send + 'static,
{
    // The URI is required by the API but unused: the connector picks the
    // socket.
    Endpoint::from_static("http://axed")
        .connect_timeout(CONNECT_TIMEOUT)
        .connect_with_connector(tower::service_fn(move |_| {
            let connect = connect.clone();
            async move { connect().await.map(TokioIo::new) }
        }))
        .await
}

/// Connects a vsock stream, blocking until the peer answers. Tokio drives any stream socket through its Unix
/// stream type, which only issues read, write and shutdown calls.
fn vsock_connect(cid: u32, port: u32) -> io::Result<tokio::net::UnixStream> {
    // SAFETY: plain socket syscalls; the fd is owned immediately.
    let fd = unsafe {
        let fd = libc::socket(libc::AF_VSOCK, libc::SOCK_STREAM | libc::SOCK_CLOEXEC, 0);
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        let owned = OwnedFd::from_raw_fd(fd);
        let mut addr: libc::sockaddr_vm = std::mem::zeroed();
        addr.svm_family = libc::AF_VSOCK as libc::sa_family_t;
        addr.svm_cid = cid;
        addr.svm_port = port;
        let len = std::mem::size_of::<libc::sockaddr_vm>() as libc::socklen_t;
        if libc::connect(fd, (&raw const addr).cast(), len) < 0 {
            return Err(io::Error::last_os_error());
        }
        owned
    };
    let std = std::os::unix::net::UnixStream::from(fd);
    std.set_nonblocking(true)?;
    tokio::net::UnixStream::from_std(std)
}

#[cfg(test)]
mod tests {
    #[tokio::test]
    async fn connect_errors_name_the_cause() {
        let free = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = free.local_addr().unwrap().to_string();
        drop(free);
        let err = super::channel(&addr).await.unwrap_err();
        assert!(err.to_lowercase().contains("refused"), "{err}");
        let err = super::channel("unix:///nonexistent/axed.sock").await.unwrap_err();
        assert!(err.contains("No such file or directory"), "{err}");
    }
}
