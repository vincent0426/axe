//! Bearer-token authentication, wire-compatible with sandboxd: the token is
//! accepted as `Authorization: Bearer <token>` or `X-Sandboxd-Token`, and
//! only its SHA-256 digest is held in memory.
//!
//! A token from `--auth-token-file` is reloaded when the file changes and on
//! SIGHUP. The previous token stays valid for [`GRACE`] after a change, so
//! clients can switch without failed calls.

use std::os::fd::AsFd;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use sha2::{Digest, Sha256};

pub const TOKEN_HEADER: &str = "x-sandboxd-token";

/// How long the previous token is still accepted after a reload.
pub const GRACE: Duration = Duration::from_secs(60);

type Sha = [u8; 32];

#[derive(Clone, Default)]
pub struct Token(Option<Arc<RwLock<Digests>>>);

struct Digests {
    current: Sha,
    /// The token before the last reload, and when it stops working.
    previous: Option<(Sha, Instant)>,
}

impl Token {
    pub fn from_args(sha256_hex: Option<&str>, file: Option<&Path>) -> Result<Self, String> {
        let digest = match (sha256_hex, file) {
            (Some(_), Some(_)) => return Err("--auth-token-sha256 and --auth-token-file are mutually exclusive".into()),
            (Some(hex), None) => {
                let bytes = hex::decode(hex.trim()).map_err(|e| format!("auth token sha256: {e}"))?;
                <Sha>::try_from(bytes.as_slice())
                    .map_err(|_| format!("auth token sha256: want 32 bytes, got {}", bytes.len()))?
            }
            (None, Some(path)) => read_file(path)?,
            (None, None) => return Ok(Token(None)),
        };
        Ok(Token(Some(Arc::new(RwLock::new(Digests { current: digest, previous: None })))))
    }

    pub fn enabled(&self) -> bool {
        self.0.is_some()
    }

    /// Makes `digest` the token, keeping the old one valid until `now` plus
    /// [`GRACE`]. Returns whether anything changed.
    fn rotate(&self, digest: Sha, now: Instant) -> bool {
        let Some(d) = &self.0 else { return false };
        let mut d = d.write().unwrap_or_else(|e| e.into_inner());
        if d.current == digest {
            return false;
        }
        d.previous = Some((d.current, now + GRACE));
        d.current = digest;
        true
    }

    fn valid_at(&self, token: &str, now: Instant) -> bool {
        let Some(d) = &self.0 else { return true };
        let got: Sha = Sha256::digest(token.trim().as_bytes()).into();
        let d = d.read().unwrap_or_else(|e| e.into_inner());
        let previous = d.previous.filter(|(_, until)| now < *until).map(|(p, _)| p);
        // Both comparisons always run, so timing reveals nothing.
        equal(&got, &d.current) | previous.is_some_and(|p| equal(&got, &p))
    }

    fn valid(&self, token: &str) -> bool {
        self.valid_at(token, Instant::now())
    }

    fn valid_bearer(&self, header: &str) -> bool {
        header.split_once(' ').is_some_and(|(scheme, cred)| scheme.eq_ignore_ascii_case("bearer") && self.valid(cred))
    }

    /// Whether any presented credential matches.
    pub fn authorized<'a>(
        &self,
        authorization: impl IntoIterator<Item = &'a str>,
        token: impl IntoIterator<Item = &'a str>,
    ) -> bool {
        !self.enabled()
            || authorization.into_iter().any(|h| self.valid_bearer(h))
            || token.into_iter().any(|t| self.valid(t))
    }

    /// Rereads `path` and rotates to its token. An empty or unreadable file
    /// keeps the current token, with a warning.
    fn reload(&self, path: &Path) {
        match read_file(path) {
            Ok(digest) => {
                if self.rotate(digest, Instant::now()) {
                    tracing::info!(file = %path.display(), grace = ?GRACE, "auth token reloaded; the previous token works for the grace period");
                }
            }
            Err(e) => tracing::warn!(error = %e, "keeping the current auth token"),
        }
    }
}

fn equal(a: &Sha, b: &Sha) -> bool {
    a.iter().zip(b.iter()).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

fn read_file(path: &Path) -> Result<Sha, String> {
    #[allow(clippy::disallowed_methods, reason = "the operator's --auth-token-file, not a client path")]
    let raw = std::fs::read_to_string(path).map_err(|e| format!("read auth token file: {e}"))?;
    let token = raw.trim();
    if token.is_empty() {
        return Err("auth token file is empty".into());
    }
    Ok(Sha256::digest(token.as_bytes()).into())
}

/// Reloads `token` from `path` whenever an entry in its directory changes
/// (which covers editors that replace the file and Kubernetes swapping a
/// Secret's symlinks) and on SIGHUP. The watch and the signal handler are in
/// place when this returns, and the file is reread then, so a change made
/// since `token` was read is not missed. The future runs until the runtime
/// stops.
pub fn watch_file(token: Token, path: PathBuf) -> impl std::future::Future<Output = ()> {
    let mut hup = match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::hangup()) {
        Ok(s) => Some(s),
        Err(e) => {
            tracing::warn!(error = %e, "no SIGHUP handler; the auth token reloads only on file changes");
            None
        }
    };
    let inotify = watch_dir(&path)
        .inspect_err(|e| tracing::warn!(error = %e, "cannot watch the auth token file; reload it with SIGHUP"))
        .ok();
    token.reload(&path);
    async move {
        let mut buf = [0u8; 4096];
        loop {
            tokio::select! {
                Some(()) = async { hup.as_mut()?.recv().await } => {}
                Some(changed) = async {
                    let fd = inotify.as_ref()?;
                    Some(fd.readable().await.map(|mut guard| {
                        // Any event means rereading the file; drain them all.
                        while rustix::io::read(fd.get_ref().as_fd(), &mut buf).is_ok() {}
                        guard.clear_ready();
                    }))
                } => {
                    if let Err(e) = changed {
                        tracing::warn!(error = %e, "auth token watch failed; reload it with SIGHUP");
                        return std::future::pending().await;
                    }
                }
                else => return,
            }
            token.reload(&path);
        }
    }
}

fn watch_dir(path: &Path) -> std::io::Result<tokio::io::unix::AsyncFd<std::os::fd::OwnedFd>> {
    use rustix::fs::inotify::{self, CreateFlags, WatchFlags};
    let dir = match path.parent() {
        Some(p) if !p.as_os_str().is_empty() => p,
        _ => Path::new("."),
    };
    let fd = inotify::init(CreateFlags::CLOEXEC | CreateFlags::NONBLOCK)?;
    let events = WatchFlags::CREATE
        | WatchFlags::MOVED_TO
        | WatchFlags::MOVED_FROM
        | WatchFlags::CLOSE_WRITE
        | WatchFlags::DELETE
        | WatchFlags::ATTRIB;
    inotify::add_watch(&fd, dir, events)?;
    // SAFETY: OwnedFd always returns the descriptor it owns.
    unsafe { tokio::io::unix::AsyncFd::register(fd) }.map_err(|e| e.into_parts().1)
}

#[derive(Clone)]
pub struct GrpcAuth(pub Token);

impl tonic::service::Interceptor for GrpcAuth {
    fn call(&mut self, req: tonic::Request<()>) -> Result<tonic::Request<()>, tonic::Status> {
        let md = req.metadata();
        let auth = md.get_all("authorization").iter().filter_map(|v| v.to_str().ok());
        let token = md.get_all(TOKEN_HEADER).iter().filter_map(|v| v.to_str().ok());
        if self.0.authorized(auth, token) {
            Ok(req)
        } else {
            Err(tonic::Status::unauthenticated("missing or invalid bearer token"))
        }
    }
}

#[cfg(test)]
#[allow(clippy::disallowed_methods, reason = "tests write their own token files")]
mod tests {
    use super::*;

    fn file(dir: &Path, token: &str) -> PathBuf {
        let path = dir.join("token");
        std::fs::write(&path, token).unwrap();
        path
    }

    #[test]
    fn the_previous_token_works_only_for_the_grace_period() {
        let dir = tempfile::tempdir().unwrap();
        let token = Token::from_args(None, Some(&file(dir.path(), "old\n"))).unwrap();
        let now = Instant::now();
        assert!(token.rotate(Sha256::digest(b"new").into(), now));
        assert!(token.valid_at("new", now));
        assert!(token.valid_at("old", now + GRACE - Duration::from_secs(1)));
        assert!(!token.valid_at("old", now + GRACE));
        assert!(!token.valid_at("other", now));
        assert!(!token.rotate(Sha256::digest(b"new").into(), now), "the same token again changes nothing");
    }

    #[test]
    fn an_empty_or_missing_file_keeps_the_current_token() {
        let dir = tempfile::tempdir().unwrap();
        let path = file(dir.path(), "old");
        let token = Token::from_args(None, Some(&path)).unwrap();
        std::fs::write(&path, "  \n").unwrap();
        token.reload(&path);
        assert!(token.valid("old"));
        std::fs::remove_file(&path).unwrap();
        token.reload(&path);
        assert!(token.valid("old"));
        std::fs::write(&path, "new").unwrap();
        token.reload(&path);
        assert!(token.valid("new") && token.valid("old"), "the old token is in its grace period");
    }

    #[tokio::test]
    async fn replacing_the_file_reloads_the_token() {
        let dir = tempfile::tempdir().unwrap();
        let path = file(dir.path(), "old");
        let token = Token::from_args(None, Some(&path)).unwrap();
        tokio::spawn(watch_file(token.clone(), path.clone()));
        // Replace the file the way an editor or Kubernetes does: write
        // elsewhere and rename over it.
        let staged = dir.path().join("staged");
        std::fs::write(&staged, "new").unwrap();
        std::fs::rename(&staged, &path).unwrap();
        for _ in 0..200 {
            if token.valid("new") {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("the replaced token was not loaded");
    }

    #[tokio::test]
    async fn a_change_before_the_watch_starts_is_not_missed() {
        let dir = tempfile::tempdir().unwrap();
        let path = file(dir.path(), "old");
        let token = Token::from_args(None, Some(&path)).unwrap();
        std::fs::write(&path, "new").unwrap();
        let _watch = watch_file(token.clone(), path);
        assert!(token.valid("new"));
    }
}
