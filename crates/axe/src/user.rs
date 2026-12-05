//! Resolving user specs against `/etc/passwd`.

use std::io::Read;
use std::path::Path;
use std::sync::Arc;

use rustix::fs::{FileType, Mode, OFlags};
use rustix::io::Errno;

use crate::error::{Error, Result};
use crate::process::{Account, User};

/// Sandboxed code can rewrite `/etc/passwd`; a real one is far smaller.
const MAX_FILE_BYTES: u64 = 1 << 20;

impl User {
    /// Resolves a name, a uid, or `uid:gid`. A name or uid is looked up in
    /// `/etc/passwd`, and an entry found there becomes the user's
    /// [`Account`]; a uid with no entry gets a gid equal to the uid. An
    /// unknown name fails with `NotFound`.
    ///
    /// This reads a file sandboxed code may control, refusing anything but
    /// a regular file of at most 1 MiB. It blocks, so async callers should
    /// run it off the runtime (`spawn_blocking`).
    pub fn resolve(spec: &str) -> Result<User> {
        resolve_in(Path::new("/etc/passwd"), spec)
    }
}

fn resolve_in(passwd: &Path, spec: &str) -> Result<User> {
    let numeric = |s: &str| s.parse::<u32>().ok();
    if let Some((u, g)) = spec.split_once(':') {
        return match (numeric(u), numeric(g)) {
            (Some(uid), Some(gid)) => Ok(User::ids(uid, gid)),
            _ => Err(Error::InvalidArgument(format!("user {spec:?} must be a name, uid, or uid:gid"))),
        };
    }
    if spec.is_empty() {
        return Err(Error::InvalidArgument("user must be a name, uid, or uid:gid".into()));
    }
    let uid = numeric(spec);
    let text = read_account_file(passwd)?;
    let entry = text
        .lines()
        .map(|l| l.split(':').collect::<Vec<_>>())
        .find(|f| f.len() >= 4 && (f[0] == spec || uid.is_some_and(|uid| numeric(f[2]) == Some(uid))));
    match (entry, uid) {
        (Some(f), _) => match (numeric(f[2]), numeric(f[3])) {
            (Some(uid), Some(gid)) => {
                // As login does for an entry without a home directory.
                let home = f.get(5).copied().filter(|h| !h.is_empty()).unwrap_or("/");
                let account = Account { name: f[0].to_string(), home: home.to_string() };
                Ok(User { uid, gid, account: Some(Arc::new(account)) })
            }
            _ => Err(Error::FailedPrecondition(format!("malformed {} entry for {spec:?}", passwd.display()))),
        },
        (None, Some(uid)) => Ok(User::ids(uid, uid)),
        (None, None) => Err(Error::NotFound(format!("no such user {spec:?}"))),
    }
}

/// An account database's contents; empty if there is none.
fn read_account_file(path: &Path) -> Result<String> {
    let flags = OFlags::RDONLY | OFlags::NONBLOCK | OFlags::NOFOLLOW | OFlags::CLOEXEC;
    let fd = match rustix::fs::open(path, flags, Mode::empty()) {
        Ok(fd) => fd,
        Err(Errno::NOENT) => return Ok(String::new()),
        Err(e) => return Err(Error::io(format!("open {}", path.display()), e.into())),
    };
    let st = rustix::fs::fstat(&fd).map_err(|e| Error::io(format!("stat {}", path.display()), e.into()))?;
    if FileType::from_raw_mode(st.st_mode) != FileType::RegularFile {
        return Err(Error::FailedPrecondition(format!("{} is not a regular file", path.display())));
    }
    let mut bytes = Vec::new();
    std::fs::File::from(fd)
        .take(MAX_FILE_BYTES + 1)
        .read_to_end(&mut bytes)
        .map_err(|e| Error::io(format!("read {}", path.display()), e))?;
    if bytes.len() as u64 > MAX_FILE_BYTES {
        return Err(Error::FailedPrecondition(format!("{} is larger than {MAX_FILE_BYTES} bytes", path.display())));
    }
    Ok(String::from_utf8_lossy(&bytes).into_owned())
}

#[cfg(test)]
#[allow(clippy::disallowed_methods, reason = "tests build their fixtures in temporary directories")]
mod tests {
    use std::time::{Duration, Instant};

    use super::*;

    const PASSWD: &str = "root:x:0:0:root:/root:/bin/sh\nalice:x:1000:1001::/home/alice:/bin/sh\nbad:x:7:oops::/:/bin/sh\n\
                          nohome:x:1002:1002:::/bin/sh\n";

    fn passwd(content: &str) -> (tempfile::TempDir, std::path::PathBuf) {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("passwd");
        std::fs::write(&path, content).unwrap();
        (tmp, path)
    }

    fn account(name: &str, home: &str) -> Option<Arc<Account>> {
        Some(Arc::new(Account { name: name.into(), home: home.into() }))
    }

    #[test]
    fn resolves_names_uids_and_pairs() {
        let (_tmp, path) = passwd(PASSWD);
        let alice = User { uid: 1000, gid: 1001, account: account("alice", "/home/alice") };
        assert_eq!(resolve_in(&path, "alice").unwrap(), alice);
        assert_eq!(resolve_in(&path, "1000").unwrap(), alice);
        assert_eq!(resolve_in(&path, "nohome").unwrap().account, account("nohome", "/"));
        assert_eq!(resolve_in(&path, "4242").unwrap(), User::ids(4242, 4242));
        assert_eq!(resolve_in(&path, "1000:1001").unwrap(), User::ids(1000, 1001));
        assert!(matches!(resolve_in(&path, "nobody-here"), Err(Error::NotFound(_))));
        assert!(matches!(resolve_in(&path, "a:b"), Err(Error::InvalidArgument(_))));
        assert!(matches!(resolve_in(&path, "bad"), Err(Error::FailedPrecondition(_))));
        let missing = path.with_file_name("missing");
        assert_eq!(resolve_in(&missing, "7").unwrap(), User::ids(7, 7));
    }

    #[test]
    fn refuses_a_fifo_without_blocking() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("passwd");
        rustix::fs::mknodat(rustix::fs::CWD, &path, FileType::Fifo, Mode::from_raw_mode(0o644), 0).unwrap();
        let start = Instant::now();
        assert!(matches!(resolve_in(&path, "alice"), Err(Error::FailedPrecondition(_))));
        assert!(start.elapsed() < Duration::from_secs(1));
    }

    #[test]
    fn refuses_symlinks_and_oversized_files() {
        let tmp = tempfile::tempdir().unwrap();
        let link = tmp.path().join("passwd");
        std::os::unix::fs::symlink("/dev/zero", &link).unwrap();
        assert!(resolve_in(&link, "alice").is_err());

        let big = tmp.path().join("big");
        std::fs::write(&big, vec![b'#'; MAX_FILE_BYTES as usize + 1]).unwrap();
        assert!(matches!(resolve_in(&big, "alice"), Err(Error::FailedPrecondition(_))));
    }
}
