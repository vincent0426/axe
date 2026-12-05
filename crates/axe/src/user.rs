//! Resolving user specs against `/etc/passwd` and `/etc/group`.

use std::collections::HashSet;
use std::io::Read;
use std::path::Path;
use std::sync::Arc;

use rustix::fs::{FileType, Mode, OFlags};
use rustix::io::Errno;

use crate::error::{Error, Result};
use crate::process::{Account, User};

/// Sandboxed code can rewrite `/etc/passwd` and `/etc/group`; real ones
/// are far smaller.
const MAX_FILE_BYTES: u64 = 1 << 20;

/// Every process started as the user keeps its group list. The kernel takes
/// up to 65536, which would be 256 KiB each; real accounts have a few dozen.
const MAX_GROUPS: usize = 4096;

impl User {
    /// Resolves a name, a uid, or `uid:gid`. A name or uid is looked up in
    /// `/etc/passwd`, and an entry found there becomes the user's
    /// [`Account`], with its groups from `/etc/group`; a uid with no entry
    /// gets a gid equal to the uid. An unknown name fails with `NotFound`.
    ///
    /// This reads files sandboxed code may control, refusing anything but
    /// a regular file of at most 1 MiB, and a user in more than 4096 groups.
    /// It blocks, so async callers should run it off the runtime
    /// (`spawn_blocking`).
    pub fn resolve(spec: &str) -> Result<User> {
        resolve_in(Path::new("/etc/passwd"), Path::new("/etc/group"), spec)
    }
}

fn resolve_in(passwd: &Path, group: &Path, spec: &str) -> Result<User> {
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
                let groups = groups_in(group, f[0], gid)?;
                let account = Account { name: f[0].to_string(), home: home.to_string(), groups };
                Ok(User { uid, gid, account: Some(Arc::new(account)) })
            }
            _ => Err(Error::FailedPrecondition(format!("malformed {} entry for {spec:?}", passwd.display()))),
        },
        (None, Some(uid)) => Ok(User::ids(uid, uid)),
        (None, None) => Err(Error::NotFound(format!("no such user {spec:?}"))),
    }
}

/// `gid`, then every group whose member list names `name`, each once.
/// Malformed lines are skipped, as glibc skips them.
fn groups_in(path: &Path, name: &str, gid: u32) -> Result<Vec<u32>> {
    let text = read_account_file(path)?;
    let mut groups = vec![gid];
    let mut seen = HashSet::from([gid]);
    for f in text.lines().map(|l| l.split(':').collect::<Vec<_>>()) {
        let Some(g) = f.get(2).and_then(|g| g.parse::<u32>().ok()) else { continue };
        if f.len() < 4 || !f[3].split(',').any(|m| m == name) || !seen.insert(g) {
            continue;
        }
        if groups.len() == MAX_GROUPS {
            return Err(Error::FailedPrecondition(format!("user {name:?} is in more than {MAX_GROUPS} groups")));
        }
        groups.push(g);
    }
    Ok(groups)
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
    use std::path::PathBuf;
    use std::time::{Duration, Instant};

    use super::*;

    const PASSWD: &str = "root:x:0:0:root:/root:/bin/sh\nalice:x:1000:1001::/home/alice:/bin/sh\nbad:x:7:oops::/:/bin/sh\n\
                          nohome:x:1002:1002:::/bin/sh\n";
    const GROUP: &str = "root:x:0:\nalice:x:1001:\nwheel:x:10:root,alice\nbroken:x:oops:alice\ndocker:x:999:bob,alice\n\
                         again:x:10:alice\n";

    struct Files {
        _tmp: tempfile::TempDir,
        passwd: PathBuf,
        group: PathBuf,
    }

    fn files(passwd: &str, group: &str) -> Files {
        let tmp = tempfile::tempdir().unwrap();
        let (p, g) = (tmp.path().join("passwd"), tmp.path().join("group"));
        std::fs::write(&p, passwd).unwrap();
        std::fs::write(&g, group).unwrap();
        Files { _tmp: tmp, passwd: p, group: g }
    }

    fn account(name: &str, home: &str, groups: &[u32]) -> Option<Arc<Account>> {
        Some(Arc::new(Account { name: name.into(), home: home.into(), groups: groups.to_vec() }))
    }

    #[test]
    fn resolves_names_uids_and_pairs() {
        let f = files(PASSWD, GROUP);
        let resolve = |spec| resolve_in(&f.passwd, &f.group, spec);
        let alice = User { uid: 1000, gid: 1001, account: account("alice", "/home/alice", &[1001, 10, 999]) };
        assert_eq!(resolve("alice").unwrap(), alice);
        assert_eq!(resolve("1000").unwrap(), alice);
        assert_eq!(resolve("nohome").unwrap().account, account("nohome", "/", &[1002]));
        assert_eq!(resolve("4242").unwrap(), User::ids(4242, 4242));
        assert_eq!(resolve("1000:1001").unwrap(), User::ids(1000, 1001));
        assert!(matches!(resolve("nobody-here"), Err(Error::NotFound(_))));
        assert!(matches!(resolve("a:b"), Err(Error::InvalidArgument(_))));
        assert!(matches!(resolve("bad"), Err(Error::FailedPrecondition(_))));
        let missing = f.passwd.with_file_name("missing");
        assert_eq!(resolve_in(&missing, &missing, "7").unwrap(), User::ids(7, 7));
        let no_groups = resolve_in(&f.passwd, &missing, "alice").unwrap();
        assert_eq!(no_groups.account, account("alice", "/home/alice", &[1001]));
    }

    #[test]
    fn refuses_a_user_in_too_many_groups() {
        let group = |n: usize| (0..n).map(|i| format!("g{i}:x:{}:alice\n", 2000 + i)).collect::<String>();
        let f = files(PASSWD, &group(MAX_GROUPS - 1));
        let groups = resolve_in(&f.passwd, &f.group, "alice").unwrap().account.unwrap().groups.len();
        assert_eq!(groups, MAX_GROUPS, "the primary group counts");
        let f = files(PASSWD, &group(MAX_GROUPS));
        assert!(matches!(resolve_in(&f.passwd, &f.group, "alice"), Err(Error::FailedPrecondition(_))));
    }

    #[test]
    fn refuses_a_fifo_without_blocking() {
        let f = files(PASSWD, GROUP);
        for path in [&f.passwd, &f.group] {
            std::fs::remove_file(path).unwrap();
            rustix::fs::mknodat(rustix::fs::CWD, path, FileType::Fifo, Mode::from_raw_mode(0o644), 0).unwrap();
            let start = Instant::now();
            assert!(matches!(resolve_in(&f.passwd, &f.group, "alice"), Err(Error::FailedPrecondition(_))));
            assert!(start.elapsed() < Duration::from_secs(1));
            std::fs::remove_file(path).unwrap();
            std::fs::write(path, if path == &f.passwd { PASSWD } else { GROUP }).unwrap();
        }
    }

    #[test]
    fn refuses_symlinks_and_oversized_files() {
        for target in ["passwd", "group"] {
            let f = files(PASSWD, GROUP);
            let path = if target == "passwd" { &f.passwd } else { &f.group };
            std::fs::remove_file(path).unwrap();
            std::os::unix::fs::symlink("/dev/zero", path).unwrap();
            assert!(resolve_in(&f.passwd, &f.group, "alice").is_err(), "{target}");

            std::fs::remove_file(path).unwrap();
            std::fs::write(path, vec![b'#'; MAX_FILE_BYTES as usize + 1]).unwrap();
            let r = resolve_in(&f.passwd, &f.group, "alice");
            assert!(matches!(r, Err(Error::FailedPrecondition(_))), "{target}");
        }
    }
}
