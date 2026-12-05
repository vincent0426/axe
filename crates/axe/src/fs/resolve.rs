//! Resolving request paths to descriptors without leaving the root.

use std::collections::VecDeque;
use std::ffi::OsString;
use std::os::fd::OwnedFd;
use std::os::unix::ffi::OsStringExt;
use std::path::{Component, Path, PathBuf};

use rustix::fs::{AtFlags, FileType, Mode, OFlags};
use rustix::io::Errno;

use super::{
    MAX_PATH_DEPTH, MAX_SYMLINKS, Owner, Root, dir_identity, errno, escape, not_found, reopen_parent, too_deep,
};
use crate::error::{Error, Result};
use crate::process::User;

/// A resolved location: `name` inside `dir`, or `dir` itself.
#[derive(Debug)]
pub(super) struct Located {
    pub(super) dir: OwnedFd,
    pub(super) name: Option<OsString>,
    /// The location is the root directory.
    pub(super) is_root: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Final {
    Follow,
    NoFollow,
}

impl Root {
    /// Opens (creating if needed) the directory every path is confined to.
    /// The root is strict: an absolute path outside it fails with
    /// `PermissionDenied`.
    pub fn new(path: impl AsRef<Path>) -> Result<Self> {
        let lexical = std::path::absolute(path.as_ref()).map_err(|e| Error::io("root path", e))?;
        std::fs::create_dir_all(&lexical).map_err(|e| Error::io(format!("create root {}", lexical.display()), e))?;
        let path = std::fs::canonicalize(&lexical).map_err(|e| Error::io("canonicalize root", e))?;
        let fd = rustix::fs::open(&path, OFlags::PATH | OFlags::DIRECTORY | OFlags::CLOEXEC, Mode::empty())
            .map_err(|e| errno("open root", e))?;
        let id = dir_identity(&fd)?;
        Ok(Root { fd, id, path, lexical: clean(&lexical), lenient: false, owner: Owner::default() })
    }

    /// The same root, giving every file, directory and symlink it creates
    /// to `user`, so processes running as that user can change them.
    ///
    /// A replaced file is a new file: it gets this owner, as it gets the
    /// mode its writer passes. A file written in place, a directory that
    /// already exists, and an entry moved within one filesystem keep the
    /// owner they have. Without `CAP_CHOWN`, what the root creates stays
    /// this process's, and the write still succeeds.
    pub fn owned_by(self, user: &User) -> Root {
        let own = (rustix::process::geteuid().as_raw(), rustix::process::getegid().as_raw());
        let owner = Some((user.uid, user.gid)).filter(|&ids| ids != own);
        Root { owner: Owner(owner), ..self }
    }

    /// The same directory, taking an absolute path outside the root as
    /// relative to it: `/etc/passwd` names `etc/passwd` under the root. This
    /// is the Agent Sandbox convention. Confinement is the same either way.
    pub fn lenient(&self) -> Result<Root> {
        Ok(Root {
            fd: self.dup_fd()?,
            id: self.id,
            path: self.path.clone(),
            lexical: self.lexical.clone(),
            lenient: true,
            owner: self.owner,
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// The part of an absolute path below the root, if it lies under it.
    fn below<'a>(&self, p: &'a Path) -> Option<&'a Path> {
        [&self.path, &self.lexical].into_iter().find_map(|r| p.strip_prefix(r).ok())
    }

    /// Refuses a path no file can have, or an absolute path outside a strict
    /// root, before anything touches the filesystem.
    pub(super) fn check_request(&self, request: &str) -> Result<()> {
        if request.contains('\0') {
            return Err(Error::InvalidArgument("path contains a NUL byte".into()));
        }
        let p = clean(Path::new(request));
        if !self.lenient && p.is_absolute() && self.below(&p).is_none() {
            return Err(escape());
        }
        Ok(())
    }

    /// Splits a request path into components below the root.
    #[allow(clippy::expect_used, reason = "strip_prefix(\"/\") runs only on absolute paths")]
    fn components(&self, request: &str) -> Result<VecDeque<OsString>> {
        self.check_request(request)?;
        let p = clean(Path::new(request));
        let rel: &Path =
            if p.is_absolute() { self.below(&p).unwrap_or_else(|| p.strip_prefix("/").expect("absolute")) } else { &p };
        let mut out = VecDeque::new();
        for c in rel.components() {
            match c {
                Component::Normal(n) => out.push_back(n.to_os_string()),
                Component::ParentDir => return Err(escape()),
                Component::CurDir | Component::RootDir | Component::Prefix(_) => {}
            }
        }
        Ok(out)
    }

    pub(crate) fn dup_fd(&self) -> Result<OwnedFd> {
        self.fd.try_clone().map_err(|e| Error::io("dup root", e))
    }

    /// Resolves `request`. With `create_parents`, missing intermediate
    /// directories are created (mode 0755). A missing final component is
    /// returned as a location, not an error.
    pub(super) fn locate(&self, request: &str, last: Final, create_parents: bool) -> Result<Located> {
        let queue = self.components(request)?;
        self.resolve(self.dup_fd()?, &[], queue, last, create_parents)
    }

    /// Resolves the components in `queue` starting at `base`, a directory
    /// in the root whose ancestors up to and including the root have the
    /// identities `ancestors`, nearest first. Climbing above `base` reopens
    /// `..` and checks it against them.
    #[allow(clippy::expect_used, reason = "the base descriptor never leaves the stack until the final return")]
    pub(super) fn resolve(
        &self,
        base: OwnedFd,
        ancestors: &[(u64, u64)],
        mut queue: VecDeque<OsString>,
        last: Final,
        create_parents: bool,
    ) -> Result<Located> {
        let mut stack = vec![base];
        let mut up = ancestors.iter();
        let mut links = 0;
        while let Some(name) = queue.pop_front() {
            if name == ".." {
                if stack.len() > 1 {
                    stack.pop();
                } else {
                    let &id = up.next().ok_or_else(escape)?;
                    stack[0] = reopen_parent(&stack[0], id)?;
                }
                continue;
            }
            if name == "." {
                continue;
            }
            let top = stack.last().expect("the base stays on the stack");
            let is_last = queue.is_empty();
            if is_last && last == Final::NoFollow {
                return Ok(Located { dir: stack.pop().expect("non-empty"), name: Some(name), is_root: false });
            }
            let fd = match rustix::fs::openat(
                top,
                &name,
                OFlags::PATH | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                Mode::empty(),
            ) {
                Ok(fd) => fd,
                Err(Errno::NOENT) if is_last => {
                    return Ok(Located { dir: stack.pop().expect("non-empty"), name: Some(name), is_root: false });
                }
                Err(Errno::NOENT) if create_parents => {
                    if stack.len() > MAX_PATH_DEPTH {
                        return Err(too_deep());
                    }
                    match rustix::fs::mkdirat(top, &name, Mode::from_raw_mode(0o755)) {
                        Ok(()) => self.owner.apply_at(top, &name, FileType::Directory)?,
                        Err(Errno::EXIST) => {}
                        Err(e) => return Err(errno("create parent directory", e)),
                    }
                    queue.push_front(name);
                    continue;
                }
                Err(Errno::NOENT | Errno::NOTDIR) => return Err(not_found()),
                Err(e) => return Err(errno("resolve path", e)),
            };
            let st = rustix::fs::fstat(&fd).map_err(|e| errno("stat", e))?;
            match FileType::from_raw_mode(st.st_mode) {
                FileType::Symlink => {
                    links += 1;
                    if links > MAX_SYMLINKS {
                        return Err(Error::InvalidArgument("too many levels of symbolic links".into()));
                    }
                    let target = rustix::fs::readlinkat(&fd, "", Vec::new()).map_err(|e| errno("readlink", e))?;
                    let target = PathBuf::from(OsString::from_vec(target.into_bytes()));
                    if target.is_absolute() {
                        let rel = self.below(&target).ok_or_else(escape)?;
                        stack = vec![self.dup_fd()?];
                        up = [].iter();
                        prepend(&mut queue, rel);
                    } else {
                        prepend(&mut queue, &target);
                    }
                }
                FileType::Directory if !is_last => {
                    if stack.len() > MAX_PATH_DEPTH {
                        return Err(too_deep());
                    }
                    stack.push(fd);
                }
                _ if !is_last => return Err(not_found()),
                _ => return Ok(Located { dir: stack.pop().expect("non-empty"), name: Some(name), is_root: false }),
            }
        }
        let is_root = stack.len() == 1 && up.len() == 0;
        let dir = stack.pop().expect("non-empty");
        Ok(Located { dir, name: None, is_root })
    }
}

pub(super) fn open_dir(loc: &Located) -> Result<OwnedFd> {
    let fd = match &loc.name {
        Some(name) => rustix::fs::openat(
            &loc.dir,
            name,
            OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::empty(),
        ),
        None => rustix::fs::openat(&loc.dir, ".", OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC, Mode::empty()),
    };
    fd.map_err(|e| match e {
        Errno::NOENT => not_found(),
        Errno::NOTDIR => Error::Conflict("path is a file, not a directory".into()),
        e => errno("open directory", e),
    })
}

pub(super) fn stat_located(loc: &Located) -> Result<Option<rustix::fs::Stat>> {
    let r = match &loc.name {
        Some(name) => rustix::fs::statat(&loc.dir, name, AtFlags::SYMLINK_NOFOLLOW),
        None => rustix::fs::fstat(&loc.dir),
    };
    match r {
        Ok(st) => Ok(Some(st)),
        Err(Errno::NOENT) => Ok(None),
        Err(e) => Err(errno("stat", e)),
    }
}

/// The last component of a request path, `/` for the root.
pub(super) fn display_name(request: &str) -> String {
    let p = Path::new("/").join(request.trim_start_matches('/'));
    let p = clean(&p);
    p.file_name().map_or_else(|| "/".to_string(), |n| n.to_string_lossy().into_owned())
}

fn prepend(queue: &mut VecDeque<OsString>, path: &Path) {
    for c in path.components().rev() {
        match c {
            Component::Normal(n) => queue.push_front(n.to_os_string()),
            Component::ParentDir => queue.push_front(OsString::from("..")),
            Component::CurDir | Component::RootDir | Component::Prefix(_) => {}
        }
    }
}

/// Lexical cleaning like Go's `filepath.Clean`.
pub(super) fn clean(path: &Path) -> PathBuf {
    let mut out: Vec<Component> = Vec::new();
    for c in path.components() {
        match c {
            Component::CurDir => {}
            Component::ParentDir => match out.last() {
                Some(Component::Normal(_)) => {
                    out.pop();
                }
                Some(Component::RootDir) => {}
                _ => out.push(c),
            },
            c => out.push(c),
        }
    }
    if out.is_empty() {
        return PathBuf::from(".");
    }
    out.iter().collect()
}
