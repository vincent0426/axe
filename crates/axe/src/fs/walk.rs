//! Depth-first directory walks that stay inside the tree they started in.
//!
//! A walk keeps only the current directory open, so depth is not bounded by
//! descriptors. It climbs back through `..`, checked against the identity
//! recorded on the way down: a subtree moved mid-walk must not steer the
//! walk elsewhere, including out of the root. Callers open children with
//! [`open_subdir`], which never follows a symlink.

use std::ffi::{OsStr, OsString};
use std::os::fd::OwnedFd;
use std::os::unix::ffi::OsStrExt;

use rustix::fs::{Mode, OFlags};

use super::{MAX_ANCESTORS, MAX_DIR_ENTRIES, errno, escape};
use crate::error::{Error, Result};

/// A walk in progress. Each open level carries caller data `T`.
pub(crate) struct Walk<T> {
    dir: OwnedFd,
    stack: Vec<Level<T>>,
}

struct Level<T> {
    id: (u64, u64),
    names: std::vec::IntoIter<OsString>,
    data: T,
}

impl<T> Walk<T> {
    /// Starts at `dir`, whose names the caller has read.
    pub(crate) fn new(dir: OwnedFd, names: Vec<OsString>, data: T) -> Result<Self> {
        let id = dir_identity(&dir)?;
        Ok(Walk { dir, stack: vec![Level { id, names: names.into_iter(), data }] })
    }

    /// The directory being visited.
    pub(crate) fn dir(&self) -> &OwnedFd {
        &self.dir
    }

    /// Open levels, 1 at the starting directory.
    pub(crate) fn depth(&self) -> usize {
        self.stack.len()
    }

    /// The identities of the directories above the current one, up to
    /// the starting directory, nearest first.
    pub(crate) fn ancestors(&self) -> impl Iterator<Item = (u64, u64)> + '_ {
        self.stack.iter().rev().skip(1).map(|l| l.id)
    }

    pub(crate) fn data(&self) -> &T {
        &self.top().data
    }

    #[allow(clippy::expect_used, reason = "a walk keeps its starting level until it ends")]
    pub(crate) fn data_mut(&mut self) -> &mut T {
        &mut self.stack.last_mut().expect("a walk has an open level").data
    }

    #[allow(clippy::expect_used, reason = "a walk keeps its starting level until it ends")]
    fn top(&self) -> &Level<T> {
        self.stack.last().expect("a walk has an open level")
    }

    /// The next unvisited name in the current directory.
    pub(crate) fn next_name(&mut self) -> Option<OsString> {
        self.stack.last_mut()?.names.next()
    }

    /// Replaces the current directory's unvisited names.
    pub(crate) fn refill(&mut self, names: Vec<OsString>) {
        if let Some(level) = self.stack.last_mut() {
            level.names = names.into_iter();
        }
    }

    /// Enters `child`, a subdirectory of the current directory.
    pub(crate) fn descend(&mut self, child: OwnedFd, names: Vec<OsString>, data: T) -> Result<()> {
        let id = dir_identity(&child)?;
        self.stack.push(Level { id, names: names.into_iter(), data });
        self.dir = child;
        Ok(())
    }

    /// Leaves the current directory, returning its data. `None` means it was
    /// the starting directory and the walk is over.
    #[allow(clippy::expect_used, reason = "a walk keeps its starting level until it ends")]
    pub(crate) fn ascend(&mut self) -> Result<Option<T>> {
        let left = self.stack.pop().expect("a walk has an open level");
        let Some(parent) = self.stack.last() else { return Ok(None) };
        self.dir = reopen_parent(&self.dir, parent.id)?;
        Ok(Some(left.data))
    }
}

pub(crate) fn open_subdir(dir: &OwnedFd, name: &OsStr) -> rustix::io::Result<OwnedFd> {
    rustix::fs::openat(
        dir,
        name,
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    )
}

/// Opens the parent of `dir`, failing unless its identity is `expected`.
pub(crate) fn reopen_parent(dir: &OwnedFd, expected: (u64, u64)) -> Result<OwnedFd> {
    let parent = rustix::fs::openat(dir, "..", OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC, Mode::empty())
        .map_err(|e| errno("open parent", e))?;
    if dir_identity(&parent)? != expected {
        return Err(Error::Conflict("directory was moved during the operation".into()));
    }
    Ok(parent)
}

/// The names in a directory, failing past [`MAX_DIR_ENTRIES`].
pub(crate) fn read_dir_names(dir: &OwnedFd) -> Result<Vec<OsString>> {
    match read_dir_names_upto(dir, MAX_DIR_ENTRIES)? {
        (names, true) => Ok(names),
        _ => Err(Error::ResourceExhausted(format!("a directory holds more than {MAX_DIR_ENTRIES} entries"))),
    }
}

/// Up to `limit` names from a directory, and whether that was all of them.
pub(crate) fn read_dir_names_upto(dir: &OwnedFd, limit: usize) -> Result<(Vec<OsString>, bool)> {
    let fd = rustix::fs::openat(dir, ".", OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC, Mode::empty())
        .map_err(|e| errno("open directory", e))?;
    let mut names = Vec::new();
    for e in rustix::fs::Dir::read_from(&fd).map_err(|e| errno("read directory", e))? {
        let e = e.map_err(|e| errno("read directory", e))?;
        let name = e.file_name().to_bytes();
        if name != b"." && name != b".." {
            if names.len() >= limit {
                return Ok((names, false));
            }
            names.push(OsStr::from_bytes(name).to_os_string());
        }
    }
    Ok((names, true))
}

pub(crate) fn dir_identity(fd: &OwnedFd) -> Result<(u64, u64)> {
    let st = rustix::fs::fstat(fd).map_err(|e| errno("stat", e))?;
    Ok((st.st_dev, st.st_ino))
}

/// The identities of the directories above `dir`, nearest first, up to and
/// including the root, whose identity is `root`.
pub(crate) fn ancestry(dir: &OwnedFd, root: (u64, u64)) -> Result<Vec<(u64, u64)>> {
    let mut ids = Vec::new();
    let mut cur = dir.try_clone().map_err(|e| Error::io("dup", e))?;
    let mut id = dir_identity(&cur)?;
    while id != root {
        if ids.len() >= MAX_ANCESTORS {
            return Err(Error::InvalidArgument("directory tree is too deep".into()));
        }
        cur = rustix::fs::openat(&cur, "..", OFlags::PATH | OFlags::DIRECTORY | OFlags::CLOEXEC, Mode::empty())
            .map_err(|e| errno("open parent", e))?;
        let parent = dir_identity(&cur)?;
        if parent == id {
            return Err(escape());
        }
        ids.push(parent);
        id = parent;
    }
    Ok(ids)
}
