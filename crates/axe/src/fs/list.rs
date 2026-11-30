//! Directory listings.

use std::collections::VecDeque;
use std::ffi::OsString;
use std::os::fd::OwnedFd;
use std::os::unix::ffi::OsStrExt;

use rustix::fs::{AtFlags, FileType, Mode, OFlags};

use super::{
    Entry, Final, Kind, MAX_ANCESTORS, MAX_DIR_ENTRIES, Root, Walk, dir_identity, entry, errno, escape, open_dir,
    open_subdir, read_dir_names_upto, stat_located,
};
use crate::error::{Error, Result};

/// Bounds on one listing.
#[derive(Debug, Clone, Copy)]
pub struct ListLimits {
    /// Most entries, counting every name read from a directory.
    pub max_entries: usize,
    /// Most bytes of returned names. Names are relative paths, so a deep
    /// tree costs more than its entry count suggests.
    pub max_name_bytes: usize,
}

impl Root {
    /// Lists a directory. `max_depth` 1 lists direct children; `None` is
    /// unlimited. Listings fail with `InvalidArgument` past either limit.
    /// Names are relative to the listed directory, in lexical order with
    /// each directory before its contents. Symlinks are reported with their
    /// target's metadata and never descended into; broken or escaping ones
    /// are omitted.
    pub fn list(&self, request: &str, max_depth: Option<usize>, limits: ListLimits) -> Result<Vec<Entry>> {
        let too_many = || {
            Error::InvalidArgument(format!(
                "listing exceeds {} entries or {} bytes of names; limit the depth or list a subdirectory",
                limits.max_entries, limits.max_name_bytes
            ))
        };
        let (mut entries_left, mut bytes_left) = (limits.max_entries, limits.max_name_bytes);
        let mut sorted_names = |dir: &OwnedFd| -> Result<_> {
            let (mut names, complete) = read_dir_names_upto(dir, entries_left.min(MAX_DIR_ENTRIES))?;
            if !complete {
                return Err(too_many());
            }
            entries_left -= names.len();
            names.sort();
            Ok(names)
        };
        let loc = self.locate(request, Final::Follow, false)?;
        let dir = open_dir(&loc)?;
        let above = ancestry(&dir, self.id)?;
        let mut out = Vec::new();
        let names = sorted_names(&dir)?;
        // The current directory's path relative to the listed one. Each
        // level records its parent's length.
        let mut prefix: Vec<u8> = Vec::new();
        let mut walk = Walk::new(dir, names, 0)?;
        loop {
            let Some(name) = walk.next_name() else {
                match walk.ascend()? {
                    Some(len) => prefix.truncate(len),
                    None => break,
                }
                continue;
            };
            let Ok(st) = rustix::fs::statat(walk.dir(), &name, AtFlags::SYMLINK_NOFOLLOW) else { continue };
            let (st, symlink) = match FileType::from_raw_mode(st.st_mode) {
                FileType::Symlink => match self.stat_target(&walk, &above, name.clone()) {
                    Some(target) => (target, true),
                    None => continue,
                },
                _ => (st, false),
            };
            let parent = prefix.len();
            if parent > 0 {
                prefix.push(b'/');
            }
            prefix.extend_from_slice(name.as_bytes());
            let rel = String::from_utf8_lossy(&prefix).into_owned();
            bytes_left = bytes_left.checked_sub(rel.len()).ok_or_else(too_many)?;
            let e = entry(rel, &st);
            let descend = e.kind == Kind::Directory && !symlink && max_depth.is_none_or(|m| walk.depth() < m);
            out.push(e);
            if descend && let Ok(child) = open_subdir(walk.dir(), &name) {
                let names = sorted_names(&child)?;
                walk.descend(child, names, parent)?;
            } else {
                prefix.truncate(parent);
            }
        }
        Ok(out)
    }

    /// The metadata of what symlink `name` in the walk's directory points
    /// to, resolved from that directory. `above` holds the identities above
    /// the walk's starting directory.
    fn stat_target(&self, walk: &Walk<usize>, above: &[(u64, u64)], name: OsString) -> Option<rustix::fs::Stat> {
        let ancestors: Vec<_> = walk.ancestors().chain(above.iter().copied()).collect();
        let base = walk.dir().try_clone().ok()?;
        let loc = self.resolve(base, &ancestors, VecDeque::from([name]), Final::Follow, false).ok()?;
        stat_located(&loc).ok().flatten()
    }
}

/// The identities of the directories above `dir`, nearest first, up to and
/// including the root, whose identity is `root`.
fn ancestry(dir: &OwnedFd, root: (u64, u64)) -> Result<Vec<(u64, u64)>> {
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
