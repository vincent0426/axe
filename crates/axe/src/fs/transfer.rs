//! Moving and copying entries and whole trees.

use std::ffi::OsStr;
use std::fs::File;
use std::io;
use std::os::fd::OwnedFd;
use std::path::Path;

use rustix::fs::{AtFlags, FileType, Mode, OFlags};
use rustix::io::Errno;

use super::{
    Final, MAX_ANCESTORS, PendingWrite, Root, SAFE_PERM, Transfer, Walk, WriteMode, dir_identity, errno, escape,
    not_found, open_dir, open_subdir, read_dir_names, remove_tree, rename_into_place, reopen_parent, stat_located,
    temp_name,
};
use crate::error::{Error, Result};

impl Root {
    /// Moves or copies `src` to `dst`. Symlinks are transferred as links.
    /// `overwrite` replaces a file with a file, never a directory.
    pub fn transfer(&self, src: &str, dst: &str, how: Transfer, overwrite: bool) -> Result<()> {
        // A destination outside a strict root fails even when the source is
        // missing.
        self.reject_outside(src)?;
        self.reject_outside(dst)?;
        let from = self.locate(src, Final::NoFollow, false)?;
        let Some(from_name) = from.name.as_deref() else {
            return Err(Error::InvalidArgument("cannot move or copy a directory into itself".into()));
        };
        let src_st = rustix::fs::statat(&from.dir, from_name, AtFlags::SYMLINK_NOFOLLOW).map_err(|e| match e {
            Errno::NOENT | Errno::NOTDIR => not_found(),
            e => errno("stat source", e),
        })?;
        let src_is_dir = FileType::from_raw_mode(src_st.st_mode) == FileType::Directory;

        let to = match self.locate(dst, Final::NoFollow, false) {
            Ok(to) => to,
            Err(Error::NotFound(_)) => {
                // Check before creating the missing parents, so a refused
                // transfer leaves nothing behind.
                if src_is_dir && self.nearest_existing_is_within(dst, &from.dir, from_name)? {
                    return Err(Error::InvalidArgument("cannot move or copy a directory into itself".into()));
                }
                self.locate(dst, Final::NoFollow, true)?
            }
            Err(e) => return Err(e),
        };
        let Some(to_name) = to.name.as_deref() else {
            return Err(Error::Conflict("destination exists; pass overwrite=true to replace a file".into()));
        };
        let src_id = dir_identity(&from.dir)?;
        let dst_id = dir_identity(&to.dir)?;
        if src_id == dst_id && from_name == to_name {
            return Err(Error::InvalidArgument("source and destination are the same path".into()));
        }
        if src_is_dir && self.is_within(&to.dir, &from.dir, from_name)? {
            return Err(Error::InvalidArgument("cannot move or copy a directory into itself".into()));
        }
        match rustix::fs::statat(&to.dir, to_name, AtFlags::SYMLINK_NOFOLLOW) {
            Ok(st) => {
                if !overwrite {
                    return Err(Error::Conflict("destination exists; pass overwrite=true to replace a file".into()));
                }
                if src_is_dir || FileType::from_raw_mode(st.st_mode) == FileType::Directory {
                    return Err(Error::Conflict("overwrite replaces a file with a file, never a directory".into()));
                }
            }
            Err(Errno::NOENT) => {}
            Err(e) => return Err(errno("stat destination", e)),
        }
        match how {
            Transfer::Move => match rustix::fs::renameat(&from.dir, from_name, &to.dir, to_name) {
                Ok(()) => Ok(()),
                Err(Errno::XDEV) => {
                    copy_entry(&from.dir, from_name, &to.dir, to_name)?;
                    match FileType::from_raw_mode(src_st.st_mode) {
                        FileType::Directory => remove_tree(&from.dir, from_name),
                        _ => rustix::fs::unlinkat(&from.dir, from_name, AtFlags::empty())
                            .map_err(|e| errno("remove source", e)),
                    }
                }
                Err(e) => Err(errno("rename", e)),
            },
            Transfer::Copy => copy_entry(&from.dir, from_name, &to.dir, to_name),
        }
    }

    /// Whether the nearest existing directory above `request` is
    /// `parent/name` or below it.
    fn nearest_existing_is_within(&self, request: &str, parent: &OwnedFd, name: &OsStr) -> Result<bool> {
        for ancestor in Path::new(request).ancestors().skip(1) {
            let loc = match self.locate(&ancestor.to_string_lossy(), Final::Follow, false) {
                Ok(loc) => loc,
                Err(Error::NotFound(_)) => continue,
                Err(e) => return Err(e),
            };
            return match stat_located(&loc)? {
                Some(st) if FileType::from_raw_mode(st.st_mode) == FileType::Directory => {
                    self.is_within(&open_dir(&loc)?, parent, name)
                }
                Some(_) => Ok(false),
                None => continue,
            };
        }
        Ok(false)
    }

    /// Whether directory `dir` is `parent/name` or below it.
    fn is_within(&self, dir: &OwnedFd, parent: &OwnedFd, name: &OsStr) -> Result<bool> {
        let Ok(target) = rustix::fs::statat(parent, name, AtFlags::SYMLINK_NOFOLLOW) else { return Ok(false) };
        let target = (target.st_dev, target.st_ino);
        let root = dir_identity(&self.fd)?;
        let mut cur = dir.try_clone().map_err(|e| Error::io("dup", e))?;
        let mut id = dir_identity(&cur)?;
        // Bounded because concurrent renames can keep moving the walk deeper.
        for _ in 0..MAX_ANCESTORS {
            if id == target {
                return Ok(true);
            }
            if id == root {
                return Ok(false);
            }
            cur = rustix::fs::openat(&cur, "..", OFlags::PATH | OFlags::DIRECTORY | OFlags::CLOEXEC, Mode::empty())
                .map_err(|e| errno("open parent", e))?;
            let parent = dir_identity(&cur)?;
            if parent == id {
                return Err(escape());
            }
            id = parent;
        }
        Err(Error::InvalidArgument("directory tree is too deep".into()))
    }
}

fn copy_entry(from: &OwnedFd, from_name: &OsStr, to: &OwnedFd, to_name: &OsStr) -> Result<()> {
    let st = rustix::fs::statat(from, from_name, AtFlags::SYMLINK_NOFOLLOW).map_err(|e| errno("stat", e))?;
    if FileType::from_raw_mode(st.st_mode) != FileType::Directory {
        return copy_leaf(from, from_name, &st, to, to_name);
    }
    let temp = temp_name();
    rustix::fs::mkdirat(to, &temp, Mode::from_raw_mode(0o700)).map_err(|e| errno("mkdir", e))?;
    let result = copy_tree(from, from_name, to, &temp, st.st_mode & SAFE_PERM)
        .and_then(|()| rustix::fs::renameat(to, &temp, to, to_name).map_err(|e| errno("rename", e)));
    if result.is_err() {
        let _ = remove_tree(to, &temp);
    }
    result
}

/// Copies directory `from/from_name` into the empty directory
/// `to/to_name`, then gives that `perm`.
fn copy_tree(from: &OwnedFd, from_name: &OsStr, to: &OwnedFd, to_name: &OsStr, perm: u32) -> Result<()> {
    /// The destination directory mirroring a source level, and the
    /// permissions it gets once filled.
    struct Mirror {
        dst: (u64, u64),
        perm: u32,
    }
    let src = open_subdir(from, from_name).map_err(|e| errno("open source", e))?;
    let mut dst = open_subdir(to, to_name).map_err(|e| errno("open destination", e))?;
    let names = read_dir_names(&src)?;
    let mut walk = Walk::new(src, names, Mirror { dst: dir_identity(&dst)?, perm })?;
    loop {
        let Some(name) = walk.next_name() else {
            let perm = Mode::from_raw_mode(walk.data().perm);
            if walk.ascend()?.is_none() {
                return rustix::fs::fchmod(&dst, perm).map_err(|e| errno("chmod", e));
            }
            // Leave before the chmod, which may revoke the search permission `..` needs.
            let up = reopen_parent(&dst, walk.data().dst)?;
            let done = std::mem::replace(&mut dst, up);
            rustix::fs::fchmod(&done, perm).map_err(|e| errno("chmod", e))?;
            continue;
        };
        let src = walk.dir();
        let st = rustix::fs::statat(src, &name, AtFlags::SYMLINK_NOFOLLOW).map_err(|e| errno("stat", e))?;
        if FileType::from_raw_mode(st.st_mode) != FileType::Directory {
            copy_leaf(src, &name, &st, &dst, &name)?;
            continue;
        }
        rustix::fs::mkdirat(&dst, &name, Mode::from_raw_mode(0o700)).map_err(|e| errno("mkdir", e))?;
        let child_src = open_subdir(src, &name).map_err(|e| errno("open source", e))?;
        let child_dst = open_subdir(&dst, &name).map_err(|e| errno("open destination", e))?;
        let names = read_dir_names(&child_src)?;
        walk.descend(child_src, names, Mirror { dst: dir_identity(&child_dst)?, perm: st.st_mode & SAFE_PERM })?;
        dst = child_dst;
    }
}

/// Copies a non-directory whose `lstat` is `st`.
fn copy_leaf(from: &OwnedFd, from_name: &OsStr, st: &rustix::fs::Stat, to: &OwnedFd, to_name: &OsStr) -> Result<()> {
    match FileType::from_raw_mode(st.st_mode) {
        FileType::RegularFile => {
            // Non-blocking and rechecked: the entry may have been swapped for a FIFO since the stat.
            let src = rustix::fs::openat(
                from,
                from_name,
                OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC | OFlags::NONBLOCK,
                Mode::empty(),
            )
            .map_err(|e| errno("open source", e))?;
            let st = rustix::fs::fstat(&src).map_err(|e| errno("stat", e))?;
            if FileType::from_raw_mode(st.st_mode) != FileType::RegularFile {
                return Err(Error::InvalidArgument("unsupported file type".into()));
            }
            let to_dup = to.try_clone().map_err(|e| Error::io("dup", e))?;
            let mut w =
                PendingWrite::start(to_dup, to_name.to_os_string(), st.st_mode & SAFE_PERM, WriteMode::Replace)?;
            io::copy(&mut File::from(src), w.file()).map_err(|e| Error::io("copy", e))?;
            w.commit()
        }
        FileType::Symlink => {
            let target = rustix::fs::readlinkat(from, from_name, Vec::new()).map_err(|e| errno("readlink", e))?;
            let temp = temp_name();
            rustix::fs::symlinkat(target.as_c_str(), to, &temp).map_err(|e| errno("symlink", e))?;
            rename_into_place(to, &temp, to_name)
        }
        _ => Err(Error::InvalidArgument("unsupported file type".into())),
    }
}
