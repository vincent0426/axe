//! Filesystem access confined to a root directory.
//!
//! Paths are resolved one component at a time with `openat(O_NOFOLLOW)`
//! against directory descriptors AXE holds, expanding symlinks itself. A
//! symlink may point anywhere inside the root (absolute targets under the
//! root's path are honoured), but resolution can never leave it, and nothing
//! is re-resolved by path after the check, so swapping a component for a
//! symlink mid-request cannot redirect an operation outside the root. This
//! matters when the engine is more privileged than the code in the sandbox.
//!
//! Request paths are cleaned lexically, an absolute path under the root has
//! the root prefix stripped, and a relative path that climbs above the root
//! is rejected. Any other absolute path fails with `PermissionDenied`, unless
//! the root is [lenient](Root::lenient), which takes it relative to the root
//! as the Agent Sandbox protocol does.

#![allow(clippy::disallowed_methods, reason = "axe::fs is where confined path access is implemented (AGENTS.md)")]

use std::ffi::OsStr;
use std::fs::File;
use std::os::fd::{AsFd, AsRawFd, OwnedFd};
use std::path::PathBuf;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use rustix::fs::{AtFlags, FileType, Gid, Mode, OFlags, Uid};
use rustix::io::Errno;

use crate::error::{Error, Result};

mod archive;
mod list;
mod ops;
mod resolve;
mod transfer;
mod walk;

pub use archive::{ENTRY_OVERHEAD, ExtractLimits, TarArchive};
pub use list::ListLimits;
pub use ops::PendingWrite;
use ops::{remove_tree, rename_into_place, temp_name};
use resolve::{Final, clean, display_name, open_dir, stat_located};
pub(crate) use walk::{Walk, open_subdir, read_dir_names};
use walk::{ancestry, dir_identity, read_dir_names_upto, reopen_parent};

const MAX_SYMLINKS: usize = 40;
/// Resolution holds a descriptor per directory level, so a deeper path
/// could take the descriptors every other operation needs.
const MAX_PATH_DEPTH: usize = 256;
const MAX_ANCESTORS: usize = 1 << 16;
/// Most names read from one directory at once. Walks hold every unvisited
/// name of each open level in memory.
const MAX_DIR_ENTRIES: usize = 1 << 20;
/// Permission bits a mode set through a root keeps: never setuid or setgid,
/// which would hand the file's owner's or group's rights to whoever runs it.
const SAFE_PERM: u32 = 0o1777;
pub(crate) const TEMP_PREFIX: &str = ".axe-tmp-";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    File,
    Directory,
    /// FIFOs, sockets and devices.
    Other,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entry {
    pub name: String,
    pub kind: Kind,
    pub size: u64,
    pub modified: SystemTime,
    /// Permission bits only.
    pub mode: u32,
}

/// An open file or directory found at a path.
#[derive(Debug)]
pub enum Opened {
    File(File, Entry),
    Directory(Entry),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriteMode {
    /// Atomically replace whatever is there.
    Replace,
    /// Fail with `FailedPrecondition` if anything exists at the path.
    CreateOnly,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Transfer {
    Move,
    Copy,
}

#[derive(Debug)]
pub struct Root {
    fd: OwnedFd,
    /// The root directory's device and inode.
    id: (u64, u64),
    path: PathBuf,
    lexical: PathBuf,
    /// Absolute paths outside the root are taken relative to it.
    lenient: bool,
    owner: Owner,
}

/// Who owns what a root creates: `None` leaves it to the kernel, which
/// gives it this process's ids.
#[derive(Debug, Clone, Copy, Default)]
struct Owner(Option<(u32, u32)>);

impl Owner {
    /// Gives what `fd` refers to, a symlink included, to the owner. Without
    /// `CAP_CHOWN` that fails with `EPERM`, and it stays this process's.
    fn apply(self, fd: &impl AsFd) -> Result<()> {
        let Some((uid, gid)) = self.0 else { return Ok(()) };
        // Unchecked: -1, which no account has, leaves the id unchanged.
        let (uid, gid) = (Uid::from_raw_unchecked(uid), Gid::from_raw_unchecked(gid));
        match rustix::fs::chownat(fd, "", Some(uid), Some(gid), AtFlags::EMPTY_PATH | AtFlags::SYMLINK_NOFOLLOW) {
            Ok(()) => Ok(()),
            Err(Errno::PERM) => {
                static ONCE: std::sync::Once = std::sync::Once::new();
                ONCE.call_once(|| tracing::warn!("cannot give created files to their owner without CAP_CHOWN"));
                Ok(())
            }
            Err(e) => Err(errno("chown", e)),
        }
    }

    /// [`apply`](Self::apply) to the `kind` just created as `name` in
    /// `dir`, never what it links to. Sandboxed code may have swapped the
    /// name for a hard link to a file it must not get, which the kind
    /// check refuses: directories cannot be hard linked, and under
    /// `fs.protected_hardlinks`, the usual setting, nor can a symlink its
    /// linker does not own.
    fn apply_at(self, dir: &OwnedFd, name: &OsStr, kind: FileType) -> Result<()> {
        if self.0.is_none() {
            return Ok(());
        }
        let fd = rustix::fs::openat(dir, name, OFlags::PATH | OFlags::NOFOLLOW | OFlags::CLOEXEC, Mode::empty())
            .map_err(|e| errno("open", e))?;
        let st = rustix::fs::fstat(&fd).map_err(|e| errno("stat", e))?;
        if FileType::from_raw_mode(st.st_mode) != kind {
            return Err(Error::Conflict("path changed while it was being created".into()));
        }
        self.apply(&fd)
    }
}

fn escape() -> Error {
    Error::PermissionDenied("path traversal outside sandbox root is forbidden".into())
}

fn too_deep() -> Error {
    Error::InvalidArgument(format!("path is nested more than {MAX_PATH_DEPTH} levels deep"))
}

fn not_found() -> Error {
    Error::NotFound("path does not exist under the root".into())
}

fn errno(context: &str, e: Errno) -> Error {
    Error::io(context.to_string(), e.into())
}

/// The mode every file and directory a root creates gets for `mode`.
fn safe_mode(mode: u32) -> Mode {
    Mode::from_raw_mode(mode & SAFE_PERM)
}

/// `fchmod` refuses `O_PATH` descriptors; go through procfs instead.
fn chmod_path_fd(fd: &OwnedFd, mode: u32) -> Result<()> {
    let proc = format!("/proc/self/fd/{}", fd.as_raw_fd());
    rustix::fs::chmod(proc.as_str(), safe_mode(mode)).map_err(|e| errno("chmod", e))
}

fn entry(name: String, st: &rustix::fs::Stat) -> Entry {
    let kind = match FileType::from_raw_mode(st.st_mode) {
        FileType::Directory => Kind::Directory,
        FileType::RegularFile => Kind::File,
        _ => Kind::Other,
    };
    let modified = system_time(st.st_mtime, st.st_mtime_nsec as i64);
    Entry { name, kind, size: st.st_size as u64, modified, mode: st.st_mode & 0o777 }
}

/// Converts a raw `stat` timestamp, which sandboxed code may set to any
/// value, falling back to the epoch for values `SystemTime` cannot hold.
fn system_time(secs: i64, nsecs: i64) -> SystemTime {
    let whole = Duration::from_secs(secs.unsigned_abs());
    let base = if secs >= 0 { UNIX_EPOCH.checked_add(whole) } else { UNIX_EPOCH.checked_sub(whole) };
    let frac = Duration::from_nanos(u64::try_from(nsecs).unwrap_or(0).min(999_999_999));
    base.and_then(|t| t.checked_add(frac)).unwrap_or(UNIX_EPOCH)
}
