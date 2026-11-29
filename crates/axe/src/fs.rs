//! Filesystem access confined to a root directory.
//!
//! Paths are resolved one component at a time with `openat(O_NOFOLLOW)`
//! against directory descriptors AXE holds, expanding symlinks itself. A
//! symlink may point anywhere inside the root (absolute targets under the
//! root's path are honoured), but resolution can never leave it, and nothing
//! is re-resolved by path after the check, so swapping a component for a
//! symlink mid-request cannot redirect an operation outside the root. This
//! matters when the daemon is more privileged than the code in the sandbox.
//!
//! Request paths follow the Agent Sandbox convention: they are cleaned
//! lexically, an absolute path under the root has the root prefix stripped,
//! any other absolute path is taken relative to the root, and a relative
//! path that climbs above the root is rejected.

use std::collections::VecDeque;
use std::ffi::{OsStr, OsString};
use std::fs::File;
use std::io::{self, Read};
use std::os::fd::{AsRawFd, OwnedFd};
use std::os::unix::ffi::{OsStrExt, OsStringExt};
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use rustix::fs::{AtFlags, FileType, Mode, OFlags, RenameFlags};
use rustix::io::Errno;

use crate::error::{Error, Result};

const MAX_SYMLINKS: usize = 40;
const MAX_ANCESTORS: usize = 1 << 16;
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

#[derive(Debug, Clone, Copy)]
pub struct ExtractLimits {
    pub max_entries: u64,
    pub max_bytes: u64,
}

#[derive(Debug)]
pub struct Root {
    fd: OwnedFd,
    path: PathBuf,
    lexical: PathBuf,
}

/// A resolved location: `name` inside `dir`, or `dir` itself.
#[derive(Debug)]
struct Located {
    dir: OwnedFd,
    name: Option<OsString>,
    /// The location is the root directory.
    is_root: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Final {
    Follow,
    NoFollow,
}

fn escape() -> Error {
    Error::PermissionDenied("path traversal outside sandbox root is forbidden".into())
}

fn not_found() -> Error {
    Error::NotFound("path does not exist within the sandbox".into())
}

fn errno(context: &str, e: Errno) -> Error {
    Error::io(context.to_string(), e.into())
}

impl Root {
    /// Opens (creating if needed) the directory every path is confined to.
    pub fn new(path: impl AsRef<Path>) -> Result<Self> {
        let lexical = std::path::absolute(path.as_ref()).map_err(|e| Error::io("root path", e))?;
        std::fs::create_dir_all(&lexical).map_err(|e| Error::io(format!("create root {}", lexical.display()), e))?;
        let path = std::fs::canonicalize(&lexical).map_err(|e| Error::io("canonicalize root", e))?;
        let fd = rustix::fs::open(&path, OFlags::PATH | OFlags::DIRECTORY | OFlags::CLOEXEC, Mode::empty())
            .map_err(|e| errno("open root", e))?;
        Ok(Root { fd, path, lexical: clean(&lexical) })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Rejects an absolute path that does not lie under the root. Resolution
    /// itself takes such a path relative to the root (the Agent Sandbox
    /// convention); protocols that treat it as a mistake call this first.
    pub fn reject_outside(&self, request: &str) -> Result<()> {
        let p = clean(Path::new(request));
        if p.is_absolute() && !p.starts_with(&self.path) && !p.starts_with(&self.lexical) {
            return Err(escape());
        }
        Ok(())
    }

    /// Splits a request path into components below the root.
    fn components(&self, request: &str) -> Result<VecDeque<OsString>> {
        let p = clean(Path::new(request));
        let rel: &Path = if p.is_absolute() {
            [&self.path, &self.lexical]
                .into_iter()
                .find_map(|r| p.strip_prefix(r).ok())
                .unwrap_or_else(|| p.strip_prefix("/").expect("absolute"))
        } else {
            &p
        };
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
    fn locate(&self, request: &str, last: Final, create_parents: bool) -> Result<Located> {
        let mut queue = self.components(request)?;
        let mut stack = vec![self.dup_fd()?];
        let mut links = 0;
        while let Some(name) = queue.pop_front() {
            if name == ".." {
                if stack.len() == 1 {
                    return Err(escape());
                }
                stack.pop();
                continue;
            }
            if name == "." {
                continue;
            }
            let top = stack.last().expect("root stays on the stack");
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
                    match rustix::fs::mkdirat(top, &name, Mode::from_raw_mode(0o755)) {
                        Ok(()) | Err(Errno::EXIST) => {}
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
                        let rel = target.strip_prefix(&self.path).map_err(|_| escape())?;
                        stack.truncate(1);
                        prepend(&mut queue, rel);
                    } else {
                        prepend(&mut queue, &target);
                    }
                }
                FileType::Directory if !is_last => stack.push(fd),
                _ if !is_last => return Err(not_found()),
                _ => return Ok(Located { dir: stack.pop().expect("non-empty"), name: Some(name), is_root: false }),
            }
        }
        let is_root = stack.len() == 1;
        let dir = stack.pop().expect("non-empty");
        Ok(Located { dir, name: None, is_root })
    }

    /// Metadata for whatever `request` resolves to, following symlinks.
    pub fn stat(&self, request: &str) -> Result<Entry> {
        let loc = self.locate(request, Final::Follow, false)?;
        let st = stat_located(&loc)?.ok_or_else(not_found)?;
        Ok(entry(display_name(request), &st))
    }

    /// Opens a regular file for reading, or reports a directory.
    pub fn open(&self, request: &str) -> Result<Opened> {
        let loc = self.locate(request, Final::Follow, false)?;
        let st = stat_located(&loc)?.ok_or_else(not_found)?;
        let e = entry(display_name(request), &st);
        match e.kind {
            Kind::Directory => Ok(Opened::Directory(e)),
            Kind::Other => Err(Error::InvalidArgument(format!("unsupported file type: {}", e.name))),
            Kind::File => {
                let name = loc.name.as_deref().expect("a file is never the located directory");
                let fd = rustix::fs::openat(
                    &loc.dir,
                    name,
                    OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC | OFlags::NONBLOCK,
                    Mode::empty(),
                )
                .map_err(|e| errno("open", e))?;
                let file = File::from(fd);
                let st = rustix::fs::fstat(&file).map_err(|e| errno("stat", e))?;
                let e = entry(e.name, &st);
                if e.kind != Kind::File {
                    return Err(Error::InvalidArgument(format!("unsupported file type: {}", e.name)));
                }
                Ok(Opened::File(file, e))
            }
        }
    }

    /// Lists a directory. `max_depth` 1 lists direct children; `None` is
    /// unlimited. Deeper listings fail beyond `max_entries`. Names are
    /// relative to the listed directory, in lexical order with each
    /// directory before its contents. Symlinks are reported with their
    /// target's metadata and never descended into; broken or escaping ones
    /// are omitted.
    pub fn list(&self, request: &str, max_depth: Option<usize>, max_entries: usize) -> Result<Vec<Entry>> {
        struct Level {
            id: (u64, u64),
            names: std::vec::IntoIter<OsString>,
            prefix: String,
        }
        let sorted_names = |dir: &OwnedFd| -> Result<_> {
            let mut names = read_dir_names(dir)?;
            names.sort();
            Ok(names.into_iter())
        };
        let loc = self.locate(request, Final::Follow, false)?;
        let mut dir = open_dir(&loc)?;
        let mut out = Vec::new();
        let base = request.trim_end_matches('/');
        let cap = (max_depth != Some(1)).then_some(max_entries);
        let mut stack = vec![Level { id: dir_identity(&dir)?, names: sorted_names(&dir)?, prefix: String::new() }];
        while let Some(level) = stack.last_mut() {
            let Some(name) = level.names.next() else {
                stack.pop();
                if let Some(parent) = stack.last() {
                    dir = reopen_parent(&dir, parent.id)?;
                }
                continue;
            };
            let rel = if level.prefix.is_empty() {
                name.to_string_lossy().into_owned()
            } else {
                format!("{}/{}", level.prefix, name.to_string_lossy())
            };
            let Ok(st) = rustix::fs::statat(&dir, &name, AtFlags::SYMLINK_NOFOLLOW) else { continue };
            let (st, symlink) = match FileType::from_raw_mode(st.st_mode) {
                FileType::Symlink => match self.stat_path(&format!("{base}/{rel}")) {
                    Some(target) => (target, true),
                    None => continue,
                },
                _ => (st, false),
            };
            if cap.is_some_and(|c| out.len() >= c) {
                return Err(Error::InvalidArgument(format!(
                    "listing exceeds {max_entries} entries; lower max_depth or list a subdirectory"
                )));
            }
            let e = entry(rel.clone(), &st);
            let descend = e.kind == Kind::Directory && !symlink && max_depth.is_none_or(|m| stack.len() < m);
            out.push(e);
            if descend {
                let Ok(child) = open_subdir(&dir, &name) else { continue };
                stack.push(Level { id: dir_identity(&child)?, names: sorted_names(&child)?, prefix: rel });
                dir = child;
            }
        }
        Ok(out)
    }

    fn stat_path(&self, request: &str) -> Option<rustix::fs::Stat> {
        let loc = self.locate(request, Final::Follow, false).ok()?;
        stat_located(&loc).ok().flatten()
    }

    /// The host path of a directory, for use as a working directory.
    pub fn dir_path(&self, request: &str) -> Result<PathBuf> {
        let dir = self.open_directory(request)?;
        std::fs::read_link(format!("/proc/self/fd/{}", dir.as_raw_fd())).map_err(|e| Error::io("resolve directory", e))
    }

    /// Opens the directory at `request` for reading.
    pub(crate) fn open_directory(&self, request: &str) -> Result<OwnedFd> {
        let loc = self.locate(request, Final::Follow, false)?;
        let st = stat_located(&loc)?.ok_or_else(|| Error::NotFound(format!("path does not exist: {request}")))?;
        if FileType::from_raw_mode(st.st_mode) != FileType::Directory {
            return Err(Error::InvalidArgument(format!("not a directory: {request}")));
        }
        open_dir(&loc)
    }

    /// Starts writing a file. Data goes to an unnamed file that appears at
    /// the path only on [`PendingWrite::commit`], so readers never see a
    /// partial file and an abandoned upload leaves nothing behind. The mode
    /// is applied exactly, ignoring the umask. Missing parents are created.
    pub fn create(&self, request: &str, mode: u32, write_mode: WriteMode) -> Result<PendingWrite> {
        let (dir, name) = self.write_target(request, write_mode)?;
        let file = match rustix::fs::openat(
            &dir,
            ".",
            OFlags::WRONLY | OFlags::TMPFILE | OFlags::CLOEXEC,
            Mode::from_raw_mode(0o600),
        ) {
            Ok(fd) => Temp::Unnamed(File::from(fd)),
            Err(Errno::OPNOTSUPP | Errno::ISDIR | Errno::INVAL | Errno::NOENT) => {
                let (temp_name, fd) = create_named_temp(&dir)?;
                Temp::Named(File::from(fd), temp_name)
            }
            Err(e) => return Err(errno("create file", e)),
        };
        PendingWrite { dir, name, temp: Some(file), write_mode }.chmod(mode)
    }

    /// Opens a regular file for appending, creating it with `mode` if absent.
    pub fn append(&self, request: &str, mode: u32) -> Result<File> {
        self.open_writable(request, mode, OFlags::APPEND)
    }

    /// Opens a regular file for writing in place, creating it with `mode` if
    /// absent. Existing content is kept; writes go where the caller seeks.
    pub fn open_write(&self, request: &str, mode: u32) -> Result<File> {
        self.open_writable(request, mode, OFlags::empty())
    }

    fn open_writable(&self, request: &str, mode: u32, extra: OFlags) -> Result<File> {
        let (dir, name) = self.write_target(request, WriteMode::Replace)?;
        let flags = OFlags::WRONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC | OFlags::NONBLOCK | extra;
        let fd = match rustix::fs::openat(&dir, &name, flags | OFlags::CREATE | OFlags::EXCL, Mode::from_raw_mode(mode))
        {
            Ok(fd) => {
                rustix::fs::fchmod(&fd, Mode::from_raw_mode(mode)).map_err(|e| errno("chmod", e))?;
                fd
            }
            Err(Errno::EXIST) => rustix::fs::openat(&dir, &name, flags, Mode::empty()).map_err(|e| match e {
                Errno::NXIO => Error::InvalidArgument("unsupported file type".into()),
                e => errno("open for writing", e),
            })?,
            Err(e) => return Err(errno("open for writing", e)),
        };
        let file = File::from(fd);
        let st = rustix::fs::fstat(&file).map_err(|e| errno("stat", e))?;
        if FileType::from_raw_mode(st.st_mode) != FileType::RegularFile {
            return Err(Error::InvalidArgument("unsupported file type".into()));
        }
        Ok(file)
    }

    /// Resolves where a write lands: through a final symlink that stays in
    /// the root, creating parents, and rejecting directories.
    fn write_target(&self, request: &str, write_mode: WriteMode) -> Result<(OwnedFd, OsString)> {
        let loc = self.locate(request, Final::Follow, true)?;
        let Some(name) = loc.name else {
            return Err(match write_mode {
                WriteMode::CreateOnly => Error::FailedPrecondition("path already exists".into()),
                WriteMode::Replace => Error::InvalidArgument("target path is a directory".into()),
            });
        };
        match rustix::fs::statat(&loc.dir, &name, AtFlags::empty()) {
            Ok(st) if FileType::from_raw_mode(st.st_mode) == FileType::Directory => Err(match write_mode {
                WriteMode::CreateOnly => Error::FailedPrecondition("path already exists".into()),
                WriteMode::Replace => Error::InvalidArgument("target path is a directory".into()),
            }),
            _ => Ok((loc.dir, name)),
        }
    }

    /// Creates a directory with exactly `mode`. Succeeds without changes if
    /// a directory already exists there.
    pub fn mkdir(&self, request: &str, mode: u32, parents: bool) -> Result<()> {
        let loc = match self.locate(request, Final::Follow, parents) {
            Err(Error::NotFound(_)) if !parents => {
                return Err(Error::NotFound("parent directory does not exist; pass parents=true to create it".into()));
            }
            r => r?,
        };
        let Some(name) = loc.name else { return Ok(()) };
        match rustix::fs::mkdirat(&loc.dir, &name, Mode::from_raw_mode(mode)) {
            Ok(()) => {
                let fd = rustix::fs::openat(
                    &loc.dir,
                    &name,
                    OFlags::PATH | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                    Mode::empty(),
                )
                .map_err(|e| errno("open directory", e))?;
                chmod_path_fd(&fd, mode)
            }
            Err(Errno::EXIST) => match rustix::fs::statat(&loc.dir, &name, AtFlags::empty()) {
                Ok(st) if FileType::from_raw_mode(st.st_mode) == FileType::Directory => Ok(()),
                _ => Err(Error::Conflict("path exists and is not a directory".into())),
            },
            Err(e) => Err(errno("mkdir", e)),
        }
    }

    /// Removes a file, symlink (never its target) or directory. Removing the
    /// root itself with `recursive` empties it.
    pub fn remove(&self, request: &str, recursive: bool) -> Result<()> {
        let loc = self.locate(request, Final::NoFollow, false)?;
        let Some(name) = loc.name else {
            if !loc.is_root {
                return Err(Error::InvalidArgument("path does not name a removable entry".into()));
            }
            if self.path == Path::new("/") {
                return Err(Error::PermissionDenied("refusing to delete the filesystem root".into()));
            }
            if !recursive {
                return Err(Error::Conflict(
                    "cannot delete the sandbox root; pass recursive=true to clear its contents".into(),
                ));
            }
            let dir =
                rustix::fs::openat(&self.fd, ".", OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC, Mode::empty())
                    .map_err(|e| errno("open root", e))?;
            return clear_dir(&dir);
        };
        let st = rustix::fs::statat(&loc.dir, &name, AtFlags::SYMLINK_NOFOLLOW).map_err(|e| match e {
            Errno::NOENT | Errno::NOTDIR => not_found(),
            e => errno("stat", e),
        })?;
        if FileType::from_raw_mode(st.st_mode) != FileType::Directory {
            return rustix::fs::unlinkat(&loc.dir, &name, AtFlags::empty()).map_err(|e| errno("remove", e));
        }
        if recursive {
            remove_tree(&loc.dir, &name)
        } else {
            rustix::fs::unlinkat(&loc.dir, &name, AtFlags::REMOVEDIR).map_err(|e| match e {
                Errno::NOTEMPTY | Errno::EXIST => {
                    Error::Conflict("directory is not empty; pass recursive=true to remove it".into())
                }
                e => errno("remove", e),
            })
        }
    }

    /// Moves or copies `src` to `dst`. Symlinks are transferred as links.
    /// `overwrite` replaces a file with a file, never a directory.
    pub fn transfer(&self, src: &str, dst: &str, how: Transfer, overwrite: bool) -> Result<()> {
        let from = self.locate(src, Final::NoFollow, false)?;
        let Some(from_name) = from.name.as_deref() else {
            return Err(Error::InvalidArgument("cannot move or copy a directory into itself".into()));
        };
        let src_st = rustix::fs::statat(&from.dir, from_name, AtFlags::SYMLINK_NOFOLLOW).map_err(|e| match e {
            Errno::NOENT | Errno::NOTDIR => not_found(),
            e => errno("stat source", e),
        })?;
        let src_is_dir = FileType::from_raw_mode(src_st.st_mode) == FileType::Directory;

        let to = self.locate(dst, Final::NoFollow, true)?;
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

    /// Unpacks a tar (optionally gzipped) archive into the directory at
    /// `request`, creating it. Entries may not escape the destination, even
    /// through symlinks the archive itself creates.
    pub fn extract_tar(&self, request: &str, mode: u32, archive: impl Read, limits: ExtractLimits) -> Result<()> {
        match self.mkdir(request, mode, true) {
            Err(Error::Conflict(_)) => return Err(Error::Conflict("path is a file, not a directory".into())),
            r => r?,
        }
        let dest = self.locate(request, Final::Follow, false)?;
        let dest = open_dir(&dest)?;
        let reader = MaybeGzip::new(archive).map_err(archive_error)?;
        let mut tar = tar::Archive::new(reader);
        let (mut entries, mut bytes) = (0u64, 0u64);
        for item in tar.entries().map_err(archive_error)? {
            let mut item = item.map_err(archive_error)?;
            let header = item.header();
            let kind = header.entry_type();
            if kind.is_pax_global_extensions() {
                continue;
            }
            let too_big = || {
                Error::ResourceExhausted(format!(
                    "archive exceeds {} entries or {} bytes of file data",
                    limits.max_entries, limits.max_bytes
                ))
            };
            entries += 1;
            if kind.is_file() {
                // The entry's size, not the header's: a PAX record overrides the latter.
                bytes = bytes.checked_add(item.size()).ok_or_else(too_big)?;
            }
            if entries > limits.max_entries || bytes > limits.max_bytes {
                return Err(too_big());
            }
            let perm = header.mode().map_err(archive_error)? & 0o7777;
            let path = item.path().map_err(archive_error)?.into_owned();
            let clean = clean(&path);
            if clean.as_os_str().is_empty() || clean == Path::new(".") {
                continue;
            }
            if clean.is_absolute() || clean.components().any(|c| c == Component::ParentDir) {
                return Err(Error::PermissionDenied(
                    "archive entry outside the destination directory is forbidden".into(),
                ));
            }
            let (parent, leaf) = locate_in(&dest, &clean)?;
            let existing = rustix::fs::statat(&parent, &leaf, AtFlags::SYMLINK_NOFOLLOW)
                .ok()
                .map(|s| FileType::from_raw_mode(s.st_mode));
            if kind.is_dir() {
                match existing {
                    Some(FileType::Directory) => {}
                    Some(_) => return Err(Error::Conflict("archive directory conflicts with an existing file".into())),
                    None => {
                        rustix::fs::mkdirat(&parent, &leaf, Mode::from_raw_mode(perm | 0o700))
                            .map_err(|e| errno("mkdir", e))?;
                        let fd = rustix::fs::openat(
                            &parent,
                            &leaf,
                            OFlags::PATH | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                            Mode::empty(),
                        )
                        .map_err(|e| errno("open directory", e))?;
                        chmod_path_fd(&fd, perm | 0o700)?;
                    }
                }
            } else if kind.is_file() {
                if existing == Some(FileType::Directory) {
                    return Err(Error::Conflict("archive file conflicts with an existing directory".into()));
                }
                let mut w = PendingWrite::start(parent, leaf, perm, WriteMode::Replace)?;
                io::copy(&mut item, w.file()).map_err(archive_error)?;
                w.commit()?;
            } else if kind.is_symlink() {
                let target = item
                    .link_name()
                    .map_err(archive_error)?
                    .ok_or_else(|| Error::InvalidArgument("symlink entry without target".into()))?;
                if existing == Some(FileType::Directory) {
                    return Err(Error::Conflict("archive symlink conflicts with an existing directory".into()));
                }
                if existing.is_some() {
                    rustix::fs::unlinkat(&parent, &leaf, AtFlags::empty()).map_err(|e| errno("replace", e))?;
                }
                rustix::fs::symlinkat(target.as_os_str(), &parent, &leaf).map_err(|e| errno("symlink", e))?;
            } else {
                return Err(Error::InvalidArgument(format!("unsupported archive entry type for {}", path.display())));
            }
        }
        Ok(())
    }
}

/// Resolves `rel` (already clean and relative) inside `dest`, refusing any
/// symlink on the way: archive contents must not redirect later entries.
fn locate_in(dest: &OwnedFd, rel: &Path) -> Result<(OwnedFd, OsString)> {
    let mut comps: Vec<&OsStr> = rel.components().map(|c| c.as_os_str()).collect();
    let leaf = comps.pop().expect("non-empty path").to_os_string();
    let mut dir = dest.try_clone().map_err(|e| Error::io("dup", e))?;
    for c in comps {
        dir = match rustix::fs::openat(
            &dir,
            c,
            OFlags::PATH | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::empty(),
        ) {
            Ok(fd) => fd,
            Err(Errno::NOENT) => {
                rustix::fs::mkdirat(&dir, c, Mode::from_raw_mode(0o755)).map_err(|e| errno("mkdir", e))?;
                rustix::fs::openat(
                    &dir,
                    c,
                    OFlags::PATH | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                    Mode::empty(),
                )
                .map_err(|e| errno("open directory", e))?
            }
            Err(Errno::LOOP | Errno::NOTDIR) => {
                return Err(Error::PermissionDenied(
                    "archive entry outside the destination directory is forbidden".into(),
                ));
            }
            Err(e) => return Err(errno("open directory", e)),
        };
    }
    Ok((dir, leaf))
}

fn archive_error(e: io::Error) -> Error {
    match e.kind() {
        io::ErrorKind::InvalidData
        | io::ErrorKind::UnexpectedEof
        | io::ErrorKind::InvalidInput
        | io::ErrorKind::Other => Error::InvalidArgument(format!("invalid archive: {e}")),
        _ => Error::io("extract archive", e),
    }
}

enum MaybeGzip<R: Read> {
    Plain(io::Chain<io::Cursor<Vec<u8>>, R>),
    Gzip(flate2::read::MultiGzDecoder<io::Chain<io::Cursor<Vec<u8>>, R>>),
}

impl<R: Read> MaybeGzip<R> {
    fn new(mut r: R) -> io::Result<Self> {
        let mut magic = Vec::with_capacity(2);
        (&mut r).take(2).read_to_end(&mut magic)?;
        let gz = magic == [0x1f, 0x8b];
        let chained = io::Cursor::new(magic).chain(r);
        Ok(if gz { MaybeGzip::Gzip(flate2::read::MultiGzDecoder::new(chained)) } else { MaybeGzip::Plain(chained) })
    }
}

impl<R: Read> Read for MaybeGzip<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        match self {
            MaybeGzip::Plain(r) => r.read(buf),
            MaybeGzip::Gzip(r) => r.read(buf),
        }
    }
}

#[derive(Debug)]
enum Temp {
    Unnamed(File),
    Named(File, OsString),
}

/// A file being written that is not yet visible at its path.
#[derive(Debug)]
pub struct PendingWrite {
    dir: OwnedFd,
    name: OsString,
    temp: Option<Temp>,
    write_mode: WriteMode,
}

impl PendingWrite {
    fn start(dir: OwnedFd, name: OsString, mode: u32, write_mode: WriteMode) -> Result<Self> {
        let (temp_name, fd) = create_named_temp(&dir)?;
        let temp = Temp::Named(File::from(fd), temp_name);
        PendingWrite { dir, name, temp: Some(temp), write_mode }.chmod(mode)
    }

    /// Consumes `self` on failure so that `Drop` removes a named temp.
    fn chmod(mut self, mode: u32) -> Result<Self> {
        rustix::fs::fchmod(self.file(), Mode::from_raw_mode(mode)).map_err(|e| errno("chmod", e))?;
        Ok(self)
    }

    pub fn file(&mut self) -> &mut File {
        match self.temp.as_mut().expect("not committed") {
            Temp::Unnamed(f) | Temp::Named(f, _) => f,
        }
    }

    /// Makes the file visible at its path: replacing atomically, or for
    /// [`WriteMode::CreateOnly`] failing if something appeared meanwhile.
    pub fn commit(mut self) -> Result<()> {
        // Sync before taking the temp, so `Drop` still removes it if this fails.
        self.file().sync_all().map_err(|e| Error::io("sync", e))?;
        let temp = self.temp.take().expect("commit once");
        let exists = || Error::FailedPrecondition("path already exists".into());
        match (temp, self.write_mode) {
            (Temp::Unnamed(f), WriteMode::CreateOnly) => link_unnamed(&f, &self.dir, &self.name).map_err(|e| match e {
                Errno::EXIST => exists(),
                e => errno("link", e),
            }),
            (Temp::Unnamed(f), WriteMode::Replace) => {
                let (temp_name, _) = loop {
                    let candidate = temp_name();
                    match link_unnamed(&f, &self.dir, &candidate) {
                        Ok(()) => break (candidate, ()),
                        Err(Errno::EXIST) => continue,
                        Err(e) => return Err(errno("link", e)),
                    }
                };
                rename_into_place(&self.dir, &temp_name, &self.name)
            }
            (Temp::Named(_, temp_name), WriteMode::CreateOnly) => {
                let r = rustix::fs::linkat(&self.dir, &temp_name, &self.dir, &self.name, AtFlags::empty());
                let _ = rustix::fs::unlinkat(&self.dir, &temp_name, AtFlags::empty());
                r.map_err(|e| match e {
                    Errno::EXIST => exists(),
                    e => errno("link", e),
                })
            }
            (Temp::Named(_, temp_name), WriteMode::Replace) => rename_into_place(&self.dir, &temp_name, &self.name),
        }
    }
}

impl Drop for PendingWrite {
    fn drop(&mut self) {
        if let Some(Temp::Named(_, name)) = &self.temp {
            let _ = rustix::fs::unlinkat(&self.dir, name, AtFlags::empty());
        }
    }
}

fn rename_into_place(dir: &OwnedFd, temp: &OsStr, name: &OsStr) -> Result<()> {
    rustix::fs::renameat_with(dir, temp, dir, name, RenameFlags::empty()).map_err(|e| {
        let _ = rustix::fs::unlinkat(dir, temp, AtFlags::empty());
        errno("rename", e)
    })
}

fn link_unnamed(file: &File, dir: &OwnedFd, name: &OsStr) -> rustix::io::Result<()> {
    let proc = format!("/proc/self/fd/{}", file.as_raw_fd());
    rustix::fs::linkat(rustix::fs::CWD, proc.as_str(), dir, name, AtFlags::SYMLINK_FOLLOW)
}

fn temp_name() -> OsString {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    let t = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().subsec_nanos();
    OsString::from(format!("{TEMP_PREFIX}{}-{n}-{t:x}", std::process::id()))
}

fn create_named_temp(dir: &OwnedFd) -> Result<(OsString, OwnedFd)> {
    loop {
        let name = temp_name();
        match rustix::fs::openat(
            dir,
            &name,
            OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::CLOEXEC,
            Mode::from_raw_mode(0o600),
        ) {
            Ok(fd) => return Ok((name, fd)),
            Err(Errno::EXIST) => continue,
            Err(e) => return Err(errno("create file", e)),
        }
    }
}

fn copy_entry(from: &OwnedFd, from_name: &OsStr, to: &OwnedFd, to_name: &OsStr) -> Result<()> {
    let st = rustix::fs::statat(from, from_name, AtFlags::SYMLINK_NOFOLLOW).map_err(|e| errno("stat", e))?;
    if FileType::from_raw_mode(st.st_mode) != FileType::Directory {
        return copy_leaf(from, from_name, &st, to, to_name);
    }
    let temp = temp_name();
    rustix::fs::mkdirat(to, &temp, Mode::from_raw_mode(0o700)).map_err(|e| errno("mkdir", e))?;
    let result = copy_tree(from, from_name, to, &temp, st.st_mode & 0o7777)
        .and_then(|()| rustix::fs::renameat(to, &temp, to, to_name).map_err(|e| errno("rename", e)));
    if result.is_err() {
        let _ = remove_tree(to, &temp);
    }
    result
}

/// Copies directory `from/from_name` into the empty directory
/// `to/to_name`, then gives that `perm`.
fn copy_tree(from: &OwnedFd, from_name: &OsStr, to: &OwnedFd, to_name: &OsStr, perm: u32) -> Result<()> {
    struct Level {
        names: std::vec::IntoIter<OsString>,
        src: (u64, u64),
        dst: (u64, u64),
        perm: u32,
    }
    let mut src = open_subdir(from, from_name).map_err(|e| errno("open source", e))?;
    let mut dst = open_subdir(to, to_name).map_err(|e| errno("open destination", e))?;
    let mut stack = vec![Level {
        names: read_dir_names(&src)?.into_iter(),
        src: dir_identity(&src)?,
        dst: dir_identity(&dst)?,
        perm,
    }];
    while let Some(level) = stack.last_mut() {
        let Some(name) = level.names.next() else {
            let perm = Mode::from_raw_mode(level.perm);
            stack.pop();
            let Some(parent) = stack.last() else {
                return rustix::fs::fchmod(&dst, perm).map_err(|e| errno("chmod", e));
            };
            src = reopen_parent(&src, parent.src)?;
            // Leave before the chmod, which may revoke the search permission `..` needs.
            let up = reopen_parent(&dst, parent.dst)?;
            let done = std::mem::replace(&mut dst, up);
            rustix::fs::fchmod(&done, perm).map_err(|e| errno("chmod", e))?;
            continue;
        };
        let st = rustix::fs::statat(&src, &name, AtFlags::SYMLINK_NOFOLLOW).map_err(|e| errno("stat", e))?;
        if FileType::from_raw_mode(st.st_mode) != FileType::Directory {
            copy_leaf(&src, &name, &st, &dst, &name)?;
            continue;
        }
        rustix::fs::mkdirat(&dst, &name, Mode::from_raw_mode(0o700)).map_err(|e| errno("mkdir", e))?;
        let child_src = open_subdir(&src, &name).map_err(|e| errno("open source", e))?;
        let child_dst = open_subdir(&dst, &name).map_err(|e| errno("open destination", e))?;
        stack.push(Level {
            names: read_dir_names(&child_src)?.into_iter(),
            src: dir_identity(&child_src)?,
            dst: dir_identity(&child_dst)?,
            perm: st.st_mode & 0o7777,
        });
        (src, dst) = (child_src, child_dst);
    }
    Ok(())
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
            let mut w = PendingWrite::start(to_dup, to_name.to_os_string(), st.st_mode & 0o7777, WriteMode::Replace)?;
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

fn remove_tree(parent: &OwnedFd, name: &OsStr) -> Result<()> {
    match open_subdir(parent, name) {
        Ok(dir) => clear_dir(&dir)?,
        Err(Errno::NOTDIR | Errno::LOOP) => {
            return rustix::fs::unlinkat(parent, name, AtFlags::empty()).map_err(|e| errno("remove", e));
        }
        Err(Errno::NOENT) => return Ok(()),
        Err(e) => return Err(errno("open directory", e)),
    }
    match rustix::fs::unlinkat(parent, name, AtFlags::REMOVEDIR) {
        Ok(()) | Err(Errno::NOENT) => Ok(()),
        Err(e) => Err(errno("remove directory", e)),
    }
}

fn clear_dir(top: &OwnedFd) -> Result<()> {
    // Each level: the directory's identity, its unvisited names, and its name in its parent.
    let mut dir = top.try_clone().map_err(|e| Error::io("dup", e))?;
    let mut stack = vec![(dir_identity(&dir)?, read_dir_names(&dir)?.into_iter(), OsString::new())];
    while let Some((_, names, _)) = stack.last_mut() {
        let Some(name) = names.next() else {
            let (_, _, name) = stack.pop().expect("non-empty");
            let Some((parent, _, _)) = stack.last() else { break };
            dir = reopen_parent(&dir, *parent)?;
            match rustix::fs::unlinkat(&dir, &name, AtFlags::REMOVEDIR) {
                Ok(()) | Err(Errno::NOENT) => {}
                Err(e) => return Err(errno("remove directory", e)),
            }
            continue;
        };
        match rustix::fs::unlinkat(&dir, &name, AtFlags::empty()) {
            Ok(()) | Err(Errno::NOENT) => {}
            Err(Errno::ISDIR) => match open_subdir(&dir, &name) {
                Ok(child) => {
                    stack.push((dir_identity(&child)?, read_dir_names(&child)?.into_iter(), name));
                    dir = child;
                }
                Err(Errno::NOTDIR | Errno::LOOP) => {
                    rustix::fs::unlinkat(&dir, &name, AtFlags::empty()).map_err(|e| errno("remove", e))?;
                }
                Err(Errno::NOENT) => {}
                Err(e) => return Err(errno("open directory", e)),
            },
            Err(e) => return Err(errno("remove", e)),
        }
    }
    Ok(())
}

fn open_subdir(dir: &OwnedFd, name: &OsStr) -> rustix::io::Result<OwnedFd> {
    rustix::fs::openat(
        dir,
        name,
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    )
}

/// Walks keep only the current directory open, so depth is not bounded by
/// descriptors, and climb back through `..`. That is checked against the
/// identity recorded on the way down: a subtree moved mid-walk must not
/// steer the walk elsewhere, including out of the root.
fn reopen_parent(dir: &OwnedFd, expected: (u64, u64)) -> Result<OwnedFd> {
    let parent = rustix::fs::openat(dir, "..", OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC, Mode::empty())
        .map_err(|e| errno("open parent", e))?;
    if dir_identity(&parent)? != expected {
        return Err(Error::Conflict("directory was moved during the operation".into()));
    }
    Ok(parent)
}

fn read_dir_names(dir: &OwnedFd) -> Result<Vec<OsString>> {
    let fd = rustix::fs::openat(dir, ".", OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC, Mode::empty())
        .map_err(|e| errno("open directory", e))?;
    let mut names = Vec::new();
    for e in rustix::fs::Dir::read_from(&fd).map_err(|e| errno("read directory", e))? {
        let e = e.map_err(|e| errno("read directory", e))?;
        let name = e.file_name().to_bytes();
        if name != b"." && name != b".." {
            names.push(OsStr::from_bytes(name).to_os_string());
        }
    }
    Ok(names)
}

fn open_dir(loc: &Located) -> Result<OwnedFd> {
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

fn stat_located(loc: &Located) -> Result<Option<rustix::fs::Stat>> {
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

fn dir_identity(fd: &OwnedFd) -> Result<(u64, u64)> {
    let st = rustix::fs::fstat(fd).map_err(|e| errno("stat", e))?;
    Ok((st.st_dev, st.st_ino))
}

/// `fchmod` refuses `O_PATH` descriptors; go through procfs instead.
fn chmod_path_fd(fd: &OwnedFd, mode: u32) -> Result<()> {
    let proc = format!("/proc/self/fd/{}", fd.as_raw_fd());
    rustix::fs::chmod(proc.as_str(), Mode::from_raw_mode(mode)).map_err(|e| errno("chmod", e))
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

/// The last component of a request path, `/` for the root.
fn display_name(request: &str) -> String {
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
fn clean(path: &Path) -> PathBuf {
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
