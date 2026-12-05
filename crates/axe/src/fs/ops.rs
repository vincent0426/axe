//! Reading, writing, creating and removing single paths.

use std::ffi::{OsStr, OsString};
use std::fs::File;
use std::os::fd::{AsRawFd, OwnedFd};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use rustix::fs::{AtFlags, FileType, Mode, OFlags, RenameFlags};
use rustix::io::Errno;

use super::{
    Entry, Final, Kind, MAX_DIR_ENTRIES, Opened, Owner, Root, TEMP_PREFIX, Walk, WriteMode, chmod_path_fd,
    display_name, entry, errno, not_found, open_dir, open_subdir, read_dir_names_upto, safe_mode, stat_located,
};
use crate::error::{Error, Result};
use crate::process::WorkDir;

impl Root {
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
                #[allow(clippy::expect_used, reason = "an invariant of this function; a failure is a bug, not input")]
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

    /// The directory at `request`, as a working directory for a
    /// [`Command`](crate::Command).
    pub fn dir(&self, request: &str) -> Result<WorkDir> {
        // The common case, cheaply: the root's own path still names it.
        if matches!(request, "" | ".") && rustix::fs::stat(&self.path).is_ok_and(|st| (st.st_dev, st.st_ino) == self.id)
        {
            return Ok(WorkDir::new(self.path.clone()));
        }
        let dir = self.open_directory(request)?;
        let path = std::fs::read_link(format!("/proc/self/fd/{}", dir.as_raw_fd()))
            .map_err(|e| Error::io("resolve directory", e))?;
        Ok(WorkDir::new(path))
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
        PendingWrite { dir, name, temp: Some(file), write_mode }.prepare(mode, self.owner)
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
        let fd = match rustix::fs::openat(&dir, &name, flags | OFlags::CREATE | OFlags::EXCL, safe_mode(mode)) {
            Ok(fd) => {
                self.owner.apply(&fd)?;
                rustix::fs::fchmod(&fd, safe_mode(mode)).map_err(|e| errno("chmod", e))?;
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
        match rustix::fs::mkdirat(&loc.dir, &name, safe_mode(mode)) {
            Ok(()) => {
                let fd = rustix::fs::openat(
                    &loc.dir,
                    &name,
                    OFlags::PATH | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                    Mode::empty(),
                )
                .map_err(|e| errno("open directory", e))?;
                self.owner.apply(&fd)?;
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
                    "cannot delete the root; remove it recursively to clear its contents".into(),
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
                    Error::Conflict("directory is not empty; remove it recursively".into())
                }
                e => errno("remove", e),
            })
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
    pub(super) fn start(dir: OwnedFd, name: OsString, mode: u32, write_mode: WriteMode, owner: Owner) -> Result<Self> {
        let (temp_name, fd) = create_named_temp(&dir)?;
        let temp = Temp::Named(File::from(fd), temp_name);
        PendingWrite { dir, name, temp: Some(temp), write_mode }.prepare(mode, owner)
    }

    /// Consumes `self` on failure so that `Drop` removes a named temp.
    fn prepare(mut self, mode: u32, owner: Owner) -> Result<Self> {
        owner.apply(self.file())?;
        rustix::fs::fchmod(self.file(), safe_mode(mode)).map_err(|e| errno("chmod", e))?;
        Ok(self)
    }

    #[allow(clippy::expect_used, reason = "commit consumes self, so the temp file is present")]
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
        if self.write_mode == WriteMode::Replace {
            self.keep_owner()?;
        }
        #[allow(clippy::expect_used, reason = "commit consumes self, so the temp file is present")]
        let temp = self.temp.take().expect("commit once");
        let exists = || Error::FailedPrecondition("path already exists".into());
        match (temp, self.write_mode) {
            (Temp::Unnamed(f), WriteMode::CreateOnly) => link_unnamed(&f, &self.dir, &self.name).map_err(|e| match e {
                Errno::EXIST => exists(),
                e => errno("link", e),
            }),
            (Temp::Unnamed(f), WriteMode::Replace) => {
                let temp = loop {
                    let candidate = temp_name();
                    match link_unnamed(&f, &self.dir, &candidate) {
                        Ok(()) => break candidate,
                        Err(Errno::EXIST) => continue,
                        Err(e) => return Err(errno("link", e)),
                    }
                };
                rename_into_place(&self.dir, &temp, &self.name)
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

    /// Gives the file the owner of the regular file it replaces, as
    /// writing into that file in place would keep it.
    fn keep_owner(&mut self) -> Result<()> {
        match rustix::fs::statat(&self.dir, &self.name, AtFlags::SYMLINK_NOFOLLOW) {
            Ok(st) if FileType::from_raw_mode(st.st_mode) == FileType::RegularFile => {
                Owner(Some((st.st_uid, st.st_gid))).apply(self.file())
            }
            Ok(_) | Err(Errno::NOENT) => Ok(()),
            Err(e) => Err(errno("stat", e)),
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

pub(super) fn rename_into_place(dir: &OwnedFd, temp: &OsStr, name: &OsStr) -> Result<()> {
    rustix::fs::renameat_with(dir, temp, dir, name, RenameFlags::empty()).map_err(|e| {
        let _ = rustix::fs::unlinkat(dir, temp, AtFlags::empty());
        errno("rename", e)
    })
}

fn link_unnamed(file: &File, dir: &OwnedFd, name: &OsStr) -> rustix::io::Result<()> {
    let proc = format!("/proc/self/fd/{}", file.as_raw_fd());
    rustix::fs::linkat(rustix::fs::CWD, proc.as_str(), dir, name, AtFlags::SYMLINK_FOLLOW)
}

pub(super) fn temp_name() -> OsString {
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

pub(super) fn remove_tree(parent: &OwnedFd, name: &OsStr) -> Result<()> {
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
    struct Clearing {
        /// More names than one read returns: read again once these are gone.
        more: bool,
        /// The directory's name in its parent.
        name: OsString,
    }
    let dir = top.try_clone().map_err(|e| Error::io("dup", e))?;
    let (names, complete) = read_dir_names_upto(&dir, MAX_DIR_ENTRIES)?;
    let mut walk = Walk::new(dir, names, Clearing { more: !complete, name: OsString::new() })?;
    loop {
        let Some(name) = walk.next_name() else {
            if walk.data().more {
                let (names, complete) = read_dir_names_upto(walk.dir(), MAX_DIR_ENTRIES)?;
                walk.refill(names);
                walk.data_mut().more = !complete;
                continue;
            }
            let Some(Clearing { name, .. }) = walk.ascend()? else { break };
            match rustix::fs::unlinkat(walk.dir(), &name, AtFlags::REMOVEDIR) {
                Ok(()) | Err(Errno::NOENT) => {}
                Err(e) => return Err(errno("remove directory", e)),
            }
            continue;
        };
        let dir = walk.dir();
        match rustix::fs::unlinkat(dir, &name, AtFlags::empty()) {
            Ok(()) | Err(Errno::NOENT) => {}
            Err(Errno::ISDIR) => match open_subdir(dir, &name) {
                Ok(child) => {
                    let (names, complete) = read_dir_names_upto(&child, MAX_DIR_ENTRIES)?;
                    walk.descend(child, names, Clearing { more: !complete, name })?;
                }
                Err(Errno::NOTDIR | Errno::LOOP) => {
                    rustix::fs::unlinkat(dir, &name, AtFlags::empty()).map_err(|e| errno("remove", e))?;
                }
                Err(Errno::NOENT) => {}
                Err(e) => return Err(errno("open directory", e)),
            },
            Err(e) => return Err(errno("remove", e)),
        }
    }
    Ok(())
}
