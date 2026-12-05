//! Tar archives of confined directories: unpacking them, and packing them.

use std::cell::Cell;
use std::ffi::{OsStr, OsString};
use std::fs::File;
use std::io::{self, Read};
use std::os::fd::OwnedFd;
use std::os::unix::ffi::OsStrExt;
use std::path::{Component, Path};
use std::rc::Rc;

use rustix::fs::{AtFlags, FileType, Mode, OFlags};
use rustix::io::Errno;

use super::{
    Final, Owner, PendingWrite, Root, Walk, WriteMode, chmod_path_fd, clean, errno, open_dir, open_subdir,
    read_dir_names, safe_mode,
};
use crate::error::{Error, Result};

/// Archive bytes one entry may take before its data: its header blocks and
/// the long-name, long-link and PAX records that describe it, which the tar
/// reader holds in memory whole. Enough for a `PATH_MAX` name and link
/// target in both GNU and PAX form.
pub const ENTRY_OVERHEAD: u64 = 32 << 10;
const BLOCK: u64 = 512;
/// The longest path a packed archive stores, relative to the packed
/// directory. It bounds the long-name record written for the path, and the
/// depth of the walk.
const MAX_PACKED_PATH: usize = 4096;

/// Limits on one archive: the entry count, and the bytes of entry data. On
/// top of its data, each entry may use [`ENTRY_OVERHEAD`] bytes of the
/// (decompressed) archive for its header and metadata records, which bounds
/// what the tar reader holds in memory at once.
#[derive(Debug, Clone, Copy)]
pub struct ExtractLimits {
    pub max_entries: u64,
    pub max_bytes: u64,
}

impl Root {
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
        let too_big = || {
            Error::ResourceExhausted(format!(
                "archive exceeds {} entries, {} bytes of data, or {ENTRY_OVERHEAD} bytes of metadata for one entry",
                limits.max_entries, limits.max_bytes
            ))
        };
        let exceeded = Rc::new(Cell::new(false));
        let left = Rc::new(Cell::new(0));
        let fail = |e: io::Error| if exceeded.get() { too_big() } else { archive_error(e) };
        let reader = Capped {
            inner: MaybeGzip::new(archive).map_err(fail)?,
            left: Rc::clone(&left),
            exceeded: Rc::clone(&exceeded),
        };
        let mut tar = tar::Archive::new(reader);
        let mut items = tar.entries().map_err(fail)?;
        let (mut entries, mut bytes) = (0u64, 0u64);
        loop {
            // What is left is the unread data of the previous entry, which
            // the reader skips first.
            left.set(left.get().saturating_add(ENTRY_OVERHEAD));
            let Some(item) = items.next() else { break };
            let mut item = item.map_err(fail)?;
            // The entry's size, not the header's: a PAX record overrides the latter.
            let size = item.size();
            bytes = bytes.checked_add(size).ok_or_else(too_big)?;
            if bytes > limits.max_bytes {
                return Err(too_big());
            }
            left.set(size.div_ceil(BLOCK).saturating_mul(BLOCK));
            let header = item.header();
            let kind = header.entry_type();
            if kind.is_pax_global_extensions() {
                continue;
            }
            entries += 1;
            if entries > limits.max_entries {
                return Err(too_big());
            }
            let perm = header.mode().map_err(fail)?;
            let path = item.path().map_err(fail)?.into_owned();
            let clean = clean(&path);
            if clean == Path::new(".") {
                continue;
            }
            if clean.is_absolute() || clean.components().any(|c| c == Component::ParentDir) {
                return Err(Error::PermissionDenied(
                    "archive entry outside the destination directory is forbidden".into(),
                ));
            }
            let (parent, leaf) = locate_in(&dest, &clean, self.owner)?;
            let existing = rustix::fs::statat(&parent, &leaf, AtFlags::SYMLINK_NOFOLLOW)
                .ok()
                .map(|s| FileType::from_raw_mode(s.st_mode));
            if kind.is_dir() {
                match existing {
                    Some(FileType::Directory) => {}
                    Some(_) => return Err(Error::Conflict("archive directory conflicts with an existing file".into())),
                    None => {
                        rustix::fs::mkdirat(&parent, &leaf, safe_mode(perm | 0o700)).map_err(|e| errno("mkdir", e))?;
                        let fd = rustix::fs::openat(
                            &parent,
                            &leaf,
                            OFlags::PATH | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                            Mode::empty(),
                        )
                        .map_err(|e| errno("open directory", e))?;
                        self.owner.apply(&fd)?;
                        chmod_path_fd(&fd, perm | 0o700)?;
                    }
                }
            } else if kind.is_file() {
                if existing == Some(FileType::Directory) {
                    return Err(Error::Conflict("archive file conflicts with an existing directory".into()));
                }
                let mut w = PendingWrite::start(parent, leaf, perm, WriteMode::Replace, self.owner)?;
                io::copy(&mut item, w.file()).map_err(fail)?;
                w.commit()?;
            } else if kind.is_symlink() {
                let target = item
                    .link_name()
                    .map_err(fail)?
                    .ok_or_else(|| Error::InvalidArgument("symlink entry without target".into()))?;
                if existing == Some(FileType::Directory) {
                    return Err(Error::Conflict("archive symlink conflicts with an existing directory".into()));
                }
                if existing.is_some() {
                    rustix::fs::unlinkat(&parent, &leaf, AtFlags::empty()).map_err(|e| errno("replace", e))?;
                }
                rustix::fs::symlinkat(target.as_os_str(), &parent, &leaf).map_err(|e| errno("symlink", e))?;
                self.owner.apply_at(&parent, &leaf, FileType::Symlink)?;
            } else {
                return Err(Error::InvalidArgument(format!("unsupported archive entry type for {}", path.display())));
            }
        }
        Ok(())
    }
}

impl Root {
    /// A tar archive of the contents of the directory at `request`, built as
    /// it is read. See [`TarArchive`].
    pub fn archive_tar(&self, request: &str) -> Result<TarArchive> {
        let dir = open_dir(&self.locate(request, Final::Follow, false)?)?;
        let names = sorted_names(&dir)?;
        Ok(TarArchive {
            walk: Walk::new(dir, names, 0)?,
            prefix: Vec::new(),
            headers: tar::Builder::new(Vec::new()),
            ready: Vec::new(),
            at: 0,
            data: None,
            state: State::Walking,
        })
    }
}

/// A tar archive of a directory, built one entry at a time as it is read,
/// so memory holds one entry's header records, never the archive.
///
/// Entries come in lexical order, each directory before its contents, with
/// paths relative to the directory. Symlinks are stored as symlinks and
/// never followed. FIFOs, sockets and devices are left out, and hard links
/// are stored as separate files. The archive is not a snapshot: entries
/// created or removed during the walk may or may not appear. A file is
/// stored with the size it had when it was opened; bytes appended later are
/// left out, and a file that shrinks first fails the archive with
/// `Conflict`. A path longer than 4096 bytes fails it with
/// `InvalidArgument`.
///
/// A read error carries an [`Error`] as its inner error. After one, every
/// read fails, so the end-of-archive marker never follows a failure.
pub struct TarArchive {
    walk: Walk<usize>,
    /// The archive path of the walk's directory. Each level records its
    /// parent's length.
    prefix: Vec<u8>,
    /// Encodes headers, with their long-name and long-link records, into its
    /// buffer.
    headers: tar::Builder<Vec<u8>>,
    /// Archive bytes not yet read, from `at`.
    ready: Vec<u8>,
    at: usize,
    /// The file whose data follows the header in `ready`.
    data: Option<FileData>,
    state: State,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum State {
    Walking,
    /// The walk is over and `ready` holds the end-of-archive marker.
    Ended,
    Failed,
}

/// What follows the header of one packed entry.
enum Packed {
    Nothing,
    File(FileData),
    /// The directory, opened, whose entries come next.
    Directory(OwnedFd),
}

/// The data of a file entry, whose header has promised `size` bytes.
struct FileData {
    file: File,
    path: String,
    size: u64,
    left: u64,
}

impl Read for TarArchive {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if self.state == State::Failed {
            return Err(io::Error::other(Error::FailedPrecondition("the archive already failed".into())));
        }
        self.fill(buf).map_err(|e| {
            self.state = State::Failed;
            io::Error::other(e)
        })
    }
}

impl TarArchive {
    fn fill(&mut self, buf: &mut [u8]) -> Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        loop {
            if self.at < self.ready.len() {
                let n = buf.len().min(self.ready.len() - self.at);
                buf[..n].copy_from_slice(&self.ready[self.at..self.at + n]);
                self.at += n;
                return Ok(n);
            }
            if let Some(data) = &mut self.data {
                let max = buf.len().min(usize::try_from(data.left).unwrap_or(usize::MAX));
                if max > 0 {
                    let n = data.file.read(&mut buf[..max]).map_err(|e| Error::io("read", e))?;
                    if n == 0 {
                        return Err(Error::Conflict(format!("{} shrank while it was archived", data.path)));
                    }
                    data.left -= n as u64;
                    return Ok(n);
                }
                let pad = (BLOCK - data.size % BLOCK) % BLOCK;
                self.data = None;
                self.queue(pad as usize);
                continue;
            }
            if self.state == State::Ended {
                return Ok(0);
            }
            self.advance()?;
        }
    }

    /// Queues `zeros` zero bytes to be read next.
    fn queue(&mut self, zeros: usize) {
        self.ready.clear();
        self.ready.resize(zeros, 0);
        self.at = 0;
    }

    /// Takes one step of the walk: packs the next entry, leaves a directory,
    /// or ends the archive.
    fn advance(&mut self) -> Result<()> {
        let Some(name) = self.walk.next_name() else {
            match self.walk.ascend()? {
                Some(len) => self.prefix.truncate(len),
                None => {
                    self.queue(2 * BLOCK as usize);
                    self.state = State::Ended;
                }
            }
            return Ok(());
        };
        let parent = self.prefix.len();
        if parent > 0 {
            self.prefix.push(b'/');
        }
        self.prefix.extend_from_slice(name.as_bytes());
        if self.prefix.len() > MAX_PACKED_PATH {
            return Err(Error::InvalidArgument(format!(
                "a path in the archive is longer than {MAX_PACKED_PATH} bytes; archive a subdirectory"
            )));
        }
        let path = Path::new(OsStr::from_bytes(&self.prefix));
        let packed = pack(&mut self.headers, self.walk.dir(), &name, path)?;
        self.ready.clear();
        std::mem::swap(&mut self.ready, self.headers.get_mut());
        self.at = 0;
        match packed {
            Packed::Directory(child) => {
                let names = sorted_names(&child)?;
                self.walk.descend(child, names, parent)?;
            }
            Packed::File(data) => {
                self.data = Some(data);
                self.prefix.truncate(parent);
            }
            Packed::Nothing => self.prefix.truncate(parent),
        }
        Ok(())
    }
}

fn sorted_names(dir: &OwnedFd) -> Result<Vec<OsString>> {
    let mut names = read_dir_names(dir)?;
    names.sort();
    Ok(names)
}

/// Writes the header of `name` in `dir`, archived as `path`, into
/// `headers`. An entry removed since its directory was read, or a FIFO, socket or
/// device, writes nothing.
fn pack(headers: &mut tar::Builder<Vec<u8>>, dir: &OwnedFd, name: &OsStr, path: &Path) -> Result<Packed> {
    let encode = |e| Error::io("encode archive header", e);
    let st = match rustix::fs::statat(dir, name, AtFlags::SYMLINK_NOFOLLOW) {
        Ok(st) => st,
        Err(Errno::NOENT) => return Ok(Packed::Nothing),
        Err(e) => return Err(errno("stat", e)),
    };
    match FileType::from_raw_mode(st.st_mode) {
        FileType::Directory => {
            let child = match open_subdir(dir, name) {
                Ok(fd) => fd,
                Err(Errno::NOENT) => return Ok(Packed::Nothing),
                Err(e) => return Err(errno("open directory", e)),
            };
            let st = rustix::fs::fstat(&child).map_err(|e| errno("stat", e))?;
            headers.append_data(&mut header(&st, tar::EntryType::Directory, 0), path, io::empty()).map_err(encode)?;
            Ok(Packed::Directory(child))
        }
        FileType::RegularFile => {
            // Non-blocking and rechecked: the entry may have been swapped for a FIFO since the stat.
            let fd = match rustix::fs::openat(
                dir,
                name,
                OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC | OFlags::NONBLOCK,
                Mode::empty(),
            ) {
                Ok(fd) => fd,
                Err(Errno::NOENT) => return Ok(Packed::Nothing),
                Err(e) => return Err(errno("open", e)),
            };
            let st = rustix::fs::fstat(&fd).map_err(|e| errno("stat", e))?;
            if FileType::from_raw_mode(st.st_mode) != FileType::RegularFile {
                return Ok(Packed::Nothing);
            }
            let size = st.st_size as u64;
            // Only the header: the data is read later, a buffer at a time.
            headers.append_data(&mut header(&st, tar::EntryType::Regular, size), path, io::empty()).map_err(encode)?;
            Ok(Packed::File(FileData {
                file: File::from(fd),
                path: path.to_string_lossy().into_owned(),
                size,
                left: size,
            }))
        }
        FileType::Symlink => {
            let target = match rustix::fs::readlinkat(dir, name, Vec::new()) {
                Ok(t) => t,
                Err(Errno::NOENT) => return Ok(Packed::Nothing),
                Err(e) => return Err(errno("readlink", e)),
            };
            let target = Path::new(OsStr::from_bytes(target.as_bytes()));
            headers.append_link(&mut header(&st, tar::EntryType::Symlink, 0), path, target).map_err(encode)?;
            Ok(Packed::Nothing)
        }
        _ => Ok(Packed::Nothing),
    }
}

fn header(st: &rustix::fs::Stat, kind: tar::EntryType, size: u64) -> tar::Header {
    let mut h = tar::Header::new_gnu();
    h.set_entry_type(kind);
    h.set_mode(st.st_mode & 0o7777);
    h.set_uid(st.st_uid.into());
    h.set_gid(st.st_gid.into());
    h.set_mtime(u64::try_from(st.st_mtime).unwrap_or(0));
    h.set_size(size);
    h
}

/// Resolves `rel` (already clean and relative) inside `dest`, refusing any
/// symlink on the way: archive contents must not redirect later entries.
fn locate_in(dest: &OwnedFd, rel: &Path, owner: Owner) -> Result<(OwnedFd, OsString)> {
    let mut comps: Vec<&OsStr> = rel.components().map(|c| c.as_os_str()).collect();
    #[allow(clippy::expect_used, reason = "the caller skips empty paths")]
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
                let made = rustix::fs::openat(
                    &dir,
                    c,
                    OFlags::PATH | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                    Mode::empty(),
                )
                .map_err(|e| errno("open directory", e))?;
                owner.apply(&made)?;
                made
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

/// Fails reads past `left` bytes, recording that it did.
struct Capped<R> {
    inner: R,
    left: Rc<Cell<u64>>,
    exceeded: Rc<Cell<bool>>,
}

impl<R: Read> Read for Capped<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let left = self.left.get();
        if left == 0 && !buf.is_empty() {
            // Only data past the cap is an error; an archive that ends
            // exactly at it reads EOF next.
            let mut probe = [0u8; 1];
            if self.inner.read(&mut probe)? == 0 {
                return Ok(0);
            }
            self.exceeded.set(true);
            return Err(io::Error::other("archive exceeds its size limit"));
        }
        let max = buf.len().min(usize::try_from(left).unwrap_or(usize::MAX));
        let n = self.inner.read(&mut buf[..max])?;
        self.left.set(left - n as u64);
        Ok(n)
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
