//! Unpacking tar archives into a confined directory.

use std::cell::Cell;
use std::ffi::{OsStr, OsString};
use std::io::{self, Read};
use std::os::fd::OwnedFd;
use std::path::{Component, Path};
use std::rc::Rc;

use rustix::fs::{AtFlags, FileType, Mode, OFlags};
use rustix::io::Errno;

use super::{Final, Owner, PendingWrite, Root, WriteMode, chmod_path_fd, clean, errno, open_dir, safe_mode};
use crate::error::{Error, Result};

/// Archive bytes one entry may take before its data: its header blocks and
/// the long-name, long-link and PAX records that describe it, which the tar
/// reader holds in memory whole. Enough for a `PATH_MAX` name and link
/// target in both GNU and PAX form.
pub const ENTRY_OVERHEAD: u64 = 32 << 10;
const BLOCK: u64 = 512;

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
