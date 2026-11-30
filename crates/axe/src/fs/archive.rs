//! Unpacking tar archives into a confined directory.

use std::cell::Cell;
use std::ffi::{OsStr, OsString};
use std::io::{self, Read};
use std::os::fd::OwnedFd;
use std::path::{Component, Path};
use std::rc::Rc;

use rustix::fs::{AtFlags, FileType, Mode, OFlags};
use rustix::io::Errno;

use super::{Final, PendingWrite, Root, SAFE_PERM, WriteMode, chmod_path_fd, clean, errno, open_dir};
use crate::error::{Error, Result};

/// Archive bytes allowed per entry beyond its file data: its header, block
/// padding, and the long-name or PAX records that describe it.
const ENTRY_OVERHEAD: u64 = 8 << 10;
/// Archive bytes allowed beyond every entry: end-of-archive blocks and the
/// record padding writers add.
const ARCHIVE_OVERHEAD: u64 = 64 << 10;

/// Limits on one archive. Besides the entry count and file data, the
/// (decompressed) archive as a whole may not exceed `max_bytes` plus a
/// small allowance per entry, which bounds the long-name and PAX records
/// the tar reader holds in memory.
#[derive(Debug, Clone, Copy)]
pub struct ExtractLimits {
    pub max_entries: u64,
    pub max_bytes: u64,
}

impl ExtractLimits {
    fn max_archive_bytes(&self) -> u64 {
        self.max_bytes.saturating_add(self.max_entries.saturating_mul(ENTRY_OVERHEAD)).saturating_add(ARCHIVE_OVERHEAD)
    }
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
                "archive exceeds {} entries or {} bytes of file data",
                limits.max_entries, limits.max_bytes
            ))
        };
        let exceeded = Rc::new(Cell::new(false));
        let fail = |e: io::Error| if exceeded.get() { too_big() } else { archive_error(e) };
        let reader = Capped {
            inner: MaybeGzip::new(archive).map_err(fail)?,
            left: limits.max_archive_bytes(),
            exceeded: Rc::clone(&exceeded),
        };
        let mut tar = tar::Archive::new(reader);
        let (mut entries, mut bytes) = (0u64, 0u64);
        for item in tar.entries().map_err(fail)? {
            let mut item = item.map_err(fail)?;
            let header = item.header();
            let kind = header.entry_type();
            if kind.is_pax_global_extensions() {
                continue;
            }
            entries += 1;
            if kind.is_file() {
                // The entry's size, not the header's: a PAX record overrides the latter.
                bytes = bytes.checked_add(item.size()).ok_or_else(too_big)?;
            }
            if entries > limits.max_entries || bytes > limits.max_bytes {
                return Err(too_big());
            }
            let perm = header.mode().map_err(fail)? & SAFE_PERM;
            let path = item.path().map_err(fail)?.into_owned();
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

/// Fails reads past `left` bytes, recording that it did.
struct Capped<R> {
    inner: R,
    left: u64,
    exceeded: Rc<Cell<bool>>,
}

impl<R: Read> Read for Capped<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if self.left == 0 && !buf.is_empty() {
            // Only data past the cap is an error; an archive that ends
            // exactly at it reads EOF next.
            let mut probe = [0u8; 1];
            if self.inner.read(&mut probe)? == 0 {
                return Ok(0);
            }
            self.exceeded.set(true);
            return Err(io::Error::other("archive exceeds its size limit"));
        }
        let max = buf.len().min(usize::try_from(self.left).unwrap_or(usize::MAX));
        let n = self.inner.read(&mut buf[..max])?;
        self.left -= n as u64;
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
