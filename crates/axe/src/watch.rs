//! Directory change notifications over inotify.
//!
//! Each watch owns one inotify instance, so a burst in one client's tree
//! cannot overflow another's queue. Event paths are relative to the sandbox
//! root. Removal of the watched directory is detected from the directory's
//! own `IN_DELETE_SELF`/`IN_MOVE_SELF`, not by watching its parent.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::ffi::{OsStr, OsString};
use std::io;
use std::mem::MaybeUninit;
use std::ops::Bound;
use std::os::fd::{AsRawFd, OwnedFd};
use std::os::unix::ffi::OsStrExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use rustix::fs::inotify::{self, CreateFlags, ReadFlags, WatchFlags};
use rustix::fs::{Mode, OFlags};
use rustix::io::Errno;
use tokio::io::unix::AsyncFd;
use tokio::task::JoinSet;

use crate::error::{Error, Result};
use crate::fs::{self, Root};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChangeKind {
    Create,
    Write,
    Remove,
    /// Reported on the old path; the new path arrives as a `Create` when it
    /// lands inside the watched tree.
    Rename,
    Chmod,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Event {
    Change {
        kind: ChangeKind,
        path: String,
    },
    /// `terminal` errors end the watch.
    Error {
        message: String,
        terminal: bool,
    },
}

const MASK: WatchFlags = WatchFlags::CREATE
    .union(WatchFlags::MODIFY)
    .union(WatchFlags::DELETE)
    .union(WatchFlags::MOVED_FROM)
    .union(WatchFlags::MOVED_TO)
    .union(WatchFlags::ATTRIB)
    .union(WatchFlags::DELETE_SELF)
    .union(WatchFlags::MOVE_SELF)
    .union(WatchFlags::ONLYDIR);

const MAX_REPORTED_FAILURES: usize = 16;
/// Events one batch collects. Past it the watcher stops reading, so a flood
/// backs up into the kernel queue, which reports its own overflow.
pub const MAX_BATCH_EVENTS: usize = 4096;
/// New directories waiting for their contents to be watched.
const MAX_QUEUED_SCANS: usize = 4096;
/// Longest root-relative path of a watched directory: `PATH_MAX`. Every
/// watch records its path, so without a cap a deep chain costs memory
/// quadratic in its depth.
const MAX_PATH_BYTES: usize = libc::PATH_MAX as usize;

/// Subdirectories a recursive watch could not cover: a count, and the first
/// few by name. A huge tree past the inotify limit fails on every one.
#[derive(Debug, Default)]
struct Failures {
    shown: Vec<String>,
    total: usize,
}

impl Failures {
    fn push(&mut self, path: &Path, failure: impl std::fmt::Display) {
        self.total += 1;
        if self.shown.len() < MAX_REPORTED_FAILURES {
            self.shown.push(format!("{}: {failure}", shown(path)));
        }
    }
}

/// What a watcher shares with the blocking task that covers the contents
/// of new directories.
#[derive(Debug, Default)]
struct Dirs {
    /// Watch descriptor to root-relative directory path, empty for the root.
    by_wd: HashMap<i32, PathBuf>,
    /// The same, by path, so a removed subtree is found without a scan.
    by_path: BTreeMap<PathBuf, i32>,
    /// New directories whose contents still need watches.
    queue: VecDeque<PathBuf>,
    /// The directory the scanning task is covering, cleared to stop it.
    scanning: Option<PathBuf>,
    /// A scanning task exists.
    running: bool,
}

impl Dirs {
    fn insert(&mut self, wd: i32, path: PathBuf) {
        if let Some(old) = self.by_wd.insert(wd, path.clone())
            && self.by_path.get(&old) == Some(&wd)
        {
            self.by_path.remove(&old);
        }
        self.by_path.insert(path, wd);
    }

    fn remove_wd(&mut self, wd: i32) {
        if let Some(path) = self.by_wd.remove(&wd)
            && self.by_path.get(&path) == Some(&wd)
        {
            self.by_path.remove(&path);
        }
    }

    /// Forgets `rel` and everything below it, returning their descriptors.
    fn take_subtree(&mut self, rel: &Path) -> Vec<i32> {
        let doomed: Vec<PathBuf> = self
            .by_path
            .range::<Path, _>((Bound::Included(rel), Bound::Unbounded))
            .take_while(|(p, _)| p.starts_with(rel))
            .map(|(p, _)| p.clone())
            .collect();
        self.queue.retain(|p| !p.starts_with(rel));
        if self.scanning.as_deref().is_some_and(|p| p.starts_with(rel)) {
            self.scanning = None;
        }
        let mut wds = Vec::with_capacity(doomed.len());
        for path in doomed {
            if let Some(wd) = self.by_path.remove(&path) {
                self.by_wd.remove(&wd);
                wds.push(wd);
            }
        }
        wds
    }
}

/// The inotify instance and the directories it watches.
#[derive(Debug)]
struct Shared {
    inotify: OwnedFd,
    /// The sandbox root, for reopening directories by their recorded path.
    /// Holding a watched directory open would delay its `IN_DELETE_SELF`
    /// until the descriptor closed.
    root: OwnedFd,
    dirs: Mutex<Dirs>,
}

impl Shared {
    fn dirs(&self) -> MutexGuard<'_, Dirs> {
        self.dirs.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Watches `dir` as `rel`. With `scan`, only while that scan is still
    /// wanted; the lock spans the syscall, so an event for the new watch
    /// is never read before its path is recorded.
    fn add(&self, dir: &OwnedFd, rel: &Path, scan: Option<&Path>) -> rustix::io::Result<Option<i32>> {
        if rel.as_os_str().len() > MAX_PATH_BYTES {
            return Err(Errno::NAMETOOLONG);
        }
        let mut dirs = self.dirs();
        if scan.is_some() && dirs.scanning.as_deref() != scan {
            return Ok(None);
        }
        let wd = inotify::add_watch(&self.inotify, proc_path(dir).as_str(), MASK)?;
        dirs.insert(wd, rel.to_path_buf());
        Ok(Some(wd))
    }

    /// Watches every directory below `dir` without following symlinks.
    /// Iterative, holding only the current directory open, so a tree of any
    /// depth costs neither stack nor descriptors; the inotify watch limit
    /// bounds it.
    fn add_tree(&self, dir: &OwnedFd, rel: &Path, scan: Option<&Path>, failures: &mut Failures) {
        let start = dir.try_clone().map_err(|e| Error::io("dup", e)).and_then(|d| {
            let names = fs::read_dir_names(&d)?;
            fs::Walk::new(d, names, rel.to_path_buf())
        });
        let mut walk = match start {
            Ok(w) => w,
            Err(e) => return failures.push(rel, e),
        };
        loop {
            let Some(name) = walk.next_name() else {
                match walk.ascend() {
                    Ok(Some(_)) => continue,
                    Ok(None) => return,
                    Err(e) => return failures.push(walk.data(), e),
                }
            };
            let child_rel = walk.data().join(&name);
            let child = match fs::open_subdir(walk.dir(), &name) {
                Ok(child) => child,
                Err(Errno::NOTDIR | Errno::LOOP | Errno::NOENT) => continue,
                Err(e) => {
                    failures.push(&child_rel, e);
                    continue;
                }
            };
            match self.add(&child, &child_rel, scan) {
                Ok(Some(_)) => {}
                Ok(None) => return,
                Err(e) => {
                    failures.push(&child_rel, e);
                    continue;
                }
            }
            let entered = fs::read_dir_names(&child).and_then(|names| walk.descend(child, names, child_rel.clone()));
            if let Err(e) = entered {
                failures.push(&child_rel, e);
            }
        }
    }

    /// Reopens the directory at root-relative `rel` (not the root itself)
    /// for reading, never following symlinks.
    fn reopen(&self, rel: &Path) -> rustix::io::Result<OwnedFd> {
        let mut comps: Vec<&OsStr> = rel.components().map(|c| c.as_os_str()).collect();
        let last = comps.pop().ok_or(Errno::INVAL)?;
        let mut dir = None;
        for c in comps {
            let at = dir.as_ref().unwrap_or(&self.root);
            let flags = OFlags::PATH | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
            dir = Some(rustix::fs::openat(at, c, flags, Mode::empty())?);
        }
        fs::open_subdir(dir.as_ref().unwrap_or(&self.root), last)
    }

    /// Covers the contents of queued new directories until none are left.
    /// Runs on a blocking thread: a directory moved in may hold a large tree.
    fn scan_queue(&self) -> Failures {
        let mut failures = Failures::default();
        loop {
            let rel = {
                let mut dirs = self.dirs();
                let Some(rel) = dirs.queue.pop_front() else {
                    dirs.scanning = None;
                    dirs.running = false;
                    return failures;
                };
                dirs.scanning = Some(rel.clone());
                rel
            };
            match self.reopen(&rel) {
                Ok(dir) => self.add_tree(&dir, &rel, Some(&rel), &mut failures),
                Err(Errno::NOENT | Errno::NOTDIR | Errno::LOOP) => {}
                Err(e) => failures.push(&rel, e),
            }
        }
    }
}

/// The watcher's inotify descriptor as the async reactor sees it. It is the
/// one `Shared` owns, so a watcher holds a single descriptor.
#[derive(Debug)]
struct Inotify(Arc<Shared>);

impl AsRawFd for Inotify {
    fn as_raw_fd(&self) -> std::os::fd::RawFd {
        self.0.inotify.as_raw_fd()
    }
}

impl std::os::fd::AsFd for Inotify {
    fn as_fd(&self) -> std::os::fd::BorrowedFd<'_> {
        self.0.inotify.as_fd()
    }
}

#[derive(Debug)]
pub struct Watcher {
    fd: AsyncFd<Inotify>,
    shared: Arc<Shared>,
    top: i32,
    recursive: bool,
    done: bool,
    pending: Vec<Event>,
    scans: JoinSet<Failures>,
}

impl Watcher {
    /// Starts watching the directory at `request`.
    #[allow(clippy::expect_used, reason = "an add without a scan condition always returns a watch")]
    pub fn new(root: &Root, request: &str, recursive: bool) -> Result<Self> {
        let dir = root.open_directory(request)?;
        let root_fd = root.dup_fd()?;
        // Not `root.path()`: the root may have been renamed since.
        let rel = fd_path(&dir)?
            .strip_prefix(fd_path(&root_fd)?)
            .map_err(|_| Error::PermissionDenied("watch path escapes the root".into()))?
            .to_path_buf();

        let inotify = inotify::init(CreateFlags::NONBLOCK | CreateFlags::CLOEXEC)
            .map_err(|e| Error::io("inotify_init", e.into()))?;
        let shared = Arc::new(Shared { inotify, root: root_fd, dirs: Mutex::default() });
        // SAFETY: Inotify returns the descriptor its Shared owns, which stays
        // open while the AsyncFd holds that Arc.
        let fd = unsafe { AsyncFd::register(Inotify(Arc::clone(&shared))) }
            .map_err(|e| Error::io("register inotify", e.into_parts().1))?;
        let top = shared
            .add(&dir, &rel, None)
            .map_err(|e| Error::io("watch directory", e.into()))?
            .expect("an unconditional add always watches");
        let mut w = Watcher { fd, shared, top, recursive, done: false, pending: Vec::new(), scans: JoinSet::new() };
        if recursive {
            let mut failures = Failures::default();
            w.shared.add_tree(&dir, &rel, None, &mut failures);
            w.report_failures(failures);
        }
        Ok(w)
    }

    fn report_failures(&mut self, failures: Failures) {
        if failures.total == 0 {
            return;
        }
        let mut message = format!(
            "recursive watch incomplete: {} subdirectories could not be watched: {}",
            failures.total,
            failures.shown.join("; ")
        );
        if failures.total > failures.shown.len() {
            message.push_str(&format!("; ... ({} more)", failures.total - failures.shown.len()));
        }
        self.pending.push(Event::Error { message, terminal: false });
    }

    /// Waits for at least one event, keeps collecting for `window`, and
    /// returns everything in order. An empty result means the watch ended.
    /// A batch holds about [`MAX_BATCH_EVENTS`] events at most.
    pub async fn next_batch(&mut self, window: Duration) -> io::Result<Vec<Event>> {
        if self.done {
            return Ok(std::mem::take(&mut self.pending));
        }
        while self.pending.is_empty() && !self.done {
            self.read_events().await?;
        }
        let deadline = tokio::time::Instant::now() + window;
        while !self.done && self.pending.len() < MAX_BATCH_EVENTS && tokio::time::Instant::now() < deadline {
            match tokio::time::timeout_at(deadline, self.read_events()).await {
                Ok(r) => r?,
                Err(_) => break,
            }
        }
        Ok(std::mem::take(&mut self.pending))
    }

    /// Reads what the kernel has queued, up to what the batch has room for,
    /// or collects a finished scan's failures.
    async fn read_events(&mut self) -> io::Result<()> {
        let limit = MAX_BATCH_EVENTS.saturating_sub(self.pending.len()).max(1);
        let mut raw = Vec::new();
        loop {
            let ready = tokio::select! {
                g = self.fd.readable() => Some(g?),
                Some(scan) = self.scans.join_next(), if !self.scans.is_empty() => {
                    let failures = scan.unwrap_or_else(|e| {
                        let mut f = Failures::default();
                        f.push(Path::new(""), e);
                        f
                    });
                    self.report_failures(failures);
                    None
                }
            };
            let Some(mut guard) = ready else { return Ok(()) };
            let mut buf = [MaybeUninit::<u8>::uninit(); 16 * 1024];
            let r = guard.try_io(|fd| {
                let mut reader = inotify::Reader::new(fd.get_ref(), &mut buf);
                // Stop only between reads: events already read into the
                // buffer would be lost.
                while raw.len() < limit || !reader.is_buffer_empty() {
                    match reader.next() {
                        Ok(ev) => {
                            let name = ev.file_name().map(|n| OsStr::from_bytes(n.to_bytes()).to_os_string());
                            raw.push((ev.wd(), ev.events(), name));
                        }
                        Err(Errno::WOULDBLOCK) if !raw.is_empty() => return Ok(()),
                        Err(e) => return Err(io::Error::from(e)),
                    }
                }
                Ok(())
            });
            match r {
                Ok(Ok(())) => break,
                Ok(Err(e)) => return Err(e),
                Err(_would_block) => continue,
            }
        }
        for (wd, mask, name) in raw {
            self.handle(wd, mask, name);
            if self.done {
                break;
            }
        }
        Ok(())
    }

    fn handle(&mut self, wd: i32, mask: ReadFlags, name: Option<OsString>) {
        if mask.contains(ReadFlags::QUEUE_OVERFLOW) {
            self.pending.push(Event::Error {
                message: "event queue overflowed; some changes were not reported".into(),
                terminal: false,
            });
            return;
        }
        if mask.contains(ReadFlags::IGNORED) {
            self.shared.dirs().remove_wd(wd);
            return;
        }
        if mask.intersects(ReadFlags::DELETE_SELF | ReadFlags::MOVE_SELF) {
            if wd == self.top {
                self.pending
                    .push(Event::Error { message: "watched directory was removed or renamed".into(), terminal: true });
                self.done = true;
            }
            return;
        }
        let Some(name) = name else { return };
        if is_upload_temp(&name) {
            return;
        }
        let Some(path) = self.shared.dirs().by_wd.get(&wd).map(|dir| dir.join(&name)) else { return };
        let kind = if mask.intersects(ReadFlags::CREATE | ReadFlags::MOVED_TO) {
            ChangeKind::Create
        } else if mask.contains(ReadFlags::DELETE) {
            ChangeKind::Remove
        } else if mask.contains(ReadFlags::MOVED_FROM) {
            ChangeKind::Rename
        } else if mask.contains(ReadFlags::MODIFY) {
            ChangeKind::Write
        } else if mask.contains(ReadFlags::ATTRIB) {
            ChangeKind::Chmod
        } else {
            return;
        };
        if self.recursive && mask.contains(ReadFlags::ISDIR) {
            match kind {
                ChangeKind::Create => self.watch_new_dir(&path),
                ChangeKind::Remove | ChangeKind::Rename => self.forget_tree(&path),
                _ => {}
            }
        }
        self.pending.push(Event::Change { kind, path: path.to_string_lossy().into_owned() });
    }

    /// Watches a directory that appeared, at once so that changes made in
    /// it right away are seen, and queues its contents for the blocking
    /// scanner.
    fn watch_new_dir(&mut self, rel: &Path) {
        let mut failures = Failures::default();
        match self.shared.reopen(rel) {
            Ok(dir) => match self.shared.add(&dir, rel, None) {
                Ok(_) => self.queue_scan(rel, &mut failures),
                Err(e) => failures.push(rel, e),
            },
            Err(Errno::NOENT | Errno::NOTDIR | Errno::LOOP) => {}
            Err(e) => failures.push(rel, e),
        }
        self.report_failures(failures);
    }

    fn queue_scan(&mut self, rel: &Path, failures: &mut Failures) {
        let mut dirs = self.shared.dirs();
        if dirs.queue.len() >= MAX_QUEUED_SCANS {
            return failures.push(rel, "too many new directories to cover at once");
        }
        dirs.queue.push_back(rel.to_path_buf());
        if !dirs.running {
            dirs.running = true;
            let shared = Arc::clone(&self.shared);
            self.scans.spawn_blocking(move || shared.scan_queue());
        }
    }

    fn forget_tree(&mut self, rel: &Path) {
        let doomed = self.shared.dirs().take_subtree(rel);
        for wd in doomed {
            let _ = inotify::remove_watch(&self.shared.inotify, wd);
        }
    }
}

impl Drop for Watcher {
    fn drop(&mut self) {
        let mut dirs = self.shared.dirs();
        dirs.queue.clear();
        dirs.scanning = None;
    }
}

/// AXE's own in-flight uploads: the unnamed `O_TMPFILE` (which inotify
/// names `#<inode>`) and the temporary link renamed over the target. A
/// committed upload still shows up as a create of the real path.
fn is_upload_temp(name: &OsStr) -> bool {
    let name = name.as_bytes();
    name.starts_with(crate::fs::TEMP_PREFIX.as_bytes())
        || name.strip_prefix(b"#").is_some_and(|n| !n.is_empty() && n.iter().all(|b| b.is_ascii_digit()))
}

fn proc_path(fd: &OwnedFd) -> String {
    format!("/proc/self/fd/{}", fd.as_raw_fd())
}

#[allow(clippy::disallowed_methods, reason = "a /proc/self/fd link of a descriptor from Root")]
fn fd_path(fd: &OwnedFd) -> Result<PathBuf> {
    std::fs::read_link(proc_path(fd)).map_err(|e| Error::io("resolve watch directory", e))
}

/// A root-relative path for messages, `.` for the root.
fn shown(path: &Path) -> std::borrow::Cow<'_, str> {
    if path.as_os_str().is_empty() { ".".into() } else { path.to_string_lossy() }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_removed_subtree_takes_only_its_own_watches() {
        let mut dirs = Dirs::default();
        for (wd, path) in ["", "a", "a/b", "a/b/c", "a b", "a-b", "ab", "b/a"].into_iter().enumerate() {
            dirs.insert(wd as i32, PathBuf::from(path));
        }
        dirs.queue.extend([PathBuf::from("a/b/c"), PathBuf::from("ab")]);
        let mut taken = dirs.take_subtree(Path::new("a"));
        taken.sort();
        assert_eq!(taken, [1, 2, 3]);
        let mut left: Vec<_> = dirs.by_wd.values().map(|p| p.to_str().unwrap()).collect();
        left.sort();
        assert_eq!(left, ["", "a b", "a-b", "ab", "b/a"]);
        assert_eq!(dirs.by_path.len(), 5);
        assert_eq!(dirs.queue, [PathBuf::from("ab")]);
    }
}
