//! Directory change notifications over inotify.
//!
//! Each watch owns one inotify instance, so a burst in one client's tree
//! cannot overflow another's queue. Event paths are relative to the sandbox
//! root. Removal of the watched directory is detected from the directory's
//! own `IN_DELETE_SELF`/`IN_MOVE_SELF`, not by watching its parent.

use std::collections::HashMap;
use std::ffi::OsString;
use std::io;
use std::mem::MaybeUninit;
use std::os::fd::{AsRawFd, OwnedFd};
use std::time::Duration;

use rustix::fs::inotify::{self, CreateFlags, ReadFlags, WatchFlags};
use rustix::fs::{Mode, OFlags};
use rustix::io::Errno;
use tokio::io::unix::AsyncFd;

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

/// Subdirectories a recursive watch could not cover: a count, and the first
/// few by name. A huge tree past the inotify limit fails on every one.
#[derive(Default)]
struct Failures {
    shown: Vec<String>,
    total: usize,
}

impl Failures {
    fn push(&mut self, failure: String) {
        self.total += 1;
        if self.shown.len() < MAX_REPORTED_FAILURES {
            self.shown.push(failure);
        }
    }
}

#[derive(Debug)]
pub struct Watcher {
    fd: AsyncFd<OwnedFd>,
    /// Watch descriptor to root-relative directory path ("." for the root).
    dirs: HashMap<i32, String>,
    top: i32,
    /// The sandbox root, for reopening directories by their recorded path.
    /// Holding the watched directory itself open would delay its
    /// `IN_DELETE_SELF` until the descriptor closed.
    root: OwnedFd,
    recursive: bool,
    done: bool,
    pending: Vec<Event>,
}

impl Watcher {
    /// Starts watching the directory at `request`.
    pub fn new(root: &Root, request: &str, recursive: bool) -> Result<Self> {
        let dir = root.open_directory(request)?;
        let host = std::fs::read_link(proc_path(&dir)).map_err(|e| Error::io("resolve watch directory", e))?;
        let rel = host
            .strip_prefix(root.path())
            .map_err(|_| Error::PermissionDenied("watch path escapes the root".into()))?;
        let rel = if rel.as_os_str().is_empty() { ".".to_string() } else { rel.to_string_lossy().into_owned() };

        let fd = inotify::init(CreateFlags::NONBLOCK | CreateFlags::CLOEXEC)
            .map_err(|e| Error::io("inotify_init", e.into()))?;
        // SAFETY: OwnedFd always returns the descriptor it owns.
        let fd = unsafe { AsyncFd::register(fd) }.map_err(|e| Error::io("register inotify", e.into_parts().1))?;
        let mut w = Watcher {
            fd,
            dirs: HashMap::new(),
            top: -1,
            root: root.dup_fd()?,
            recursive,
            done: false,
            pending: Vec::new(),
        };
        w.top = w.add(&dir, rel.clone()).map_err(|e| Error::io("watch directory", e.into()))?;
        if recursive {
            let mut failures = Failures::default();
            w.add_tree(&dir, &rel, &mut failures);
            w.report_failures(failures);
        }
        Ok(w)
    }

    fn add(&mut self, dir: &OwnedFd, rel: String) -> rustix::io::Result<i32> {
        let wd = inotify::add_watch(self.fd.get_ref(), proc_path(dir).as_str(), MASK)?;
        self.dirs.insert(wd, rel);
        Ok(wd)
    }

    /// Watches every directory below `dir` without following symlinks.
    /// Iterative, holding only the current directory open, so a tree of any
    /// depth costs neither stack nor descriptors; the inotify watch limit
    /// bounds it.
    fn add_tree(&mut self, dir: &OwnedFd, rel: &str, failures: &mut Failures) {
        struct Level {
            id: (u64, u64),
            names: std::vec::IntoIter<OsString>,
            rel: String,
        }
        let level = |dir: &OwnedFd, rel: String| -> Result<Level> {
            Ok(Level { id: fs::dir_identity(dir)?, names: fs::read_dir_names(dir)?.into_iter(), rel })
        };
        let start = dir.try_clone().map_err(|e| Error::io("dup", e)).and_then(|d| Ok((level(&d, rel.to_string())?, d)));
        let (first, mut dir) = match start {
            Ok(s) => s,
            Err(e) => return failures.push(format!("{rel}: {e}")),
        };
        let mut stack = vec![first];
        while let Some(top) = stack.last_mut() {
            let Some(name) = top.names.next() else {
                stack.pop();
                if let Some(parent) = stack.last() {
                    match fs::reopen_parent(&dir, parent.id) {
                        Ok(d) => dir = d,
                        Err(e) => return failures.push(format!("{}: {e}", parent.rel)),
                    }
                }
                continue;
            };
            let child_rel = join(&top.rel, &name.to_string_lossy());
            let child = match fs::open_subdir(&dir, &name) {
                Ok(child) => child,
                Err(Errno::NOTDIR | Errno::LOOP | Errno::NOENT) => continue,
                Err(e) => {
                    failures.push(format!("{child_rel}: {e}"));
                    continue;
                }
            };
            if let Err(e) = self.add(&child, child_rel.clone()) {
                failures.push(format!("{child_rel}: {e}"));
                continue;
            }
            match level(&child, child_rel.clone()) {
                Ok(l) => {
                    stack.push(l);
                    dir = child;
                }
                Err(e) => failures.push(format!("{child_rel}: {e}")),
            }
        }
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
    pub async fn next_batch(&mut self, window: Duration) -> io::Result<Vec<Event>> {
        if self.done {
            return Ok(std::mem::take(&mut self.pending));
        }
        while self.pending.is_empty() && !self.done {
            self.read_events().await?;
        }
        if !self.done {
            let deadline = tokio::time::Instant::now() + window;
            while !self.done {
                match tokio::time::timeout_at(deadline, self.read_events()).await {
                    Ok(r) => r?,
                    Err(_) => break,
                }
            }
        }
        Ok(std::mem::take(&mut self.pending))
    }

    async fn read_events(&mut self) -> io::Result<()> {
        let mut raw = Vec::new();
        loop {
            let mut guard = self.fd.readable().await?;
            let mut buf = [MaybeUninit::<u8>::uninit(); 16 * 1024];
            let r = guard.try_io(|fd| {
                let mut reader = inotify::Reader::new(fd.get_ref(), &mut buf);
                loop {
                    match reader.next() {
                        Ok(ev) => {
                            let name = ev.file_name().map(|n| n.to_string_lossy().into_owned());
                            raw.push((ev.wd(), ev.events(), name));
                        }
                        Err(Errno::WOULDBLOCK) if !raw.is_empty() => return Ok(()),
                        Err(e) => return Err(io::Error::from(e)),
                    }
                }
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

    fn handle(&mut self, wd: i32, mask: ReadFlags, name: Option<String>) {
        if mask.contains(ReadFlags::QUEUE_OVERFLOW) {
            self.pending.push(Event::Error {
                message: "event queue overflowed; some changes were not reported".into(),
                terminal: false,
            });
            return;
        }
        if mask.contains(ReadFlags::IGNORED) {
            self.dirs.remove(&wd);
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
        let (Some(dir), Some(name)) = (self.dirs.get(&wd), name) else { return };
        if is_upload_temp(&name) {
            return;
        }
        let path = join(dir, &name);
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
                ChangeKind::Create => self.watch_new_dir(wd, &name, &path),
                ChangeKind::Remove | ChangeKind::Rename => self.forget_tree(&path),
                _ => {}
            }
        }
        self.pending.push(Event::Change { kind, path });
    }

    fn watch_new_dir(&mut self, parent_wd: i32, name: &str, rel: &str) {
        let mut failures = Failures::default();
        let opened = self.dir_fd(parent_wd).and_then(|p| {
            rustix::fs::openat(
                &p,
                name,
                OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                Mode::empty(),
            )
            .ok()
        });
        if let Some(child) = opened {
            match self.add(&child, rel.to_string()) {
                Ok(_) => self.add_tree(&child, rel, &mut failures),
                Err(e) => failures.push(format!("{rel}: {e}")),
            }
        }
        self.report_failures(failures);
    }

    /// Reopens a watched directory by its recorded root-relative path,
    /// never following symlinks.
    fn dir_fd(&self, wd: i32) -> Option<OwnedFd> {
        let rel = self.dirs.get(&wd)?;
        let mut dir = self.root.try_clone().ok()?;
        for c in rel.split('/').filter(|c| !c.is_empty() && *c != ".") {
            dir = rustix::fs::openat(
                &dir,
                c,
                OFlags::PATH | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                Mode::empty(),
            )
            .ok()?;
        }
        Some(dir)
    }

    fn forget_tree(&mut self, rel: &str) {
        let prefix = format!("{rel}/");
        let doomed: Vec<i32> =
            self.dirs.iter().filter(|(_, p)| *p == rel || p.starts_with(&prefix)).map(|(wd, _)| *wd).collect();
        for wd in doomed {
            let _ = inotify::remove_watch(self.fd.get_ref(), wd);
            self.dirs.remove(&wd);
        }
    }
}

/// AXE's own in-flight uploads: the unnamed `O_TMPFILE` (which inotify
/// names `#<inode>`) and the temporary link renamed over the target. A
/// committed upload still shows up as a create of the real path.
fn is_upload_temp(name: &str) -> bool {
    name.starts_with(crate::fs::TEMP_PREFIX)
        || name.strip_prefix('#').is_some_and(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()))
}

fn proc_path(fd: &OwnedFd) -> String {
    format!("/proc/self/fd/{}", fd.as_raw_fd())
}

fn join(dir: &str, name: &str) -> String {
    if dir == "." { name.to_string() } else { format!("{dir}/{name}") }
}
