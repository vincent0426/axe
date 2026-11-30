//! Directory listings.

use std::os::fd::OwnedFd;

use rustix::fs::{AtFlags, FileType};

use super::{
    Entry, Final, Kind, MAX_DIR_ENTRIES, Root, Walk, entry, open_dir, open_subdir, read_dir_names_upto, stat_located,
};
use crate::error::{Error, Result};

impl Root {
    /// Lists a directory. `max_depth` 1 lists direct children; `None` is
    /// unlimited. Listings fail beyond `max_entries`. Names are
    /// relative to the listed directory, in lexical order with each
    /// directory before its contents. Symlinks are reported with their
    /// target's metadata and never descended into; broken or escaping ones
    /// are omitted.
    pub fn list(&self, request: &str, max_depth: Option<usize>, max_entries: usize) -> Result<Vec<Entry>> {
        let too_many = || {
            Error::InvalidArgument(format!(
                "listing exceeds {max_entries} entries; limit the depth or list a subdirectory"
            ))
        };
        let sorted_names = |dir: &OwnedFd| -> Result<_> {
            let (mut names, complete) = read_dir_names_upto(dir, max_entries.min(MAX_DIR_ENTRIES))?;
            if !complete {
                return Err(too_many());
            }
            names.sort();
            Ok(names)
        };
        let loc = self.locate(request, Final::Follow, false)?;
        let dir = open_dir(&loc)?;
        let mut out = Vec::new();
        let base = request.trim_end_matches('/');
        let names = sorted_names(&dir)?;
        let mut walk = Walk::new(dir, names, String::new())?;
        loop {
            let Some(name) = walk.next_name() else {
                if walk.ascend()?.is_none() {
                    break;
                }
                continue;
            };
            let prefix = walk.data();
            let rel = if prefix.is_empty() {
                name.to_string_lossy().into_owned()
            } else {
                format!("{}/{}", prefix, name.to_string_lossy())
            };
            let Ok(st) = rustix::fs::statat(walk.dir(), &name, AtFlags::SYMLINK_NOFOLLOW) else { continue };
            let (st, symlink) = match FileType::from_raw_mode(st.st_mode) {
                FileType::Symlink => {
                    match self.stat_path(&if base.is_empty() { rel.clone() } else { format!("{base}/{rel}") }) {
                        Some(target) => (target, true),
                        None => continue,
                    }
                }
                _ => (st, false),
            };
            if out.len() >= max_entries {
                return Err(too_many());
            }
            let e = entry(rel.clone(), &st);
            let descend = e.kind == Kind::Directory && !symlink && max_depth.is_none_or(|m| walk.depth() < m);
            out.push(e);
            if descend {
                let Ok(child) = open_subdir(walk.dir(), &name) else { continue };
                let names = sorted_names(&child)?;
                walk.descend(child, names, rel)?;
            }
        }
        Ok(out)
    }

    fn stat_path(&self, request: &str) -> Option<rustix::fs::Stat> {
        let loc = self.locate(request, Final::Follow, false).ok()?;
        stat_located(&loc).ok().flatten()
    }
}
