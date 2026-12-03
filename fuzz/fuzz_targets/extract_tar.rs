//! Unpacks arbitrary bytes as a (possibly gzipped) tar archive. Beyond not
//! crashing, nothing may land outside the destination directory and the
//! extracted data may not exceed the limit.

#![no_main]

use std::fs;
use std::path::Path;

use axe::fs::{ExtractLimits, Root};
use libfuzzer_sys::fuzz_target;

const LIMITS: ExtractLimits = ExtractLimits { max_entries: 64, max_bytes: 1 << 20 };

fuzz_target!(|archive: &[u8]| {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("root");
    fs::write(dir.path().join("outside"), b"outside").unwrap();
    let _ = Root::new(&root).unwrap().extract_tar("dest", 0o755, archive, LIMITS);

    assert_eq!(names(dir.path()), ["outside", "root"]);
    assert_eq!(fs::read(dir.path().join("outside")).unwrap(), b"outside");
    assert_eq!(names(&root), ["dest"]);
    assert!(file_bytes(&root.join("dest")) <= LIMITS.max_bytes);
});

fn names(dir: &Path) -> Vec<String> {
    let mut names: Vec<_> =
        fs::read_dir(dir).unwrap().map(|e| e.unwrap().file_name().to_string_lossy().into_owned()).collect();
    names.sort();
    names
}

fn file_bytes(dir: &Path) -> u64 {
    let mut total = 0;
    let mut pending = vec![dir.to_path_buf()];
    while let Some(dir) = pending.pop() {
        for entry in fs::read_dir(&dir).unwrap() {
            let entry = entry.unwrap();
            let meta = entry.path().symlink_metadata().unwrap();
            if meta.is_dir() {
                pending.push(entry.path());
            } else if meta.is_file() {
                total += meta.len();
            }
        }
    }
    total
}
