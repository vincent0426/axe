#![allow(clippy::unwrap_used, clippy::expect_used, clippy::disallowed_methods, reason = "test code")]

use std::ffi::CString;
use std::io::Write;
use std::os::fd::OwnedFd;
use std::os::unix::ffi::OsStringExt;
use std::os::unix::fs::{PermissionsExt, symlink};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, UNIX_EPOCH};

use axe::Error;
use axe::fs::{ExtractLimits, Kind, Opened, Root, Transfer, WriteMode};
use rustix::fs::{Mode, OFlags, mkdirat, openat};

struct Sandbox {
    _tmp: tempfile::TempDir,
    root: Root,
    outside: std::path::PathBuf,
}

impl Sandbox {
    fn new() -> Self {
        let tmp = tempfile::tempdir().unwrap();
        let outside = tmp.path().join("outside");
        std::fs::create_dir(&outside).unwrap();
        std::fs::write(outside.join("secret"), "secret").unwrap();
        let root = Root::new(tmp.path().join("root")).unwrap();
        Sandbox { _tmp: tmp, root, outside }
    }

    fn host(&self, rel: &str) -> std::path::PathBuf {
        self.root.path().join(rel)
    }

    fn put(&self, rel: &str, data: &[u8]) {
        let mut w = self.root.create(rel, 0o644, WriteMode::Replace).unwrap();
        w.file().write_all(data).unwrap();
        w.commit().unwrap();
    }

    fn read(&self, rel: &str) -> Vec<u8> {
        match self.root.open(rel).unwrap() {
            Opened::File(mut f, _) => {
                let mut v = Vec::new();
                std::io::Read::read_to_end(&mut f, &mut v).unwrap();
                v
            }
            Opened::Directory(_) => panic!("{rel} is a directory"),
        }
    }
}

fn denied<T: std::fmt::Debug>(r: Result<T, Error>) {
    assert!(matches!(r, Err(Error::PermissionDenied(_))), "{r:?}");
}

#[test]
fn symlinks_cannot_escape_the_root() {
    let sb = Sandbox::new();
    symlink(&sb.outside, sb.host("abs")).unwrap();
    symlink("../outside", sb.host("rel")).unwrap();
    std::fs::create_dir(sb.host("d")).unwrap();
    symlink("../../outside/secret", sb.host("d/deep")).unwrap();

    denied(sb.root.stat("abs/secret"));
    denied(sb.root.stat("rel/secret"));
    denied(sb.root.stat("d/deep"));
    denied(sb.root.create("abs/new", 0o644, WriteMode::Replace));
    denied(sb.root.mkdir("rel/new", 0o755, false));
    denied(sb.root.stat("../outside/secret"));
    assert!(!sb.outside.join("new").exists());
}

#[test]
fn symlinks_inside_the_root_are_followed_including_absolute_ones() {
    let sb = Sandbox::new();
    sb.put("real/file", b"data");
    symlink("real", sb.host("alias")).unwrap();
    symlink(sb.host("real/file"), sb.host("absolute")).unwrap();

    assert_eq!(sb.read("alias/file"), b"data");
    assert_eq!(sb.read("absolute"), b"data");

    sb.put("absolute", b"through link");
    assert_eq!(std::fs::read(sb.host("real/file")).unwrap(), b"through link");
    assert!(std::fs::symlink_metadata(sb.host("absolute")).unwrap().file_type().is_symlink());
}

#[test]
fn a_strict_root_refuses_absolute_paths_outside_it() {
    let sb = Sandbox::new();
    sb.put("a.txt", b"x");
    let under_root = format!("{}/a.txt", sb.root.path().display());
    assert_eq!(sb.read(&under_root), b"x");
    sb.put("etc/passwd", b"inside");
    denied(sb.root.stat("/etc/passwd"));
    denied(sb.root.stat("/"));
    denied(sb.root.create("/etc/new", 0o644, WriteMode::Replace));
    denied(sb.root.dir("/etc"));
    // Checked before the source: a missing source does not hide the escape.
    denied(sb.root.transfer("missing", "/tmp/x", Transfer::Copy, false));
    assert!(!sb.host("etc/new").exists());
}

#[test]
fn a_lenient_root_takes_absolute_paths_outside_it_as_relative() {
    let sb = Sandbox::new();
    let lenient = sb.root.lenient().unwrap();
    sb.put("etc/passwd", b"inside");
    let under_root = format!("{}/etc/passwd", sb.root.path().display());
    assert_eq!(lenient.stat(&under_root).unwrap().size, 6);
    assert_eq!(lenient.stat("/etc/passwd").unwrap().size, 6);
    assert!(matches!(lenient.stat("/etc/passwd-not-here"), Err(Error::NotFound(_))));
    assert_eq!(lenient.stat("/").unwrap().kind, Kind::Directory);
    assert_eq!(lenient.dir("/etc").unwrap().path(), sb.host("etc"));
    lenient.transfer("/etc/passwd", "/etc/copy", Transfer::Copy, false).unwrap();
    assert_eq!(sb.read("etc/copy"), b"inside");
    // Confinement is the same in both modes.
    denied(lenient.stat("../outside/secret"));
    symlink(&sb.outside, sb.host("abs")).unwrap();
    denied(lenient.stat("abs/secret"));
}

#[test]
fn writes_are_atomic_with_exact_mode_and_create_only_detects_conflicts() {
    let sb = Sandbox::new();
    let mut w = sb.root.create("dir/sub/f", 0o640, WriteMode::Replace).unwrap();
    w.file().write_all(b"partial").unwrap();
    assert!(!sb.host("dir/sub/f").exists(), "uncommitted data is invisible");
    w.commit().unwrap();
    assert_eq!(std::fs::metadata(sb.host("dir/sub/f")).unwrap().permissions().mode() & 0o777, 0o640);

    let abandoned = sb.root.create("dir/ghost", 0o644, WriteMode::Replace).unwrap();
    drop(abandoned);
    assert_eq!(std::fs::read_dir(sb.host("dir")).unwrap().count(), 1, "abandoned write leaves nothing");

    let first = sb.root.create("once", 0o644, WriteMode::CreateOnly).unwrap();
    let second = sb.root.create("once", 0o644, WriteMode::CreateOnly).unwrap();
    first.commit().unwrap();
    assert!(matches!(second.commit(), Err(Error::FailedPrecondition(_))));
    assert!(matches!(sb.root.create("dir", 0o644, WriteMode::Replace), Err(Error::InvalidArgument(_))));
}

#[test]
fn append_creates_then_extends() {
    let sb = Sandbox::new();
    sb.root.append("log", 0o600).unwrap().write_all(b"a").unwrap();
    sb.root.append("log", 0o644).unwrap().write_all(b"b").unwrap();
    assert_eq!(sb.read("log"), b"ab");
    assert_eq!(std::fs::metadata(sb.host("log")).unwrap().permissions().mode() & 0o777, 0o600);
}

#[test]
fn mkdir_is_idempotent_and_requires_parents_flag() {
    let sb = Sandbox::new();
    assert!(matches!(sb.root.mkdir("a/b", 0o755, false), Err(Error::NotFound(_))));
    sb.root.mkdir("a/b", 0o700, true).unwrap();
    sb.root.mkdir("a/b", 0o755, true).unwrap();
    assert_eq!(std::fs::metadata(sb.host("a/b")).unwrap().permissions().mode() & 0o777, 0o700);
    sb.put("file", b"");
    assert!(matches!(sb.root.mkdir("file", 0o755, false), Err(Error::Conflict(_))));
}

#[test]
fn remove_deletes_links_not_targets_and_guards_the_root() {
    let sb = Sandbox::new();
    sb.put("keep/f", b"x");
    symlink(sb.host("keep"), sb.host("link")).unwrap();
    sb.root.remove("link", false).unwrap();
    assert!(sb.host("keep/f").exists());

    assert!(matches!(sb.root.remove("keep", false), Err(Error::Conflict(_))));
    assert!(matches!(sb.root.remove(".", false), Err(Error::Conflict(_))));
    assert!(matches!(sb.root.lenient().unwrap().remove("/", false), Err(Error::Conflict(_))));
    assert!(matches!(sb.root.remove("missing", false), Err(Error::NotFound(_))));
    sb.root.remove(".", true).unwrap();
    assert!(sb.root.path().exists());
    assert_eq!(std::fs::read_dir(sb.root.path()).unwrap().count(), 0);
}

#[test]
fn recursive_remove_never_follows_symlinks_out() {
    let sb = Sandbox::new();
    std::fs::create_dir(sb.host("tree")).unwrap();
    symlink(&sb.outside, sb.host("tree/escape")).unwrap();
    sb.root.remove("tree", true).unwrap();
    assert!(sb.outside.join("secret").exists());
}

#[test]
fn listing_is_ordered_depth_limited_and_hides_escaping_links() {
    let sb = Sandbox::new();
    sb.put("b/inner/deep.txt", b"");
    sb.put("a.txt", b"12345");
    symlink("b", sb.host("c-link")).unwrap();
    symlink(&sb.outside, sb.host("d-escape")).unwrap();
    symlink("missing", sb.host("e-broken")).unwrap();

    let expected: [(String, Kind); 3] =
        [("a.txt".into(), Kind::File), ("b".into(), Kind::Directory), ("c-link".into(), Kind::Directory)];
    let flat = |root: &Root, request| -> Vec<_> {
        root.list(request, Some(1), 10).unwrap().into_iter().map(|e| (e.name, e.kind)).collect()
    };
    assert_eq!(flat(&sb.root, ""), expected);
    assert_eq!(flat(&sb.root, "."), expected);
    let absolute = sb.root.path().display().to_string();
    assert_eq!(flat(&sb.root, &absolute), expected);
    assert_eq!(flat(&sb.root.lenient().unwrap(), "/"), expected);

    let deep: Vec<_> = sb.root.list("", None, 10).unwrap().into_iter().map(|e| e.name).collect();
    assert_eq!(deep, ["a.txt", "b", "b/inner", "b/inner/deep.txt", "c-link"]);
    assert!(matches!(sb.root.list("", None, 2), Err(Error::InvalidArgument(_))));
    assert!(matches!(sb.root.list("a.txt", None, 10), Err(Error::Conflict(_))));
}

#[test]
fn move_and_copy_respect_overwrite_rules() {
    let sb = Sandbox::new();
    sb.put("src/f", b"one");
    sb.put("other", b"two");
    sb.root.transfer("src", "copy/of/src", Transfer::Copy, false).unwrap();
    assert_eq!(sb.read("copy/of/src/f"), b"one");

    assert!(matches!(sb.root.transfer("other", "src/f", Transfer::Move, false), Err(Error::Conflict(_))));
    sb.root.transfer("other", "src/f", Transfer::Move, true).unwrap();
    assert_eq!(sb.read("src/f"), b"two");
    assert!(!sb.host("other").exists());

    assert!(matches!(sb.root.transfer("src", "src/inside", Transfer::Move, false), Err(Error::InvalidArgument(_))));
    assert!(matches!(sb.root.transfer("src", "copy", Transfer::Move, true), Err(Error::Conflict(_))));
}

fn tar_with(build: impl FnOnce(&mut tar::Builder<Vec<u8>>)) -> Vec<u8> {
    let mut b = tar::Builder::new(Vec::new());
    build(&mut b);
    b.into_inner().unwrap()
}

fn file_header(path: &str, len: usize) -> tar::Header {
    let mut h = tar::Header::new_gnu();
    h.set_path(path).unwrap();
    h.set_size(len as u64);
    h.set_mode(0o640);
    h.set_entry_type(tar::EntryType::Regular);
    h.set_cksum();
    h
}

const LIMITS: ExtractLimits = ExtractLimits { max_entries: 100, max_bytes: 1 << 20 };

#[test]
fn extract_unpacks_plain_and_gzipped_archives() {
    let sb = Sandbox::new();
    let archive = tar_with(|b| {
        b.append(&file_header("pkg/a.txt", 3), &b"abc"[..]).unwrap();
    });
    sb.root.extract_tar("out", 0o755, &archive[..], LIMITS).unwrap();
    assert_eq!(sb.read("out/pkg/a.txt"), b"abc");
    assert_eq!(std::fs::metadata(sb.host("out/pkg/a.txt")).unwrap().permissions().mode() & 0o777, 0o640);

    let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
    gz.write_all(&archive).unwrap();
    sb.root.extract_tar("gz", 0o755, &gz.finish().unwrap()[..], LIMITS).unwrap();
    assert_eq!(sb.read("gz/pkg/a.txt"), b"abc");
}

#[test]
fn extract_refuses_to_write_through_a_symlink_it_planted() {
    let sb = Sandbox::new();
    let outside = sb.outside.clone();
    let archive = tar_with(|b| {
        let mut h = tar::Header::new_gnu();
        h.set_entry_type(tar::EntryType::Symlink);
        h.set_mode(0o777);
        h.set_size(0);
        b.append_link(&mut h, "link", &outside).unwrap();
        b.append(&file_header("link/pwned", 1), &b"x"[..]).unwrap();
    });
    denied(sb.root.extract_tar("out", 0o755, &archive[..], LIMITS));
    assert!(!outside.join("pwned").exists());
}

#[test]
fn extract_enforces_size_limits() {
    let sb = Sandbox::new();
    let archive = tar_with(|b| {
        b.append(&file_header("big", 64), &[0u8; 64][..]).unwrap();
    });
    let tight = ExtractLimits { max_entries: 10, max_bytes: 32 };
    assert!(matches!(sb.root.extract_tar("out", 0o755, &archive[..], tight), Err(Error::ResourceExhausted(_))));
    assert!(!Path::new(&sb.host("out/big")).exists());
}

#[test]
fn dir_resolves_working_directories_inside_the_root() {
    let sb = Sandbox::new();
    std::fs::create_dir(sb.host("work")).unwrap();
    symlink(&sb.outside, sb.host("out")).unwrap();
    assert_eq!(sb.root.dir("work").unwrap().path(), sb.host("work"));
    assert_eq!(sb.root.dir(".").unwrap().path(), sb.root.path());
    denied(sb.root.dir("out"));
    sb.put("f", b"");
    assert!(matches!(sb.root.dir("f"), Err(Error::InvalidArgument(_))));
}

#[test]
fn extract_counts_the_pax_size_not_the_header_size() {
    let sb = Sandbox::new();
    let archive = tar_with(|b| {
        let record = b"11 size=64\n";
        let mut pax = tar::Header::new_ustar();
        pax.set_path("pax").unwrap();
        pax.set_size(record.len() as u64);
        pax.set_entry_type(tar::EntryType::XHeader);
        pax.set_cksum();
        b.append(&pax, &record[..]).unwrap();
        b.append(&file_header("big", 0), &[0u8; 64][..]).unwrap();
    });
    let tight = ExtractLimits { max_entries: 10, max_bytes: 32 };
    assert!(matches!(sb.root.extract_tar("out", 0o755, &archive[..], tight), Err(Error::ResourceExhausted(_))));
    assert!(!sb.host("out/big").exists());
}

#[test]
fn timestamps_before_the_epoch_and_after_year_9999_are_reported() {
    let sb = Sandbox::new();
    let times =
        [("old", UNIX_EPOCH - Duration::from_secs(1)), ("future", UNIX_EPOCH + Duration::from_secs(253_402_300_800))];
    for (name, t) in times {
        sb.put(name, b"x");
        std::fs::File::options().write(true).open(sb.host(name)).unwrap().set_modified(t).unwrap();
        // Filesystems clamp to their own range (ext4 stops in 2446), so
        // compare with what was stored rather than what was asked for.
        let stored = std::fs::metadata(sb.host(name)).unwrap().modified().unwrap();
        assert_eq!(sb.root.stat(name).unwrap().modified, stored);
        assert!(matches!(sb.root.open(name).unwrap(), Opened::File(_, e) if e.modified == stored));
    }
    assert_eq!(sb.root.list("", Some(1), 10).unwrap().len(), 2);
}

/// Builds `depth` nested `d` directories under `base` with a file at the
/// bottom, walking by descriptor since the full path exceeds `PATH_MAX`.
fn deep_tree(base: &Path, depth: usize) {
    let mut dir: OwnedFd = std::fs::File::open(base).unwrap().into();
    for _ in 0..depth {
        mkdirat(&dir, "d", Mode::from_raw_mode(0o755)).unwrap();
        dir = openat(&dir, "d", OFlags::RDONLY | OFlags::DIRECTORY, Mode::empty()).unwrap();
    }
    openat(&dir, "f", OFlags::WRONLY | OFlags::CREATE, Mode::from_raw_mode(0o644)).unwrap();
}

#[test]
fn deep_trees_are_listed_copied_and_removed() {
    const DEPTH: usize = 3000;
    let sb = Sandbox::new();
    deep_tree(sb.root.path(), DEPTH);

    let listed = sb.root.list("", None, usize::MAX).unwrap();
    assert_eq!(listed.len(), DEPTH + 1);
    assert_eq!(listed.last().unwrap().kind, Kind::File);

    sb.root.transfer("d", "copy", Transfer::Copy, false).unwrap();
    assert_eq!(sb.root.list("copy", None, usize::MAX).unwrap().len(), DEPTH);

    sb.root.remove("d", true).unwrap();
    sb.root.lenient().unwrap().remove("/", true).unwrap();
    assert_eq!(std::fs::read_dir(sb.root.path()).unwrap().count(), 0);
}

#[test]
fn copy_never_blocks_on_a_file_swapped_for_a_fifo() {
    let sb = Arc::new(Sandbox::new());
    let stop = Arc::new(AtomicBool::new(false));
    let swapper = {
        let (sb, stop) = (sb.clone(), stop.clone());
        std::thread::spawn(move || {
            let fifo = CString::new(sb.host("fifo").into_os_string().into_vec()).unwrap();
            while !stop.load(Ordering::Relaxed) {
                std::fs::write(sb.host("file"), "x").unwrap();
                std::fs::rename(sb.host("file"), sb.host("src")).unwrap();
                // SAFETY: `fifo` is a valid NUL-terminated path.
                assert_eq!(unsafe { libc::mkfifo(fifo.as_ptr(), 0o644) }, 0);
                std::fs::rename(sb.host("fifo"), sb.host("src")).unwrap();
            }
        })
    };
    let (tx, rx) = std::sync::mpsc::channel();
    let copier = sb.clone();
    std::thread::spawn(move || {
        for _ in 0..2000 {
            let _ = copier.root.transfer("src", "dst", Transfer::Copy, true);
        }
        tx.send(()).unwrap();
    });
    let done = rx.recv_timeout(Duration::from_secs(20));
    stop.store(true, Ordering::Relaxed);
    done.expect("copy blocked opening a FIFO");
    swapper.join().unwrap();
}

#[test]
fn paths_nested_past_the_resolution_limit_are_refused() {
    let sb = Sandbox::new();
    let path = |depth: usize| vec!["d"; depth].join("/");
    sb.root.mkdir(&path(200), 0o755, true).unwrap();
    sb.root.stat(&path(200)).unwrap();
    assert!(matches!(sb.root.mkdir(&path(300), 0o755, true), Err(Error::InvalidArgument(_))));
    let deepest = (1..=300).take_while(|d| sb.host(&path(*d)).is_dir()).last().unwrap();
    assert_eq!(deepest, 256, "levels created before refusing");
}

#[test]
fn extract_bounds_metadata_records_not_just_file_data() {
    let sb = Sandbox::new();
    let value = "x".repeat(4 << 20);
    let body = format!(" comment={value}\n");
    let mut len = body.len();
    while format!("{len}{body}").len() != len {
        len = format!("{len}{body}").len();
    }
    let record = format!("{len}{body}");
    let archive = tar_with(|b| {
        let mut pax = tar::Header::new_ustar();
        pax.set_path("pax").unwrap();
        pax.set_size(record.len() as u64);
        pax.set_entry_type(tar::EntryType::XHeader);
        pax.set_cksum();
        b.append(&pax, record.as_bytes()).unwrap();
        b.append(&file_header("small", 1), &b"x"[..]).unwrap();
    });
    assert!(matches!(sb.root.extract_tar("out", 0o755, &archive[..], LIMITS), Err(Error::ResourceExhausted(_))));
    assert!(!sb.host("out/small").exists());

    let roomy = ExtractLimits { max_entries: 100, max_bytes: 8 << 20 };
    sb.root.extract_tar("roomy", 0o755, &archive[..], roomy).unwrap();
    assert_eq!(sb.read("roomy/small"), b"x");
}

#[test]
fn copies_and_extracted_files_drop_setuid_and_setgid() {
    let sb = Sandbox::new();
    sb.put("tool", b"#!/bin/sh\n");
    std::fs::set_permissions(sb.host("tool"), std::fs::Permissions::from_mode(0o6755)).unwrap();
    std::fs::create_dir(sb.host("dir")).unwrap();
    std::fs::set_permissions(sb.host("dir"), std::fs::Permissions::from_mode(0o3775)).unwrap();
    let mode = |rel: &str| std::fs::metadata(sb.host(rel)).unwrap().permissions().mode() & 0o7777;
    assert_eq!(mode("tool"), 0o6755, "the test needs a setuid source");

    sb.root.transfer("tool", "tool-copy", Transfer::Copy, false).unwrap();
    assert_eq!(mode("tool-copy"), 0o755);
    sb.root.transfer("tool", "dir/tool", Transfer::Copy, false).unwrap();
    sb.root.transfer("dir", "dir-copy", Transfer::Copy, false).unwrap();
    assert_eq!(mode("dir-copy"), 0o1775, "the sticky bit is kept");
    assert_eq!(mode("dir-copy/tool"), 0o755);

    let archive = tar_with(|b| {
        let mut h = file_header("suid", 1);
        h.set_mode(0o4755);
        h.set_cksum();
        b.append(&h, &b"x"[..]).unwrap();
    });
    sb.root.extract_tar("out", 0o755, &archive[..], LIMITS).unwrap();
    assert_eq!(mode("out/suid"), 0o755);
}

#[test]
fn listing_direct_children_is_capped_too() {
    let sb = Sandbox::new();
    for name in ["a", "b", "c"] {
        sb.put(name, b"");
    }
    assert_eq!(sb.root.list("", Some(1), 3).unwrap().len(), 3);
    assert!(matches!(sb.root.list("", Some(1), 2), Err(Error::InvalidArgument(_))));
}

#[test]
fn absolute_symlinks_through_the_roots_given_path_are_followed() {
    let tmp = tempfile::tempdir().unwrap();
    std::fs::create_dir(tmp.path().join("real")).unwrap();
    symlink("real", tmp.path().join("alias")).unwrap();
    let given = tmp.path().join("alias");
    let root = Root::new(&given).unwrap();
    std::fs::write(given.join("file"), "data").unwrap();
    symlink(given.join("file"), given.join("link")).unwrap();
    assert_eq!(root.stat("link").unwrap().size, 4);
    symlink(tmp.path().join("real"), given.join("up")).unwrap();
    assert!(matches!(root.stat("up/file"), Ok(e) if e.kind == Kind::File));
}

#[test]
fn a_refused_transfer_creates_no_destination_parents() {
    let sb = Sandbox::new();
    sb.put("src/f", b"");
    let r = sb.root.transfer("src", "src/new/deeper/inside", Transfer::Move, false);
    assert!(matches!(r, Err(Error::InvalidArgument(_))), "{r:?}");
    assert!(!sb.host("src/new").exists());

    sb.root.transfer("src", "elsewhere/new/dst", Transfer::Copy, false).unwrap();
    assert!(sb.host("elsewhere/new/dst/f").exists());
}
