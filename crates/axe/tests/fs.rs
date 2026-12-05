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
use axe::fs::{ExtractLimits, Kind, ListLimits, Opened, Root, Transfer, WriteMode};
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

fn entries(max_entries: usize) -> ListLimits {
    ListLimits { max_entries, max_name_bytes: usize::MAX }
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
        root.list(request, Some(1), entries(10)).unwrap().into_iter().map(|e| (e.name, e.kind)).collect()
    };
    assert_eq!(flat(&sb.root, ""), expected);
    assert_eq!(flat(&sb.root, "."), expected);
    let absolute = sb.root.path().display().to_string();
    assert_eq!(flat(&sb.root, &absolute), expected);
    assert_eq!(flat(&sb.root.lenient().unwrap(), "/"), expected);

    let deep: Vec<_> = sb.root.list("", None, entries(10)).unwrap().into_iter().map(|e| e.name).collect();
    assert_eq!(deep, ["a.txt", "b", "b/inner", "b/inner/deep.txt", "c-link"]);
    assert!(matches!(sb.root.list("", None, entries(2)), Err(Error::InvalidArgument(_))));
    assert!(matches!(sb.root.list("a.txt", None, entries(10)), Err(Error::Conflict(_))));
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

#[derive(Debug, PartialEq)]
enum Packed {
    Dir,
    File(Vec<u8>),
    Symlink(std::path::PathBuf),
}

fn unpack(archive: &[u8]) -> Vec<(String, Packed)> {
    let mut out = Vec::new();
    for e in tar::Archive::new(archive).entries().unwrap() {
        let mut e = e.unwrap();
        let path = e.path().unwrap().to_string_lossy().into_owned();
        let kind = e.header().entry_type();
        let packed = if kind.is_dir() {
            Packed::Dir
        } else if kind.is_symlink() {
            Packed::Symlink(e.link_name().unwrap().unwrap().into_owned())
        } else {
            assert!(kind.is_file(), "{path} is a {kind:?}");
            let mut data = Vec::new();
            std::io::Read::read_to_end(&mut e, &mut data).unwrap();
            Packed::File(data)
        };
        out.push((path, packed));
    }
    out
}

#[test]
fn archives_hold_the_tree_and_keep_symlinks_as_links() {
    let sb = Sandbox::new();
    let long = "n".repeat(150);
    sb.put("tree/a.txt", b"alpha");
    sb.put(&format!("tree/sub/{long}/deep.bin"), &[0, 1, 2, 255]);
    sb.root.mkdir("tree/empty", 0o700, false).unwrap();
    symlink("sub", sb.host("tree/inside")).unwrap();
    symlink(sb.outside.join("secret"), sb.host("tree/outside")).unwrap();
    let _socket = std::os::unix::net::UnixListener::bind(sb.host("tree/socket")).unwrap();

    let mut archive = Vec::new();
    std::io::copy(&mut sb.root.archive_tar("tree").unwrap(), &mut archive).unwrap();
    assert_eq!(
        unpack(&archive),
        vec![
            ("a.txt".into(), Packed::File(b"alpha".to_vec())),
            ("empty".into(), Packed::Dir),
            ("inside".into(), Packed::Symlink("sub".into())),
            ("outside".into(), Packed::Symlink(sb.outside.join("secret"))),
            ("sub".into(), Packed::Dir),
            (format!("sub/{long}"), Packed::Dir),
            (format!("sub/{long}/deep.bin"), Packed::File(vec![0, 1, 2, 255])),
        ]
    );

    let deep = vec!["d".repeat(250); 17].join("/");
    sb.root.mkdir(&format!("tree/{deep}"), 0o755, true).unwrap();
    let mut partial = Vec::new();
    let failed = std::io::copy(&mut sb.root.archive_tar("tree").unwrap(), &mut partial).unwrap_err();
    assert!(matches!(failed.downcast::<Error>(), Ok(Error::InvalidArgument(_))));
    assert!(!partial.is_empty(), "entries before the failure were read");
    assert!(!partial.ends_with(&[0; 1024]), "a failed archive must not end like a complete one");
}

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
    assert_eq!(sb.root.list("", Some(1), entries(10)).unwrap().len(), 2);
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

    let listed = sb.root.list("", None, entries(usize::MAX)).unwrap();
    assert_eq!(listed.len(), DEPTH + 1);
    assert_eq!(listed.last().unwrap().kind, Kind::File);

    sb.root.transfer("d", "copy", Transfer::Copy, false).unwrap();
    assert_eq!(sb.root.list("copy", None, entries(usize::MAX)).unwrap().len(), DEPTH);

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

fn pax_comment(len: usize) -> Vec<u8> {
    let body = format!(" comment={}\n", "x".repeat(len));
    let mut n = body.len();
    while format!("{n}{body}").len() != n {
        n = format!("{n}{body}").len();
    }
    format!("{n}{body}").into_bytes()
}

fn tar_with_pax(record: &[u8]) -> Vec<u8> {
    tar_with(|b| {
        let mut pax = tar::Header::new_ustar();
        pax.set_path("pax").unwrap();
        pax.set_size(record.len() as u64);
        pax.set_entry_type(tar::EntryType::XHeader);
        pax.set_cksum();
        b.append(&pax, record).unwrap();
        b.append(&file_header("small", 1), &b"x"[..]).unwrap();
    })
}

#[test]
fn extract_bounds_each_metadata_record() {
    let sb = Sandbox::new();
    // Far below max_bytes, but more metadata than one entry may have: the
    // tar reader would hold it in memory whole.
    let archive = tar_with_pax(&pax_comment(256 << 10));
    assert!(matches!(sb.root.extract_tar("out", 0o755, &archive[..], LIMITS), Err(Error::ResourceExhausted(_))));
    assert!(!sb.host("out/small").exists());

    let archive = tar_with_pax(&pax_comment(4 << 10));
    sb.root.extract_tar("ok", 0o755, &archive[..], LIMITS).unwrap();
    assert_eq!(sb.read("ok/small"), b"x");
}

#[test]
fn extract_allowances_do_not_accumulate_across_entries() {
    let sb = Sandbox::new();
    let record = pax_comment(256 << 10);
    let archive = tar_with(|b| {
        for i in 0..50 {
            b.append(&file_header(&format!("f{i}"), 0), &b""[..]).unwrap();
        }
        let mut pax = tar::Header::new_ustar();
        pax.set_path("pax").unwrap();
        pax.set_size(record.len() as u64);
        pax.set_entry_type(tar::EntryType::XHeader);
        pax.set_cksum();
        b.append(&pax, &record[..]).unwrap();
        b.append(&file_header("small", 1), &b"x"[..]).unwrap();
    });
    assert!(matches!(sb.root.extract_tar("out", 0o755, &archive[..], LIMITS), Err(Error::ResourceExhausted(_))));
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
    assert_eq!(sb.root.list("", Some(1), entries(3)).unwrap().len(), 3);
    assert!(matches!(sb.root.list("", Some(1), entries(2)), Err(Error::InvalidArgument(_))));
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

#[test]
fn uploads_and_new_directories_drop_setuid_and_setgid() {
    let sb = Sandbox::new();
    let mode = |rel: &str| std::fs::metadata(sb.host(rel)).unwrap().permissions().mode() & 0o7777;
    let mut w = sb.root.create("upload", 0o4755, WriteMode::Replace).unwrap();
    w.file().write_all(b"x").unwrap();
    w.commit().unwrap();
    assert_eq!(mode("upload"), 0o755);
    sb.root.append("appended", 0o6755).unwrap();
    assert_eq!(mode("appended"), 0o755);
    sb.root.open_write("written", 0o2755).unwrap();
    assert_eq!(mode("written"), 0o755);
    sb.root.mkdir("dir", 0o3775, false).unwrap();
    assert_eq!(mode("dir"), 0o1775, "the sticky bit is kept");
}

#[test]
fn listing_a_deep_chain_is_bounded_by_name_bytes() {
    let sb = Sandbox::new();
    let name = "n".repeat(255);
    let mut dir: OwnedFd = std::fs::File::open(sb.root.path()).unwrap().into();
    for _ in 0..2000 {
        mkdirat(&dir, name.as_str(), Mode::from_raw_mode(0o755)).unwrap();
        dir = openat(&dir, name.as_str(), OFlags::RDONLY | OFlags::DIRECTORY, Mode::empty()).unwrap();
    }
    // Only 2,000 entries, but each name is a path from the top, and together
    // they add up to about 500 MB.
    let limits = ListLimits { max_entries: 10_000, max_name_bytes: 1 << 20 };
    assert!(matches!(sb.root.list("", None, limits), Err(Error::InvalidArgument(_))));
    let shallow = sb.root.list("", Some(3), limits).unwrap();
    assert_eq!(shallow.last().unwrap().name, [name.as_str(); 3].join("/"));
}

#[test]
fn listed_symlinks_resolve_from_their_directory() {
    use std::ffi::OsStr;
    use std::os::unix::ffi::OsStrExt;
    let sb = Sandbox::new();
    let odd = sb.root.path().join(OsStr::from_bytes(b"dir-\xff"));
    std::fs::create_dir_all(odd.join("sub")).unwrap();
    std::fs::write(odd.join("target"), "four").unwrap();
    symlink("target", odd.join("link")).unwrap();
    symlink("../target", odd.join("sub/up")).unwrap();
    symlink("../../../outside/secret", odd.join("sub/escape")).unwrap();
    let listed: Vec<_> = sb.root.list("", None, entries(100)).unwrap().into_iter().map(|e| (e.name, e.size)).collect();
    let size = |suffix: &str| listed.iter().find(|(n, _)| n.ends_with(suffix)).map(|(_, s)| *s);
    assert_eq!(size("/link"), Some(4), "{listed:?}");
    assert_eq!(size("/sub/up"), Some(4), "{listed:?}");
    assert_eq!(size("/sub/escape"), None, "{listed:?}");
}

#[test]
fn listing_a_subdirectory_resolves_symlinks_that_climb_out_of_it() {
    let sb = Sandbox::new();
    sb.put("top", b"abc");
    std::fs::create_dir_all(sb.host("a/b")).unwrap();
    symlink("../../top", sb.host("a/b/up")).unwrap();
    symlink("../../../outside/secret", sb.host("a/b/escape")).unwrap();
    let listed: Vec<_> =
        sb.root.list("a/b", None, entries(10)).unwrap().into_iter().map(|e| (e.name, e.size)).collect();
    assert_eq!(listed, [("up".to_string(), 3)]);
}

#[test]
fn the_root_working_directory_follows_a_renamed_root() {
    let tmp = tempfile::tempdir().unwrap();
    let base = tmp.path().canonicalize().unwrap();
    let root = Root::new(base.join("before")).unwrap();
    assert_eq!(root.dir("").unwrap().path(), base.join("before"));
    std::fs::rename(base.join("before"), base.join("after")).unwrap();
    assert_eq!(root.dir("").unwrap().path(), base.join("after"));
    assert_eq!(root.dir(".").unwrap().path(), base.join("after"));
}

#[test]
fn paths_with_a_nul_byte_are_invalid_arguments() {
    let sb = Sandbox::new();
    let invalid = |r: Result<(), Error>| assert!(matches!(r, Err(Error::InvalidArgument(_))), "{r:?}");
    invalid(sb.root.stat("a\0b").map(drop));
    invalid(sb.root.create("dir\0/f", 0o644, WriteMode::Replace).map(drop));
    invalid(sb.root.mkdir("a\0b", 0o755, true));
    invalid(sb.root.transfer("missing", "a\0b", Transfer::Copy, false));
}

#[test]
fn a_full_filesystem_fails_writes_cleanly_and_keeps_what_was_there() {
    let tmp = tempfile::tempdir().unwrap();
    let at = CString::new(tmp.path().as_os_str().as_encoded_bytes()).unwrap();
    // SAFETY: every argument is a NUL-terminated string that outlives the call.
    let mounted =
        unsafe { libc::mount(c"tmpfs".as_ptr(), at.as_ptr(), c"tmpfs".as_ptr(), 0, c"size=256k".as_ptr().cast()) };
    if mounted != 0 {
        eprintln!("skipping: mounting a tmpfs needs CAP_SYS_ADMIN ({})", std::io::Error::last_os_error());
        return;
    }
    struct Unmount(CString);
    impl Drop for Unmount {
        fn drop(&mut self) {
            // SAFETY: the path is a NUL-terminated string.
            unsafe { libc::umount2(self.0.as_ptr(), libc::MNT_DETACH) };
        }
    }
    let _unmount = Unmount(at);
    let root = Root::new(tmp.path().join("root")).unwrap();
    let put = |rel: &str, data: &[u8]| {
        let mut w = root.create(rel, 0o644, WriteMode::Replace)?;
        w.file().write_all(data).map_err(|e| Error::io("write", e))?;
        w.commit()
    };
    let full = |r: Result<(), Error>| match r {
        Err(Error::Io { source, .. }) => assert_eq!(source.raw_os_error(), Some(libc::ENOSPC), "{source}"),
        r => panic!("expected no space left, got {r:?}"),
    };
    put("keep", b"original").unwrap();
    put("src/data", &[7; 64 << 10]).unwrap();
    let mut fill = root.append("fill", 0o644).unwrap();
    while fill.write_all(&[0; 4096]).is_ok() {}
    drop(fill);

    full(put("keep", &[1; 64 << 10]));
    full(put("new/file", &[1; 64 << 10]));
    full(root.transfer("src", "copy", Transfer::Copy, false).map(drop));
    let archive = tar_with(|b| {
        b.append(&file_header("big", 64 << 10), &[1u8; 64 << 10][..]).unwrap();
    });
    full(root.extract_tar("out", 0o755, &archive[..], LIMITS));

    let read = |rel: &str| std::fs::read(root.path().join(rel)).unwrap();
    assert_eq!(read("keep"), b"original", "a failed replace keeps the file");
    let mut left = Vec::new();
    for dir in ["", "new", "out"] {
        for e in std::fs::read_dir(root.path().join(dir)).unwrap() {
            left.push(Path::new(dir).join(e.unwrap().file_name()).display().to_string());
        }
    }
    left.sort();
    assert_eq!(left, ["fill", "keep", "new", "out", "src"], "failed writes leave no partial or temporary files");

    std::fs::remove_file(root.path().join("fill")).unwrap();
    put("keep", b"after").unwrap();
    assert_eq!(read("keep"), b"after", "writes work again once there is space");
}

fn owner(path: &Path) -> (u32, u32) {
    use std::os::unix::fs::MetadataExt;
    let m = std::fs::symlink_metadata(path).unwrap();
    (m.uid(), m.gid())
}

#[test]
fn an_owned_root_gives_what_it_creates_to_its_owner() {
    if !rustix::process::geteuid().is_root() {
        eprintln!("skipping: needs root");
        return;
    }
    let sb = Sandbox::new();
    let root = Root::new(sb.root.path()).unwrap().owned_by(&axe::User::ids(65534, 65533));
    std::fs::write(sb.host("kept"), "x").unwrap();
    std::fs::write(sb.host("replaced"), "x").unwrap();
    std::fs::write(sb.host("replaced_by_copy"), "x").unwrap();
    for path in ["replaced", "replaced_by_copy"] {
        std::os::unix::fs::lchown(sb.host(path), Some(1234), Some(1235)).unwrap();
    }
    std::fs::create_dir(sb.host("existing")).unwrap();
    for path in ["a/b/new", "replaced"] {
        let mut w = root.create(path, 0o644, WriteMode::Replace).unwrap();
        w.file().write_all(b"x").unwrap();
        w.commit().unwrap();
    }
    symlink("new", sb.host("a/b/link")).unwrap();
    root.append("appended", 0o644).unwrap();
    root.open_write("kept", 0o644).unwrap();
    root.mkdir("existing", 0o755, false).unwrap();
    root.mkdir("made/deep", 0o755, true).unwrap();
    root.transfer("a", "copy", Transfer::Copy, false).unwrap();
    root.transfer("a/b/new", "replaced_by_copy", Transfer::Copy, true).unwrap();
    root.lenient().unwrap().create("/lenient", 0o644, WriteMode::CreateOnly).unwrap().commit().unwrap();
    let archive = tar_with(|b| {
        let mut h = tar::Header::new_gnu();
        h.set_entry_type(tar::EntryType::Directory);
        h.set_mode(0o755);
        h.set_size(0);
        b.append_data(&mut h, "d", &[][..]).unwrap();
        b.append(&file_header("d/f", 1), &b"x"[..]).unwrap();
        b.append(&file_header("implied/f", 1), &b"x"[..]).unwrap();
        let mut h = tar::Header::new_gnu();
        h.set_entry_type(tar::EntryType::Symlink);
        h.set_mode(0o777);
        h.set_size(0);
        b.append_link(&mut h, "d/l", "f").unwrap();
    });
    root.extract_tar("tar", 0o755, &archive[..], LIMITS).unwrap();

    let created = [
        "a",
        "a/b",
        "a/b/new",
        "appended",
        "made",
        "made/deep",
        "copy",
        "copy/b",
        "copy/b/new",
        "copy/b/link",
        "lenient",
        "tar",
        "tar/d",
        "tar/d/f",
        "tar/d/l",
        "tar/implied",
        "tar/implied/f",
    ];
    for path in created {
        assert_eq!(owner(&sb.host(path)), (65534, 65533), "{path}");
    }
    for path in ["kept", "existing", "a/b/link"] {
        assert_eq!(owner(&sb.host(path)), (0, 0), "{path} was not created by the root");
    }
    for path in ["replaced", "replaced_by_copy"] {
        assert_eq!(owner(&sb.host(path)), (1234, 1235), "{path} keeps the owner of the file it replaced");
    }
}

#[test]
fn an_owned_root_still_writes_without_cap_chown() {
    if !rustix::process::geteuid().is_root() {
        eprintln!("skipping: needs root");
        return;
    }
    let sb = Sandbox::new();
    let root = Root::new(sb.root.path()).unwrap().owned_by(&axe::User::ids(65534, 65533));
    // Capabilities belong to a thread, so only this one loses CAP_CHOWN.
    std::thread::scope(|s| {
        s.spawn(|| {
            use rustix::thread::{CapabilitySet, capabilities, set_capabilities};
            let mut caps = capabilities(None).unwrap();
            caps.effective.remove(CapabilitySet::CHOWN);
            set_capabilities(None, caps).unwrap();
            let mut w = root.create("f", 0o644, WriteMode::Replace).unwrap();
            w.file().write_all(b"data").unwrap();
            w.commit().unwrap();
            root.mkdir("d", 0o755, false).unwrap();
        });
    });
    assert_eq!(sb.read("f"), b"data");
    assert_eq!(owner(&sb.host("f")), (0, 0));
    assert_eq!(owner(&sb.host("d")), (0, 0));
}
