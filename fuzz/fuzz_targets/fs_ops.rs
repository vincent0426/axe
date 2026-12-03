//! Runs a sequence of file operations through a `Root` whose tree already
//! holds symlinks that point out of it. Beyond not crashing, nothing outside
//! the root may change, and every file or directory an operation hands back
//! must lie inside the root.

#![no_main]

use std::fs;
use std::io::Write;
use std::os::fd::AsRawFd;
use std::os::unix::fs::symlink;
use std::path::{Path, PathBuf};

use arbitrary::Arbitrary;
use axe::fs::{ListLimits, Opened, Root, Transfer, WriteMode};
use libfuzzer_sys::fuzz_target;

#[derive(Arbitrary, Debug)]
struct Input {
    lenient: bool,
    ops: Vec<Op>,
}

#[derive(Arbitrary, Debug)]
enum Op {
    Stat(Request),
    Open(Request),
    Dir(Request),
    List(Request, u8),
    Create(Request, bool, Vec<u8>),
    Append(Request),
    OpenWrite(Request),
    Mkdir(Request, bool),
    Remove(Request, bool),
    Transfer(Request, Request, bool, bool),
}

/// A path built mostly from names the tree has, so operations meet its
/// symlinks, plus the odd arbitrary string.
#[derive(Arbitrary, Debug)]
enum Request {
    Parts(Prefix, Vec<Part>),
    Raw(String),
}

#[derive(Arbitrary, Debug)]
enum Prefix {
    None,
    Slash,
    RootPath,
    OutsidePath,
}

#[derive(Arbitrary, Debug)]
enum Part {
    A,
    F,
    Up,
    Abs,
    Out,
    Myself,
    Loop,
    Parent,
    Current,
    New,
    Outside,
    Secret,
    Empty,
}

impl Request {
    fn path(&self, base: &Path) -> String {
        let (prefix, parts) = match self {
            Request::Raw(s) => return s.clone(),
            Request::Parts(prefix, parts) => (prefix, parts),
        };
        let mut s = match prefix {
            Prefix::None => String::new(),
            Prefix::Slash => "/".into(),
            Prefix::RootPath => format!("{}/", base.join("root").display()),
            Prefix::OutsidePath => format!("{}/", base.join("outside").display()),
        };
        let names: Vec<&str> = parts
            .iter()
            .map(|p| match p {
                Part::A => "a",
                Part::F => "f",
                Part::Up => "up",
                Part::Abs => "abs",
                Part::Out => "out",
                Part::Myself => "self",
                Part::Loop => "loop",
                Part::Parent => "..",
                Part::Current => ".",
                Part::New => "new",
                Part::Outside => "outside",
                Part::Secret => "secret",
                Part::Empty => "",
            })
            .collect();
        s.push_str(&names.join("/"));
        s
    }
}

const LIMITS: ListLimits = ListLimits { max_entries: 1000, max_name_bytes: 1 << 16 };

fuzz_target!(|input: Input| {
    let dir = tempfile::tempdir().unwrap();
    let base = dir.path().canonicalize().unwrap();
    let (root_path, outside) = (base.join("root"), base.join("outside"));
    fs::create_dir_all(root_path.join("a")).unwrap();
    fs::create_dir(&outside).unwrap();
    fs::write(outside.join("secret"), b"secret").unwrap();
    fs::write(root_path.join("a/f"), b"data").unwrap();
    symlink("..", root_path.join("up")).unwrap();
    symlink(&outside, root_path.join("abs")).unwrap();
    symlink("../outside", root_path.join("out")).unwrap();
    symlink(".", root_path.join("self")).unwrap();
    symlink("loop", root_path.join("loop")).unwrap();

    let strict = Root::new(&root_path).unwrap();
    let root = if input.lenient { strict.lenient().unwrap() } else { strict };
    for op in input.ops.iter().take(16) {
        let p = |r: &Request| r.path(&base);
        match op {
            Op::Stat(r) => drop(root.stat(&p(r))),
            Op::Open(r) => {
                if let Ok(Opened::File(file, _)) = root.open(&p(r)) {
                    assert_inside(&fd_path(&file), &root_path);
                }
            }
            Op::Dir(r) => {
                if let Ok(dir) = root.dir(&p(r)) {
                    assert_inside(dir.path(), &root_path);
                }
            }
            Op::List(r, depth) => drop(root.list(&p(r), Some(usize::from(*depth % 4)), LIMITS)),
            Op::Create(r, replace, data) => {
                let mode = if *replace { WriteMode::Replace } else { WriteMode::CreateOnly };
                if let Ok(mut w) = root.create(&p(r), 0o644, mode) {
                    w.file().write_all(data).unwrap();
                    let _ = w.commit();
                }
            }
            Op::Append(r) => {
                if let Ok(file) = root.append(&p(r), 0o644) {
                    assert_inside(&fd_path(&file), &root_path);
                }
            }
            Op::OpenWrite(r) => {
                if let Ok(file) = root.open_write(&p(r), 0o644) {
                    assert_inside(&fd_path(&file), &root_path);
                }
            }
            Op::Mkdir(r, parents) => drop(root.mkdir(&p(r), 0o755, *parents)),
            Op::Remove(r, recursive) => drop(root.remove(&p(r), *recursive)),
            Op::Transfer(src, dst, copy, overwrite) => {
                let how = if *copy { Transfer::Copy } else { Transfer::Move };
                drop(root.transfer(&p(src), &p(dst), how, *overwrite));
            }
        }
    }

    assert_eq!(names(&base), ["outside", "root"]);
    assert_eq!(names(&outside), ["secret"]);
    assert_eq!(fs::read(outside.join("secret")).unwrap(), b"secret");
});

fn fd_path(file: &fs::File) -> PathBuf {
    fs::read_link(format!("/proc/self/fd/{}", file.as_raw_fd())).unwrap()
}

fn assert_inside(path: &Path, root: &Path) {
    assert!(path.starts_with(root), "{} is outside {}", path.display(), root.display());
}

fn names(dir: &Path) -> Vec<String> {
    let mut names: Vec<_> =
        fs::read_dir(dir).unwrap().map(|e| e.unwrap().file_name().to_string_lossy().into_owned()).collect();
    names.sort();
    names
}
