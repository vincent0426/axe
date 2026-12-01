#![allow(clippy::unwrap_used, clippy::expect_used, clippy::disallowed_methods, reason = "test code")]

use std::time::Duration;

use axe::fs::Root;
use axe::watch::{ChangeKind, Event, MAX_BATCH_EVENTS, Watcher};

const WINDOW: Duration = Duration::from_millis(50);

fn change(kind: ChangeKind, path: &str) -> Event {
    Event::Change { kind, path: path.into() }
}

async fn collect_until(w: &mut Watcher, pred: impl FnMut(&[Event]) -> bool) -> Vec<Event> {
    collect_within(w, Duration::from_secs(3), pred).await
}

async fn collect_within(w: &mut Watcher, limit: Duration, mut pred: impl FnMut(&[Event]) -> bool) -> Vec<Event> {
    let mut all = Vec::new();
    let deadline = tokio::time::Instant::now() + limit;
    while !pred(&all) {
        let batch = tokio::time::timeout_at(deadline, w.next_batch(WINDOW)).await.expect("timed out").unwrap();
        if batch.is_empty() {
            break;
        }
        all.extend(batch);
    }
    all
}

#[tokio::test]
async fn reports_changes_with_root_relative_paths() {
    let tmp = tempfile::tempdir().unwrap();
    let root = Root::new(tmp.path()).unwrap();
    std::fs::create_dir(tmp.path().join("work")).unwrap();
    let mut w = Watcher::new(&root, "work", false).unwrap();

    std::fs::write(tmp.path().join("work/a"), "1").unwrap();
    std::fs::rename(tmp.path().join("work/a"), tmp.path().join("work/b")).unwrap();
    std::fs::remove_file(tmp.path().join("work/b")).unwrap();

    let events = collect_until(&mut w, |e| e.contains(&change(ChangeKind::Remove, "work/b"))).await;
    let expected = [
        change(ChangeKind::Create, "work/a"),
        change(ChangeKind::Write, "work/a"),
        change(ChangeKind::Rename, "work/a"),
        change(ChangeKind::Create, "work/b"),
        change(ChangeKind::Remove, "work/b"),
    ];
    let mut it = events.iter();
    for e in &expected {
        assert!(it.any(|x| x == e), "missing {e:?} in order within {events:?}");
    }
}

#[tokio::test]
async fn recursive_watch_follows_new_subdirectories() {
    let tmp = tempfile::tempdir().unwrap();
    let root = Root::new(tmp.path()).unwrap();
    let mut w = Watcher::new(&root, "", true).unwrap();

    std::fs::create_dir(tmp.path().join("new")).unwrap();
    collect_until(&mut w, |e| e.contains(&change(ChangeKind::Create, "new"))).await;
    std::fs::write(tmp.path().join("new/file"), "x").unwrap();
    collect_until(&mut w, |e| e.contains(&change(ChangeKind::Create, "new/file"))).await;
}

#[tokio::test]
async fn non_recursive_watch_ignores_nested_changes() {
    let tmp = tempfile::tempdir().unwrap();
    let root = Root::new(tmp.path()).unwrap();
    std::fs::create_dir(tmp.path().join("sub")).unwrap();
    let mut w = Watcher::new(&root, "", false).unwrap();

    std::fs::write(tmp.path().join("sub/hidden"), "x").unwrap();
    std::fs::write(tmp.path().join("visible"), "x").unwrap();
    let events = collect_until(&mut w, |e| e.contains(&change(ChangeKind::Create, "visible"))).await;
    assert!(!events.iter().any(|e| matches!(e, Event::Change { path, .. } if path.starts_with("sub/"))), "{events:?}");
}

#[tokio::test]
async fn removing_the_watched_directory_ends_the_watch() {
    let tmp = tempfile::tempdir().unwrap();
    let root = Root::new(tmp.path()).unwrap();
    std::fs::create_dir(tmp.path().join("gone")).unwrap();
    let mut w = Watcher::new(&root, "gone", true).unwrap();
    std::fs::remove_dir(tmp.path().join("gone")).unwrap();

    let events = collect_until(&mut w, |e| e.iter().any(|x| matches!(x, Event::Error { terminal: true, .. }))).await;
    assert!(matches!(events.last(), Some(Event::Error { terminal: true, .. })), "{events:?}");
    assert!(w.next_batch(WINDOW).await.unwrap().is_empty());
}

#[tokio::test]
async fn uploads_appear_only_under_their_final_name() {
    use std::io::Write;
    let tmp = tempfile::tempdir().unwrap();
    let root = Root::new(tmp.path()).unwrap();
    let mut w = Watcher::new(&root, "", false).unwrap();

    let mut upload = root.create("final.txt", 0o644, axe::fs::WriteMode::Replace).unwrap();
    upload.file().write_all(b"data").unwrap();
    upload.commit().unwrap();

    let events = collect_until(&mut w, |e| e.contains(&change(ChangeKind::Create, "final.txt"))).await;
    let stray: Vec<_> =
        events.iter().filter(|e| matches!(e, Event::Change { path, .. } if path != "final.txt")).collect();
    assert!(stray.is_empty(), "temporary names leaked: {stray:?}");
}

#[tokio::test]
async fn recursive_watch_of_a_very_deep_tree_does_not_overflow() {
    use rustix::fs::{Mode, OFlags, mkdirat, openat};
    let tmp = tempfile::tempdir().unwrap();
    let mut dir: std::os::fd::OwnedFd = std::fs::File::open(tmp.path()).unwrap().into();
    for _ in 0..10_000 {
        mkdirat(&dir, "d", Mode::from_raw_mode(0o755)).unwrap();
        dir = openat(&dir, "d", OFlags::RDONLY | OFlags::DIRECTORY, Mode::empty()).unwrap();
    }
    let root = Root::new(tmp.path()).unwrap();
    // Too deep to cover whole, so the watch is incomplete and says so; it
    // must not take the process down.
    Watcher::new(&root, ".", true).unwrap();
}

#[tokio::test]
async fn a_flood_of_events_is_split_into_bounded_batches() {
    use std::io::Write;
    const WRITES: usize = 12_000;
    let tmp = tempfile::tempdir().unwrap();
    let root = Root::new(tmp.path()).unwrap();
    let mut a = std::fs::File::create(tmp.path().join("a")).unwrap();
    let mut b = std::fs::File::create(tmp.path().join("b")).unwrap();
    let mut w = Watcher::new(&root, "", false).unwrap();
    // Alternating files, so the kernel cannot merge consecutive events.
    for _ in 0..WRITES / 2 {
        a.write_all(b"x").unwrap();
        b.write_all(b"x").unwrap();
    }
    let first = w.next_batch(WINDOW).await.unwrap();
    // The last read may overshoot by one buffer of 16 KiB, at least 16 bytes per event.
    assert!(first.len() <= MAX_BATCH_EVENTS + 1024, "one batch held {} events", first.len());
    let mut writes = first.len();
    while writes < WRITES {
        let batch = tokio::time::timeout(Duration::from_secs(3), w.next_batch(WINDOW)).await.expect("events lost");
        writes += batch.unwrap().iter().filter(|e| matches!(e, Event::Change { kind: ChangeKind::Write, .. })).count();
    }
    assert_eq!(writes, WRITES);
}

#[tokio::test]
async fn recursive_watch_covers_directories_with_non_utf8_names() {
    use std::ffi::OsStr;
    use std::os::unix::ffi::OsStrExt;
    let tmp = tempfile::tempdir().unwrap();
    let root = Root::new(tmp.path()).unwrap();
    let mut w = Watcher::new(&root, "", true).unwrap();

    let odd = tmp.path().join(OsStr::from_bytes(b"odd-\xff"));
    std::fs::create_dir(&odd).unwrap();
    collect_until(&mut w, |e| e.contains(&change(ChangeKind::Create, "odd-\u{fffd}"))).await;
    std::fs::write(odd.join("file"), "x").unwrap();
    let events = collect_until(&mut w, |e| e.contains(&change(ChangeKind::Create, "odd-\u{fffd}/file"))).await;
    assert!(!events.iter().any(|e| matches!(e, Event::Error { .. })), "{events:?}");
}

#[tokio::test]
async fn recursive_watch_covers_a_tree_moved_in() {
    let tmp = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(tmp.path().join("staging/x/y/z")).unwrap();
    std::fs::create_dir(tmp.path().join("root")).unwrap();
    let root = Root::new(tmp.path().join("root")).unwrap();
    let mut w = Watcher::new(&root, "", true).unwrap();
    std::fs::rename(tmp.path().join("staging/x"), tmp.path().join("root/x")).unwrap();
    collect_until(&mut w, |e| e.contains(&change(ChangeKind::Create, "x"))).await;

    // The contents are covered in the background; keep touching until they
    // are. A write there before then makes no event, so do not wait for one.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    for i in 0.. {
        assert!(tokio::time::Instant::now() < deadline, "x/y/z was never watched");
        let name = format!("x/y/z/f{i}");
        std::fs::write(tmp.path().join("root").join(&name), "x").unwrap();
        let batch = tokio::time::timeout(WINDOW * 4, w.next_batch(WINDOW)).await.unwrap_or(Ok(Vec::new())).unwrap();
        if batch.contains(&change(ChangeKind::Create, &name)) {
            break;
        }
    }
}

/// Removing a watched tree drops its watches, and the watcher keeps
/// reporting afterwards. Small enough that the removal's events fit the
/// kernel's default queue of 16,384.
#[tokio::test]
async fn a_removed_watched_tree_is_forgotten_and_watching_continues() {
    let tmp = tempfile::tempdir().unwrap();
    for i in 0..1000 {
        std::fs::create_dir_all(tmp.path().join(format!("big/d{i}/e"))).unwrap();
    }
    let root = Root::new(tmp.path()).unwrap();
    let mut w = Watcher::new(&root, "", true).unwrap();
    std::fs::remove_dir_all(tmp.path().join("big")).unwrap();
    collect_within(&mut w, Duration::from_secs(30), |e| e.contains(&change(ChangeKind::Remove, "big"))).await;

    std::fs::create_dir(tmp.path().join("big")).unwrap();
    collect_until(&mut w, |e| e.contains(&change(ChangeKind::Create, "big"))).await;
    std::fs::write(tmp.path().join("big/again"), "x").unwrap();
    collect_until(&mut w, |e| e.contains(&change(ChangeKind::Create, "big/again"))).await;
}

#[tokio::test]
async fn recursive_watch_leaves_out_directories_past_path_max_and_says_so() {
    use rustix::fs::{Mode, OFlags, mkdirat, openat};
    let tmp = tempfile::tempdir().unwrap();
    // 17 levels of 255-byte names: the deepest path is longer than PATH_MAX.
    let name = "n".repeat(255);
    let mut dir: std::os::fd::OwnedFd = std::fs::File::open(tmp.path()).unwrap().into();
    for _ in 0..17 {
        mkdirat(&dir, name.as_str(), Mode::from_raw_mode(0o755)).unwrap();
        dir = openat(&dir, name.as_str(), OFlags::RDONLY | OFlags::DIRECTORY, Mode::empty()).unwrap();
    }
    let root = Root::new(tmp.path()).unwrap();
    let mut w = Watcher::new(&root, "", true).unwrap();
    let events = tokio::time::timeout(Duration::from_secs(3), w.next_batch(WINDOW)).await.expect("nothing reported");
    let events = events.unwrap();
    assert!(
        matches!(events.as_slice(), [Event::Error { message, terminal: false }] if message.contains(" 1 subdirectories")),
        "{events:?}"
    );
}

#[tokio::test]
async fn a_watch_reports_root_relative_paths_after_the_root_is_renamed() {
    let tmp = tempfile::tempdir().unwrap();
    let base = tmp.path().canonicalize().unwrap();
    let root = Root::new(base.join("before")).unwrap();
    std::fs::rename(base.join("before"), base.join("after")).unwrap();
    std::fs::create_dir(base.join("after/work")).unwrap();
    let mut w = Watcher::new(&root, "work", false).unwrap();
    std::fs::write(base.join("after/work/f"), "x").unwrap();
    collect_until(&mut w, |e| e.contains(&change(ChangeKind::Create, "work/f"))).await;
}
