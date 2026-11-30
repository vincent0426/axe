#![allow(clippy::unwrap_used, clippy::expect_used, clippy::disallowed_methods, reason = "test code")]

use std::time::Duration;

use axe::fs::Root;
use axe::watch::{ChangeKind, Event, Watcher};

const WINDOW: Duration = Duration::from_millis(50);

fn change(kind: ChangeKind, path: &str) -> Event {
    Event::Change { kind, path: path.into() }
}

async fn collect_until(w: &mut Watcher, mut pred: impl FnMut(&[Event]) -> bool) -> Vec<Event> {
    let mut all = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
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
    // Past the kernel's inotify watch limit the watch is incomplete and
    // says so; it must not take the process down either way.
    Watcher::new(&root, ".", true).unwrap();
}
