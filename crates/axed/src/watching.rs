//! Directory watches as gRPC streams, shared by every protocol that offers
//! them.

use std::sync::Arc;
use std::time::Duration;

use axe::fs::Root;
use axe::watch::{Event, Watcher};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, watch};
use tonic::Status;

use crate::exec::{EventStream, async_stream};

/// Caps concurrent watches across all protocols. Each holds an inotify
/// instance, and the kernel's per-user limit on those is small and shared
/// with everything else in the sandbox.
pub struct WatchSlots {
    slots: Arc<Semaphore>,
    limit: usize,
}

impl WatchSlots {
    pub fn new(limit: usize) -> Self {
        WatchSlots { slots: Arc::new(Semaphore::new(limit)), limit }
    }

    /// Takes a slot, then watches `path`, so a refused watch never creates
    /// an inotify instance. `error` maps a failure to set up the watch.
    pub async fn open(
        &self,
        root: &Arc<Root>,
        path: String,
        recursive: bool,
        error: impl FnOnce(axe::Error) -> Status,
    ) -> Result<(Watcher, OwnedSemaphorePermit), Status> {
        let slot = Arc::clone(&self.slots).try_acquire_owned().map_err(|_| {
            Status::resource_exhausted(format!("too many concurrent file watches (limit {})", self.limit))
        })?;
        // Covering a large tree takes a while; keep it off the async workers.
        // The slot travels with the watcher, so a caller that gives up while
        // the watch is being set up still frees it only when the watcher goes.
        crate::fileio::blocking(root, move |r| Ok((Watcher::new(r, &path, recursive)?, slot))).await.map_err(error)
    }
}

/// Streams `watcher`'s events in batches gathered over `window`, each mapped
/// by `wire`, after an optional `first` message. Ends when the watch ends,
/// fails, the client leaves, or axed shuts down.
pub fn stream<T: Send + 'static>(
    mut watcher: Watcher,
    window: Duration,
    slot: OwnedSemaphorePermit,
    mut shutdown: watch::Receiver<bool>,
    first: Option<T>,
    wire: impl Fn(Event) -> T + Send + 'static,
) -> EventStream<T> {
    async_stream(move |tx| async move {
        let _slot = slot;
        if let Some(first) = first {
            tx.send(first).await?;
        }
        loop {
            let batch = tokio::select! {
                b = tx.until(watcher.next_batch(window)) => b?,
                _ = shutdown.wait_for(|s| *s) => return Ok(()),
            };
            let batch = match batch {
                Ok(b) if b.is_empty() => return Ok(()),
                Ok(b) => b,
                Err(e) => {
                    tx.fail(Status::internal(format!("watch failed: {e}"))).await;
                    return Ok(());
                }
            };
            for e in batch {
                tx.send(wire(e)).await?;
            }
        }
    })
}

#[cfg(test)]
#[allow(clippy::disallowed_methods, reason = "tests build their fixtures in temporary directories")]
mod tests {
    use std::time::Instant;

    use super::*;

    fn inotify_instances() -> usize {
        let fds = std::fs::read_dir("/proc/self/fd").unwrap().flatten();
        fds.filter(|e| std::fs::read_link(e.path()).is_ok_and(|l| l.as_os_str() == "anon_inode:inotify")).count()
    }

    /// A caller that gives up while a watch is being set up must not free
    /// the slot before the inotify instance is gone.
    #[tokio::test(flavor = "multi_thread")]
    async fn cancelled_watches_keep_their_slot_until_the_watcher_is_dropped() {
        let dir = tempfile::tempdir().unwrap();
        for i in 0..3000 {
            std::fs::create_dir(dir.path().join(i.to_string())).unwrap();
        }
        let root = Arc::new(Root::new(dir.path()).unwrap());
        let slots = WatchSlots::new(1);
        let before = inotify_instances();
        let open = slots.open(&root, ".".into(), true, crate::errors::status);
        assert!(tokio::time::timeout(Duration::ZERO, open).await.is_err(), "the watch was set up at once");
        let (deadline, mut seen) = (Instant::now() + Duration::from_secs(10), false);
        loop {
            let live = inotify_instances().saturating_sub(before);
            let held = 1 - slots.slots.available_permits();
            assert!(live <= held, "{live} inotify instances but {held} slots taken");
            seen |= live > 0;
            if seen && live == 0 || Instant::now() > deadline {
                break;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        assert!(seen, "the cancelled watch never created its watcher");
    }
}
