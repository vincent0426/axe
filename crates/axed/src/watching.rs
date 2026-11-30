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
        let watcher = crate::fileio::blocking(root, move |r| Watcher::new(r, &path, recursive)).await.map_err(error)?;
        Ok((watcher, slot))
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
