//! `axe.v1`, AXE's native API.

use std::time::Duration;

use futures::StreamExt;
use tonic::Status;

use crate::exec::{self, EventStream};

pub mod files;
pub mod processes;
pub mod system;

/// The shortest heartbeat interval honoured, so no client can make axed spin.
const MIN_HEARTBEAT: Duration = Duration::from_secs(1);

/// A requested heartbeat interval: none when unset or zero, else at least
/// [`MIN_HEARTBEAT`].
fn heartbeat_interval(d: Option<prost_types::Duration>) -> Result<Option<Duration>, Status> {
    let Some(d) = d else { return Ok(None) };
    let d = exec::duration(d, "heartbeat_interval")?;
    Ok((!d.is_zero()).then(|| d.max(MIN_HEARTBEAT)))
}

/// Inserts `beat()` into `events` whenever the transport asks for the next
/// message and none arrives within `every`. Heartbeats are made only when
/// asked for, so a stalled transport never accumulates them.
fn with_heartbeats<T: Send + 'static>(
    events: EventStream<T>,
    every: Option<Duration>,
    beat: fn() -> T,
) -> EventStream<T> {
    let Some(every) = every else { return events };
    Box::pin(futures::stream::unfold(events, move |mut events| async move {
        match tokio::time::timeout(every, events.next()).await {
            Ok(next) => next.map(|item| (item, events)),
            Err(_) => Some((Ok(beat()), events)),
        }
    }))
}
