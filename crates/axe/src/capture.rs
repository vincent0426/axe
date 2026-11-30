//! Running a command to completion and keeping its output, within bounds.

use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::error::{Error, Result};
use crate::output::{Delivery, Item, Reader, Stream};
use crate::process::{Command, Exit, Owned, Process};
use crate::supervisor::{SpawnOptions, Supervisor};

/// Most bytes a capture keeps per stream, whatever its limit says.
pub const MAX_CAPTURE_BYTES: u64 = 256 << 20;

/// Bytes to keep of each stream. 0, or anything above
/// [`MAX_CAPTURE_BYTES`], keeps up to [`MAX_CAPTURE_BYTES`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CaptureLimits {
    pub stdout_bytes: u64,
    pub stderr_bytes: u64,
}

/// What [`Supervisor::capture`] collected.
#[derive(Debug)]
pub struct Captured {
    pub exit: Exit,
    pub stdout: Capture,
    pub stderr: Capture,
    /// From spawn until the output was complete and the exit known.
    pub elapsed: Duration,
}

/// A prefix of one stream. Its bytes count against the supervisor's
/// [`capture_budget_bytes`](crate::Config::capture_budget_bytes) until
/// every clone of `data` is dropped.
#[derive(Debug)]
pub struct Capture {
    pub data: Bytes,
    /// Output was dropped: past the limit, or past what the budget had left.
    pub truncated: bool,
}

impl Supervisor {
    /// Runs `command` to completion and keeps a prefix of each stream. The
    /// process belongs to the returned future: dropping it before the
    /// process exits kills the tree.
    ///
    /// Captures never wait for memory. Output past a stream's limit, or past
    /// what the shared budget has left, is dropped and reported as
    /// truncation, so concurrent captures cannot deadlock on each other.
    pub async fn capture(&self, command: Command, limits: CaptureLimits) -> Result<Captured> {
        let started = Instant::now();
        let opts = SpawnOptions { attach: Some(Delivery::Lossless), ..SpawnOptions::default() };
        let (process, reader) = self.spawn(command, opts)?;
        let process = Owned::new(process);
        #[allow(clippy::expect_used, reason = "an invariant of this function; a failure is a bug, not input")]
        let (out, err) = self.collect(reader.expect("an attached spawn returns a reader"), limits).await?;
        let exit = process.wait().await;
        Ok(Captured { exit, stdout: out.finish(), stderr: err.finish(), elapsed: started.elapsed() })
    }

    /// [`Supervisor::capture`] made safe to retry under `request_id`. The
    /// process is kept like a spawn with [`SpawnOptions::keep`], with
    /// `retain_bytes` of output (0 for the default), and it runs to the end
    /// even if this future is dropped. A capture repeating the request id
    /// collects the first one's process instead of starting another, from
    /// its retained output: once that output or the process record is
    /// evicted, it fails with `RequestExpired`. `elapsed` is then wall time
    /// from the process's start to its exit.
    pub async fn capture_once(
        &self,
        command: Command,
        limits: CaptureLimits,
        request_id: String,
        retain_bytes: usize,
    ) -> Result<Captured> {
        let opts = SpawnOptions {
            attach: Some(Delivery::Lossless),
            keep: true,
            request_id: Some(request_id),
            retain_bytes,
            ..SpawnOptions::default()
        };
        let (process, reader) = self.spawn(command, opts)?;
        #[allow(clippy::expect_used, reason = "an invariant of this function; a failure is a bug, not input")]
        let (out, err) = self.collect(reader.expect("an attached spawn returns a reader"), limits).await?;
        let exit = process.wait().await;
        Ok(Captured { exit, stdout: out.finish(), stderr: err.finish(), elapsed: since_start(&process, &exit) })
    }

    async fn collect(&self, mut reader: Reader, limits: CaptureLimits) -> Result<(Buffer, Buffer)> {
        let mut out = Buffer::new(limits.stdout_bytes, Arc::clone(&self.capture_budget));
        let mut err = Buffer::new(limits.stderr_bytes, Arc::clone(&self.capture_budget));
        while let Some(item) = reader.next().await {
            match item {
                Item::Chunk(c) => match c.stream {
                    Stream::Stdout => out.push(&c.data),
                    Stream::Stderr => err.push(&c.data),
                },
                // Only a retry starts from evicted output.
                Item::Gap { .. } => {
                    return Err(Error::RequestExpired("output of the first run is no longer retained".into()));
                }
            }
        }
        Ok((out, err))
    }
}

fn since_start(process: &Process, exit: &Exit) -> Duration {
    exit.at.duration_since(process.started_at()).unwrap_or_default()
}

/// Keeps a prefix of a stream. Every byte kept holds a permit from the
/// shared budget.
struct Buffer {
    data: Vec<u8>,
    limit: usize,
    budget: Arc<Semaphore>,
    permit: Option<OwnedSemaphorePermit>,
    truncated: bool,
}

/// Bytes that return their permits when the last reference goes.
struct Held {
    data: Vec<u8>,
    _permit: Option<OwnedSemaphorePermit>,
}

impl AsRef<[u8]> for Held {
    fn as_ref(&self) -> &[u8] {
        &self.data
    }
}

impl Buffer {
    fn new(limit: u64, budget: Arc<Semaphore>) -> Self {
        let limit = if limit == 0 { MAX_CAPTURE_BYTES } else { limit.min(MAX_CAPTURE_BYTES) };
        Buffer { data: Vec::new(), limit: limit as usize, budget, permit: None, truncated: false }
    }

    /// Once anything is dropped nothing more is kept, so the capture is
    /// always a prefix of the stream.
    fn push(&mut self, chunk: &[u8]) {
        if self.truncated {
            return;
        }
        let room = (self.limit - self.data.len()).min(chunk.len()).min(self.budget.available_permits());
        let granted = u32::try_from(room)
            .ok()
            .filter(|n| *n > 0)
            .and_then(|n| Arc::clone(&self.budget).try_acquire_many_owned(n).ok());
        let kept = match granted {
            Some(p) => {
                match self.permit.as_mut() {
                    Some(held) => held.merge(p),
                    None => self.permit = Some(p),
                }
                room
            }
            None => 0,
        };
        if kept < chunk.len() {
            self.truncated = true;
        }
        self.data.extend_from_slice(&chunk[..kept]);
    }

    fn finish(self) -> Capture {
        let truncated = self.truncated;
        Capture { data: Bytes::from_owner(self.held()), truncated }
    }

    /// The kept bytes in an exact allocation: growth by doubling would
    /// otherwise hold up to twice what the budget granted.
    fn held(self) -> Held {
        let mut data = self.data;
        data.shrink_to_fit();
        Held { data, _permit: self.permit }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_capture_cut_short_by_the_budget_stays_a_prefix() {
        let budget = Arc::new(Semaphore::new(10));
        let mut c = Buffer::new(0, Arc::clone(&budget));
        c.push(b"01234567");
        c.push(b"89abc");
        c.push(b"d");
        let c = c.finish();
        assert_eq!(&c.data[..], b"0123456789");
        assert!(c.truncated);
        assert_eq!(budget.available_permits(), 0);
        drop(c);
        assert_eq!(budget.available_permits(), 10, "dropping the bytes returns the budget");
    }

    #[test]
    fn a_finished_capture_holds_no_spare_capacity() {
        let mut c = Buffer::new(0, Arc::new(Semaphore::new(1 << 20)));
        for _ in 0..1000 {
            c.push(b"0123456789abc");
        }
        let held = c.held();
        assert_eq!(held.data.len(), 13_000);
        assert_eq!(held.data.capacity(), held.data.len());
    }
}
