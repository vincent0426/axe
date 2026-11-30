//! A process's output followed by its exit, as one sequence.

use std::sync::Arc;

use super::{Exit, Process, Status};
use crate::output::{Item, Reader};

/// How far [`Events`] reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Replay {
    /// Wait for output until the log ends, then for the exit.
    Follow,
    /// Only what is retained now. The exit follows only if the process has
    /// already exited.
    Snapshot,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Event {
    Output(Item),
    /// Always last: the process has exited and its output is complete.
    Exited(Exit),
}

/// Replays output from a reader, then reports the exit. Gaps appear when the
/// reader is [`Lossy`](crate::output::Delivery::Lossy), or first if it starts at an evicted offset.
#[derive(Debug)]
pub struct Events {
    process: Arc<Process>,
    reader: Option<Reader>,
    replay: Replay,
    done: bool,
}

impl Process {
    /// Events from `reader`, which must read this process's output.
    pub fn events(self: &Arc<Self>, reader: Reader, replay: Replay) -> Events {
        Events { process: Arc::clone(self), reader: Some(reader), replay, done: false }
    }
}

impl Events {
    /// The next event, or `None` once the sequence is over. Cancel-safe:
    /// dropping the future loses nothing.
    pub async fn next(&mut self) -> Option<Event> {
        if let Some(reader) = &mut self.reader {
            let item = match self.replay {
                Replay::Follow => reader.next().await,
                Replay::Snapshot => reader.try_next(),
            };
            if let Some(item) = item {
                return Some(Event::Output(item));
            }
            // A lossless reader must not hold the log while the exit is
            // awaited.
            self.reader = None;
        }
        if self.done || (self.replay == Replay::Snapshot && matches!(self.process.status(), Status::Running)) {
            self.done = true;
            return None;
        }
        let exit = self.process.wait().await;
        self.done = true;
        Some(Event::Exited(exit))
    }
}
