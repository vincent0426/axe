//! Waiting until a process is ready, such as a server that has started,
//! instead of until it exits.

use std::io::{BufRead, BufReader, Read};
use std::num::NonZeroU16;
use std::sync::Arc;
use std::time::Duration;

use super::{Event, Exit, Process, Replay};
use crate::error::{Error, Result};
use crate::output::{Delivery, Item};

/// The longest [`Ready::Output`] text.
pub const MAX_READY_OUTPUT: usize = 1024;

/// Linux reports no event when a socket starts listening, so the socket
/// tables are read this often.
const PORT_POLL: Duration = Duration::from_millis(200);

/// Most bytes read from one socket table, about 100,000 sockets.
const MAX_SOCKET_TABLE: u64 = 16 << 20;

/// What makes a process ready.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Ready {
    /// A socket listens on this TCP port, in the engine's network
    /// namespace, which its processes share. A listener started by any
    /// process counts. Nothing connects to it.
    Port(NonZeroU16),
    /// The output contains this text, anywhere from the oldest retained
    /// byte on.
    Output(ReadyOutput),
}

/// Text to find in a process's output: not empty, and at most
/// [`MAX_READY_OUTPUT`] bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadyOutput(String);

impl ReadyOutput {
    pub fn new(text: String) -> Result<Self> {
        match text.len() {
            0 => Err(Error::InvalidArgument("the output to wait for is empty".into())),
            n if n > MAX_READY_OUTPUT => {
                Err(Error::LimitExceeded(format!("the output to wait for is {n} bytes, more than {MAX_READY_OUTPUT}")))
            }
            _ => Ok(ReadyOutput(text)),
        }
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// How [`Process::wait_ready`] ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Waited {
    Ready,
    /// The process exited before it was ready.
    Exited(Exit),
    TimedOut,
}

impl Process {
    /// Waits up to `timeout` for the process to be ready or to exit,
    /// whichever comes first.
    pub async fn wait_ready(self: &Arc<Self>, ready: &Ready, timeout: Duration) -> Result<Waited> {
        let waited = async {
            match ready {
                Ready::Output(text) => self.printed(text.as_str().as_bytes()).await,
                Ready::Port(port) => tokio::select! {
                    biased;
                    exit = self.wait() => Ok(Waited::Exited(exit)),
                    listening = listening(port.get()) => listening.map(|()| Waited::Ready),
                },
            }
        };
        tokio::time::timeout(timeout, waited).await.unwrap_or(Ok(Waited::TimedOut))
    }

    async fn printed(self: &Arc<Self>, text: &[u8]) -> Result<Waited> {
        let reader = self.reader(None, Delivery::Lossy)?;
        let mut events = self.events(reader, Replay::Follow);
        let finder = memchr::memmem::Finder::new(text);
        // The end of what was read, so text split across chunks is found.
        let mut seen = Vec::new();
        while let Some(event) = events.next().await {
            match event {
                Event::Output(Item::Chunk(chunk)) => {
                    seen.extend_from_slice(&chunk.data);
                    if finder.find(&seen).is_some() {
                        return Ok(Waited::Ready);
                    }
                    seen.drain(..seen.len().saturating_sub(text.len() - 1));
                }
                Event::Output(Item::Gap { .. }) => seen.clear(),
                Event::Exited(exit) => return Ok(Waited::Exited(exit)),
            }
        }
        Ok(Waited::Exited(self.wait().await))
    }
}

/// Resolves once a TCP socket listens on `port`.
async fn listening(port: u16) -> Result<()> {
    let mut poll = tokio::time::interval(PORT_POLL);
    loop {
        poll.tick().await;
        let found = tokio::task::spawn_blocking(move || listens(port))
            .await
            .map_err(|e| Error::io("read socket tables", std::io::Error::other(e)))??;
        if found {
            return Ok(());
        }
    }
}

/// Whether the kernel's TCP socket tables have a socket listening on
/// `port`. A kernel without IPv6 has no table for it.
#[allow(clippy::disallowed_methods, reason = "reads /proc, not a client-supplied path")]
fn listens(port: u16) -> Result<bool> {
    for (path, required) in [("/proc/net/tcp", true), ("/proc/net/tcp6", false)] {
        let file = match std::fs::File::open(path) {
            Ok(f) => f,
            Err(e) if !required && e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => return Err(Error::io(format!("open {path}"), e)),
        };
        for line in BufReader::new(file.take(MAX_SOCKET_TABLE)).lines().skip(1) {
            let line = line.map_err(|e| Error::io(format!("read {path}"), e))?;
            if listens_on(&line, port) {
                return Ok(true);
            }
        }
    }
    Ok(false)
}

/// Whether a socket table line, such as
/// `0: 00000000:1F90 00000000:0000 0A ...`, is a socket listening on
/// `port`.
fn listens_on(line: &str, port: u16) -> bool {
    let mut fields = line.split_whitespace().skip(1);
    let (Some(local), Some(_remote), Some(state)) = (fields.next(), fields.next(), fields.next()) else {
        return false;
    };
    const LISTEN: &str = "0A";
    state == LISTEN && local.rsplit_once(':').and_then(|(_, p)| u16::from_str_radix(p, 16).ok()) == Some(port)
}
