//! Watching a process to its exit and pumping its output into the log.

use std::future::Future;
use std::io;
use std::os::fd::{AsFd, OwnedFd};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use tokio::io::unix::AsyncFd;
use tokio::net::unix::pipe;
use tokio::sync::watch;

use super::handle::Process;
use super::pool;
use super::spawn::{AsyncIo, LaunchConfig};
use super::{Exit, ExitReason, Leftovers, ProcessId, Status};
use crate::output::{OutputLog, Stream};
use crate::reaper::Reaped;

pub(super) async fn monitor(
    process: Arc<Process>,
    io: AsyncIo,
    exited: tokio::sync::oneshot::Receiver<Reaped>,
    status: watch::Sender<Status>,
    keep: bool,
    config: LaunchConfig,
    on_exit: impl FnOnce(ProcessId),
) {
    let log = &process.output;
    let (leader_gone, gone) = watch::channel(false);
    let drain = || Drain { leader_gone: gone.clone(), left: config.drain_grace };
    let mut pumps = tokio::task::JoinSet::new();
    match io {
        AsyncIo::Pipes { stdout, stderr } => {
            pumps.spawn(pump_pipe(stdout, Stream::Stdout, Arc::clone(log), config.chunk_size, drain()));
            pumps.spawn(pump_pipe(stderr, Stream::Stderr, Arc::clone(log), config.chunk_size, drain()));
        }
        AsyncIo::Pty(master) => {
            let pump = pump_pty(master, Arc::clone(log), config.chunk_size, drain());
            pumps.spawn(async move {
                pump.await;
                None
            });
        }
    }

    let reaped = match process.command.limits.timeout {
        Some(limit) => {
            tokio::pin!(exited);
            let started = config.lifecycle.run_now();
            let mut remaining = limit;
            loop {
                tokio::select! {
                    r = &mut exited => break r,
                    () = tokio::time::sleep(remaining) => {
                        // The timer may have fired because a VM resume moved
                        // the clock; only time the sandbox ran counts.
                        let ran = config.lifecycle.ran_since(started);
                        if ran < limit {
                            remaining = limit - ran;
                            continue;
                        }
                        process.kill_for(ExitReason::TimedOut);
                        break exited.await;
                    }
                }
            }
        }
        None => exited.await,
    }
    .unwrap_or_else(|_| Reaped::lost());
    if !keep && process.command.leftovers == Leftovers::Kill {
        // Now, while the leader's pid cannot yet name another group.
        process.kill_leftover_group();
    }

    leader_gone.send_replace(true);
    while let Some(held) = pumps.join_next().await {
        if let Ok(Some(rx)) = held {
            tokio::spawn(discard(rx));
        }
    }

    let mut usage = reaped.usage;
    let mut oom_killed = false;
    if let Some(cg) = &process.cgroup {
        let stats = cg.stats();
        usage = stats.usage.unwrap_or(usage);
        oom_killed = stats.oom_killed;
    }
    // A writer blocked on a full pipe holds the stdin lock until it sees the
    // exit, so the exit cannot wait for it.
    let stdin_closed = process.stdin.try_lock().map(|mut s| s.sink.take()).is_ok();
    process.pidfd.lock().unwrap_or_else(|e| e.into_inner()).take();
    process.pty.lock().unwrap_or_else(|e| e.into_inner()).take();
    let reason = process.reason(reaped.status, oom_killed);
    let exit = Exit { status: reaped.status, usage, at: SystemTime::now(), reason };
    status.send_replace(Status::Exited(exit));
    log.close();
    if !stdin_closed {
        process.stdin.lock().await.sink.take();
    }
    on_exit(process.id);
    // Removing a cgroup costs as much as starting a process; keep it off
    // this worker. An unkept process's cgroup goes when its record does.
    if keep && process.cgroup.is_some() {
        tokio::task::spawn_blocking(move || process.cgroup.as_deref().map(crate::cgroup::Cgroup::remove_if_empty));
    }
}

/// How long a pump keeps waiting for output once the leader is gone:
/// descendants may hold the output open forever. Only time spent waiting
/// for the descriptor counts; time blocked on a lossless reader does not,
/// so output the process wrote is never cut off while a reader still wants
/// it.
struct Drain {
    leader_gone: watch::Receiver<bool>,
    left: Duration,
}

impl Drain {
    /// Waits for `ready`, or returns `None` once the grace is used up.
    async fn wait<T>(&mut self, ready: impl Future<Output = T>) -> Option<T> {
        tokio::pin!(ready);
        if !*self.leader_gone.borrow() {
            tokio::select! {
                r = &mut ready => return Some(r),
                _ = self.leader_gone.wait_for(|gone| *gone) => {}
            }
        }
        let started = tokio::time::Instant::now();
        let r = tokio::time::timeout(self.left, ready).await.ok();
        self.left = self.left.saturating_sub(started.elapsed());
        r
    }
}

/// Returns the pipe if descendants still hold it open once the drain grace
/// is over.
async fn pump_pipe(
    rx: pipe::Receiver,
    stream: Stream,
    log: Arc<OutputLog>,
    chunk: usize,
    mut drain: Drain,
) -> Option<pipe::Receiver> {
    loop {
        match drain.wait(rx.readable()).await {
            None => return Some(rx),
            Some(Err(_)) => return None,
            Some(Ok(())) => {}
        }
        match pool::read(chunk, |buf| rx.try_read(buf)) {
            None => return None,
            Some(Ok(r)) => log.write_in(stream, r.data, r.alloc).await,
            Some(Err(e)) if e.kind() == io::ErrorKind::WouldBlock => continue,
            Some(Err(_)) => return None,
        }
    }
}

/// Reads and drops what descendants write after the drain grace, until
/// they close the pipe. Closing it instead would kill them with SIGPIPE on
/// their next write.
async fn discard(rx: pipe::Receiver) {
    let mut buf = [0u8; 4096];
    while rx.readable().await.is_ok() {
        match rx.try_read(&mut buf) {
            Ok(0) => return,
            Ok(_) => {}
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
            Err(_) => return,
        }
    }
}

async fn pump_pty(master: Arc<AsyncFd<OwnedFd>>, log: Arc<OutputLog>, chunk: usize, mut drain: Drain) {
    loop {
        let Some(Ok(mut guard)) = drain.wait(master.readable()).await else { return };
        let read = guard.try_io(|fd| {
            match pool::read(chunk, |buf| rustix::io::read(fd.get_ref().as_fd(), buf).map_err(io::Error::from)) {
                None => Ok(None),
                Some(r) => r.map(Some),
            }
        });
        match read {
            Ok(Ok(Some(r))) => log.write_in(Stream::Stdout, r.data, r.alloc).await,
            // EOF, or EIO once every slave descriptor is closed.
            Ok(Ok(None)) | Ok(Err(_)) => return,
            Err(_would_block) => continue,
        }
    }
}
