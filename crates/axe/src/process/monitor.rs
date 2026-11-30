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
use super::spawn::{AsyncIo, LaunchConfig};
use super::{Exit, ProcessId, Status};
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
            pumps.spawn(pump_pty(master, Arc::clone(log), config.chunk_size, drain()));
        }
    }

    let mut timed_out = false;
    #[allow(clippy::expect_used, reason = "the reaper is global and never drops a registered waiter")]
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
                        timed_out = true;
                        process.kill_tree();
                        break exited.await;
                    }
                }
            }
        }
        None => exited.await,
    }
    .expect("reaper outlives every child");
    if !keep {
        // Now, while the leader's pid cannot yet name another group.
        process.kill_leftover_group();
    }

    leader_gone.send_replace(true);
    while pumps.join_next().await.is_some() {}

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
    let exit = Exit { status: reaped.status, usage, at: SystemTime::now(), timed_out, oom_killed };
    status.send_replace(Status::Exited(exit));
    log.close();
    if !stdin_closed {
        process.stdin.lock().await.sink.take();
    }
    if let Some(cg) = &process.cgroup {
        cg.remove_if_empty();
    }
    on_exit(process.id);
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

thread_local! {
    /// Read buffer shared by every pump on a thread, so an idle process
    /// holds no buffer at all. Only the bytes read are copied out.
    static SCRATCH: std::cell::RefCell<Vec<u8>> = const { std::cell::RefCell::new(Vec::new()) };
}

/// Reads once from a ready descriptor into the scratch buffer. `None` means
/// end of output.
fn read_chunk(chunk: usize, read: impl FnOnce(&mut [u8]) -> io::Result<usize>) -> Option<io::Result<bytes::Bytes>> {
    SCRATCH.with_borrow_mut(|buf| {
        if buf.len() < chunk {
            buf.resize(chunk, 0);
        }
        match read(&mut buf[..chunk]) {
            Ok(0) => None,
            Ok(n) => Some(Ok(bytes::Bytes::copy_from_slice(&buf[..n]))),
            Err(e) => Some(Err(e)),
        }
    })
}

async fn pump_pipe(rx: pipe::Receiver, stream: Stream, log: Arc<OutputLog>, chunk: usize, mut drain: Drain) {
    loop {
        let Some(Ok(())) = drain.wait(rx.readable()).await else { return };
        match read_chunk(chunk, |buf| rx.try_read(buf)) {
            None => return,
            Some(Ok(data)) => log.write(stream, data).await,
            Some(Err(e)) if e.kind() == io::ErrorKind::WouldBlock => continue,
            Some(Err(_)) => return,
        }
    }
}

async fn pump_pty(master: Arc<AsyncFd<OwnedFd>>, log: Arc<OutputLog>, chunk: usize, mut drain: Drain) {
    loop {
        let Some(Ok(mut guard)) = drain.wait(master.readable()).await else { return };
        let read = guard.try_io(|fd| {
            match read_chunk(chunk, |buf| rustix::io::read(fd.get_ref().as_fd(), buf).map_err(io::Error::from)) {
                None => Ok(None),
                Some(r) => r.map(Some),
            }
        });
        match read {
            Ok(Ok(Some(data))) => log.write(Stream::Stdout, data).await,
            // EOF, or EIO once every slave descriptor is closed.
            Ok(Ok(None)) | Ok(Err(_)) => return,
            Err(_would_block) => continue,
        }
    }
}
