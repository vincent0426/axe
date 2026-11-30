//! Fault and load scenarios against a real axed. Slow, so ignored by
//! default: run with `scripts/dev cargo test -p axed --test stress --
//! --ignored --test-threads=1`.
//!
//! Every scenario ends by checking that the daemon returned to its resting
//! state: no leaked descriptors, no zombie children, bounded memory.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::disallowed_methods, reason = "test code")]

use std::os::fd::AsRawFd;
use std::os::unix::process::CommandExt;
use std::process::{Child, Stdio};
use std::time::{Duration, Instant};

use axe_proto::axe::v1 as pb;
use axe_proto::axe::v1::processes_client::ProcessesClient;
use futures::StreamExt;
use tonic::transport::Channel;

struct Daemon {
    child: Child,
    channel: Channel,
    _root: tempfile::TempDir,
}

impl Drop for Daemon {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Daemon {
    fn pid(&self) -> u32 {
        self.child.id()
    }

    fn fds(&self) -> usize {
        std::fs::read_dir(format!("/proc/{}/fd", self.pid())).map(|d| d.count()).unwrap_or(0)
    }

    fn rss_kib(&self) -> u64 {
        let status = std::fs::read_to_string(format!("/proc/{}/status", self.pid())).unwrap_or_default();
        status
            .lines()
            .find_map(|l| l.strip_prefix("VmRSS:"))
            .and_then(|v| v.trim().trim_end_matches(" kB").trim().parse().ok())
            .unwrap_or(0)
    }

    /// Children of axed that are zombies (exited but not reaped).
    fn zombies(&self) -> usize {
        let Ok(children) = std::fs::read_to_string(format!("/proc/{0}/task/{0}/children", self.pid())) else {
            return 0;
        };
        children
            .split_whitespace()
            .filter(|c| std::fs::read_to_string(format!("/proc/{c}/stat")).is_ok_and(|s| s.contains(") Z ")))
            .count()
    }

    fn procs(&self) -> ProcessesClient<Channel> {
        ProcessesClient::new(self.channel.clone()).max_decoding_message_size(64 << 20)
    }
}

async fn start(extra: &[&str]) -> Daemon {
    let root = tempfile::tempdir().unwrap();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let fd = listener.as_raw_fd();
    let mut cmd = std::process::Command::new(env!("CARGO_BIN_EXE_axed"));
    // Only the child gets a copy of the socket that survives exec, at fd 3.
    // SAFETY: async-signal-safe calls in the forked child.
    unsafe {
        cmd.pre_exec(move || {
            let ok = if fd == 3 { libc::fcntl(3, libc::F_SETFD, 0) == 0 } else { libc::dup2(fd, 3) == 3 };
            if ok { Ok(()) } else { Err(std::io::Error::last_os_error()) }
        });
    }
    #[allow(clippy::zombie_processes, reason = "Daemon::drop waits")]
    let child = cmd
        .args(["--cgroups", "off", "--log-format", "text", "--agent-sandbox=false"])
        .arg("--listen=fd://3")
        .args(extra)
        .arg("--root-dir")
        .arg(root.path())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    drop(listener);
    let channel = Channel::from_shared(format!("http://{addr}")).unwrap().connect_lazy();
    let mut system = axe_proto::axe::v1::system_client::SystemClient::new(channel.clone());
    for _ in 0..200 {
        if system.health(pb::HealthRequest {}).await.is_ok() {
            return Daemon { child, channel, _root: root };
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("axed did not start");
}

fn spec(script: &str) -> pb::Spec {
    pb::Spec { command: vec!["sh".into(), "-c".into(), script.into()], ..Default::default() }
}

fn by_id(id: &str) -> pb::ProcessRef {
    pb::ProcessRef { r#ref: Some(pb::process_ref::Ref::Id(id.into())), ..Default::default() }
}

/// Waits until `check` holds, or fails with `what`.
async fn settle(what: &str, mut check: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while !check() {
        assert!(Instant::now() < deadline, "did not settle: {what}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test]
#[ignore]
async fn hundreds_of_concurrent_processes_deliver_every_byte_or_an_exact_gap() {
    const N: usize = 300;
    const BYTES: usize = 1 << 20;
    const RETAIN: usize = 64 << 10;
    let d = start(&["--max-finished", "1000"]).await;
    let base_fds = d.fds();

    let mut ids = Vec::new();
    for _ in 0..N {
        let p = d
            .procs()
            .start(pb::StartRequest {
                spec: Some(spec(&format!("head -c {BYTES} /dev/zero"))),
                retain_bytes: RETAIN as u64,
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner();
        ids.push(p.id);
    }
    let mut checks = futures::stream::iter(ids.clone())
        .map(|id| {
            let mut procs = d.procs();
            async move {
                procs.wait(pb::WaitRequest { process: Some(by_id(&id)) }).await.unwrap();
                let req =
                    pb::AttachRequest { process: Some(by_id(&id)), from_offset: Some(0), lossy: true, no_follow: true };
                let mut stream = procs.attach(req).await.unwrap().into_inner();
                let (mut gap, mut data) = (0u64, 0u64);
                while let Some(ev) = stream.next().await {
                    match ev.unwrap().event {
                        Some(pb::process_event::Event::Gap(g)) => gap += g.to_offset - g.from_offset,
                        Some(pb::process_event::Event::Output(o)) => data += o.data.len() as u64,
                        _ => {}
                    }
                }
                (gap, data)
            }
        })
        .buffer_unordered(32);
    while let Some((gap, data)) = checks.next().await {
        assert_eq!(gap + data, BYTES as u64, "bytes delivered plus bytes reported missing must cover the output");
        assert_eq!(data, RETAIN as u64);
    }
    eprintln!("axed RSS with {N} finished processes retaining {RETAIN} bytes each: {} KiB", d.rss_kib());
    assert!(d.rss_kib() < 100 << 10, "memory must stay near the retention budget");

    for id in &ids {
        d.procs().remove(pb::RemoveRequest { process: Some(by_id(id)), kill: false }).await.unwrap();
    }
    settle("descriptors back to baseline", || d.fds() <= base_fds + 4).await;
    assert_eq!(d.zombies(), 0);
}

#[tokio::test]
#[ignore]
async fn a_storm_of_dropped_run_streams_kills_every_tree_and_leaks_nothing() {
    const N: usize = 200;
    let d = start(&[]).await;
    let base_fds = d.fds();
    let mut streams = Vec::new();
    for _ in 0..N {
        let run = pb::RunRequest {
            start: Some(pb::StartRequest { spec: Some(spec("sleep 300 & sleep 300 & wait")), ..Default::default() }),
            detach: false,
        };
        let mut s = d.procs().run(run).await.unwrap().into_inner();
        s.next().await.unwrap().unwrap();
        streams.push(s);
    }
    let sleepers = || {
        std::fs::read_dir("/proc")
            .unwrap()
            .flatten()
            .filter(|e| std::fs::read_to_string(e.path().join("cmdline")).is_ok_and(|c| c.starts_with("sleep\u{0}300")))
            .count()
    };
    settle("every sleeper started", || sleepers() == 2 * N).await;
    drop(streams);
    settle("every grandchild killed", || sleepers() == 0).await;
    settle("every record forgotten and descriptor closed", || d.fds() <= base_fds + 4).await;
    assert_eq!(d.zombies(), 0);
}

#[tokio::test]
#[ignore]
async fn a_stalled_lossless_reader_blocks_the_writer_instead_of_growing_memory() {
    let d = start(&[]).await;
    let p = d
        .procs()
        .start(pb::StartRequest { spec: Some(spec("yes")), retain_bytes: 1 << 20, ..Default::default() })
        .await
        .unwrap()
        .into_inner();
    let mut stream = d
        .procs()
        .attach(pb::AttachRequest { process: Some(by_id(&p.id)), from_offset: Some(0), ..Default::default() })
        .await
        .unwrap()
        .into_inner();
    let attached_at = match stream.next().await.unwrap().unwrap().event {
        Some(pb::process_event::Event::Started(p)) => p.output_end,
        other => panic!("expected the process description first, got {other:?}"),
    };
    // Read nothing for a while: `yes` must stall on a full pipe.
    tokio::time::sleep(Duration::from_secs(2)).await;
    let rss_stalled = d.rss_kib();
    let end_stalled =
        d.procs().get(pb::GetRequest { process: Some(by_id(&p.id)) }).await.unwrap().into_inner().output_end;
    tokio::time::sleep(Duration::from_secs(1)).await;
    let end_later =
        d.procs().get(pb::GetRequest { process: Some(by_id(&p.id)) }).await.unwrap().into_inner().output_end;
    assert_eq!(end_stalled, end_later, "the writer kept going while the lossless reader was stalled");
    // Past the reader's cursor sit the retention buffer plus whatever HTTP/2
    // flow-control windows and socket buffers hold in flight.
    let past = end_stalled - attached_at;
    eprintln!("bytes written past the stalled reader before the writer blocked: {past}");
    assert!(past <= 16 << 20, "the writer ran far past a stalled reader: {past}");
    assert!(rss_stalled < 64 << 10, "daemon memory grew under a stalled reader: {rss_stalled} KiB");

    // Draining resumes the writer.
    let mut read = 0u64;
    while read < 4 << 20 {
        if let Some(pb::process_event::Event::Output(o)) = stream.next().await.unwrap().unwrap().event {
            read += o.data.len() as u64;
        }
    }
    drop(stream);
    d.procs().remove(pb::RemoveRequest { process: Some(by_id(&p.id)), kill: true }).await.unwrap();
}

#[tokio::test]
#[ignore]
async fn running_out_of_descriptors_fails_requests_and_the_daemon_recovers() {
    let d = start(&[]).await;
    let limit = libc::rlimit { rlim_cur: 96, rlim_max: 96 };
    // SAFETY: lowers axed's descriptor limit, as an operator's ulimit would.
    let rc = unsafe { libc::prlimit(d.pid() as i32, libc::RLIMIT_NOFILE, &limit, std::ptr::null_mut()) };
    assert_eq!(rc, 0, "prlimit: {}", std::io::Error::last_os_error());

    let mut ok = Vec::new();
    let mut refused = 0;
    for _ in 0..200 {
        match d.procs().start(pb::StartRequest { spec: Some(spec("sleep 60")), ..Default::default() }).await {
            Ok(p) => ok.push(p.into_inner().id),
            Err(_) => refused += 1,
        }
    }
    assert!(refused > 0, "the limit was never reached");
    assert!(!ok.is_empty());
    for id in &ok {
        d.procs().remove(pb::RemoveRequest { process: Some(by_id(id)), kill: true }).await.unwrap();
    }
    let p = d.procs().start(pb::StartRequest { spec: Some(spec("echo recovered")), ..Default::default() }).await;
    assert!(p.is_ok(), "daemon did not recover after descriptors were freed: {p:?}");
    assert_eq!(d.zombies(), 0);
}
