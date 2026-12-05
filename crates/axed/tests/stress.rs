//! Fault and load scenarios against a real axed. Slow, so ignored by
//! default: run with `scripts/dev cargo test -p axed --test stress --
//! --ignored --test-threads=1`.
//!
//! Every scenario ends by checking that the daemon returned to its resting
//! state: no leaked descriptors, no zombie children, bounded memory. The
//! soak scenario runs for `AXE_SOAK_SECONDS` (default 60).

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::disallowed_methods, reason = "test code")]

use std::io::{Read, Write};
use std::os::fd::AsRawFd;
use std::os::unix::net::UnixStream;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use axe_proto::axe::v1 as pb;
use axe_proto::axe::v1::files_client::FilesClient;
use axe_proto::axe::v1::processes_client::ProcessesClient;
use futures::StreamExt;
use serde_json::{Value, json};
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

    fn threads(&self) -> u64 {
        let status = std::fs::read_to_string(format!("/proc/{}/status", self.pid())).unwrap_or_default();
        status.lines().find_map(|l| l.strip_prefix("Threads:")).and_then(|v| v.trim().parse().ok()).unwrap_or(0)
    }
}

async fn start(extra: &[&str]) -> Daemon {
    start_as(None, extra).await
}

/// Starts axed, as user and group `id` if given.
async fn start_as(id: Option<u32>, extra: &[&str]) -> Daemon {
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
    if let Some(id) = id {
        std::fs::set_permissions(root.path(), std::os::unix::fs::PermissionsExt::from_mode(0o777)).unwrap();
        cmd.uid(id).gid(id);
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
                procs.wait(pb::WaitRequest { process: Some(by_id(&id)), ready: None }).await.unwrap();
                let req = pb::AttachRequest {
                    process: Some(by_id(&id)),
                    from_offset: Some(0),
                    lossy: true,
                    no_follow: true,
                    ..Default::default()
                };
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
            ..Default::default()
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

#[tokio::test]
#[ignore]
async fn at_the_process_limit_requests_fail_or_queue_and_the_daemon_survives() {
    if !rustix::process::getuid().is_root() {
        eprintln!("skipping: needs root to run axed as another user");
        return;
    }
    // The limit binds users other than root. Below what the user already
    // runs, it refuses every new process and thread.
    let d = start_as(Some(47_011), &[]).await;
    let nproc = |n: u64| {
        let limit = libc::rlimit { rlim_cur: n, rlim_max: libc::RLIM_INFINITY };
        // SAFETY: sets axed's process limit, as an operator's ulimit would.
        let rc = unsafe { libc::prlimit(d.pid() as i32, libc::RLIMIT_NPROC, &limit, std::ptr::null_mut()) };
        assert_eq!(rc, 0, "prlimit: {}", std::io::Error::last_os_error());
    };
    nproc(1);
    // tokio's idle blocking threads exit after 10 seconds by default,
    // counted in the time the daemon runs or is stopped, as when its
    // sandbox is frozen. With none left, the next filesystem request needs a
    // new thread the system refuses.
    tokio::time::sleep(Duration::from_secs(12)).await;
    let signal = |sig| {
        // SAFETY: signals the daemon this test started.
        assert_eq!(unsafe { libc::kill(d.pid() as i32, sig) }, 0);
    };
    signal(libc::SIGSTOP);
    tokio::time::sleep(Duration::from_secs(11)).await;
    signal(libc::SIGCONT);

    let mut files = FilesClient::new(d.channel.clone());
    let stat = files.stat(pb::StatRequest { path: ".".into() }).await;
    assert!(stat.is_ok(), "a filesystem request at the limit: {stat:?}");
    let run = d.procs().exec(pb::ExecRequest { spec: Some(spec("true")), ..Default::default() }).await;
    let refused = run.unwrap_err();
    assert_eq!(refused.code(), tonic::Code::ResourceExhausted, "a new process at the limit: {refused:?}");
    assert!(refused.message().contains("Resource temporarily unavailable"), "{refused:?}");

    nproc(libc::RLIM_INFINITY);
    let r = d.procs().exec(pb::ExecRequest { spec: Some(spec("echo recovered")), ..Default::default() }).await;
    assert_eq!(r.unwrap().into_inner().stdout, &b"recovered\n"[..]);
    assert_eq!(d.zombies(), 0);
}

/// One reading of the daemon's own resources.
#[derive(Debug, Clone, Copy)]
struct Sample {
    secs: u64,
    rss_kib: u64,
    fds: usize,
    threads: u64,
    tracked: usize,
    ops: u64,
}

#[tokio::test]
#[ignore]
async fn a_long_mixed_workload_keeps_every_result_right_and_leaks_nothing() {
    const WORKERS: u64 = 8;
    let secs: u64 = std::env::var("AXE_SOAK_SECONDS").ok().and_then(|s| s.parse().ok()).unwrap_or(60);
    let sockets = tempfile::tempdir().unwrap();
    let mcp = sockets.path().join("mcp.sock");
    let d = Arc::new(start(&[&format!("--mcp-listen=unix://{}?auth=none", mcp.display())]).await);
    let base_fds = d.fds();
    let deadline = Instant::now() + Duration::from_secs(secs);
    let ops = Arc::new(AtomicU64::new(0));

    let workers: Vec<_> = (0..WORKERS)
        .map(|w| {
            let (d, ops, mcp) = (Arc::clone(&d), Arc::clone(&ops), mcp.clone());
            tokio::spawn(async move {
                let mut i = 0u64;
                while Instant::now() < deadline {
                    soak_step(&d, &mcp, w, i).await;
                    ops.fetch_add(1, Ordering::Relaxed);
                    i += 1;
                }
            })
        })
        .collect();

    let interval = Duration::from_secs((secs / 60).max(1));
    let started = Instant::now();
    let mut samples = Vec::new();
    while Instant::now() < deadline && !workers.iter().any(|w| w.is_finished()) {
        tokio::time::sleep(interval).await;
        let tracked = d.procs().list(pb::ListRequest::default()).await.unwrap().into_inner().processes.len();
        let s = Sample {
            secs: started.elapsed().as_secs(),
            rss_kib: d.rss_kib(),
            fds: d.fds(),
            threads: d.threads(),
            tracked,
            ops: ops.load(Ordering::Relaxed),
        };
        eprintln!(
            "{:>5}s  rss {:>7} KiB  fds {:>4}  threads {:>3}  tracked {:>3}  ops {}",
            s.secs, s.rss_kib, s.fds, s.threads, s.tracked, s.ops
        );
        samples.push(s);
    }
    for w in workers {
        w.await.expect("a soak worker failed");
    }

    // Growth shows as the second half exceeding the first, past warm-up.
    assert!(samples.len() >= 8, "too few samples: {}", samples.len());
    let warm = &samples[samples.len() / 4..];
    let (first, second) = warm.split_at(warm.len() / 2);
    let max = |half: &[Sample], f: fn(&Sample) -> u64| half.iter().map(f).max().unwrap();
    let median = |half: &[Sample], f: fn(&Sample) -> u64| {
        let mut v: Vec<u64> = half.iter().map(f).collect();
        v.sort_unstable();
        v[v.len() / 2]
    };
    let fds = |s: &Sample| s.fds as u64;
    let tracked = |s: &Sample| s.tracked as u64;
    assert!(max(second, fds) <= max(first, fds) + 16, "descriptors grew: {samples:?}");
    assert!(max(second, |s| s.threads) <= max(first, |s| s.threads) + 8, "threads grew: {samples:?}");
    assert!(max(second, tracked) <= max(first, tracked) + 2 * WORKERS, "tracked processes grew: {samples:?}");
    let rss = |s: &Sample| s.rss_kib;
    assert!(median(second, rss) <= median(first, rss) * 5 / 4 + (16 << 10), "memory grew: {samples:?}");

    settle("descriptors back to baseline", || d.fds() <= base_fds + 4).await;
    assert_eq!(d.zombies(), 0);
    let left = d.procs().list(pb::ListRequest::default()).await.unwrap().into_inner().processes;
    assert!(left.iter().all(|p| p.state != pb::State::Running as i32), "processes left running: {left:?}");
}

/// One operation of the mix, chosen by `i`; every result is checked.
async fn soak_step(d: &Daemon, mcp: &Path, worker: u64, i: u64) {
    let mut procs = d.procs();
    let mut files = FilesClient::new(d.channel.clone()).max_decoding_message_size(64 << 20);
    let tag = format!("{worker}-{i}");
    match i % 7 {
        0 => {
            let req =
                pb::ExecRequest { spec: Some(spec(&format!("printf %s {tag}; exit {}", i % 4))), ..Default::default() };
            let r = procs.exec(req).await.unwrap().into_inner();
            assert_eq!((r.stdout.as_ref(), r.exit.unwrap().exit_code), (tag.as_bytes(), (i % 4) as i32));
        }
        1 => {
            // A large output and a reader that leaves partway through.
            let start = pb::StartRequest { spec: Some(spec("head -c 4000000 /dev/zero")), ..Default::default() };
            let p = procs.start(start).await.unwrap().into_inner();
            let attach = pb::AttachRequest { process: Some(by_id(&p.id)), lossy: true, ..Default::default() };
            let mut stream = procs.attach(attach).await.unwrap().into_inner();
            stream.next().await.unwrap().unwrap();
            drop(stream);
            let done =
                procs.wait(pb::WaitRequest { process: Some(by_id(&p.id)), ready: None }).await.unwrap().into_inner();
            assert_eq!(done.exit.unwrap().exit_code, 0);
            procs.remove(pb::RemoveRequest { process: Some(by_id(&p.id)), kill: false }).await.unwrap();
        }
        2 => {
            // A tree killed while it runs.
            let start = pb::StartRequest { spec: Some(spec("sleep 300 & sleep 300 & wait")), ..Default::default() };
            let p = procs.start(start).await.unwrap().into_inner();
            procs
                .signal(pb::SignalRequest { process: Some(by_id(&p.id)), signal: 9, leader_only: false })
                .await
                .unwrap();
            let done =
                procs.wait(pb::WaitRequest { process: Some(by_id(&p.id)), ready: None }).await.unwrap().into_inner();
            assert_eq!(done.exit.unwrap().exit_code, 137);
            procs.remove(pb::RemoveRequest { process: Some(by_id(&p.id)), kill: false }).await.unwrap();
        }
        3 => {
            // A Run stream dropped mid-run: the owner is gone, so is the process.
            let start = pb::StartRequest { spec: Some(spec("sleep 300")), ..Default::default() };
            let mut s =
                procs.run(pb::RunRequest { start: Some(start), ..Default::default() }).await.unwrap().into_inner();
            let Some(pb::process_event::Event::Started(p)) = s.next().await.unwrap().unwrap().event else {
                panic!("Run did not start with the process")
            };
            drop(s);
            let done =
                procs.wait(pb::WaitRequest { process: Some(by_id(&p.id)), ready: None }).await.unwrap().into_inner();
            assert_eq!(done.exit.unwrap().reason, pb::ExitReason::OwnerGone as i32);
            let _ = procs.remove(pb::RemoveRequest { process: Some(by_id(&p.id)), kill: false }).await;
        }
        4 => {
            // A file written, read back, listed and removed.
            let path = format!("soak/{worker}/{i}");
            let body: Vec<u8> = (0..(i % 64) * 4096 + 17).map(|n| (n * 31 + i) as u8).collect();
            let header = pb::WriteHeader { path: path.clone(), ..Default::default() };
            let chunks = [
                pb::WriteChunk { chunk: Some(pb::write_chunk::Chunk::Header(header)) },
                pb::WriteChunk { chunk: Some(pb::write_chunk::Chunk::Data(body.clone().into())) },
                pb::WriteChunk {
                    chunk: Some(pb::write_chunk::Chunk::Commit(pb::WriteCommit { size: Some(body.len() as u64) })),
                },
            ];
            files.write(futures::stream::iter(chunks)).await.unwrap();
            let read = pb::ReadRequest { path: path.clone(), offset: 0, length: 0 };
            let mut stream = files.read(read).await.unwrap().into_inner();
            let mut got = Vec::new();
            while let Some(c) = stream.next().await {
                if let Some(pb::file_chunk::Chunk::Data(b)) = c.unwrap().chunk {
                    got.extend_from_slice(&b);
                }
            }
            assert!(got == body, "{path} read back differently");
            let list = pb::ListDirRequest { path: format!("soak/{worker}"), depth: 1 };
            let names: Vec<String> =
                files.list(list).await.unwrap().into_inner().map(|f| f.unwrap().name).collect().await;
            assert!(names.iter().any(|n| n.ends_with(&i.to_string())), "{path} missing from its listing: {names:?}");
            files.remove(pb::RemovePathRequest { path, recursive: false }).await.unwrap();
        }
        5 => {
            // A watch that sees a change, then goes away.
            let dir = format!("soak/watch{worker}");
            let make = pb::MakeDirRequest { path: dir.clone(), parents: true, ..Default::default() };
            let _ = files.make_dir(make).await;
            let mut watch =
                files.watch(pb::WatchRequest { path: dir.clone(), ..Default::default() }).await.unwrap().into_inner();
            watch.next().await.unwrap().unwrap();
            let req = pb::ExecRequest { spec: Some(spec(&format!("touch {dir}/{i}"))), ..Default::default() };
            procs.exec(req).await.unwrap();
            let change = tokio::time::timeout(Duration::from_secs(10), watch.next()).await.expect("no watch event");
            assert!(matches!(change.unwrap().unwrap().event, Some(pb::watch_event::Event::Change(_))));
            drop(watch);
            files.remove(pb::RemovePathRequest { path: format!("{dir}/{i}"), recursive: false }).await.unwrap();
        }
        _ => {
            // The MCP tools: a short command, then a long output read in pages.
            let mcp = mcp.to_path_buf();
            tokio::task::spawn_blocking(move || {
                let r = mcp_tool(&mcp, "run", json!({ "command": format!("echo {tag}") }));
                assert_eq!(r["structuredContent"]["output"], format!("{tag}\n"), "{r}");
                let r = mcp_tool(&mcp, "run", json!({ "command": "seq 1 30000", "max_bytes": 16384 }));
                let s = &r["structuredContent"];
                let (id, mut text) = (s["id"].as_str().unwrap().to_string(), s["output"].as_str().unwrap().to_string());
                let mut next = s["next_offset"].as_u64().unwrap();
                while next < s["output_end"].as_u64().unwrap() {
                    let r = mcp_tool(&mcp, "read_output", json!({ "process": id, "offset": next, "max_bytes": 16384 }));
                    text += r["structuredContent"]["output"].as_str().unwrap();
                    next = r["structuredContent"]["next_offset"].as_u64().unwrap();
                }
                let want: String = (1..=30000).map(|n| format!("{n}\n")).collect();
                assert!(text == want, "paged MCP output differs from seq's");
            })
            .await
            .unwrap();
        }
    }
}

/// Calls an MCP tool over the Unix socket and returns its result.
fn mcp_tool(socket: &PathBuf, name: &str, arguments: Value) -> Value {
    let body = json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": { "name": name, "arguments": arguments } })
        .to_string();
    let req = format!(
        "POST /mcp HTTP/1.1\r\nHost: axed\r\nConnection: close\r\nContent-Type: application/json\r\n\
         Accept: application/json, text/event-stream\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
    let mut conn = UnixStream::connect(socket).unwrap();
    conn.write_all(req.as_bytes()).unwrap();
    let mut raw = String::new();
    conn.read_to_string(&mut raw).unwrap();
    let (_, body) = raw.split_once("\r\n\r\n").unwrap();
    let reply: Value = serde_json::from_str(body).unwrap();
    let result = reply["result"].clone();
    assert_eq!(result["isError"], false, "{result}");
    result
}
