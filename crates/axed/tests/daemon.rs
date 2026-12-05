//! Drives a real axed binary over its native API and the sandboxd adapter.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::disallowed_methods, reason = "test code")]

use std::net::TcpListener;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use axe_proto::axe::v1 as pb;
use axe_proto::axe::v1::files_client::FilesClient;
use axe_proto::axe::v1::processes_client::ProcessesClient;
use axe_proto::axe::v1::system_client::SystemClient;
use axe_proto::process::v1 as ppb;
use axe_proto::process::v1::process_service_client::ProcessServiceClient;
use futures::{FutureExt, StreamExt};
use hyper_util::rt::TokioIo;
use tonic::transport::{Channel, Endpoint};

struct Daemon {
    child: Child,
    channel: Channel,
    root: tempfile::TempDir,
    socket: PathBuf,
    grpc_addr: std::net::SocketAddr,
    rest_port: u16,
}

impl Drop for Daemon {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

async fn start(extra: &[&str]) -> Daemon {
    start_in(None, extra).await
}

/// A fresh cgroup for one daemon, so it owns its subtree as `--cgroups
/// required` demands. Dropped after the daemon: kills and removes whatever
/// is left.
struct TestCgroup(PathBuf);

impl TestCgroup {
    /// Beside this process's cgroup if its parent is writable, else under
    /// it. Only the former can get domain controllers such as memory: a
    /// cgroup with processes, like this one, cannot pass them to children.
    fn new() -> Option<Self> {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let own = std::fs::read_to_string("/proc/self/cgroup").ok()?;
        let own =
            Path::new("/sys/fs/cgroup").join(own.lines().find_map(|l| l.strip_prefix("0::"))?.trim_start_matches('/'));
        let name = format!("axetest-{}-{}", std::process::id(), NEXT.fetch_add(1, Ordering::Relaxed));
        let beside = own.parent().filter(|_| own != Path::new("/sys/fs/cgroup")).map(|p| p.join(&name));
        if let Some(dir) = beside.filter(|d| std::fs::create_dir(d).is_ok()) {
            return Some(TestCgroup(dir));
        }
        match std::fs::create_dir(own.join(&name)) {
            Ok(()) => Some(TestCgroup(own.join(name))),
            Err(e) => {
                eprintln!("skipping: no writable delegated cgroup v2 ({e})");
                None
            }
        }
    }

    /// Per-process cgroups the daemon has not removed.
    fn process_cgroups(&self) -> Vec<String> {
        std::fs::read_dir(&self.0)
            .unwrap()
            .flatten()
            .filter(|e| e.file_type().is_ok_and(|t| t.is_dir()))
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .filter(|n| n.starts_with('p'))
            .collect()
    }
}

impl Drop for TestCgroup {
    fn drop(&mut self) {
        fn remove(dir: &Path) {
            for e in std::fs::read_dir(dir).into_iter().flatten().flatten() {
                if e.file_type().is_ok_and(|t| t.is_dir()) {
                    remove(&e.path());
                }
            }
            let _ = std::fs::write(dir.join("cgroup.kill"), "1");
            for _ in 0..100 {
                if std::fs::remove_dir(dir).is_ok() {
                    return;
                }
                std::thread::sleep(Duration::from_millis(10));
            }
        }
        remove(&self.0);
    }
}

async fn start_in(cgroup: Option<&TestCgroup>, extra: &[&str]) -> Daemon {
    launch(cgroup, None, extra).await
}

/// The descriptor number axed finds its inherited gRPC socket at.
const GRPC_FD: i32 = 3;

/// Starts axed, optionally in `cgroup` and with descriptor limits `nofile`
/// (soft, hard).
async fn launch(cgroup: Option<&TestCgroup>, nofile: Option<(u64, u64)>, extra: &[&str]) -> Daemon {
    let root = tempfile::tempdir().unwrap();
    let socket = root.path().join("axed.sock");
    // The test binds the gRPC socket and hands it over (`fd://`), so
    // parallel tests can never race for a port and reach each other's daemon.
    let grpc = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = grpc.local_addr().unwrap();
    let grpc_fd = std::os::fd::AsRawFd::as_raw_fd(&grpc);
    let rest_port = TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    let mut cmd = std::process::Command::new(env!("CARGO_BIN_EXE_axed"));
    match cgroup {
        Some(cg) => {
            let procs = std::fs::OpenOptions::new().write(true).open(cg.0.join("cgroup.procs")).unwrap();
            cmd.arg("--cgroups=required");
            // SAFETY: a single write(2) on a descriptor opened before fork.
            unsafe {
                cmd.pre_exec(move || {
                    if libc::write(std::os::fd::AsRawFd::as_raw_fd(&procs), b"0".as_ptr().cast(), 1) < 0 {
                        return Err(std::io::Error::last_os_error());
                    }
                    Ok(())
                });
            }
        }
        None => {
            cmd.arg("--cgroups=off");
        }
    }
    // The socket stays close-on-exec in this process, which other tests
    // spawn from concurrently; only the child gets a copy that survives exec.
    // SAFETY: async-signal-safe calls in the forked child, after the cgroup
    // write above, which may use descriptor GRPC_FD.
    unsafe {
        cmd.pre_exec(move || {
            let ok = if grpc_fd == GRPC_FD {
                libc::fcntl(GRPC_FD, libc::F_SETFD, 0) == 0
            } else {
                libc::dup2(grpc_fd, GRPC_FD) == GRPC_FD
            };
            if !ok {
                return Err(std::io::Error::last_os_error());
            }
            if let Some((soft, hard)) = nofile
                && libc::setrlimit(libc::RLIMIT_NOFILE, &libc::rlimit { rlim_cur: soft, rlim_max: hard }) < 0
            {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
    }
    #[allow(clippy::zombie_processes, reason = "Daemon::drop waits")]
    let child = cmd
        .args(["--log-format", "text", "--listen-host", "127.0.0.1"])
        .arg(format!("--rest-port={rest_port}"))
        .arg(format!("--listen=fd://{GRPC_FD}"))
        .arg(format!("--listen=unix://{}?auth=none", socket.display()))
        .args(extra)
        .arg("--root-dir")
        .arg(root.path().join("ws"))
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    drop(grpc);
    let channel = Channel::from_shared(format!("http://{addr}")).unwrap().connect_lazy();
    // The inherited socket accepts connections before axed runs, so only
    // an answered call means the daemon is up, with every listener bound.
    // Unauthenticated means it answered too.
    for _ in 0..200 {
        match SystemClient::new(channel.clone()).health(pb::HealthRequest {}).await {
            Ok(_) => return Daemon { child, channel, root, socket, grpc_addr: addr, rest_port },
            Err(s) if s.code() == tonic::Code::Unauthenticated => {
                return Daemon { child, channel, root, socket, grpc_addr: addr, rest_port };
            }
            Err(_) => tokio::time::sleep(Duration::from_millis(20)).await,
        }
    }
    panic!("axed did not start");
}

fn spec(script: &str) -> pb::Spec {
    pb::Spec { command: vec!["sh".into(), "-c".into(), script.into()], ..Default::default() }
}

fn by_id(id: &str) -> pb::ProcessRef {
    pb::ProcessRef { r#ref: Some(pb::process_ref::Ref::Id(id.into())), ..Default::default() }
}

fn output(ev: &pb::ProcessEvent) -> Option<(u64, Vec<u8>)> {
    match &ev.event {
        Some(pb::process_event::Event::Output(o)) => Some((o.offset, o.data.to_vec())),
        _ => None,
    }
}

#[tokio::test]
async fn detached_process_survives_disconnect_and_replays_from_offset() {
    let d = start(&[]).await;
    let mut procs = ProcessesClient::new(d.channel.clone());
    let p = procs
        .start(pb::StartRequest {
            spec: Some(spec("echo first; sleep 0.5; echo second; exit 4")),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(p.id.len(), 32, "ids are opaque 128-bit handles");

    let mut first = procs
        .attach(pb::AttachRequest { process: Some(by_id(&p.id)), ..Default::default() })
        .await
        .unwrap()
        .into_inner();
    let mut seen = Vec::new();
    while let Some(ev) = first.next().await {
        if let Some((_, data)) = output(&ev.unwrap()) {
            seen.extend(data);
            break;
        }
    }
    assert_eq!(seen, b"first\n");
    drop(first);

    let mut again = procs
        .attach(pb::AttachRequest { process: Some(by_id(&p.id)), from_offset: Some(6), ..Default::default() })
        .await
        .unwrap()
        .into_inner();
    let (mut rest, mut exit) = (Vec::new(), None);
    while let Some(ev) = again.next().await {
        let ev = ev.unwrap();
        if let Some((offset, data)) = output(&ev) {
            assert!(offset >= 6);
            rest.extend(data);
        }
        if let Some(pb::process_event::Event::Exited(p)) = ev.event {
            exit = p.exit;
        }
    }
    assert_eq!(rest, b"second\n");
    assert_eq!(exit.unwrap().exit_code, 4);

    procs.remove(pb::RemoveRequest { process: Some(by_id(&p.id)), kill: false }).await.unwrap();
    assert_eq!(
        procs.get(pb::GetRequest { process: Some(by_id(&p.id)) }).await.unwrap_err().code(),
        tonic::Code::NotFound
    );
}

#[tokio::test]
async fn run_without_detach_kills_the_tree_when_the_stream_ends() {
    let d = start(&[]).await;
    let mut procs = ProcessesClient::new(d.channel.clone());
    let run = pb::RunRequest {
        start: Some(pb::StartRequest { spec: Some(spec("sleep 60 & echo $!; wait")), ..Default::default() }),
        ..Default::default()
    };
    let mut stream = procs.run(run).await.unwrap().into_inner();
    let mut line = Vec::new();
    while let Some(ev) = stream.next().await {
        if let Some((_, data)) = output(&ev.unwrap()) {
            line.extend(data);
            if line.ends_with(b"\n") {
                break;
            }
        }
    }
    drop(stream);
    assert_process_gone(String::from_utf8_lossy(&line).trim().parse().unwrap()).await;
}

#[tokio::test]
async fn sandboxd_start_disconnect_kills_the_process_tree() {
    let d = start(&[]).await;
    let mut process = ProcessServiceClient::new(d.channel.clone());
    let req = ppb::StartRequest {
        config: Some(ppb::ProcessConfig {
            command: vec!["sh".into(), "-c".into(), "sleep 60 & echo $!; wait".into()],
            ..Default::default()
        }),
        pty: None,
    };
    let mut stream = process.start(req).await.unwrap().into_inner();
    let mut line = Vec::new();
    while let Some(ev) = stream.next().await {
        if let Some(ppb::start_response::Event::Stdout(b)) = ev.unwrap().event {
            line.extend_from_slice(&b);
            if line.ends_with(b"\n") {
                break;
            }
        }
    }
    drop(stream);
    assert_process_gone(String::from_utf8_lossy(&line).trim().parse().unwrap()).await;
}

/// Starts `script` over the sandboxd API and returns its integer id and
/// event stream.
async fn sandboxd_start(
    process: &mut ProcessServiceClient<Channel>,
    script: &str,
) -> (i32, tonic::Streaming<ppb::StartResponse>) {
    let config = ppb::ProcessConfig { command: vec!["sh".into(), "-c".into(), script.into()], ..Default::default() };
    let mut stream = process.start(ppb::StartRequest { config: Some(config), pty: None }).await.unwrap().into_inner();
    match stream.next().await.unwrap().unwrap().event {
        Some(ppb::start_response::Event::Init(i)) => (i.process_id, stream),
        e => panic!("expected init, got {e:?}"),
    }
}

#[tokio::test]
async fn sandboxd_numbers_its_own_processes_and_finds_them_by_number() {
    let d = start(&[]).await;
    let mut process = ProcessServiceClient::new(d.channel.clone());
    let mut procs = ProcessesClient::new(d.channel.clone());
    let (first, mut first_events) = sandboxd_start(&mut process, "read line; echo got $line").await;
    // Native processes and unary executions take no numbers.
    procs.start(pb::StartRequest { spec: Some(spec("sleep 30")), ..Default::default() }).await.unwrap();
    let exec =
        ppb::ExecuteRequest { config: Some(ppb::ProcessConfig { command: vec!["true".into()], ..Default::default() }) };
    process.execute(exec).await.unwrap();
    let (second, _second_events) = sandboxd_start(&mut process, "sleep 30").await;
    assert!(first > 0);
    assert_eq!(second, first + 1);

    let input = ppb::WriteStdinRequest {
        process_id: first,
        payload: Some(ppb::write_stdin_request::Payload::Input(b"hello\n".to_vec().into())),
    };
    process.write_stdin(input).await.unwrap();
    let mut out = Vec::new();
    let mut code = None;
    while let Some(ev) = first_events.next().await {
        match ev.unwrap().event {
            Some(ppb::start_response::Event::Stdout(b)) => out.extend_from_slice(&b),
            Some(ppb::start_response::Event::Exit(e)) => code = Some(e.exit_code),
            _ => {}
        }
    }
    assert_eq!(out, b"got hello\n");
    assert_eq!(code, Some(0));

    let signal = |id| ppb::SendSignalRequest { process_id: id, signal: ppb::Signal::Sigterm as i32 };
    process.send_signal(signal(second)).await.unwrap();
    for unknown in [second + 1, -1, 0] {
        let err = process.send_signal(signal(unknown)).await.unwrap_err();
        assert_eq!(err.code(), tonic::Code::NotFound, "{unknown}: {err:?}");
    }
    let resize = ppb::ResizeTtyRequest { process_id: second + 1, cols: 80, rows: 24 };
    assert_eq!(process.resize_tty(resize).await.unwrap_err().code(), tonic::Code::NotFound);
    settle_async("a finished sandboxd process is forgotten", || {
        let mut process = process.clone();
        async move { process.send_signal(signal(first)).await.is_err_and(|e| e.code() == tonic::Code::NotFound) }
    })
    .await;
}

#[tokio::test]
async fn sandboxd_working_directories_are_taken_relative_to_the_root() {
    let d = start(&[]).await;
    std::fs::create_dir_all(d.root.path().join("ws/etc")).unwrap();
    let mut process = ProcessServiceClient::new(d.channel.clone());
    let config = ppb::ProcessConfig { command: vec!["pwd".into()], cwd: Some("/etc".into()), ..Default::default() };
    let r = process.execute(ppb::ExecuteRequest { config: Some(config) }).await.unwrap().into_inner();
    let ws = std::fs::canonicalize(d.root.path().join("ws/etc")).unwrap();
    assert_eq!(String::from_utf8_lossy(&r.stdout).trim(), ws.display().to_string());
}

async fn settle_async<F: std::future::Future<Output = bool>>(what: &str, mut done: impl FnMut() -> F) {
    for _ in 0..200 {
        if done().await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("{what}");
}

async fn settle(what: &str, mut done: impl FnMut() -> bool) {
    for _ in 0..200 {
        if done() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("{what}");
}

#[tokio::test]
async fn spawns_stay_fast_once_finished_records_are_evicted() {
    let Some(cg) = TestCgroup::new() else { return };
    let d = start_in(Some(&cg), &["--max-finished", "2"]).await;
    let mut procs = ProcessesClient::new(d.channel.clone());
    let started = Instant::now();
    for _ in 0..10 {
        let p = procs
            .start(pb::StartRequest { spec: Some(spec("true")), ..Default::default() })
            .await
            .unwrap()
            .into_inner();
        procs.wait(pb::WaitRequest { process: Some(by_id(&p.id)), ready: None }).await.unwrap();
    }
    procs.list(pb::ListRequest::default()).await.unwrap();
    let took = started.elapsed();
    // Generous for a loaded machine, but far below the seconds each spawn
    // took when it waited on evicting a finished record.
    assert!(took < Duration::from_secs(5), "10 spawns past max_finished took {took:?}");
    settle("evicted records left cgroups behind", || cg.process_cgroups().len() <= 2).await;
}

#[tokio::test]
async fn failed_launches_leave_no_cgroup_behind() {
    let Some(cg) = TestCgroup::new() else { return };
    let d = start_in(Some(&cg), &[]).await;
    let mut procs = ProcessesClient::new(d.channel.clone());
    for _ in 0..20 {
        let spec = pb::Spec { command: vec!["/nonexistent".into()], ..Default::default() };
        let err = procs.start(pb::StartRequest { spec: Some(spec), ..Default::default() }).await.unwrap_err();
        assert_eq!(err.code(), tonic::Code::NotFound);
    }
    settle("failed launches left cgroups behind", || cg.process_cgroups().is_empty()).await;
}

#[tokio::test]
async fn native_working_directories_outside_the_root_are_refused() {
    let d = start(&[]).await;
    std::fs::create_dir_all(d.root.path().join("ws/etc")).unwrap();
    let mut procs = ProcessesClient::new(d.channel.clone());
    let spec = pb::Spec { cwd: "/etc".into(), ..spec("pwd") };
    let err = procs.start(pb::StartRequest { spec: Some(spec), ..Default::default() }).await.unwrap_err();
    assert_eq!(err.code(), tonic::Code::PermissionDenied, "{err:?}");
}

/// Only a working directory that is not a directory is reported as such;
/// other resolution failures keep their own message.
#[tokio::test]
async fn working_directory_errors_say_what_went_wrong() {
    let d = start(&[]).await;
    let ws = d.root.path().join("ws");
    std::fs::write(ws.join("file"), b"").unwrap();
    std::os::unix::fs::symlink("loop", ws.join("loop")).unwrap();
    let mut procs = ProcessesClient::new(d.channel.clone());
    let mut start = async |cwd: &str| {
        let spec = pb::Spec { cwd: cwd.into(), ..spec("pwd") };
        procs.start(pb::StartRequest { spec: Some(spec), ..Default::default() }).await.unwrap_err()
    };
    let file = start("file").await;
    assert_eq!(file.code(), tonic::Code::InvalidArgument, "{file:?}");
    assert_eq!(file.message(), "cwd is not a directory: file");
    let looped = start("loop").await;
    assert_eq!(looped.code(), tonic::Code::InvalidArgument, "{looped:?}");
    assert!(looped.message().contains("symbolic links"), "{looped:?}");
}

async fn exec_with_escaped_child_leaves_nothing(cgroup: Option<&TestCgroup>) {
    let d = start_in(cgroup, &[]).await;
    let mut procs = ProcessesClient::new(d.channel.clone());
    let mut pids = Vec::new();
    for _ in 0..5 {
        let r = procs
            .exec(pb::ExecRequest {
                spec: Some(spec("sleep 1000 >/dev/null 2>&1 & echo $!; exit 0")),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner();
        pids.push(String::from_utf8_lossy(&r.stdout).trim().parse::<i32>().unwrap());
    }
    for pid in pids {
        assert_process_gone(pid).await;
    }
    if let Some(cg) = cgroup {
        settle("an exec left its cgroup behind", || cg.process_cgroups().is_empty()).await;
    }
}

#[tokio::test]
async fn exec_kills_children_that_outlive_the_leader() {
    exec_with_escaped_child_leaves_nothing(None).await;
}

#[tokio::test]
async fn exec_kills_children_that_outlive_the_leader_in_a_cgroup() {
    let Some(cg) = TestCgroup::new() else { return };
    exec_with_escaped_child_leaves_nothing(Some(&cg)).await;
}

fn sandboxd_config(script: &str) -> Option<ppb::ProcessConfig> {
    Some(ppb::ProcessConfig { command: vec!["sh".into(), "-c".into(), script.into()], ..Default::default() })
}

fn pid_in(stdout: &[u8]) -> i32 {
    String::from_utf8_lossy(stdout).trim().parse().unwrap()
}

/// As in sandboxd, background jobs outlive an Agent Sandbox command that
/// exits on its own, but die with it on a timeout. A cgroup stays only
/// until its jobs exit, and the daemon's shutdown kills them.
async fn sandboxd_background_jobs_outlive_the_command(cgroup: Option<&TestCgroup>) {
    let mut d = start_in(cgroup, &[]).await;
    let mut process = ProcessServiceClient::new(d.channel.clone());
    let late = "(sleep 0.3; echo late) & echo early";
    let r = process.execute(ppb::ExecuteRequest { config: sandboxd_config(late) }).await.unwrap().into_inner();
    assert_eq!(&r.stdout[..], b"early\nlate\n", "output a job writes after the exit is still collected");
    let job = "sleep 1000 >/dev/null 2>&1 & echo $!";
    let r = process.execute(ppb::ExecuteRequest { config: sandboxd_config(job) }).await.unwrap().into_inner();
    let from_execute = pid_in(&r.stdout);
    let (_, mut stream) = sandboxd_start(&mut process, job).await;
    let mut out = Vec::new();
    while let Some(ev) = stream.next().await {
        if let Some(ppb::start_response::Event::Stdout(b)) = ev.unwrap().event {
            out.extend_from_slice(&b);
        }
    }
    let from_start = pid_in(&out);
    let mut timed =
        ppb::ExecuteWithLimitsRequest { config: sandboxd_config(&format!("{job}; wait")), ..Default::default() };
    timed.time_limit = Some(prost_types::Duration { seconds: 0, nanos: 300_000_000 });
    let r = process.execute_with_limits(timed).await.unwrap().into_inner();
    assert_eq!(r.termination_reason, ppb::ExecuteTerminationReason::TimeLimitExceeded as i32);
    assert_process_gone(pid_in(&r.stdout)).await;

    tokio::time::sleep(Duration::from_millis(300)).await;
    for pid in [from_execute, from_start] {
        let alive = std::fs::read_to_string(format!("/proc/{pid}/stat")).is_ok_and(|s| !s.contains(") Z "));
        assert!(alive, "job {pid} died with its command");
    }
    // SAFETY: kill(2) on a pid the daemon has not reaped yet.
    unsafe { libc::kill(from_execute, libc::SIGKILL) };
    assert_process_gone(from_execute).await;
    let Some(cg) = cgroup else {
        // SAFETY: as above.
        unsafe { libc::kill(from_start, libc::SIGKILL) };
        return;
    };
    settle("emptied cgroups were not removed", || cg.process_cgroups().len() == 1).await;
    // SAFETY: kill(2) on the daemon this test started.
    unsafe { libc::kill(d.child.id() as i32, libc::SIGTERM) };
    d.child.wait().unwrap();
    assert_process_gone(from_start).await;
}

#[tokio::test]
async fn sandboxd_background_jobs_outlive_the_command_without_a_cgroup() {
    sandboxd_background_jobs_outlive_the_command(None).await;
}

#[tokio::test]
async fn sandboxd_background_jobs_outlive_the_command_in_a_cgroup() {
    let Some(cg) = TestCgroup::new() else { return };
    sandboxd_background_jobs_outlive_the_command(Some(&cg)).await;
}

#[tokio::test]
async fn execute_output_is_capped_by_the_daemon_whatever_the_client_asks() {
    let d = start(&["--capture-budget", "4MiB"]).await;
    let mut process = ProcessServiceClient::new(d.channel.clone()).max_decoding_message_size(usize::MAX);
    let r = process
        .execute_with_limits(ppb::ExecuteWithLimitsRequest {
            config: Some(ppb::ProcessConfig {
                command: vec!["head".into(), "-c".into(), "16777216".into(), "/dev/zero".into()],
                ..Default::default()
            }),
            stdout_limit_bytes: Some(1 << 40),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert!(r.stdout_truncated);
    assert!(r.stdout.len() <= 4 << 20, "kept {} bytes", r.stdout.len());
}

async fn assert_process_gone(pid: i32) {
    for _ in 0..100 {
        let alive = std::fs::read_to_string(format!("/proc/{pid}/stat")).is_ok_and(|s| !s.contains(") Z "));
        if !alive {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("process {pid} survived its owner");
}

#[tokio::test]
async fn lossy_attach_reports_dropped_output() {
    let d = start(&[]).await;
    let mut procs = ProcessesClient::new(d.channel.clone());
    let p = procs
        .start(pb::StartRequest {
            spec: Some(spec("head -c 300000 /dev/zero")),
            retain_bytes: 65536,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    procs.wait(pb::WaitRequest { process: Some(by_id(&p.id)), ready: None }).await.unwrap();

    let mut stream = procs
        .attach(pb::AttachRequest {
            process: Some(by_id(&p.id)),
            from_offset: Some(0),
            lossy: true,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    let (mut gap, mut bytes) = (None, 0);
    while let Some(ev) = stream.next().await {
        match ev.unwrap().event {
            Some(pb::process_event::Event::Gap(g)) => gap = Some((g.from_offset, g.to_offset)),
            Some(pb::process_event::Event::Output(o)) => bytes += o.data.len(),
            _ => {}
        }
    }
    assert_eq!(gap, Some((0, 300000 - 65536)));
    assert_eq!(bytes, 65536);
}

fn header(path: &str) -> pb::WriteChunk {
    pb::WriteChunk {
        chunk: Some(pb::write_chunk::Chunk::Header(pb::WriteHeader { path: path.into(), ..Default::default() })),
    }
}

fn data(b: &[u8]) -> pb::WriteChunk {
    pb::WriteChunk { chunk: Some(pb::write_chunk::Chunk::Data(b.to_vec().into())) }
}

#[tokio::test]
async fn streamed_writes_commit_atomically_and_reads_honour_offsets() {
    let d = start(&[]).await;
    let mut files = FilesClient::new(d.channel.clone());
    let commit = pb::WriteChunk { chunk: Some(pb::write_chunk::Chunk::Commit(pb::WriteCommit { size: Some(11) })) };
    let chunks = vec![header("dir/f.txt"), data(b"hello "), data(b"world"), commit];
    let info = files.write(futures::stream::iter(chunks)).await.unwrap().into_inner();
    assert_eq!(info.size, 11);

    let mut read =
        files.read(pb::ReadRequest { path: "dir/f.txt".into(), offset: 6, length: 0 }).await.unwrap().into_inner();
    let mut body = Vec::new();
    while let Some(c) = read.next().await {
        if let Some(pb::file_chunk::Chunk::Data(d)) = c.unwrap().chunk {
            body.extend_from_slice(&d);
        }
    }
    assert_eq!(body, b"world");

    // A client that vanishes mid-upload must leave nothing at the path. The
    // daemon holds descriptors into the directory exactly while it writes.
    let dir = d.root.path().join("ws/dir");
    let pid = d.child.id();
    let writing = || {
        std::fs::read_dir(format!("/proc/{pid}/fd"))
            .unwrap()
            .flatten()
            .filter_map(|e| std::fs::read_link(e.path()).ok())
            .any(|target| target.starts_with(&dir))
    };
    let (tx, rx) = tokio::sync::mpsc::channel(4);
    tx.send(header("dir/partial")).await.unwrap();
    tx.send(data(b"half")).await.unwrap();
    let upload = tokio::spawn({
        let mut files = files.clone();
        async move { files.write(tokio_stream::wrappers::ReceiverStream::new(rx)).await }
    });
    settle("the upload never started", writing).await;
    upload.abort();
    let _ = upload.await;
    drop(tx);
    settle("the abandoned upload was never closed", || !writing()).await;
    let left: Vec<_> = std::fs::read_dir(&dir).unwrap().flatten().map(|e| e.file_name()).collect();
    assert_eq!(left, ["f.txt"], "an aborted upload left something behind");
}

#[tokio::test]
async fn streamed_writes_without_a_valid_commit_fail_and_only_appends_keep_bytes() {
    let d = start(&[]).await;
    let mut files = FilesClient::new(d.channel.clone());
    let commit = |size| pb::WriteChunk { chunk: Some(pb::write_chunk::Chunk::Commit(pb::WriteCommit { size })) };
    let append = |path: &str| {
        let mut h = header(path);
        if let Some(pb::write_chunk::Chunk::Header(h)) = &mut h.chunk {
            h.write_mode = pb::WriteMode::Append as i32;
        }
        h
    };
    let cases = [
        (vec![header("none"), data(b"abc")], tonic::Code::Aborted, "nothing was written"),
        (
            vec![header("size"), data(b"abc"), commit(Some(4))],
            tonic::Code::FailedPrecondition,
            "commit expected 4 bytes but 3 arrived",
        ),
        (
            vec![header("late"), commit(None), data(b"abc")],
            tonic::Code::InvalidArgument,
            "expected data chunks followed by one commit",
        ),
        (vec![append("app"), data(b"abc")], tonic::Code::Aborted, "appended bytes stay in the file"),
    ];
    for (chunks, code, message) in cases {
        let err = files.write(futures::stream::iter(chunks)).await.unwrap_err();
        assert_eq!(err.code(), code, "{err:?}");
        assert!(err.message().contains(message), "{err:?}");
    }
    let ws = d.root.path().join("ws");
    for path in ["none", "size", "late"] {
        assert!(!ws.join(path).exists(), "{path} was written without a valid commit");
    }
    assert_eq!(std::fs::read(ws.join("app")).unwrap(), b"abc");
}

#[tokio::test]
async fn directory_archives_stream_whole_or_end_in_an_error() {
    let d = start(&[]).await;
    let files = FilesClient::new(d.channel.clone());
    let ws = d.root.path().join("ws");
    let big: Vec<u8> = (0..600_000u32).map(|i| i as u8).collect();
    std::fs::create_dir_all(ws.join("tree/sub")).unwrap();
    std::fs::write(ws.join("tree/sub/big"), &big).unwrap();
    let download = || {
        let mut files = files.clone();
        async move {
            let mut stream =
                files.read_archive(pb::ReadArchiveRequest { path: "tree".into() }).await.unwrap().into_inner();
            let mut bytes = Vec::new();
            loop {
                match stream.next().await {
                    Some(Ok(c)) => bytes.extend_from_slice(&c.data),
                    Some(Err(e)) => return (bytes, Err(e)),
                    None => return (bytes, Ok(())),
                }
            }
        }
    };

    let (archive, end) = download().await;
    end.unwrap();
    let mut entries = Vec::new();
    for e in tar::Archive::new(&archive[..]).entries().unwrap() {
        let mut e = e.unwrap();
        let mut data = Vec::new();
        std::io::Read::read_to_end(&mut e, &mut data).unwrap();
        entries.push((e.path().unwrap().to_string_lossy().into_owned(), data));
    }
    assert_eq!(entries, [("sub".to_string(), Vec::new()), ("sub/big".to_string(), big)]);

    let deep = format!("tree/{}", vec!["z".repeat(250); 17].join("/"));
    files.clone().make_dir(pb::MakeDirRequest { path: deep, mode: 0, parents: true }).await.unwrap();
    let (partial, end) = download().await;
    assert!(!partial.is_empty(), "entries before the failure were sent");
    let err = end.unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument, "{err:?}");
}

/// More stalled downloads than axed has blocking threads must not hold up
/// other file operations.
#[tokio::test]
async fn stalled_archive_downloads_hold_no_threads() {
    let d = start(&[]).await;
    let ws = d.root.path().join("ws");
    std::fs::create_dir_all(ws.join("tree")).unwrap();
    std::fs::write(ws.join("tree/big"), vec![7u8; 8 << 20]).unwrap();
    // A connection of its own for each call: unread data on a shared one
    // would use up its flow-control window and stall every call on it.
    let connect =
        || async { Endpoint::from_shared(format!("http://{}", d.grpc_addr)).unwrap().connect().await.unwrap() };
    let stalled = async {
        let mut streams = Vec::new();
        for _ in 0..80 {
            let mut files = FilesClient::new(connect().await);
            let mut s = files.read_archive(pb::ReadArchiveRequest { path: "tree".into() }).await.unwrap().into_inner();
            s.next().await.unwrap().unwrap();
            streams.push(s);
        }
        let info = FilesClient::new(connect().await).stat(pb::StatRequest { path: "tree/big".into() }).await;
        (streams, info.unwrap().into_inner())
    };
    let (_streams, info) = tokio::time::timeout(Duration::from_secs(20), stalled)
        .await
        .expect("stalled downloads held up file operations");
    assert_eq!(info.size, 8 << 20);
}

#[tokio::test]
async fn each_listener_applies_its_own_auth() {
    let token = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(token.path(), "s3cret").unwrap();
    let d = start(&["--auth-token-file", token.path().to_str().unwrap()]).await;

    let tcp = SystemClient::new(d.channel.clone()).info(pb::InfoRequest {}).await;
    assert_eq!(tcp.unwrap_err().code(), tonic::Code::Unauthenticated);

    let path = d.socket.clone();
    let unix = Endpoint::from_static("http://axed")
        .connect_with_connector(tower::service_fn(move |_| {
            let path = path.clone();
            async move { tokio::net::UnixStream::connect(path).await.map(TokioIo::new) }
        }))
        .await
        .unwrap();
    let info = SystemClient::new(unix).info(pb::InfoRequest {}).await.expect("the unix listener has auth=none");
    assert_eq!(info.into_inner().instance_id.len(), 32);
}

/// Serves over vsock, but an `auth=none` listener trusts only the host: a
/// connection from inside the guest, over the loopback CID, is refused.
#[tokio::test]
async fn serves_over_vsock_and_trusts_only_the_host_without_auth() {
    // SAFETY: probing for AF_VSOCK support; the fd is closed right away.
    let probe = unsafe { libc::socket(libc::AF_VSOCK, libc::SOCK_STREAM, 0) };
    if probe < 0 {
        eprintln!("skipping: no AF_VSOCK in this kernel");
        return;
    }
    unsafe { libc::close(probe) };
    let port = 20000 + 2 * (std::process::id() % 5000);
    let open = port + 1;
    let _d = start(&[&format!("--listen=vsock://any:{port}"), &format!("--listen=vsock://any:{open}?auth=none")]).await;
    let health = async |port: u32| -> Result<bool, String> {
        let channel = Endpoint::from_static("http://axed")
            .connect_with_connector(tower::service_fn(move |_| async move { vsock_connect(1, port).map(TokioIo::new) }))
            .await
            .map_err(|e| e.to_string())?;
        let health = SystemClient::new(channel).health(pb::HealthRequest {}).await.map_err(|e| e.to_string())?;
        Ok(health.into_inner().ready)
    };
    assert_eq!(health(port).await, Ok(true));
    health(open).await.expect_err("a local peer reached an auth=none vsock listener");

    // Refusing local peers must not slow the listener down for the host.
    use tokio::io::AsyncReadExt;
    let started = Instant::now();
    let refused = (0..40).map(|_| async move {
        let mut conn = vsock_connect(1, open).unwrap();
        let _ = conn.read(&mut [0; 1]).await;
    });
    futures::future::join_all(refused).await;
    let took = started.elapsed();
    assert!(took < Duration::from_secs(1), "40 local peers took {took:?} to refuse");
}

fn vsock_connect(cid: u32, port: u32) -> std::io::Result<tokio::net::UnixStream> {
    use std::os::fd::FromRawFd;
    // SAFETY: plain socket syscalls on a descriptor owned immediately.
    unsafe {
        let fd = libc::socket(libc::AF_VSOCK, libc::SOCK_STREAM | libc::SOCK_CLOEXEC, 0);
        if fd < 0 {
            return Err(std::io::Error::last_os_error());
        }
        let std = std::os::unix::net::UnixStream::from_raw_fd(fd);
        let mut addr: libc::sockaddr_vm = std::mem::zeroed();
        addr.svm_family = libc::AF_VSOCK as libc::sa_family_t;
        addr.svm_cid = cid;
        addr.svm_port = port;
        if libc::connect(fd, (&raw const addr).cast(), std::mem::size_of::<libc::sockaddr_vm>() as u32) < 0 {
            return Err(std::io::Error::last_os_error());
        }
        std.set_nonblocking(true)?;
        tokio::net::UnixStream::from_std(std)
    }
}

/// Downloads go out with sendfile behind placeholder body chunks of up to
/// 1 MiB; every response on a reused connection, pipelined, must still carry
/// the file's own bytes, whatever the size against that chunk.
#[tokio::test]
async fn file_downloads_on_one_connection_carry_the_file_bytes() {
    use std::io::{BufRead, BufReader, Read, Write};
    const CHUNK: usize = 1 << 20;
    let d = start(&[]).await;
    let ws = d.root.path().join("ws");
    let pattern =
        |n: usize| -> Vec<u8> { (0..n as u32).map(|i| (i.wrapping_mul(2_654_435_761) >> 13) as u8).collect() };
    let sizes = [0, 1, CHUNK - 1, CHUNK, CHUNK + 1, 3 * CHUNK + 3];
    for n in sizes {
        std::fs::write(ws.join(n.to_string()), pattern(n)).unwrap();
    }
    // (method, file, range header, expected body)
    let mut wants: Vec<(&str, usize, String, Vec<u8>)> = Vec::new();
    for n in sizes {
        wants.push(("HEAD", n, String::new(), Vec::new()));
        wants.push(("GET", n, String::new(), pattern(n)));
    }
    let big = 3 * CHUNK + 3;
    wants.push((
        "GET",
        big,
        format!("bytes={}-{}", CHUNK - 1, 2 * CHUNK),
        pattern(big)[CHUNK - 1..=2 * CHUNK].to_vec(),
    ));
    wants.push(("GET", big, "bytes=-1".into(), pattern(big)[big - 1..].to_vec()));
    let port = d.rest_port;

    let reqs: String = wants
        .iter()
        .map(|(method, n, range, _)| {
            let range = if range.is_empty() { String::new() } else { format!("Range: {range}\r\n") };
            format!("{method} /v1/files/{n} HTTP/1.1\r\nHost: axed\r\n{range}\r\n")
        })
        .collect();
    let heads: Vec<bool> = wants.iter().map(|w| w.0 == "HEAD").collect();
    let got = tokio::task::spawn_blocking(move || {
        let mut tcp = std::net::TcpStream::connect(("127.0.0.1", port)).unwrap();
        tcp.write_all(reqs.as_bytes()).unwrap();
        let mut r = BufReader::new(tcp);
        let mut bodies = Vec::new();
        for head_only in heads {
            let mut len = 0;
            loop {
                let mut line = String::new();
                r.read_line(&mut line).unwrap();
                if line == "\r\n" {
                    break;
                }
                if let Some(v) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                    len = v.trim().parse::<usize>().unwrap();
                }
            }
            let mut body = vec![0; if head_only { 0 } else { len }];
            r.read_exact(&mut body).unwrap();
            bodies.push(body);
        }
        bodies
    })
    .await
    .unwrap();
    for ((method, n, range, want), got) in wants.iter().zip(got) {
        assert!(got == *want, "{method} of {n} bytes {range}: {} bytes differ from the file", got.len());
    }
}

/// The test hands axed its gRPC socket as `fd://`; a supervised process
/// must not inherit it, or it could accept axed's clients.
#[tokio::test]
async fn supervised_processes_inherit_only_stdio() {
    let d = start(&[]).await;
    let out = ProcessesClient::new(d.channel.clone())
        .exec(pb::ExecRequest { spec: Some(spec("ls /proc/$$/fd")), ..Default::default() })
        .await
        .unwrap()
        .into_inner();
    let fds: Vec<String> = String::from_utf8(out.stdout.to_vec()).unwrap().split_whitespace().map(Into::into).collect();
    assert_eq!(fds, ["0", "1", "2"], "the shell sees descriptors beyond stdio");
}

#[tokio::test]
async fn idle_rest_connections_are_closed() {
    use std::io::Read;
    let d = start(&["--http-idle-timeout", "1s"]).await;
    let port = d.rest_port;
    let read = tokio::task::spawn_blocking(move || {
        let mut tcp = std::net::TcpStream::connect(("127.0.0.1", port)).unwrap();
        tcp.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
        let started = std::time::Instant::now();
        let n = tcp.read(&mut [0; 16]);
        (n.map_err(|e| e.kind()), started.elapsed())
    })
    .await
    .unwrap();
    assert_eq!(read.0, Ok(0), "axed should close the idle connection");
    assert!(read.1 < Duration::from_secs(5), "closed after {:?}", read.1);
}

/// sandboxd's flags in Go's syntax, including an idle timeout of 0, which
/// means no limit.
#[tokio::test]
async fn sandboxd_command_lines_start_axed() {
    use std::io::{Read, Write};
    let d =
        start(&["-http-idle-timeout=0", "-shutdown-timeout=1.5s", "-zap-devel", "-zap-time-encoding=iso8601"]).await;
    let port = d.rest_port;
    let reply = tokio::task::spawn_blocking(move || {
        let mut tcp = std::net::TcpStream::connect(("127.0.0.1", port)).unwrap();
        std::thread::sleep(Duration::from_millis(300));
        tcp.write_all(b"GET /v1/health HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n").unwrap();
        let mut reply = String::new();
        tcp.read_to_string(&mut reply).unwrap();
        reply
    })
    .await
    .unwrap();
    assert!(reply.starts_with("HTTP/1.1 200"), "{reply}");
}

#[tokio::test]
async fn native_watches_share_the_daemon_watch_limit() {
    let d = start(&[]).await;
    let mut files = FilesClient::new(d.channel.clone());
    let mut open = Vec::new();
    let refused = loop {
        let watch = files.watch(pb::WatchRequest { path: ".".into(), ..Default::default() }).await;
        match watch {
            Ok(stream) => open.push(stream.into_inner()),
            Err(status) => break status,
        }
        assert!(open.len() <= 1000, "watches are not limited");
    };
    assert_eq!(refused.code(), tonic::Code::ResourceExhausted);
    assert_eq!(open.len(), 64);
    // The slot is taken before the watch is set up, so a full table refuses
    // even a path that does not exist.
    let missing = files.watch(pb::WatchRequest { path: "missing".into(), ..Default::default() }).await.unwrap_err();
    assert_eq!(missing.code(), tonic::Code::ResourceExhausted, "{missing:?}");
}

/// The idle timeout is for connections waiting on a client, not for
/// requests the daemon is still working on. The tree grows until copying it
/// outlasts the timeout, however fast the machine.
#[tokio::test]
async fn rest_requests_slower_than_the_idle_timeout_still_get_answers() {
    const IDLE: Duration = Duration::from_millis(200);
    let d = start(&["--http-idle-timeout", "200ms"]).await;
    let src = d.root.path().join("ws/src");
    std::fs::create_dir_all(&src).unwrap();
    let mut files = 0;
    for round in 0..6 {
        let more = 1000 << round;
        for i in files..files + more {
            std::fs::write(src.join(i.to_string()), b"x").unwrap();
        }
        files += more;
        let started = Instant::now();
        let reply =
            http(d.rest_port, &format!("POST /v1/files/src:copy?destination=dst{round} HTTP/1.1\r\n\r\n")).await;
        let took = started.elapsed();
        assert!(reply.starts_with("HTTP/1.1 204"), "copy of {files} files answered after {took:?}: {reply}");
        if took > IDLE {
            return;
        }
    }
    panic!("no copy outlasted the idle timeout");
}

/// Sends one HTTP/1.1 request to the REST port (adding Host, Content-Length
/// and Connection: close to its head) and returns the whole response.
async fn http(port: u16, head: &str) -> String {
    use std::io::{Read, Write};
    let req = head.replacen("\r\n", "\r\nHost: axed\r\nContent-Length: 0\r\nConnection: close\r\n", 1);
    tokio::task::spawn_blocking(move || {
        let mut tcp = std::net::TcpStream::connect(("127.0.0.1", port)).unwrap();
        tcp.write_all(req.as_bytes()).unwrap();
        let mut reply = String::new();
        tcp.read_to_string(&mut reply).unwrap();
        reply
    })
    .await
    .unwrap()
}

fn token_file() -> tempfile::NamedTempFile {
    let token = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(token.path(), "s3cret").unwrap();
    token
}

#[tokio::test]
async fn rest_requires_the_token_except_for_health() {
    let token = token_file();
    let d = start(&["--auth-token-file", token.path().to_str().unwrap()]).await;
    let port = d.rest_port;

    let denied = http(port, "GET /v1/metadata HTTP/1.1\r\n\r\n").await;
    assert!(denied.starts_with("HTTP/1.1 401"), "{denied}");
    assert!(denied.to_ascii_lowercase().contains("www-authenticate: bearer"), "{denied}");
    let wrong = http(port, "GET /v1/metadata HTTP/1.1\r\nAuthorization: Bearer nope\r\n\r\n").await;
    assert!(wrong.starts_with("HTTP/1.1 401"), "{wrong}");

    let health = http(port, "GET /v1/health HTTP/1.1\r\n\r\n").await;
    assert!(health.starts_with("HTTP/1.1 200"), "{health}");
    let readyz = http(port, "GET /readyz HTTP/1.1\r\n\r\n").await;
    assert!(readyz.starts_with("HTTP/1.1 200"), "{readyz}");
    let bearer = http(port, "GET /v1/metadata HTTP/1.1\r\nAuthorization: Bearer s3cret\r\n\r\n").await;
    assert!(bearer.starts_with("HTTP/1.1 200"), "{bearer}");
    let header = http(port, "GET /v1/metadata HTTP/1.1\r\nX-Sandboxd-Token: s3cret\r\n\r\n").await;
    assert!(header.starts_with("HTTP/1.1 200"), "{header}");
}

#[tokio::test]
async fn rest_paths_stay_inside_the_root() {
    let d = start(&[]).await;
    std::os::unix::fs::symlink("/etc", d.root.path().join("ws/etc")).unwrap();
    for path in ["../ws/x", "%2e%2e/%2e%2e/etc/passwd", "etc/passwd", "etc"] {
        let reply = http(d.rest_port, &format!("GET /v1/files/{path} HTTP/1.1\r\n\r\n")).await;
        assert!(reply.starts_with("HTTP/1.1 403"), "GET {path}: {reply}");
    }
    let reply = http(d.rest_port, "PUT /v1/files/etc/axe-escape HTTP/1.1\r\n\r\n").await;
    assert!(reply.starts_with("HTTP/1.1 403"), "PUT through the symlink: {reply}");
    assert!(!Path::new("/etc/axe-escape").exists());
}

/// Requests no handler takes, and multi-range downloads, get the headers
/// and bodies sandboxd's Go server sends.
#[tokio::test]
async fn rest_answers_match_the_go_server() {
    let d = start(&[]).await;
    let port = d.rest_port;
    let lower = |s: String| s.to_ascii_lowercase();

    let reply = lower(http(port, "PATCH /v1/files/x HTTP/1.1\r\n\r\n").await);
    assert!(reply.starts_with("http/1.1 405"), "{reply}");
    assert!(reply.contains("allow: delete, get, head, post, put\r\n"), "{reply}");
    assert!(reply.contains("x-content-type-options: nosniff"), "{reply}");
    assert!(reply.ends_with("\r\n\r\nmethod not allowed\n"), "{reply}");

    let reply = lower(http(port, "GET /nope HTTP/1.1\r\n\r\n").await);
    assert!(reply.starts_with("http/1.1 404"), "{reply}");
    assert!(reply.contains("content-type: text/plain; charset=utf-8"), "{reply}");
    assert!(reply.ends_with("\r\n\r\n404 page not found\n"), "{reply}");

    std::fs::write(d.root.path().join("ws/f"), "hello world").unwrap();
    let reply = lower(http(port, "GET /v1/files/f HTTP/1.1\r\nRange: bytes=0-1,4-5\r\n\r\n").await);
    assert!(reply.starts_with("http/1.1 206"), "{reply}");
    let head = reply.split("\r\n\r\n").next().unwrap();
    let types: Vec<_> = head.lines().filter(|l| l.starts_with("content-type:")).collect();
    assert_eq!(types.len(), 1, "{head}");
    assert!(types[0].starts_with("content-type: multipart/byteranges; boundary="), "{head}");
}

/// Clients of one listener cannot take every connection slot: a TCP client
/// holding all of its slots must not lock out the Unix socket.
#[tokio::test]
async fn one_listener_cannot_take_another_listeners_connection_slots() {
    let d = launch(None, Some((64, 64)), &[]).await;
    let addr = d.grpc_addr;
    let pid = d.child.id();
    let fds = || std::fs::read_dir(format!("/proc/{pid}/fd")).unwrap().count();
    let before = fds();
    let idle: Vec<_> = (0..40).map(|_| std::net::TcpStream::connect(addr).unwrap()).collect();
    // Wait until axed has accepted all the idle connections it will.
    let mut last = 0;
    settle("axed kept accepting idle connections", || {
        let now = fds();
        std::mem::replace(&mut last, now) == now && now >= before + 8
    })
    .await;
    // Each listener holds a slot for its next connection while it waits;
    // this takes the Unix listener's, so the call below needs a fresh one.
    let _first = std::os::unix::net::UnixStream::connect(&d.socket).unwrap();

    let path = d.socket.clone();
    let unix = Endpoint::from_static("http://axed").connect_with_connector_lazy(tower::service_fn(move |_| {
        let path = path.clone();
        async move { tokio::net::UnixStream::connect(path).await.map(TokioIo::new) }
    }));
    let health = tokio::time::timeout(Duration::from_secs(5), SystemClient::new(unix).health(pb::HealthRequest {}))
        .await
        .expect("the unix listener is starved of connection slots");
    assert!(health.unwrap().into_inner().ready);
    drop(idle);
}

#[tokio::test]
async fn unknown_write_modes_are_refused() {
    let d = start(&[]).await;
    let mut files = FilesClient::new(d.channel.clone());
    let header = pb::WriteChunk {
        chunk: Some(pb::write_chunk::Chunk::Header(pb::WriteHeader {
            path: "f".into(),
            write_mode: 99,
            ..Default::default()
        })),
    };
    let err = files.write(futures::stream::iter([header])).await.unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument, "{err:?}");
    assert!(!d.root.path().join("ws/f").exists());
}

/// One byte of the HTTP/2 preface must not hold a connection slot forever.
#[tokio::test]
async fn grpc_clients_that_never_finish_the_handshake_are_dropped() {
    use std::io::{Read, Write};
    let d = start(&[]).await;
    let socket = d.socket.clone();
    let closed = tokio::task::spawn_blocking(move || {
        let mut s = std::os::unix::net::UnixStream::connect(socket).unwrap();
        s.write_all(b"P").unwrap();
        s.set_read_timeout(Some(Duration::from_secs(30))).unwrap();
        let started = std::time::Instant::now();
        let mut buf = [0; 256];
        // The server's SETTINGS may arrive first; the connection must then end.
        while s.read(&mut buf).is_ok_and(|n| n > 0) {}
        started.elapsed()
    })
    .await
    .unwrap();
    assert!(closed < Duration::from_secs(20), "closed after {closed:?}");
}

const CAP_SYS_ADMIN: u32 = 21;

/// Whether this process, and so the daemon it starts, has `cap`.
fn has_capability(cap: u32) -> bool {
    let status = std::fs::read_to_string("/proc/self/status").unwrap();
    let eff = status.lines().find_map(|l| l.strip_prefix("CapEff:")).unwrap();
    u64::from_str_radix(eff.trim(), 16).unwrap() & (1 << cap) != 0
}

/// A Configure that fails changes nothing, and entropy the kernel refuses
/// does not fail it, so retrying never counts a resume twice.
#[tokio::test]
async fn configure_checks_everything_before_recording_the_resume() {
    let d = start(&[]).await;
    let mut system = SystemClient::new(d.channel.clone());
    let before_1970 = pb::ConfigureRequest {
        wall_time: Some(prost_types::Timestamp { seconds: -1, nanos: 0 }),
        entropy: vec![7; 64].into(),
        resumed: true,
        ..Default::default()
    };
    let err = system.configure(before_1970).await.unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument, "{err:?}");
    assert_eq!(system.info(pb::InfoRequest {}).await.unwrap().into_inner().generation, 0);

    let with_entropy = pb::ConfigureRequest { entropy: vec![7; 64].into(), resumed: true, ..Default::default() };
    let r = system.configure(with_entropy).await.expect("entropy is best effort").into_inner();
    assert_eq!(r.generation, 1);
    assert_eq!(r.entropy_added, has_capability(CAP_SYS_ADMIN));
}

#[tokio::test]
async fn negative_freeze_timeouts_are_refused() {
    let d = start(&[]).await;
    let req = pb::FreezeRequest { frozen: true, timeout: Some(prost_types::Duration { seconds: -1, nanos: 0 }) };
    let err = SystemClient::new(d.channel.clone()).freeze(req).await.unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument, "{err:?}");
}

#[tokio::test]
async fn negative_substrate_timeouts_are_refused() {
    use axe_proto::ateenv::v1alpha as apb;
    let d = start(&["--agent-substrate"]).await;
    let mut procs = apb::process_service_client::ProcessServiceClient::new(d.channel.clone());
    let err = procs
        .start_process(apb::StartProcessRequest {
            command: vec!["true".into()],
            timeout: Some(prost_types::Duration { seconds: -1, nanos: 0 }),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument, "{err:?}");
}

/// Writes HTTP/2's preface and an empty SETTINGS frame, then sends nothing
/// but PINGs until the server closes the connection. Returns how long that
/// took, or `None` if it stayed open for 15 seconds.
fn ping_until_closed(mut conn: impl std::io::Read + std::io::Write) -> Option<Duration> {
    let settings = [0u8, 0, 0, 4, 0, 0, 0, 0, 0];
    let ping = [0u8, 0, 8, 6, 0, 0, 0, 0, 0, 1, 2, 3, 4, 5, 6, 7, 8];
    conn.write_all(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n").unwrap();
    conn.write_all(&settings).unwrap();
    let started = Instant::now();
    let mut buf = [0; 1024];
    while started.elapsed() < Duration::from_secs(15) {
        if conn.write_all(&ping).is_err() {
            return Some(started.elapsed());
        }
        match conn.read(&mut buf) {
            Ok(0) => return Some(started.elapsed()),
            Ok(_) => {}
            Err(e) if matches!(e.kind(), std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut) => {}
            Err(_) => return Some(started.elapsed()),
        }
    }
    None
}

/// An HTTP/2 connection with no call open is closed after the idle timeout,
/// even though the client keeps answering and sending keepalive pings.
#[tokio::test]
async fn idle_grpc_connections_are_closed_despite_pings() {
    let d = start(&["--grpc-idle-timeout", "1s"]).await;
    let socket = d.socket.clone();
    let closed = tokio::task::spawn_blocking(move || {
        let s = std::os::unix::net::UnixStream::connect(socket).unwrap();
        s.set_read_timeout(Some(Duration::from_millis(200))).unwrap();
        ping_until_closed(s)
    })
    .await
    .unwrap()
    .expect("the idle connection stayed open");
    assert!(closed >= Duration::from_millis(900), "closed after {closed:?}");
}

#[tokio::test]
async fn idle_rest_http2_connections_are_closed() {
    let d = start(&["--http-idle-timeout", "1s"]).await;
    let port = d.rest_port;
    let closed = tokio::task::spawn_blocking(move || {
        let s = std::net::TcpStream::connect(("127.0.0.1", port)).unwrap();
        s.set_read_timeout(Some(Duration::from_millis(200))).unwrap();
        ping_until_closed(s)
    })
    .await
    .unwrap();
    assert!(closed.is_some(), "the idle connection stayed open");
}

/// A call that stays quiet longer than the idle timeout keeps its
/// connection.
#[tokio::test]
async fn quiet_grpc_calls_outlast_the_idle_timeout() {
    let d = start(&["--grpc-idle-timeout", "300ms"]).await;
    let mut procs = ProcessesClient::new(d.channel.clone());
    let run = pb::RunRequest {
        start: Some(pb::StartRequest { spec: Some(spec("sleep 1.5; echo done")), ..Default::default() }),
        ..Default::default()
    };
    let mut stream = procs.run(run).await.unwrap().into_inner();
    let (mut out, mut exited) = (Vec::new(), false);
    while let Some(ev) = stream.next().await {
        let ev = ev.expect("the stream was cut");
        if let Some((_, data)) = output(&ev) {
            out.extend(data);
        }
        exited |= matches!(ev.event, Some(pb::process_event::Event::Exited(_)));
    }
    assert_eq!(out, b"done\n");
    assert!(exited);
}

fn kind(e: &pb::ProcessEvent) -> &'static str {
    match e.event {
        Some(pb::process_event::Event::Started(_)) => "started",
        Some(pb::process_event::Event::Output(_)) => "output",
        Some(pb::process_event::Event::Gap(_)) => "gap",
        Some(pb::process_event::Event::Exited(_)) => "exited",
        Some(pb::process_event::Event::Heartbeat(_)) => "heartbeat",
        None => "none",
    }
}

/// The kinds of `events` in order, each run of one kind collapsed.
fn kinds(events: &[pb::ProcessEvent]) -> Vec<&'static str> {
    let mut kinds: Vec<_> = events.iter().map(kind).collect();
    kinds.dedup();
    kinds
}

async fn collect(stream: tonic::Streaming<pb::ProcessEvent>) -> Vec<pb::ProcessEvent> {
    stream.map(|e| e.unwrap()).collect().await
}

fn seconds(seconds: i64, nanos: i32) -> Option<prost_types::Duration> {
    Some(prost_types::Duration { seconds, nanos })
}

#[tokio::test]
async fn quiet_attaches_carry_heartbeats_only_when_asked() {
    let d = start(&[]).await;
    let mut procs = ProcessesClient::new(d.channel.clone());
    let p = procs
        .start(pb::StartRequest { spec: Some(spec("sleep 2.5; echo done")), ..Default::default() })
        .await
        .unwrap()
        .into_inner();
    let attach = |heartbeat_interval| pb::AttachRequest {
        process: Some(by_id(&p.id)),
        heartbeat_interval,
        ..Default::default()
    };
    let beating = procs.clone().attach(attach(seconds(0, 1))).await.unwrap().into_inner();
    let plain = procs.attach(attach(None)).await.unwrap().into_inner();
    let (beating, plain) = tokio::join!(collect(beating), collect(plain));
    assert_eq!(kinds(&beating), ["started", "heartbeat", "output", "exited"]);
    let beats = beating.iter().filter(|e| kind(e) == "heartbeat").count();
    assert!(beats <= 3, "{beats} heartbeats in 2.5s: the interval was not raised to 1s");
    assert_eq!(kinds(&plain), ["started", "output", "exited"]);
}

#[tokio::test]
async fn quiet_runs_carry_heartbeats() {
    let d = start(&[]).await;
    let mut procs = ProcessesClient::new(d.channel.clone());
    let run = pb::RunRequest {
        start: Some(pb::StartRequest { spec: Some(spec("sleep 1.5")), ..Default::default() }),
        heartbeat_interval: seconds(1, 0),
        ..Default::default()
    };
    let events = collect(procs.run(run).await.unwrap().into_inner()).await;
    assert_eq!(kinds(&events), ["started", "heartbeat", "exited"]);
}

#[tokio::test]
async fn quiet_watches_carry_heartbeats() {
    let d = start(&[]).await;
    let mut files = FilesClient::new(d.channel.clone());
    let req = pb::WatchRequest { path: ".".into(), heartbeat_interval: seconds(1, 0), ..Default::default() };
    let mut watch = files.watch(req).await.unwrap().into_inner();
    let started = watch.next().await.unwrap().unwrap().event;
    assert!(matches!(started, Some(pb::watch_event::Event::Started(_))));
    let next = tokio::time::timeout(Duration::from_secs(5), watch.next()).await.expect("no heartbeat");
    let next = next.unwrap().unwrap().event;
    assert!(matches!(next, Some(pb::watch_event::Event::Heartbeat(_))), "{next:?}");
}

#[tokio::test]
async fn negative_heartbeat_intervals_are_refused() {
    let d = start(&[]).await;
    let mut files = FilesClient::new(d.channel.clone());
    let req = pb::WatchRequest { path: ".".into(), heartbeat_interval: seconds(-1, 0), ..Default::default() };
    assert_eq!(files.watch(req).await.unwrap_err().code(), tonic::Code::InvalidArgument);
}

/// A multipart upload that stops mid-part gets its error, and the
/// connection is closed rather than left waiting for the rest.
#[tokio::test]
async fn stalled_multipart_uploads_close_their_connection() {
    use std::io::{Read, Write};
    let d = start(&["--http-idle-timeout", "1s"]).await;
    let port = d.rest_port;
    let (reply, took) = tokio::task::spawn_blocking(move || {
        let mut tcp = std::net::TcpStream::connect(("127.0.0.1", port)).unwrap();
        let part = "--b\r\nContent-Disposition: form-data; name=\"file\"; filename=\"f\"\r\n\r\nsome bytes";
        let head = format!(
            "PUT /v1/files/up HTTP/1.1\r\nHost: axed\r\nContent-Type: multipart/form-data; boundary=b\r\nContent-Length: 100000\r\n\r\n{part}"
        );
        tcp.write_all(head.as_bytes()).unwrap();
        tcp.set_read_timeout(Some(Duration::from_secs(15))).unwrap();
        let started = Instant::now();
        let mut reply = Vec::new();
        let _ = tcp.read_to_end(&mut reply);
        (String::from_utf8_lossy(&reply).into_owned(), started.elapsed())
    })
    .await
    .unwrap();
    assert!(reply.starts_with("HTTP/1.1 400"), "{reply}");
    assert!(took < Duration::from_secs(6), "closed after {took:?}");
    assert!(!d.root.path().join("ws/up").exists());
}

/// sandboxd caps only recursive listings; a flat one lists everything.
#[tokio::test]
async fn flat_listings_are_not_capped() {
    let d = start(&[]).await;
    let dir = d.root.path().join("ws/big");
    std::fs::create_dir_all(&dir).unwrap();
    for i in 0..10_001 {
        std::fs::write(dir.join(i.to_string()), b"").unwrap();
    }
    let reply = http(d.rest_port, "GET /v1/files/big HTTP/1.1\r\n\r\n").await;
    assert!(reply.starts_with("HTTP/1.1 200"), "{}", &reply[..reply.len().min(300)]);
    let body = &reply[reply.find("\r\n\r\n").unwrap() + 4..];
    let listing: serde_json::Value = serde_json::from_str(body).unwrap();
    assert_eq!(listing["entries"].as_array().unwrap().len(), 10_001);
    let recursive = http(d.rest_port, "GET /v1/files/big?recursive=true HTTP/1.1\r\n\r\n").await;
    assert!(recursive.starts_with("HTTP/1.1 400"), "{}", &recursive[..recursive.len().min(300)]);
}

/// A Unix listener without auth is the channel's trust boundary, so only
/// its owner may connect.
#[tokio::test]
async fn unauthenticated_unix_sockets_are_owner_only() {
    use std::os::unix::fs::PermissionsExt;
    let d = start(&[]).await;
    let mode = std::fs::metadata(&d.socket).unwrap().permissions().mode();
    assert_eq!(mode & 0o777, 0o600, "socket mode {mode:o}");
}

/// A second daemon pointed at a live daemon's socket must fail instead of
/// unlinking it and taking it over.
#[tokio::test]
async fn a_live_unix_socket_is_not_taken_over() {
    let d = start(&[]).await;
    let root = tempfile::tempdir().unwrap();
    let mut second = std::process::Command::new(env!("CARGO_BIN_EXE_axed"))
        .args(["--cgroups=off", "--agent-sandbox=false"])
        .arg(format!("--listen=unix://{}", d.socket.display()))
        .arg("--root-dir")
        .arg(root.path())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let mut status = None;
    for _ in 0..250 {
        status = second.try_wait().unwrap();
        if status.is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let _ = second.kill();
    let _ = second.wait();
    assert_eq!(status.and_then(|s| s.code()), Some(1), "the second daemon did not refuse the live socket");

    let path = d.socket.clone();
    let unix = Endpoint::from_static("http://axed")
        .connect_with_connector(tower::service_fn(move |_| {
            let path = path.clone();
            async move { tokio::net::UnixStream::connect(path).await.map(TokioIo::new) }
        }))
        .await
        .expect("the first daemon's socket is gone");
    assert!(SystemClient::new(unix).health(pb::HealthRequest {}).await.unwrap().into_inner().ready);
}

/// Like Go, axed raises its soft descriptor limit to the hard limit.
#[tokio::test]
async fn the_open_file_limit_is_raised_to_its_maximum() {
    let d = launch(None, Some((256, 1024)), &[]).await;
    let limits = std::fs::read_to_string(format!("/proc/{}/limits", d.child.id())).unwrap();
    let line = limits.lines().find(|l| l.starts_with("Max open files")).unwrap();
    let fields: Vec<&str> = line.split_whitespace().collect();
    assert_eq!(fields[3..5], ["1024", "1024"], "{line}");
}

/// Children start with the soft descriptor limit axed started with, as Go's
/// os/exec gives them, unless the request sets one.
#[tokio::test]
async fn children_get_the_original_soft_open_file_limit() {
    let d = launch(None, Some((256, 1024)), &[]).await;
    let script = "echo $(ulimit -Sn) $(ulimit -Hn)";
    let mut procs = ProcessesClient::new(d.channel.clone());
    let exec = |limits: Option<pb::Limits>| pb::ExecRequest {
        spec: Some(pb::Spec { limits, ..spec(script) }),
        ..Default::default()
    };
    let r = procs.exec(exec(None)).await.unwrap().into_inner();
    assert_eq!(String::from_utf8_lossy(&r.stdout).trim(), "256 1024");
    let set = pb::Limits { open_files: Some(512), ..Default::default() };
    let r = procs.exec(exec(Some(set))).await.unwrap().into_inner();
    assert_eq!(String::from_utf8_lossy(&r.stdout).trim(), "512 512");

    let mut process = ProcessServiceClient::new(d.channel.clone());
    let config = ppb::ProcessConfig { command: vec!["sh".into(), "-c".into(), script.into()], ..Default::default() };
    let r = process.execute(ppb::ExecuteRequest { config: Some(config) }).await.unwrap().into_inner();
    assert_eq!(String::from_utf8_lossy(&r.stdout).trim(), "256 1024");
}

fn terminal_spec(script: &str) -> pb::Spec {
    pb::Spec { terminal: Some(pb::Terminal { cols: 80, rows: 24 }), ..spec(script) }
}

/// A retried write with `eof` is acknowledged whole: the terminal gets one
/// end-of-file, which does not move the stdin offset.
#[tokio::test]
async fn a_retried_terminal_write_with_eof_ends_input_once() {
    let d = start(&[]).await;
    let mut procs = ProcessesClient::new(d.channel.clone());
    let p = procs
        .start(pb::StartRequest {
            spec: Some(terminal_spec("cat >/dev/null; echo one; cat >/dev/null; echo two")),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    let write = pb::WriteInputRequest { process: Some(by_id(&p.id)), data: "hi\n".into(), offset: Some(0), eof: true };
    for _ in 0..2 {
        let offset = procs.write_input(write.clone()).await.unwrap().into_inner().offset;
        assert_eq!(offset, 3, "the end-of-file character is not input");
    }
    let snapshot = || async {
        let mut events = ProcessesClient::new(d.channel.clone())
            .attach(pb::AttachRequest { process: Some(by_id(&p.id)), no_follow: true, ..Default::default() })
            .await
            .unwrap()
            .into_inner();
        let mut seen = Vec::new();
        while let Some(ev) = events.next().await {
            if let Some((_, data)) = output(&ev.unwrap()) {
                seen.extend(data);
            }
        }
        String::from_utf8_lossy(&seen).into_owned()
    };
    settle_async("the first cat saw end of input", || async { snapshot().await.contains("one") }).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    let now = procs.get(pb::GetRequest { process: Some(by_id(&p.id)) }).await.unwrap().into_inner();
    assert_eq!(now.state, pb::State::Running as i32, "a second end-of-file reached the process");
    assert_eq!(now.stdin_offset, 3);
    assert!(!snapshot().await.contains("two"));
    procs.remove(pb::RemoveRequest { process: Some(by_id(&p.id)), kill: true }).await.unwrap();
}

/// Agent Sandbox `eof` on a terminal fails as in sandboxd and leaves the
/// process running; Ctrl-D ends its input.
#[tokio::test]
async fn sandboxd_eof_on_a_terminal_is_refused_as_in_sandboxd() {
    let d = start(&[]).await;
    let mut process = ProcessServiceClient::new(d.channel.clone());
    let config = ppb::ProcessConfig {
        command: vec!["sh".into(), "-c".into(), "cat >/dev/null; echo done".into()],
        ..Default::default()
    };
    let req = ppb::StartRequest { config: Some(config), pty: Some(ppb::Pty { cols: 80, rows: 24 }) };
    let mut stream = process.start(req).await.unwrap().into_inner();
    let Some(ppb::start_response::Event::Init(init)) = stream.next().await.unwrap().unwrap().event else {
        panic!("expected init");
    };
    let write = |payload| ppb::WriteStdinRequest { process_id: init.process_id, payload: Some(payload) };
    let err = process.write_stdin(write(ppb::write_stdin_request::Payload::Eof(()))).await.unwrap_err();
    assert_eq!(err.code(), tonic::Code::FailedPrecondition, "{err:?}");
    process.write_stdin(write(ppb::write_stdin_request::Payload::Input("hi\n\x04".into()))).await.unwrap();
    let mut exit = None;
    while let Some(ev) = tokio::time::timeout(Duration::from_secs(10), stream.next()).await.expect("process exits") {
        if let Some(ppb::start_response::Event::Exit(e)) = ev.unwrap().event {
            exit = Some(e.exit_code);
        }
    }
    assert_eq!(exit, Some(0));
}

/// Describing a process never waits behind a stdin write the process is not
/// reading.
#[tokio::test]
async fn a_blocked_stdin_write_does_not_stall_list_or_get() {
    let d = start(&[]).await;
    let mut procs = ProcessesClient::new(d.channel.clone());
    let p = procs
        .start(pb::StartRequest { spec: Some(pb::Spec { stdin: true, ..spec("sleep 60") }), ..Default::default() })
        .await
        .unwrap()
        .into_inner();
    let mut writer = procs.clone();
    let big =
        pb::WriteInputRequest { process: Some(by_id(&p.id)), data: vec![b'x'; 1 << 20].into(), ..Default::default() };
    let blocked = tokio::spawn(async move { writer.write_input(big).await });
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!blocked.is_finished(), "the write should be stuck on a full pipe");
    let quick = Duration::from_secs(2);
    let got = tokio::time::timeout(quick, procs.get(pb::GetRequest { process: Some(by_id(&p.id)) }))
        .await
        .expect("Get stalled")
        .unwrap()
        .into_inner();
    assert!(got.stdin_offset > 0 && got.stdin_offset < 1 << 20, "{}", got.stdin_offset);
    let list = tokio::time::timeout(quick, procs.list(pb::ListRequest::default())).await.expect("List stalled");
    assert!(list.unwrap().into_inner().processes.iter().any(|q| q.id == p.id));
    procs.remove(pb::RemoveRequest { process: Some(by_id(&p.id)), kill: true }).await.unwrap();
    let _ = blocked.await;
}

/// Agent Substrate refuses to signal a process that has exited, as upstream
/// does, and answers a signal with the state it decided on.
#[tokio::test]
async fn substrate_signals_to_exited_processes_are_refused() {
    use axe_proto::ateenv::v1alpha as apb;
    let d = start(&["--agent-substrate"]).await;
    let mut procs = apb::process_service_client::ProcessServiceClient::new(d.channel.clone());
    let req = apb::StartProcessRequest { command: vec!["sleep".into(), "60".into()], ..Default::default() };
    let p = procs.start_process(req).await.unwrap().into_inner();
    let signal = apb::SignalProcessRequest { process_id: p.process_id.clone(), signal: apb::Signal::Term as i32 };
    let answer = procs.signal_process(signal.clone()).await.unwrap().into_inner();
    assert_eq!(answer.state, apb::ProcessState::Running as i32);
    let get = apb::GetProcessRequest { process_id: p.process_id.clone() };
    settle_async("the signalled process exits", || {
        let (mut c, get) = (procs.clone(), get.clone());
        async move { c.get_process(get).await.unwrap().into_inner().state == apb::ProcessState::Exited as i32 }
    })
    .await;
    let err = procs.signal_process(signal).await.unwrap_err();
    assert_eq!(err.code(), tonic::Code::FailedPrecondition, "{err:?}");
}

fn start_request(spec: pb::Spec) -> pb::StartRequest {
    pb::StartRequest { spec: Some(spec), ..Default::default() }
}

#[tokio::test]
async fn wait_returns_once_the_process_is_ready() {
    let d = start(&[]).await;
    let mut procs = ProcessesClient::new(d.channel.clone());
    let start = |script: &str| pb::StartRequest { spec: Some(spec(script)), ..Default::default() };
    let p = procs.start(start("echo booting; sleep 0.3; echo up; sleep 30")).await.unwrap().into_inner();
    let ready = |r| pb::WaitRequest { process: Some(by_id(&p.id)), ready: Some(r) };
    let waited = procs.wait(ready(pb::wait_request::Ready::ReadyOutput("up".into()))).await.unwrap().into_inner();
    assert_eq!(waited.state, pb::State::Running as i32);
    let refused = procs.wait(ready(pb::wait_request::Ready::ReadyPort(70_000))).await.unwrap_err();
    assert_eq!(refused.code(), tonic::Code::InvalidArgument);

    let p = procs.start(start("echo almost; exit 3")).await.unwrap().into_inner();
    let waited = procs
        .wait(pb::WaitRequest {
            process: Some(by_id(&p.id)),
            ready: Some(pb::wait_request::Ready::ReadyOutput("ready".into())),
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(waited.state, pb::State::Exited as i32, "a process that exits first is reported exited");
}

fn reason(s: &tonic::Status) -> String {
    use tonic_types::StatusExt;
    s.get_details_error_info().map(|i| i.reason).unwrap_or_default()
}

async fn get(procs: &mut ProcessesClient<Channel>, id: &str) -> pb::Process {
    procs.get(pb::GetRequest { process: Some(by_id(id)) }).await.unwrap().into_inner()
}

async fn wait(procs: &mut ProcessesClient<Channel>, id: &str) -> pb::Process {
    procs.wait(pb::WaitRequest { process: Some(by_id(id)), ready: None }).await.unwrap().into_inner()
}

fn exit_reason(p: &pb::Process) -> pb::ExitReason {
    pb::ExitReason::try_from(p.exit.as_ref().expect("exited").reason).unwrap()
}

/// Info as a client holding `token` would ask for it.
async fn info_with(d: &Daemon, token: &str) -> Result<(), tonic::Status> {
    let mut req = tonic::Request::new(pb::InfoRequest {});
    req.metadata_mut().insert("authorization", format!("Bearer {token}").parse().unwrap());
    SystemClient::new(d.channel.clone()).info(req).await.map(drop)
}

#[tokio::test]
async fn exits_report_why_the_process_ended() {
    let d = start(&[]).await;
    let mut procs = ProcessesClient::new(d.channel.clone());
    let run = pb::RunRequest { start: Some(start_request(spec("echo up; sleep 60"))), ..Default::default() };
    let mut stream = procs.run(run).await.unwrap().into_inner();
    let Some(Ok(pb::ProcessEvent { event: Some(pb::process_event::Event::Started(p)) })) = stream.next().await else {
        panic!("the stream did not start with the process")
    };
    while output(&stream.next().await.unwrap().unwrap()).is_none() {}
    drop(stream);
    assert_eq!(exit_reason(&wait(&mut procs, &p.id).await), pb::ExitReason::OwnerGone);

    let mut timed = spec("sleep 60");
    let timeout = prost_types::Duration { seconds: 0, nanos: 100_000_000 };
    timed.limits = Some(pb::Limits { timeout: Some(timeout), ..Default::default() });
    let p = procs.start(start_request(timed)).await.unwrap().into_inner();
    let done = wait(&mut procs, &p.id).await;
    assert_eq!((exit_reason(&done), done.exit.unwrap().exit_code), (pb::ExitReason::TimedOut, 137));

    let p = procs.start(start_request(spec("exit 3"))).await.unwrap().into_inner();
    assert_eq!(exit_reason(&wait(&mut procs, &p.id).await), pb::ExitReason::Exited);

    let p = procs.start(start_request(spec("sleep 60"))).await.unwrap().into_inner();
    let remove = pb::RemoveRequest { process: Some(by_id(&p.id)), kill: true };
    procs.remove(remove.clone()).await.unwrap();
    let again = procs.remove(remove).await.unwrap_err();
    assert_eq!(again.code(), tonic::Code::NotFound, "removing a process already gone is NOT_FOUND");
}

#[tokio::test]
async fn running_processes_report_live_usage() {
    let d = start(&[]).await;
    let mut procs = ProcessesClient::new(d.channel.clone());
    let p = procs.start(start_request(spec("sleep 60"))).await.unwrap().into_inner();
    let mut usage = get(&mut procs, &p.id).await.usage.expect("a running process reports usage");
    // The kernel's resident-memory count for a process that has only just
    // exec'd can read 0 for a moment.
    for _ in 0..100 {
        if usage.memory_bytes > 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
        usage = get(&mut procs, &p.id).await.usage.expect("a running process reports usage");
    }
    assert_eq!(usage.scope, pb::UsageScope::Leader as i32);
    assert!(usage.memory_bytes > 0 && usage.tasks >= 1, "{usage:?}");
    let listed = procs.list(pb::ListRequest::default()).await.unwrap().into_inner();
    assert!(listed.processes[0].usage.as_ref().is_some_and(|u| u.memory_bytes > 0), "List reports it too");
}

#[tokio::test]
async fn running_processes_in_cgroups_report_the_whole_trees_usage() {
    let Some(cg) = TestCgroup::new() else { return };
    let d = start_in(Some(&cg), &[]).await;
    let mut procs = ProcessesClient::new(d.channel.clone());
    let p = procs.start(start_request(spec("sleep 60 & sleep 60 & wait"))).await.unwrap().into_inner();
    let mut usage = get(&mut procs, &p.id).await.usage.unwrap();
    for _ in 0..100 {
        if usage.tasks >= 3 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
        usage = get(&mut procs, &p.id).await.usage.unwrap();
    }
    assert_eq!(usage.scope, pb::UsageScope::Tree as i32);
    assert!(usage.tasks >= 3, "the shell and both children: {usage:?}");
    if cg.0.join(format!("p{}/memory.current", p.id)).exists() {
        assert!(usage.memory_bytes > 0, "{usage:?}");
    }
}

#[tokio::test]
async fn axed_reserves_memory_in_its_own_cgroup() {
    let Some(cg) = TestCgroup::new() else { return };
    let _d = start_in(Some(&cg), &[]).await;
    let Ok(min) = std::fs::read_to_string(cg.0.join("axed/memory.min")) else {
        eprintln!("skipping: no memory controller");
        return;
    };
    assert_eq!(min.trim(), (16u64 << 20).to_string());
}

#[tokio::test]
async fn a_tree_over_its_memory_limit_is_reported_oom_killed_with_its_output() {
    let Some(cg) = TestCgroup::new() else { return };
    let d = start_in(Some(&cg), &[]).await;
    if !cg.0.join("axed/memory.min").exists() {
        eprintln!("skipping: no memory controller");
        return;
    }
    // tail buffers a line until it ends, and this one never does.
    let mut hog = spec("echo before; head -c 1G /dev/zero | tail -n 1; echo after");
    hog.limits = Some(pb::Limits { memory_bytes: Some(32 << 20), ..Default::default() });
    let r = ProcessesClient::new(d.channel.clone())
        .exec(pb::ExecRequest { spec: Some(hog), ..Default::default() })
        .await
        .unwrap()
        .into_inner();
    let exit = r.exit.unwrap();
    assert_eq!(
        (pb::ExitReason::try_from(exit.reason).unwrap(), exit.signal),
        (pb::ExitReason::OomKilled, Some(libc::SIGKILL)),
        "the whole tree is killed"
    );
    assert_eq!(r.stdout, &b"before\n"[..], "output up to the kill is kept");
    settle("the killed tree left its cgroup behind", || cg.process_cgroups().is_empty()).await;
}

#[tokio::test]
async fn children_get_a_raised_oom_score() {
    let exec = || pb::ExecRequest { spec: Some(spec("cat /proc/self/oom_score_adj")), ..Default::default() };
    let d = start(&[]).await;
    let r = ProcessesClient::new(d.channel.clone()).exec(exec()).await.unwrap().into_inner();
    assert_eq!(r.stdout, &b"500\n"[..]);
    let own = std::fs::read_to_string(format!("/proc/{}/oom_score_adj", d.child.id())).unwrap();
    if !has_capability(CAP_SYS_RESOURCE) {
        eprintln!("skipping the rest: lowering a score needs CAP_SYS_RESOURCE");
        return;
    }
    assert_eq!(own.trim(), "-900", "axed lowers its own score when it may");
    let d = start(&["--child-oom-score-adj", "-1"]).await;
    let r = ProcessesClient::new(d.channel.clone()).exec(exec()).await.unwrap().into_inner();
    assert_eq!(r.stdout, &b"-1\n"[..]);
}

const CAP_SYS_RESOURCE: u32 = 24;

#[tokio::test]
async fn a_default_user_runs_requests_that_name_none() {
    if !rustix::process::getuid().is_root() {
        eprintln!("skipping: needs root");
        return;
    }
    let d = start(&["--default-user", "65534:65534"]).await;
    let mut procs = ProcessesClient::new(d.channel.clone());
    let exec = |user: &str| pb::ExecRequest {
        spec: Some(pb::Spec { user: user.into(), ..spec("id -u") }),
        ..Default::default()
    };
    assert_eq!(procs.exec(exec("")).await.unwrap().into_inner().stdout, &b"65534\n"[..]);
    assert_eq!(procs.exec(exec("0")).await.unwrap().into_inner().stdout, &b"0\n"[..], "a request's own user wins");
}

#[tokio::test]
async fn the_default_user_can_change_files_written_through_the_api() {
    if !rustix::process::getuid().is_root() {
        eprintln!("skipping: needs root");
        return;
    }
    let d = start(&["--default-user", "65534:65534"]).await;
    let commit = pb::WriteChunk { chunk: Some(pb::write_chunk::Chunk::Commit(pb::WriteCommit { size: None })) };
    let chunks = vec![header("shared/f"), data(b"from the api\n"), commit];
    FilesClient::new(d.channel.clone()).write(futures::stream::iter(chunks)).await.unwrap();
    let exec = pb::ExecRequest {
        spec: Some(spec("echo more >> shared/f && touch shared/new && cat shared/f")),
        ..Default::default()
    };
    let r = ProcessesClient::new(d.channel.clone()).exec(exec).await.unwrap().into_inner();
    assert_eq!(r.stdout, &b"from the api\nmore\n"[..], "{}", String::from_utf8_lossy(&r.stderr));
}

#[test]
fn an_unknown_default_user_fails_startup() {
    let out = std::process::Command::new(env!("CARGO_BIN_EXE_axed"))
        .args(["--default-user", "no-such-user-here", "--agent-sandbox=false", "--cgroups=off"])
        .args(["--listen", "unix:///nonexistent/axed.sock", "--root-dir", "/"])
        .output()
        .unwrap();
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("--default-user"), "{out:?}");
}

#[tokio::test]
async fn daemon_wide_limits_apply_to_requests_that_set_none() {
    let d = start(&["--default-timeout", "100ms", "--max-memory", "64MiB"]).await;
    let mut procs = ProcessesClient::new(d.channel.clone());
    let p = procs.start(start_request(spec("sleep 60"))).await.unwrap().into_inner();
    assert_eq!(exit_reason(&wait(&mut procs, &p.id).await), pb::ExitReason::TimedOut);

    let mut big = spec("true");
    big.limits = Some(pb::Limits { memory_bytes: Some(1 << 30), ..Default::default() });
    let err = procs.start(start_request(big)).await.unwrap_err();
    assert_eq!((err.code(), reason(&err).as_str()), (tonic::Code::InvalidArgument, "LIMIT_EXCEEDED"));
    assert!(err.message().contains("--max-memory"), "{err:?}");

    let info = SystemClient::new(d.channel.clone()).info(pb::InfoRequest {}).await.unwrap().into_inner();
    assert_eq!(info.max_limits.unwrap().memory_bytes, Some(64 << 20));
    assert!(info.default_limits.unwrap().timeout.is_some());
}

#[tokio::test]
async fn info_lists_the_features_and_adapters_present() {
    let d = start(&["--agent-substrate"]).await;
    let info = SystemClient::new(d.channel.clone()).info(pb::InfoRequest {}).await.unwrap().into_inner();
    assert_eq!(info.adapters, ["agent-sandbox", "agent-substrate"]);
    for f in ["exit-reason", "live-usage", "exec-request-id", "error-reasons", "configure-thaw", "grpc-health"] {
        assert!(info.features.iter().any(|g| g == f), "{f} missing from {:?}", info.features);
    }
    assert!(!info.freeze, "no cgroups, no freeze");
    assert!(info.capture_budget_bytes > 0);
}

#[tokio::test]
async fn grpc_health_needs_no_token_and_reports_serving() {
    use tonic_health::pb::health_check_response::ServingStatus;
    use tonic_health::pb::health_client::HealthClient;
    let token = token_file();
    let d = start(&["--auth-token-file", token.path().to_str().unwrap()]).await;
    let check = tonic_health::pb::HealthCheckRequest { service: String::new() };
    let r = HealthClient::new(d.channel.clone()).check(check).await.unwrap().into_inner();
    assert_eq!(r.status, ServingStatus::Serving as i32);
}

#[tokio::test]
async fn a_replaced_token_file_is_reloaded_and_the_old_token_works_for_a_while() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("token");
    std::fs::write(&path, "old").unwrap();
    let d = start(&["--auth-token-file", path.to_str().unwrap()]).await;
    info_with(&d, "old").await.unwrap();
    // As Kubernetes updates a Secret: a new file renamed into place.
    std::fs::write(dir.path().join("staged"), "new\n").unwrap();
    std::fs::rename(dir.path().join("staged"), &path).unwrap();
    settle_async("the new token is accepted", || info_with(&d, "new").map(|r| r.is_ok())).await;
    info_with(&d, "old").await.expect("the previous token works during the grace period");
    assert_eq!(info_with(&d, "other").await.unwrap_err().code(), tonic::Code::Unauthenticated);

    std::fs::write(&path, "").unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    info_with(&d, "new").await.expect("an empty file keeps the current token");
}

#[tokio::test]
async fn sighup_reloads_the_token_file() {
    // The token file is a symlink into a directory axed does not watch, so
    // only the signal can make it notice the change.
    let watched = tempfile::tempdir().unwrap();
    let elsewhere = tempfile::tempdir().unwrap();
    std::fs::write(elsewhere.path().join("token"), "old").unwrap();
    let path = watched.path().join("token");
    std::os::unix::fs::symlink(elsewhere.path().join("token"), &path).unwrap();
    let d = start(&["--auth-token-file", path.to_str().unwrap()]).await;
    std::fs::write(elsewhere.path().join("token"), "new").unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(info_with(&d, "new").await.is_err(), "nothing in the watched directory changed");
    // SAFETY: signals the daemon this test started.
    unsafe { libc::kill(d.child.id() as i32, libc::SIGHUP) };
    settle_async("SIGHUP reloads the token", || info_with(&d, "new").map(|r| r.is_ok())).await;
}

#[tokio::test]
async fn a_request_id_reused_for_a_different_spec_is_refused() {
    let d = start(&[]).await;
    let mut procs = ProcessesClient::new(d.channel.clone());
    let keyed = |script: &str| pb::StartRequest { request_id: "k".into(), ..start_request(spec(script)) };
    let first = procs.start(keyed("sleep 60")).await.unwrap().into_inner();
    assert_eq!(procs.start(keyed("sleep 60")).await.unwrap().into_inner().id, first.id);
    let err = procs.start(keyed("sleep 61")).await.unwrap_err();
    assert_eq!((err.code(), reason(&err).as_str()), (tonic::Code::AlreadyExists, "REQUEST_ID_CONFLICT"));

    let named = pb::StartRequest { name: "n".into(), ..start_request(spec("sleep 60")) };
    procs.start(named.clone()).await.unwrap();
    let err = procs.start(named).await.unwrap_err();
    assert_eq!((err.code(), reason(&err).as_str()), (tonic::Code::AlreadyExists, "NAME_IN_USE"));
}

#[tokio::test]
async fn a_retried_exec_with_a_request_id_runs_the_command_once() {
    let d = start(&[]).await;
    let mut procs = ProcessesClient::new(d.channel.clone());
    let exec = pb::ExecRequest {
        spec: Some(spec("echo run >> count; cat count; exit 3")),
        request_id: "once".into(),
        ..Default::default()
    };
    let first = procs.exec(exec.clone()).await.unwrap().into_inner();
    let again = procs.exec(exec).await.unwrap().into_inner();
    assert_eq!(first.stdout, &b"run\n"[..]);
    assert_eq!(again.stdout, first.stdout, "the retry returns the first run's output");
    assert_eq!(again.exit.unwrap().exit_code, 3);
}

#[tokio::test]
async fn an_id_from_another_instance_is_reported_as_such() {
    let d = start(&[]).await;
    let mut procs = ProcessesClient::new(d.channel.clone());
    let p = procs.start(start_request(spec("true"))).await.unwrap().into_inner();
    let stale = pb::ProcessRef { instance_id: "an-earlier-instance".into(), ..by_id(&p.id) };
    let err = procs.get(pb::GetRequest { process: Some(stale) }).await.unwrap_err();
    assert_eq!((err.code(), reason(&err).as_str()), (tonic::Code::NotFound, "INSTANCE_CHANGED"));
    let current = pb::ProcessRef { instance_id: p.instance_id, ..by_id(&p.id) };
    procs.get(pb::GetRequest { process: Some(current) }).await.expect("the current instance's ids resolve");
}

#[tokio::test]
async fn starts_are_refused_while_frozen_and_configure_thaws() {
    let Some(cg) = TestCgroup::new() else { return };
    let d = start_in(Some(&cg), &[]).await;
    let mut procs = ProcessesClient::new(d.channel.clone());
    let mut system = SystemClient::new(d.channel.clone());
    procs.start(start_request(spec("sleep 60"))).await.unwrap();
    let frozen = system.freeze(pb::FreezeRequest { frozen: true, timeout: None }).await.unwrap().into_inner();
    assert_eq!(frozen.changed, 1);
    assert!(system.health(pb::HealthRequest {}).await.unwrap().into_inner().frozen);
    let err = procs.start(start_request(spec("true"))).await.unwrap_err();
    assert_eq!((err.code(), reason(&err).as_str()), (tonic::Code::FailedPrecondition, "FROZEN"));
    let exec = pb::ExecRequest { spec: Some(spec("true")), ..Default::default() };
    assert_eq!(reason(&procs.exec(exec).await.unwrap_err()), "FROZEN");

    let thaw = pb::ConfigureRequest { resumed: true, thaw: true, ..Default::default() };
    let r = system.configure(thaw).await.unwrap().into_inner();
    assert_eq!((r.thawed, r.generation), (1, 1));
    assert!(!system.health(pb::HealthRequest {}).await.unwrap().into_inner().frozen);
    procs.start(start_request(spec("true"))).await.expect("starts work again after the thaw");
}

/// With `--on-sigterm stay`, SIGTERM only reports the eviction. SIGINT
/// shuts down: processes are stopped while the listeners still serve, so
/// a client waiting on one learns why it ended, and axed exits cleanly.
#[tokio::test]
async fn sigterm_can_report_eviction_and_shutdown_stops_processes_before_the_listeners() {
    let mut d = start(&["--on-sigterm", "stay"]).await;
    let mut procs = ProcessesClient::new(d.channel.clone());
    let mut system = SystemClient::new(d.channel.clone());
    let p = procs.start(start_request(spec("sleep 60"))).await.unwrap().into_inner();
    let waiting = tokio::spawn(async move { wait(&mut procs, &p.id).await });
    // SAFETY: signals the daemon this test started.
    unsafe { libc::kill(d.child.id() as i32, libc::SIGTERM) };
    settle_async("SIGTERM reports the eviction", || {
        let mut system = system.clone();
        async move { system.health(pb::HealthRequest {}).await.unwrap().into_inner().eviction_pending }
    })
    .await;
    assert!(system.health(pb::HealthRequest {}).await.unwrap().into_inner().ready, "still serving after SIGTERM");

    // SAFETY: as above.
    unsafe { libc::kill(d.child.id() as i32, libc::SIGINT) };
    let ended = tokio::time::timeout(Duration::from_secs(10), waiting).await.unwrap().unwrap();
    assert_eq!(exit_reason(&ended), pb::ExitReason::Shutdown);
    assert!(d.child.wait().unwrap().success());
}

#[tokio::test]
async fn processes_get_the_shutdown_grace_to_exit_on_their_own() {
    let mut d = start(&["--shutdown-grace", "5s"]).await;
    let mut procs = ProcessesClient::new(d.channel.clone());
    let p =
        procs.start(start_request(spec("trap 'sleep 3; exit 7' TERM; sleep 60 & wait"))).await.unwrap().into_inner();
    let waiting = tokio::spawn(async move { wait(&mut procs, &p.id).await });
    tokio::time::sleep(Duration::from_millis(200)).await;
    // SAFETY: signals the daemon this test started.
    unsafe { libc::kill(d.child.id() as i32, libc::SIGINT) };
    let ended = tokio::time::timeout(Duration::from_secs(10), waiting).await.unwrap().unwrap();
    assert_eq!(ended.exit.unwrap().exit_code, 7, "exited on its own after 3 s instead of being killed");
    assert!(d.child.wait().unwrap().success());
}

#[tokio::test]
async fn mcp_is_served_only_on_mcp_listeners() {
    let d = start(&[]).await;
    let info = SystemClient::new(d.channel.clone()).info(pb::InfoRequest {}).await.unwrap().into_inner();
    assert!(!info.adapters.iter().any(|a| a == "mcp"), "{:?}", info.adapters);
    let rest = http(d.rest_port, "POST /mcp HTTP/1.1\r\n\r\n").await;
    assert!(rest.starts_with("HTTP/1.1 404"), "{rest}");

    let socket = d.root.path().join("mcp.sock");
    let d = start(&[&format!("--mcp-listen=unix://{}?auth=none", socket.display())]).await;
    let info = SystemClient::new(d.channel.clone()).info(pb::InfoRequest {}).await.unwrap().into_inner();
    assert!(info.adapters.iter().any(|a| a == "mcp"), "{:?}", info.adapters);
}
