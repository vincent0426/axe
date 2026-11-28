//! Drives a real axed binary over gRPC.

use std::net::TcpListener;
use std::process::{Child, Stdio};
use std::time::Duration;

use futures::StreamExt;
use axe_proto::axe::v1 as kpb;
use axe_proto::axe::v1::sessions_client::SessionsClient;
use axe_proto::process::v1 as ppb;
use axe_proto::process::v1::process_service_client::ProcessServiceClient;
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

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port()
}

async fn start() -> Daemon {
    let root = tempfile::tempdir().unwrap();
    let (grpc, rest) = (free_port(), free_port());
    #[allow(clippy::zombie_processes, reason = "Daemon::drop waits")]
    let child = std::process::Command::new(env!("CARGO_BIN_EXE_axed"))
        .args(["--listen-host", "127.0.0.1", "--cgroups", "off", "--log-format", "text"])
        .args(["--grpc-port", &grpc.to_string(), "--rest-port", &rest.to_string()])
        .arg("--root-dir")
        .arg(root.path())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let endpoint = format!("http://127.0.0.1:{grpc}");
    for _ in 0..100 {
        if let Ok(channel) = Channel::from_shared(endpoint.clone()).unwrap().connect().await {
            return Daemon { child, channel, _root: root };
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("axed did not start");
}

fn spawn_req(script: &str) -> kpb::SpawnRequest {
    kpb::SpawnRequest {
        config: Some(ppb::ProcessConfig {
            command: vec!["sh".into(), "-c".into(), script.into()],
            ..Default::default()
        }),
        ..Default::default()
    }
}

fn output(ev: &kpb::AttachEvent) -> Option<(u64, Vec<u8>)> {
    match &ev.event {
        Some(kpb::attach_event::Event::Output(o)) => Some((o.offset, o.data.to_vec())),
        _ => None,
    }
}

#[tokio::test]
async fn detached_process_survives_disconnect_and_replays_from_offset() {
    let d = start().await;
    let mut sessions = SessionsClient::new(d.channel.clone());
    let p = sessions.spawn(spawn_req("echo first; sleep 0.5; echo second; exit 4")).await.unwrap().into_inner();

    let mut first = sessions
        .attach(kpb::AttachRequest { process_id: p.process_id, ..Default::default() })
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

    let mut again = sessions
        .attach(kpb::AttachRequest { process_id: p.process_id, from_offset: Some(6), ..Default::default() })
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
        if let Some(kpb::attach_event::Event::Exit(p)) = ev.event {
            exit = p.exit;
        }
    }
    assert_eq!(rest, b"second\n");
    assert_eq!(exit.unwrap().exit_code, 4);

    let listed = sessions.list(kpb::ListRequest::default()).await.unwrap().into_inner();
    let record = listed.processes.iter().find(|x| x.process_id == p.process_id).unwrap();
    assert_eq!(record.state, kpb::State::Exited as i32);
    sessions.remove(kpb::RemoveRequest { process_id: p.process_id, kill: false }).await.unwrap();
    let gone = sessions.attach(kpb::AttachRequest { process_id: p.process_id, ..Default::default() }).await;
    assert_eq!(gone.unwrap_err().code(), tonic::Code::NotFound);
}

#[tokio::test]
async fn start_stream_disconnect_kills_the_process_tree() {
    let d = start().await;
    let mut process = ProcessServiceClient::new(d.channel.clone());
    let req = ppb::StartRequest {
        config: Some(ppb::ProcessConfig {
            command: vec!["sh".into(), "-c".into(), "sleep 60 & echo $!; wait".into()],
            ..Default::default()
        }),
        pty: None,
    };
    let mut stream = process.start(req).await.unwrap().into_inner();
    let mut grandchild = None;
    while let Some(ev) = stream.next().await {
        if let Some(ppb::start_response::Event::Stdout(b)) = ev.unwrap().event {
            grandchild = Some(String::from_utf8_lossy(&b).trim().parse::<i32>().unwrap());
            break;
        }
    }
    let grandchild = grandchild.unwrap();
    drop(stream);

    for _ in 0..100 {
        let alive = std::fs::read_to_string(format!("/proc/{grandchild}/stat")).is_ok_and(|s| !s.contains(") Z "));
        if !alive {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("grandchild {grandchild} survived the client disconnect");
}

#[tokio::test]
async fn lossy_attach_reports_dropped_output() {
    let d = start().await;
    let mut sessions = SessionsClient::new(d.channel.clone());
    let mut req = spawn_req("head -c 300000 /dev/zero");
    req.retain_bytes = 65536;
    let p = sessions.spawn(req).await.unwrap().into_inner();
    tokio::time::sleep(Duration::from_millis(300)).await;

    let mut stream = sessions
        .attach(kpb::AttachRequest {
            process_id: p.process_id,
            from_offset: Some(0),
            lossy: true,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    let mut gap = None;
    let mut bytes = 0;
    while let Some(ev) = stream.next().await {
        match ev.unwrap().event {
            Some(kpb::attach_event::Event::Gap(g)) => gap = Some((g.from_offset, g.to_offset)),
            Some(kpb::attach_event::Event::Output(o)) => bytes += o.data.len(),
            _ => {}
        }
    }
    assert_eq!(gap, Some((0, 300000 - 65536)));
    assert_eq!(bytes, 65536);
}
