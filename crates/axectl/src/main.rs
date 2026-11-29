//! axectl: command-line client for axed.

mod terminal;

use std::io::Write;
use std::time::Duration;

use clap::{Parser, Subcommand};
use futures::StreamExt;
use axe_proto::axe::v1 as kpb;
use axe_proto::axe::v1::sessions_client::SessionsClient;
use axe_proto::process::v1 as ppb;
use axe_proto::process::v1::process_service_client::ProcessServiceClient;
use axe_proto::watcher::v1 as wpb;
use axe_proto::watcher::v1::file_watcher_service_client::FileWatcherServiceClient;
use tokio::io::AsyncReadExt;
use tonic::metadata::MetadataValue;
use tonic::service::Interceptor;
use tonic::transport::{Channel, Endpoint};

#[derive(Parser)]
#[command(name = "axectl", version, about = "Control processes in a AXE sandbox")]
struct Cli {
    /// axed gRPC endpoint.
    #[arg(long, env = "AXE_ADDR", default_value = "http://127.0.0.1:9090", global = true)]
    addr: String,
    /// Bearer token for axed.
    #[arg(long, env = "AXE_TOKEN", hide_env_values = true, global = true)]
    token: Option<String>,
    #[command(subcommand)]
    command: Cmd,
}

#[derive(clap::Args)]
struct SpawnArgs {
    /// Allocate a pseudo-terminal.
    #[arg(short = 't', long)]
    tty: bool,
    /// Environment variable, KEY=VALUE. Repeatable.
    #[arg(short, long = "env", value_parser = key_value)]
    env: Vec<(String, String)>,
    /// Working directory inside the sandbox root.
    #[arg(short = 'w', long)]
    cwd: Option<String>,
    /// Command and arguments.
    #[arg(required = true, trailing_var_arg = true, allow_hyphen_values = true)]
    command: Vec<String>,
}

#[derive(Subcommand)]
enum Cmd {
    /// Run a detached process that survives disconnects. Prints its id.
    Run {
        #[command(flatten)]
        spawn: SpawnArgs,
        /// Attach right away (Ctrl-P Ctrl-Q detaches).
        #[arg(short, long)]
        attach: bool,
        /// Keep stdin open for later attaches.
        #[arg(short, long)]
        interactive: bool,
        /// Label, KEY=VALUE. Repeatable.
        #[arg(short, long = "label", value_parser = key_value)]
        label: Vec<(String, String)>,
        /// Kill the process tree after this long.
        #[arg(long, value_parser = humantime::parse_duration)]
        timeout: Option<Duration>,
        /// Memory ceiling in bytes.
        #[arg(long)]
        memory: Option<u64>,
        /// CPU limit in millicores (requires cgroups).
        #[arg(long)]
        cpus: Option<u32>,
        /// Output bytes to retain for replay.
        #[arg(long, default_value_t = 0)]
        retain: u64,
    },
    /// Run a process attached to this terminal; it dies if the client does.
    Exec {
        #[command(flatten)]
        spawn: SpawnArgs,
    },
    /// Attach to a process: replay retained output, then follow it.
    Attach {
        id: i32,
        /// Replay from this output offset instead of the oldest retained byte.
        #[arg(long)]
        from: Option<u64>,
        /// Never slow the process down; skipped output is reported.
        #[arg(long)]
        lossy: bool,
        /// Forward stdin.
        #[arg(short, long)]
        interactive: bool,
    },
    /// Print retained output.
    Logs {
        id: i32,
        /// Keep following output until the process exits.
        #[arg(short, long)]
        follow: bool,
        #[arg(long)]
        from: Option<u64>,
    },
    /// List processes.
    Ps {
        /// Only processes with this label, KEY=VALUE. Repeatable.
        #[arg(short, long = "label", value_parser = key_value)]
        label: Vec<(String, String)>,
    },
    /// Send a signal to a process group.
    Kill {
        id: i32,
        /// Signal name or number.
        #[arg(short, long, default_value = "TERM")]
        signal: String,
    },
    /// Forget a finished process.
    Rm {
        id: i32,
        /// Kill it first if it is still running.
        #[arg(short, long)]
        force: bool,
    },
    /// Print filesystem changes under a directory of the sandbox root.
    Watch {
        #[arg(default_value = ".")]
        path: String,
        /// Include subdirectories.
        #[arg(short, long)]
        recursive: bool,
    },
    /// Show daemon capabilities.
    Info,
}

fn key_value(s: &str) -> Result<(String, String), String> {
    s.split_once('=')
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .ok_or_else(|| format!("expected KEY=VALUE, got {s:?}"))
}

#[derive(Clone)]
struct Auth(Option<MetadataValue<tonic::metadata::Ascii>>);

impl Interceptor for Auth {
    fn call(&mut self, mut req: tonic::Request<()>) -> Result<tonic::Request<()>, tonic::Status> {
        if let Some(v) = &self.0 {
            req.metadata_mut().insert("authorization", v.clone());
        }
        Ok(req)
    }
}

type Intercepted = tonic::service::interceptor::InterceptedService<Channel, Auth>;

struct Clients {
    sessions: SessionsClient<Intercepted>,
    process: ProcessServiceClient<Intercepted>,
    watcher: FileWatcherServiceClient<Intercepted>,
}

async fn connect(cli: &Cli) -> Result<Clients, String> {
    let channel = Endpoint::from_shared(cli.addr.clone())
        .map_err(|e| format!("invalid address {}: {e}", cli.addr))?
        .connect_timeout(Duration::from_secs(5))
        .http2_keep_alive_interval(Duration::from_secs(20))
        .connect()
        .await
        .map_err(|e| format!("connect {}: {e}", cli.addr))?;
    let auth = match &cli.token {
        Some(t) => Some(format!("Bearer {t}").parse().map_err(|_| "token is not valid ASCII".to_string())?),
        None => None,
    };
    let auth = Auth(auth);
    Ok(Clients {
        sessions: SessionsClient::with_interceptor(channel.clone(), auth.clone()),
        process: ProcessServiceClient::with_interceptor(channel.clone(), auth.clone()),
        watcher: FileWatcherServiceClient::with_interceptor(channel, auth),
    })
}

fn main() {
    // Rust ignores SIGPIPE; restore the default so `axectl ps | head` exits
    // quietly instead of panicking on a closed stdout.
    // SAFETY: called before any threads start.
    unsafe { libc::signal(libc::SIGPIPE, libc::SIG_DFL) };
    let cli = Cli::parse();
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().expect("tokio runtime");
    let code = match runtime.block_on(run(cli)) {
        Ok(code) => code,
        Err(e) => {
            eprintln!("axectl: {e}");
            125
        }
    };
    let _ = std::io::stdout().flush();
    // A pending stdin read sits on a blocking thread that runtime shutdown
    // would wait for, so exit directly.
    std::process::exit(code.into());
}

fn config(spawn: &SpawnArgs) -> ppb::ProcessConfig {
    ppb::ProcessConfig {
        command: spawn.command.clone(),
        env_vars: spawn.env.iter().cloned().collect(),
        cwd: spawn.cwd.clone(),
    }
}

fn pty(tty: bool) -> Option<ppb::Pty> {
    tty.then(|| {
        let (cols, rows) = terminal::size().unwrap_or((80, 24));
        ppb::Pty { cols: cols as u32, rows: rows as u32 }
    })
}

async fn run(cli: Cli) -> Result<u8, String> {
    let mut c = connect(&cli).await?;
    match cli.command {
        Cmd::Run { spawn, attach, interactive, label, timeout, memory, cpus, retain } => {
            let limits = kpb::Limits {
                memory_bytes: memory,
                cpu_millis: cpus,
                timeout: timeout.and_then(|d| prost_types::Duration::try_from(d).ok()),
                ..kpb::Limits::default()
            };
            let p = c
                .sessions
                .spawn(kpb::SpawnRequest {
                    config: Some(config(&spawn)),
                    pty: pty(spawn.tty),
                    limits: Some(limits),
                    retain_bytes: retain,
                    labels: label.into_iter().collect(),
                    stdin: interactive || attach,
                })
                .await
                .map_err(status)?
                .into_inner();
            if !attach {
                println!("{}", p.process_id);
                return Ok(0);
            }
            eprintln!("axectl: attached to process {} (Ctrl-P Ctrl-Q detaches)", p.process_id);
            attach_to(&mut c, p.process_id, None, false, true).await
        }
        Cmd::Exec { spawn } => exec(&mut c, &spawn).await,
        Cmd::Attach { id, from, lossy, interactive } => attach_to(&mut c, id, from, lossy, interactive).await,
        Cmd::Logs { id, follow, from } => {
            let stream = c
                .sessions
                .attach(kpb::AttachRequest { process_id: id, from_offset: from, lossy: true, no_follow: !follow })
                .await
                .map_err(status)?
                .into_inner();
            // Reports its own success, like `docker logs`; `attach` is the
            // command that exits with the process's status.
            print_output(stream).await.map(|_| 0)
        }
        Cmd::Ps { label } => {
            let list = c
                .sessions
                .list(kpb::ListRequest { labels: label.into_iter().collect() })
                .await
                .map_err(status)?
                .into_inner();
            print_table(&list.processes);
            Ok(0)
        }
        Cmd::Kill { id, signal } => {
            let signal = parse_signal(&signal)?;
            c.sessions
                .signal(kpb::SignalRequest { process_id: id, signal, leader_only: false })
                .await
                .map_err(status)?;
            Ok(0)
        }
        Cmd::Rm { id, force } => {
            c.sessions.remove(kpb::RemoveRequest { process_id: id, kill: force }).await.map_err(status)?;
            Ok(0)
        }
        Cmd::Watch { path, recursive } => {
            let mut stream =
                c.watcher.watch_dir(wpb::WatchDirRequest { path, recursive }).await.map_err(status)?.into_inner();
            while let Some(ev) = stream.next().await {
                let ev = ev.map_err(status)?;
                let kind = wpb::FileEventType::try_from(ev.r#type).unwrap_or(wpb::FileEventType::Unspecified);
                match kind {
                    wpb::FileEventType::Error => println!("ERROR {}", ev.error),
                    k => println!("{} {}", k.as_str_name().trim_start_matches("FILE_EVENT_TYPE_"), ev.path),
                }
            }
            Ok(0)
        }
        Cmd::Info => {
            let i = c.sessions.info(kpb::InfoRequest {}).await.map_err(status)?.into_inner();
            println!("version        {}", i.version);
            println!("instance       {}", i.instance_id);
            println!("generation     {}", i.generation);
            println!("root           {}", i.root_dir);
            println!("pid1           {}", i.pid1);
            println!("subreaper      {}", i.subreaper);
            println!("cgroup         {}", if i.cgroup.is_empty() { "-" } else { &i.cgroup });
            println!("retain         {} (max {})", i.default_retain_bytes, i.max_retain_bytes);
            Ok(0)
        }
    }
}

fn status(s: tonic::Status) -> String {
    format!("{}: {}", code_name(s.code()), s.message())
}

fn code_name(c: tonic::Code) -> &'static str {
    match c {
        tonic::Code::NotFound => "not found",
        tonic::Code::InvalidArgument => "invalid argument",
        tonic::Code::PermissionDenied => "permission denied",
        tonic::Code::FailedPrecondition => "failed precondition",
        tonic::Code::Unauthenticated => "unauthenticated",
        tonic::Code::Unavailable => "unavailable",
        tonic::Code::ResourceExhausted => "resource exhausted",
        _ => "error",
    }
}

fn parse_signal(s: &str) -> Result<i32, String> {
    if let Ok(n) = s.parse::<i32>() {
        return Ok(n);
    }
    let name = s.trim_start_matches("SIG").to_ascii_uppercase();
    Ok(match name.as_str() {
        "HUP" => libc::SIGHUP,
        "INT" => libc::SIGINT,
        "QUIT" => libc::SIGQUIT,
        "KILL" => libc::SIGKILL,
        "USR1" => libc::SIGUSR1,
        "USR2" => libc::SIGUSR2,
        "TERM" => libc::SIGTERM,
        "STOP" => libc::SIGSTOP,
        "CONT" => libc::SIGCONT,
        "WINCH" => libc::SIGWINCH,
        _ => return Err(format!("unknown signal {s:?}")),
    })
}

fn print_table(ps: &[kpb::Process]) {
    println!("{:<6} {:<8} {:<10} {:<6} {:>10}  COMMAND", "ID", "PID", "STATE", "EXIT", "OUTPUT");
    for p in ps {
        let state = match kpb::State::try_from(p.state) {
            Ok(kpb::State::Running) => "running",
            Ok(kpb::State::Exited) => "exited",
            _ => "?",
        };
        let state = match &p.exit {
            Some(e) if e.oom_killed => "oom-killed",
            Some(e) if e.timed_out => "timed-out",
            _ => state,
        };
        let exit = p.exit.as_ref().map(|e| e.exit_code.to_string()).unwrap_or_else(|| "-".into());
        let pid = if p.pid > 0 { p.pid.to_string() } else { "-".into() };
        println!(
            "{:<6} {:<8} {:<10} {:<6} {:>10}  {}",
            p.process_id,
            pid,
            state,
            exit,
            p.output_end,
            p.command.join(" ")
        );
    }
}

/// Writes output events to stdout/stderr. Returns the exit code if the
/// stream reported one.
async fn print_output(mut stream: tonic::Streaming<kpb::AttachEvent>) -> Result<Option<u8>, String> {
    let mut stdout = std::io::stdout();
    let mut stderr = std::io::stderr();
    while let Some(ev) = stream.next().await {
        match ev.map_err(status)?.event {
            Some(kpb::attach_event::Event::Output(o)) => {
                if o.stream == kpb::OutputStream::Stderr as i32 {
                    let _ = stderr.write_all(&o.data);
                } else {
                    let _ = stdout.write_all(&o.data);
                    let _ = stdout.flush();
                }
            }
            Some(kpb::attach_event::Event::Gap(g)) => {
                eprintln!("axectl: {} bytes of output were dropped", g.to_offset - g.from_offset);
            }
            Some(kpb::attach_event::Event::Exit(p)) => {
                return Ok(p.exit.map(|e| e.exit_code.clamp(0, 255) as u8));
            }
            _ => {}
        }
    }
    Ok(None)
}

async fn exec(c: &mut Clients, spawn: &SpawnArgs) -> Result<u8, String> {
    let raw = spawn.tty && terminal::is_tty();
    let mut stream = c
        .process
        .start(ppb::StartRequest { config: Some(config(spawn)), pty: pty(spawn.tty) })
        .await
        .map_err(status)?
        .into_inner();
    let id = match stream.next().await {
        Some(Ok(ppb::StartResponse { event: Some(ppb::start_response::Event::Init(i)) })) => i.process_id,
        Some(Err(s)) => return Err(status(s)),
        _ => return Err("stream ended before the process started".into()),
    };
    let _guard = raw.then(terminal::RawMode::enable).transpose().map_err(|e| format!("terminal: {e}"))?;
    let input = tokio::spawn(forward_stdin(c.process.clone(), id, None, spawn.tty));
    if spawn.tty {
        tokio::spawn(forward_resize(c.process.clone(), id));
    }
    let mut stdout = std::io::stdout();
    let mut stderr = std::io::stderr();
    let mut code = 0;
    while let Some(ev) = stream.next().await {
        match ev.map_err(status)?.event {
            Some(ppb::start_response::Event::Stdout(b)) => {
                let _ = stdout.write_all(&b);
                let _ = stdout.flush();
            }
            Some(ppb::start_response::Event::Stderr(b)) => {
                let _ = stderr.write_all(&b);
            }
            Some(ppb::start_response::Event::Exit(e)) => code = e.exit_code.clamp(0, 255) as u8,
            _ => {}
        }
    }
    input.abort();
    Ok(code)
}

async fn attach_to(c: &mut Clients, id: i32, from: Option<u64>, lossy: bool, interactive: bool) -> Result<u8, String> {
    let stream = c
        .sessions
        .attach(kpb::AttachRequest { process_id: id, from_offset: from, lossy, no_follow: false })
        .await
        .map_err(status)?
        .into_inner();
    let mut stream = stream.peekable();
    let is_pty = match std::pin::Pin::new(&mut stream).peek().await {
        Some(Ok(kpb::AttachEvent { event: Some(kpb::attach_event::Event::Process(p)) })) => p.pty,
        _ => false,
    };
    let raw = interactive && is_pty && terminal::is_tty();
    let _guard = raw.then(terminal::RawMode::enable).transpose().map_err(|e| format!("terminal: {e}"))?;
    let (detach_tx, detach_rx) = tokio::sync::oneshot::channel();
    // Only an explicit Ctrl-P Ctrl-Q detaches; a dropped sender never does.
    let detached = async move {
        if detach_rx.await.is_err() {
            std::future::pending::<()>().await;
        }
    };
    tokio::pin!(detached);
    let input = interactive.then(|| tokio::spawn(forward_stdin(c.process.clone(), id, Some(detach_tx), is_pty)));
    if raw {
        tokio::spawn(forward_resize(c.process.clone(), id));
        let _ = c.process.resize_tty(resize_request(id)).await;
    }
    let mut stdout = std::io::stdout();
    let mut stderr = std::io::stderr();
    let code = loop {
        let ev = tokio::select! {
            ev = stream.next() => ev,
            () = &mut detached => {
                drop(_guard);
                eprintln!("\r\naxectl: detached from process {id}");
                return Ok(0);
            }
        };
        let Some(ev) = ev else { break 0 };
        match ev.map_err(status)?.event {
            Some(kpb::attach_event::Event::Output(o)) => {
                if o.stream == kpb::OutputStream::Stderr as i32 {
                    let _ = stderr.write_all(&o.data);
                } else {
                    let _ = stdout.write_all(&o.data);
                    let _ = stdout.flush();
                }
            }
            Some(kpb::attach_event::Event::Gap(g)) => {
                eprintln!("axectl: {} bytes of output were dropped", g.to_offset - g.from_offset);
            }
            Some(kpb::attach_event::Event::Exit(p)) => {
                break p.exit.map(|e| e.exit_code.clamp(0, 255) as u8).unwrap_or(0);
            }
            _ => {}
        }
    };
    if let Some(i) = input {
        i.abort();
    }
    Ok(code)
}

const CTRL_P: u8 = 0x10;
const CTRL_Q: u8 = 0x11;

/// Forwards local stdin to the process. With `detach`, Ctrl-P Ctrl-Q ends
/// the attachment instead of being forwarded. Without a terminal, EOF on
/// local stdin closes the process's stdin.
async fn forward_stdin(
    mut client: ProcessServiceClient<Intercepted>,
    id: i32,
    detach: Option<tokio::sync::oneshot::Sender<()>>,
    pty: bool,
) {
    let mut stdin = tokio::io::stdin();
    let mut buf = vec![0u8; 8192];
    let mut detach = detach;
    let mut armed = false;
    loop {
        let n = match stdin.read(&mut buf).await {
            Ok(0) | Err(_) => {
                if !pty {
                    let eof = ppb::WriteStdinRequest {
                        process_id: id,
                        payload: Some(ppb::write_stdin_request::Payload::Eof(())),
                    };
                    let _ = client.write_stdin(eof).await;
                }
                return;
            }
            Ok(n) => n,
        };
        let mut data = buf[..n].to_vec();
        if detach.is_some() {
            let mut out = Vec::with_capacity(data.len());
            for b in data {
                match (armed, b) {
                    (true, CTRL_Q) => {
                        if let Some(tx) = detach.take() {
                            let _ = tx.send(());
                        }
                        return;
                    }
                    (true, b) => {
                        out.push(CTRL_P);
                        armed = b == CTRL_P;
                        if !armed {
                            out.push(b);
                        }
                    }
                    (false, CTRL_P) => armed = true,
                    (false, b) => out.push(b),
                }
            }
            data = out;
        }
        if data.is_empty() {
            continue;
        }
        let req = ppb::WriteStdinRequest {
            process_id: id,
            payload: Some(ppb::write_stdin_request::Payload::Input(data.into())),
        };
        if client.write_stdin(req).await.is_err() {
            return;
        }
    }
}

fn resize_request(id: i32) -> ppb::ResizeTtyRequest {
    let (cols, rows) = terminal::size().unwrap_or((80, 24));
    ppb::ResizeTtyRequest { process_id: id, cols: cols as u32, rows: rows as u32 }
}

async fn forward_resize(mut client: ProcessServiceClient<Intercepted>, id: i32) {
    let Ok(mut winch) = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::window_change()) else { return };
    while winch.recv().await.is_some() {
        if client.resize_tty(resize_request(id)).await.is_err() {
            return;
        }
    }
}
