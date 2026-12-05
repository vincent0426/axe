//! axectl: command-line client for axed's native API.

mod connect;
mod terminal;

use std::io::Write;
use std::time::Duration;

use axe_proto::axe::v1 as pb;
use axe_proto::axe::v1::files_client::FilesClient;
use axe_proto::axe::v1::processes_client::ProcessesClient;
use axe_proto::axe::v1::system_client::SystemClient;
use axe_proto::size;
use clap::{Parser, Subcommand};
use futures::StreamExt;
use tokio::io::AsyncReadExt;
use tonic::metadata::MetadataValue;
use tonic::service::Interceptor;
use tonic::transport::Channel;
use tonic_types::StatusExt;

#[derive(Parser)]
#[command(name = "axectl", version, about = "Control processes and files through the AXE daemon")]
struct Cli {
    /// axed's gRPC endpoint: host:port, unix:///path or vsock://cid:port.
    #[arg(long, env = "AXE_ADDR", default_value = "127.0.0.1:9090", global = true)]
    addr: String,
    /// Bearer token for axed.
    #[arg(long, env = "AXE_TOKEN", hide_env_values = true, global = true)]
    token: Option<String>,
    #[command(subcommand)]
    command: Cmd,
}

#[derive(clap::Args)]
struct SpecArgs {
    /// Allocate a pseudo-terminal.
    #[arg(short = 't', long)]
    tty: bool,
    /// Environment variable, KEY=VALUE. Repeatable.
    #[arg(short, long = "env", value_parser = key_value)]
    env: Vec<(String, String)>,
    /// Working directory inside the sandbox root.
    #[arg(short = 'w', long, default_value = "")]
    cwd: String,
    /// Run as this user (name, uid or uid:gid).
    #[arg(short, long, default_value = "")]
    user: String,
    /// Kill the process tree after this much running time.
    #[arg(long, value_parser = axe_proto::duration::parse)]
    timeout: Option<Duration>,
    /// Memory ceiling: bytes, or a number with KiB, MiB or GiB.
    #[arg(long, value_parser = size::parse)]
    memory: Option<u64>,
    /// CPU limit as a number of CPUs, such as 0.5 or 2 (requires cgroups).
    #[arg(long, value_parser = cpus)]
    cpus: Option<u32>,
    /// Command and arguments.
    #[arg(required = true, trailing_var_arg = true, allow_hyphen_values = true)]
    command: Vec<String>,
}

#[derive(Subcommand)]
enum Cmd {
    /// Start a detached process that survives disconnects. Prints its id.
    Run {
        #[command(flatten)]
        spec: SpecArgs,
        /// Attach right away (with -t, Ctrl-P Ctrl-Q detaches).
        #[arg(short, long)]
        attach: bool,
        /// Keep stdin open for later attaches.
        #[arg(short, long)]
        interactive: bool,
        /// Name, unique among running processes.
        #[arg(long, default_value = "")]
        name: String,
        /// Label, KEY=VALUE. Repeatable.
        #[arg(short, long = "label", value_parser = key_value)]
        label: Vec<(String, String)>,
        /// Output to retain for replay: bytes, or a number with KiB, MiB or
        /// GiB. 0 takes the daemon's default.
        #[arg(long, default_value = "0", value_parser = size::parse)]
        retain: u64,
        /// Idempotency key: running again with the same key and command
        /// prints the first process's id instead of starting another.
        #[arg(long, default_value = "")]
        request_id: String,
    },
    /// Run a process attached to this terminal; it dies if the client does.
    Exec {
        #[command(flatten)]
        spec: SpecArgs,
    },
    /// Attach to a process (id or name): replay output, then follow it.
    Attach {
        process: String,
        /// Replay from this output offset instead of the oldest retained byte.
        #[arg(long)]
        from: Option<u64>,
        /// Never slow the process down; skipped output is reported.
        #[arg(long)]
        lossy: bool,
        /// Forward stdin. On a terminal process, Ctrl-P Ctrl-Q detaches.
        #[arg(short, long)]
        interactive: bool,
    },
    /// Print retained output of a process (id or name).
    Logs {
        process: String,
        /// Keep following output until the process exits.
        #[arg(short, long)]
        follow: bool,
        /// Start at this byte offset of the output instead of the oldest
        /// retained byte. `ps` shows how many bytes a process has written.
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
        process: String,
        /// Signal name or number.
        #[arg(short, long, default_value = "TERM")]
        signal: String,
    },
    /// Wait for a process to exit, print why it ended and its exit code,
    /// and exit with its status. With --port or --output, return once the
    /// process is ready instead, printing "running".
    Wait {
        process: String,
        /// Ready once something listens on this TCP port.
        #[arg(long, conflicts_with = "output")]
        port: Option<u32>,
        /// Ready once the output contains this text.
        #[arg(long)]
        output: Option<String>,
    },
    /// Forget a finished process.
    Rm {
        process: String,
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
    /// Freeze or thaw every process tree (requires cgroups).
    Freeze {
        /// Thaw instead of freezing.
        #[arg(long)]
        thaw: bool,
    },
    /// After restoring a snapshot: hand axed this host's wall time and fresh
    /// entropy, and record a resume.
    Resumed {
        /// Skip the entropy, which axed needs CAP_SYS_ADMIN to add.
        #[arg(long)]
        no_entropy: bool,
        /// Also thaw processes frozen before the snapshot.
        #[arg(long)]
        thaw: bool,
    },
    /// Show daemon state and capabilities.
    Info,
}

fn key_value(s: &str) -> Result<(String, String), String> {
    s.split_once('=')
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .ok_or_else(|| format!("expected KEY=VALUE, got {s:?}"))
}

/// Parses a CPU count into the millicores the API takes.
fn cpus(s: &str) -> Result<u32, String> {
    let n: f64 = s.parse().map_err(|_| format!("invalid CPU count {s:?}: expected a number like 0.5 or 2"))?;
    let millis = (n * 1000.0).round();
    if millis.is_nan() || millis < 1.0 {
        return Err(format!("invalid CPU count {s:?}: must be at least 0.001"));
    }
    if millis > f64::from(u32::MAX) {
        return Err(format!("CPU count {s:?} is too large"));
    }
    Ok(millis as u32)
}

/// Process ids are 32 hex digits; anything else is a name.
fn process_ref(s: &str) -> pb::ProcessRef {
    let is_id = s.len() == 32 && s.bytes().all(|b| b.is_ascii_hexdigit());
    pb::ProcessRef {
        r#ref: Some(if is_id { pb::process_ref::Ref::Id(s.into()) } else { pb::process_ref::Ref::Name(s.into()) }),
        ..Default::default()
    }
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
    processes: ProcessesClient<Intercepted>,
    files: FilesClient<Intercepted>,
    system: SystemClient<Intercepted>,
}

async fn clients(cli: &Cli) -> Result<Clients, String> {
    let channel = connect::channel(&cli.addr).await?;
    let auth = match &cli.token {
        Some(t) => Some(format!("Bearer {t}").parse().map_err(|_| "token must be printable ASCII".to_string())?),
        None => None,
    };
    let auth = Auth(auth);
    Ok(Clients {
        processes: ProcessesClient::with_interceptor(channel.clone(), auth.clone()),
        files: FilesClient::with_interceptor(channel.clone(), auth.clone()),
        system: SystemClient::with_interceptor(channel, auth),
    })
}

fn main() {
    // Rust ignores SIGPIPE; restore the default so `axectl ps | head` exits
    // quietly instead of panicking on a closed stdout.
    // SAFETY: called before any threads start.
    unsafe { libc::signal(libc::SIGPIPE, libc::SIG_DFL) };
    let cli = Cli::parse();
    #[allow(clippy::expect_used, reason = "startup, before any input is read")]
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().expect("tokio runtime");
    let code = match runtime.block_on(async {
        tokio::select! {
            result = run(cli) => result,
            code = interrupted() => Ok(code),
        }
    }) {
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

/// Resolves with the shell's exit code on SIGINT or SIGTERM. Handling them
/// explicitly matters when axectl is a container's PID 1, where the kernel
/// drops signals that have no handler. Dropping the command on return
/// restores the terminal; in raw mode Ctrl-C reaches the remote process as
/// input instead.
async fn interrupted() -> u8 {
    use tokio::signal::unix::{SignalKind, signal};
    let (Ok(mut int), Ok(mut term)) = (signal(SignalKind::interrupt()), signal(SignalKind::terminate())) else {
        return std::future::pending().await;
    };
    tokio::select! {
        _ = int.recv() => 130,
        _ = term.recv() => 143,
    }
}

fn spec(a: &SpecArgs, stdin: bool) -> pb::Spec {
    let terminal = a.tty.then(|| {
        let (cols, rows) = terminal::size().unwrap_or((80, 24));
        pb::Terminal { cols: cols as u32, rows: rows as u32 }
    });
    pb::Spec {
        command: a.command.clone(),
        env: a.env.iter().cloned().collect(),
        cwd: a.cwd.clone(),
        terminal,
        stdin,
        limits: Some(pb::Limits {
            memory_bytes: a.memory,
            cpu_millis: a.cpus,
            timeout: a.timeout.and_then(|d| prost_types::Duration::try_from(d).ok()),
            ..pb::Limits::default()
        }),
        user: a.user.clone(),
    }
}

async fn run(cli: Cli) -> Result<u8, String> {
    let mut c = clients(&cli).await?;
    match cli.command {
        Cmd::Run { spec: s, attach, interactive, name, label, retain, request_id } => {
            let p = c
                .processes
                .start(pb::StartRequest {
                    spec: Some(spec(&s, interactive || attach)),
                    name,
                    request_id,
                    labels: label.into_iter().collect(),
                    retain_bytes: retain,
                })
                .await
                .map_err(status)?
                .into_inner();
            if !attach {
                println!("{}", p.id);
                return Ok(0);
            }
            let hint = if s.tty { " (Ctrl-P Ctrl-Q detaches)" } else { "" };
            eprintln!("axectl: attached to process {}{hint}", p.id);
            attach_to(&mut c, &p.id, None, false, true).await
        }
        Cmd::Exec { spec: s } => {
            let stream = c
                .processes
                .run(pb::RunRequest {
                    start: Some(pb::StartRequest { spec: Some(spec(&s, true)), ..Default::default() }),
                    ..Default::default()
                })
                .await
                .map_err(status)?
                .into_inner();
            follow(&mut c, stream, true, false).await
        }
        Cmd::Attach { process, from, lossy, interactive } => {
            attach_to(&mut c, &process, from, lossy, interactive).await
        }
        Cmd::Logs { process, follow: keep, from } => {
            let mut stream = c
                .processes
                .attach(pb::AttachRequest {
                    process: Some(process_ref(&process)),
                    from_offset: from,
                    lossy: true,
                    no_follow: !keep,
                    ..Default::default()
                })
                .await
                .map_err(status)?
                .into_inner();
            while let Some(ev) = stream.next().await {
                print_event(ev.map_err(status)?);
            }
            // Reports its own success, like `docker logs`; `attach` and
            // `wait` exit with the process's status.
            Ok(0)
        }
        Cmd::Ps { label } => {
            let list = c
                .processes
                .list(pb::ListRequest { labels: label.into_iter().collect() })
                .await
                .map_err(status)?
                .into_inner();
            print_table(&list.processes);
            Ok(0)
        }
        Cmd::Kill { process, signal } => {
            let signal = parse_signal(&signal)?;
            c.processes
                .signal(pb::SignalRequest { process: Some(process_ref(&process)), signal, leader_only: false })
                .await
                .map_err(status)?;
            Ok(0)
        }
        Cmd::Wait { process, port, output } => {
            use pb::wait_request::Ready;
            let ready = port.map(Ready::ReadyPort).or(output.map(Ready::ReadyOutput));
            let req = pb::WaitRequest { process: Some(process_ref(&process)), ready };
            let p = c.processes.wait(req).await.map_err(status)?.into_inner();
            println!("{} {}", state(&p), p.exit.as_ref().map_or(0, |e| e.exit_code));
            Ok(exit_code(&p))
        }
        Cmd::Rm { process, force } => {
            c.processes
                .remove(pb::RemoveRequest { process: Some(process_ref(&process)), kill: force })
                .await
                .map_err(status)?;
            Ok(0)
        }
        Cmd::Watch { path, recursive } => {
            let mut stream = c
                .files
                .watch(pb::WatchRequest { path, recursive, ..Default::default() })
                .await
                .map_err(status)?
                .into_inner();
            while let Some(ev) = stream.next().await {
                match ev.map_err(status)?.event {
                    Some(pb::watch_event::Event::Change(ch)) => {
                        let kind = pb::ChangeKind::try_from(ch.kind).unwrap_or(pb::ChangeKind::Unspecified);
                        println!("{} {}", kind.as_str_name().trim_start_matches("CHANGE_KIND_"), ch.path);
                    }
                    Some(pb::watch_event::Event::Error(e)) => {
                        eprintln!("axectl: watch: {}", e.message);
                        if e.terminal {
                            return Ok(1);
                        }
                    }
                    _ => {}
                }
            }
            Ok(0)
        }
        Cmd::Freeze { thaw } => {
            let r =
                c.system.freeze(pb::FreezeRequest { frozen: !thaw, timeout: None }).await.map_err(status)?.into_inner();
            println!("{} of {} process trees {}", r.changed, r.total, if thaw { "thawed" } else { "frozen" });
            Ok(0)
        }
        Cmd::Resumed { no_entropy, thaw } => {
            let mut entropy = vec![0; if no_entropy { 0 } else { 64 }];
            rustix::rand::getrandom(&mut entropy, rustix::rand::GetRandomFlags::empty()).map_err(|e| e.to_string())?;
            let req = pb::ConfigureRequest {
                wall_time: Some(std::time::SystemTime::now().into()),
                entropy: entropy.into(),
                resumed: true,
                thaw,
            };
            let r = c.system.configure(req).await.map_err(status)?.into_inner();
            let step = r.clock_correction.unwrap_or_default();
            let entropy = match (no_entropy, r.entropy_added) {
                (true, _) => "",
                (false, true) => ", entropy added",
                (false, false) => ", entropy not added (axed needs CAP_SYS_ADMIN)",
            };
            let thawed = if thaw { format!(", {} process trees thawed", r.thawed) } else { String::new() };
            println!(
                "generation {}, clock stepped {:.3}s{entropy}{thawed}",
                r.generation,
                step.seconds as f64 + f64::from(step.nanos) / 1e9
            );
            Ok(0)
        }
        Cmd::Info => {
            let i = c.system.info(pb::InfoRequest {}).await.map_err(status)?.into_inner();
            let h = c.system.health(pb::HealthRequest {}).await.map_err(status)?.into_inner();
            println!("version        {}", i.version);
            println!("instance       {}", i.instance_id);
            println!("generation     {}", i.generation);
            println!("ready          {}", h.ready);
            println!("eviction       {}", if h.eviction_pending { "pending" } else { "-" });
            println!("frozen         {}", h.frozen);
            println!("root           {}", i.root_dir);
            println!("pid1           {}", i.pid1);
            println!("subreaper      {}", i.subreaper);
            println!("cgroup         {}", if i.cgroup.is_empty() { "-" } else { &i.cgroup });
            println!("retain         {} (max {})", i.default_retain_bytes, i.max_retain_bytes);
            println!("budget         {} bytes, {} processes", i.output_budget_bytes, i.max_processes);
            println!("capture        {} bytes", i.capture_budget_bytes);
            println!("freeze         {}", i.freeze);
            println!("adapters       {}", list(&i.adapters));
            println!("features       {}", list(&i.features));
            println!("defaults       {}", limits(i.default_limits.as_ref()));
            println!("maximums       {}", limits(i.max_limits.as_ref()));
            Ok(0)
        }
    }
}

fn status(s: tonic::Status) -> String {
    let what = match s.code() {
        tonic::Code::NotFound => "not found",
        tonic::Code::InvalidArgument => "invalid argument",
        tonic::Code::PermissionDenied => "permission denied",
        tonic::Code::FailedPrecondition => "failed precondition",
        tonic::Code::AlreadyExists => "already exists",
        tonic::Code::Unauthenticated => "unauthenticated",
        tonic::Code::Unavailable => "unavailable",
        tonic::Code::ResourceExhausted => "resource exhausted",
        _ => "error",
    };
    match s.get_details_error_info() {
        Some(info) => format!("{what} ({}): {}", info.reason, s.message()),
        None => format!("{what}: {}", s.message()),
    }
}

fn list(items: &[String]) -> String {
    if items.is_empty() { "-".into() } else { items.join(", ") }
}

fn limits(l: Option<&pb::Limits>) -> String {
    let Some(l) = l else { return "-".into() };
    let mut out = Vec::new();
    if let Some(t) = l.timeout.and_then(|d| Duration::try_from(d).ok()) {
        out.push(format!("timeout {}", axe_proto::duration::format(t)));
    }
    if let Some(m) = l.memory_bytes {
        out.push(format!("memory {}", bytes(m)));
    }
    if let Some(t) = l.max_tasks {
        out.push(format!("tasks {t}"));
    }
    if out.is_empty() { "-".into() } else { out.join(", ") }
}

fn bytes(n: u64) -> String {
    const UNITS: [(u64, &str); 3] = [(1 << 30, "GiB"), (1 << 20, "MiB"), (1 << 10, "KiB")];
    match UNITS.iter().find(|(size, _)| n >= *size) {
        Some((size, unit)) => format!("{:.1}{unit}", n as f64 / *size as f64),
        None => format!("{n}B"),
    }
}

/// A running process's state, or why an exited one ended.
fn state(p: &pb::Process) -> &'static str {
    if p.state == pb::State::Running as i32 {
        return "running";
    }
    match p.exit.as_ref().and_then(|e| pb::ExitReason::try_from(e.reason).ok()) {
        Some(pb::ExitReason::Signaled) => "signaled",
        Some(pb::ExitReason::TimedOut) => "timed-out",
        Some(pb::ExitReason::OomKilled) => "oom-killed",
        Some(pb::ExitReason::Killed) => "killed",
        Some(pb::ExitReason::OwnerGone) => "owner-gone",
        Some(pb::ExitReason::Shutdown) => "shutdown",
        Some(pb::ExitReason::Unknown) => "unknown",
        _ => "exited",
    }
}

/// CPU seconds and memory: in use now while running, the peak after exit.
/// Figures that cover only the leader, for a process without a cgroup, end
/// in `*`.
fn usage(p: &pb::Process) -> (String, String) {
    let Some(u) = &p.usage else { return ("-".into(), "-".into()) };
    let secs = |d: Option<prost_types::Duration>| d.map_or(0.0, |d| d.seconds as f64 + f64::from(d.nanos) / 1e9);
    let mark = if u.scope == pb::UsageScope::Leader as i32 { "*" } else { "" };
    let memory = if p.state == pb::State::Running as i32 { u.memory_bytes } else { u.peak_memory_bytes };
    let memory = if memory == 0 { "-".into() } else { format!("{}{mark}", bytes(memory)) };
    (format!("{:.1}{mark}", secs(u.user_cpu) + secs(u.system_cpu)), memory)
}

fn parse_signal(s: &str) -> Result<i32, String> {
    if let Ok(n) = s.parse::<i32>() {
        return Ok(n);
    }
    let name = s.to_ascii_uppercase();
    Ok(match name.strip_prefix("SIG").unwrap_or(&name) {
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

fn exit_code(p: &pb::Process) -> u8 {
    p.exit.as_ref().map(|e| e.exit_code.clamp(0, 255) as u8).unwrap_or(0)
}

fn print_table(ps: &[pb::Process]) {
    println!(
        "{:<32}  {:<12} {:<8} {:<10} {:<5} {:>7} {:>9} {:>9}  COMMAND",
        "ID", "NAME", "PID", "STATE", "EXIT", "CPU", "MEM", "OUTPUT"
    );
    for p in ps {
        let exit = p.exit.as_ref().map(|e| e.exit_code.to_string()).unwrap_or_else(|| "-".into());
        let pid = if p.pid > 0 { p.pid.to_string() } else { "-".into() };
        let name = if p.name.is_empty() { "-" } else { &p.name };
        let (cpu, mem) = usage(p);
        println!(
            "{:<32}  {:<12} {:<8} {:<10} {:<5} {:>7} {:>9} {:>9}  {}",
            p.id,
            name,
            pid,
            state(p),
            exit,
            cpu,
            mem,
            p.output_end,
            p.command.join(" ")
        );
    }
}

/// Writes an output event to stdout or stderr. Returns the exit code when
/// the event is the process's exit.
fn print_event(ev: pb::ProcessEvent) -> Option<u8> {
    match ev.event? {
        pb::process_event::Event::Output(o) => {
            if o.stream == pb::OutputStream::Stderr as i32 {
                let _ = std::io::stderr().write_all(&o.data);
            } else {
                let mut out = std::io::stdout();
                let _ = out.write_all(&o.data);
                let _ = out.flush();
            }
            None
        }
        pb::process_event::Event::Gap(g) => {
            eprintln!("axectl: {} bytes of output were dropped", g.to_offset - g.from_offset);
            None
        }
        pb::process_event::Event::Exited(p) => Some(exit_code(&p)),
        pb::process_event::Event::Started(_) | pb::process_event::Event::Heartbeat(_) => None,
    }
}

async fn attach_to(
    c: &mut Clients,
    process: &str,
    from: Option<u64>,
    lossy: bool,
    interactive: bool,
) -> Result<u8, String> {
    let stream = c
        .processes
        .attach(pb::AttachRequest {
            process: Some(process_ref(process)),
            from_offset: from,
            lossy,
            ..Default::default()
        })
        .await
        .map_err(status)?
        .into_inner();
    follow(c, stream, interactive, true).await
}

/// Follows a process event stream, forwarding stdin and terminal size when
/// interactive. With `detachable` and a terminal, Ctrl-P Ctrl-Q leaves the
/// process running.
async fn follow(
    c: &mut Clients,
    stream: tonic::Streaming<pb::ProcessEvent>,
    interactive: bool,
    detachable: bool,
) -> Result<u8, String> {
    let mut stream = stream.peekable();
    let started = match std::pin::Pin::new(&mut stream).peek().await {
        Some(Ok(pb::ProcessEvent { event: Some(pb::process_event::Event::Started(p)) })) => p.clone(),
        Some(Err(s)) => return Err(status(s.clone())),
        _ => return Err("stream ended before the process was described".into()),
    };
    let target = pb::ProcessRef { r#ref: Some(pb::process_ref::Ref::Id(started.id.clone())), ..Default::default() };
    let raw = interactive && started.terminal && terminal::is_tty();
    let guard = raw.then(terminal::RawMode::enable).transpose().map_err(|e| format!("terminal: {e}"))?;
    let (detach_tx, detach_rx) = tokio::sync::oneshot::channel();
    // Only an explicit Ctrl-P Ctrl-Q detaches; a dropped sender never does.
    let detached = async move {
        if detach_rx.await.is_err() {
            std::future::pending::<()>().await;
        }
    };
    tokio::pin!(detached);
    let input = interactive.then(|| {
        tokio::spawn(forward_stdin(
            c.processes.clone(),
            target.clone(),
            (detachable && started.terminal).then_some(detach_tx),
        ))
    });
    if raw {
        tokio::spawn(forward_resize(c.processes.clone(), target.clone()));
        let _ = c.processes.resize(resize_request(&target)).await;
    }
    let code = loop {
        let ev = tokio::select! {
            ev = stream.next() => ev,
            () = &mut detached => {
                drop(guard);
                eprintln!("\r\naxectl: detached from process {}", started.id);
                return Ok(0);
            }
        };
        // The daemon always ends a followed stream with the exit; without
        // it the connection was lost and the outcome is unknown.
        let Some(ev) = ev else { return Err("the stream ended before the process exited".into()) };
        if let Some(code) = print_event(ev.map_err(status)?) {
            break code;
        }
    };
    if let Some(i) = input {
        i.abort();
    }
    Ok(code)
}

const CTRL_P: u8 = 0x10;
const CTRL_Q: u8 = 0x11;

/// Forwards local stdin to the process, ending its input on local EOF (on
/// a terminal the daemon writes ^D). With `detach`, Ctrl-P Ctrl-Q stops
/// forwarding and signals it instead.
async fn forward_stdin(
    mut client: ProcessesClient<Intercepted>,
    target: pb::ProcessRef,
    mut detach: Option<tokio::sync::oneshot::Sender<()>>,
) {
    let mut stdin = tokio::io::stdin();
    let mut buf = vec![0u8; 8192];
    let mut armed = false;
    loop {
        let n = match stdin.read(&mut buf).await {
            Ok(0) | Err(_) => {
                // A Ctrl-P held back for a possible Ctrl-Q is input after all.
                let data = if armed { vec![CTRL_P] } else { Vec::new() };
                let eof = pb::WriteInputRequest {
                    process: Some(target.clone()),
                    data: data.into(),
                    eof: true,
                    ..Default::default()
                };
                let _ = client.write_input(eof).await;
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
        let req = pb::WriteInputRequest { process: Some(target.clone()), data: data.into(), ..Default::default() };
        if client.write_input(req).await.is_err() {
            return;
        }
    }
}

fn resize_request(target: &pb::ProcessRef) -> pb::ResizeRequest {
    let (cols, rows) = terminal::size().unwrap_or((80, 24));
    pb::ResizeRequest { process: Some(target.clone()), cols: cols as u32, rows: rows as u32 }
}

async fn forward_resize(mut client: ProcessesClient<Intercepted>, target: pb::ProcessRef) {
    let Ok(mut winch) = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::window_change()) else { return };
    while winch.recv().await.is_some() {
        if client.resize(resize_request(&target)).await.is_err() {
            return;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::pin::Pin;

    use futures::Stream;
    use tonic::{Request, Response, Status, Streaming};

    use super::*;

    type Events = Pin<Box<dyn Stream<Item = Result<pb::ProcessEvent, Status>> + Send>>;

    /// A daemon whose attach streams end after `Started`, as when the
    /// connection drops before the process exits.
    struct Cut;

    fn no<T>() -> Result<Response<T>, Status> {
        Err(Status::unimplemented("not in this test"))
    }

    #[tonic::async_trait]
    impl pb::processes_server::Processes for Cut {
        type RunStream = Events;
        type AttachStream = Events;

        async fn attach(&self, _: Request<pb::AttachRequest>) -> Result<Response<Events>, Status> {
            let started = pb::ProcessEvent {
                event: Some(pb::process_event::Event::Started(pb::Process { id: "p".into(), ..Default::default() })),
            };
            Ok(Response::new(Box::pin(futures::stream::iter([Ok(started)]))))
        }
        async fn start(&self, _: Request<pb::StartRequest>) -> Result<Response<pb::Process>, Status> {
            no()
        }
        async fn run(&self, _: Request<pb::RunRequest>) -> Result<Response<Events>, Status> {
            no()
        }
        async fn exec(&self, _: Request<pb::ExecRequest>) -> Result<Response<pb::ExecResponse>, Status> {
            no()
        }
        async fn wait(&self, _: Request<pb::WaitRequest>) -> Result<Response<pb::Process>, Status> {
            no()
        }
        async fn get(&self, _: Request<pb::GetRequest>) -> Result<Response<pb::Process>, Status> {
            no()
        }
        async fn list(&self, _: Request<pb::ListRequest>) -> Result<Response<pb::ListResponse>, Status> {
            no()
        }
        async fn write_input(
            &self,
            _: Request<pb::WriteInputRequest>,
        ) -> Result<Response<pb::WriteInputResponse>, Status> {
            no()
        }
        async fn stream_input(
            &self,
            _: Request<Streaming<pb::InputChunk>>,
        ) -> Result<Response<pb::WriteInputResponse>, Status> {
            no()
        }
        async fn signal(&self, _: Request<pb::SignalRequest>) -> Result<Response<pb::SignalResponse>, Status> {
            no()
        }
        async fn resize(&self, _: Request<pb::ResizeRequest>) -> Result<Response<pb::ResizeResponse>, Status> {
            no()
        }
        async fn remove(&self, _: Request<pb::RemoveRequest>) -> Result<Response<pb::RemoveResponse>, Status> {
            no()
        }
    }

    /// Without the exit, the process's outcome is unknown, which is an
    /// error, not success.
    #[tokio::test]
    async fn a_stream_that_ends_without_the_exit_fails() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let incoming = futures::stream::unfold(listener, |l| async move { Some((l.accept().await.map(|c| c.0), l)) });
        tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(pb::processes_server::ProcessesServer::new(Cut))
                .serve_with_incoming(incoming),
        );
        let channel = Channel::from_shared(format!("http://{addr}")).unwrap().connect_lazy();
        let auth = Auth(None);
        let mut c = Clients {
            processes: ProcessesClient::with_interceptor(channel.clone(), auth.clone()),
            files: FilesClient::with_interceptor(channel.clone(), auth.clone()),
            system: SystemClient::with_interceptor(channel, auth),
        };
        let err = attach_to(&mut c, "p", None, false, false).await.unwrap_err();
        assert!(err.contains("ended before the process exited"), "{err}");
    }

    #[test]
    fn cpus() {
        for (s, want) in [("2", 2000), ("0.5", 500), ("1.25", 1250), ("0.001", 1)] {
            assert_eq!(super::cpus(s), Ok(want), "{s}");
        }
        for s in ["", "0", "-1", "0.0001", "NaN", "inf", "1e10", "2c"] {
            assert!(super::cpus(s).is_err(), "{s} should be refused");
        }
    }
}
