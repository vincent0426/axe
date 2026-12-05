//! axed: the AXE daemon.
//!
//! Serves AXE's native API (`axe.v1`) on every `--listen` endpoint (TCP,
//! Unix socket, vsock or an inherited descriptor). With `--agent-sandbox`
//! (the default) it is also a drop-in sandboxd: it takes sandboxd's flags
//! and serves the Kubernetes Agent Sandbox runtime API on `--grpc-port` and
//! `--rest-port`.

mod adapters;
mod auth;
mod errors;
mod exec;
mod fileio;
mod listen;
mod native;
mod policy;
mod timefmt;
mod watching;

use std::net::{IpAddr, SocketAddr};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use axe::fs::Root;
use axe::{Config, Limits, Supervisor, User};
use axe_proto::axe::v1::files_server::FilesServer;
use axe_proto::axe::v1::processes_server::ProcessesServer;
use axe_proto::axe::v1::system_server::SystemServer;
use axe_proto::process::v1::process_service_server::ProcessServiceServer;
use axe_proto::watcher::v1::file_watcher_service_server::FileWatcherServiceServer;
use axe_proto::{duration, size};
use clap::Parser;
use tokio::net::TcpListener;
use tokio::sync::watch;

use crate::adapters::agent_sandbox::{self, flags};
use crate::listen::{Endpoint, Listen};

#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
enum OnSigterm {
    /// Stop processes and exit.
    Shutdown,
    /// Keep running and report eviction_pending, so the platform can
    /// suspend the sandbox instead of losing it (Agent Substrate's eviction
    /// contract). SIGINT still shuts down.
    Stay,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
enum CgroupMode {
    /// Use cgroups when the daemon owns a writable cgroup v2 subtree.
    Auto,
    Off,
    /// Refuse to start without cgroups.
    Required,
}

#[derive(Debug, Parser)]
#[command(name = "axed", version, about = "AXE sandbox execution daemon")]
struct Args {
    /// Native API endpoint: tcp://host:port, unix:///path, vsock://cid:port
    /// or fd://N, with ?auth=none to skip the token on non-TCP channels.
    /// Repeatable. Defaults to tcp://LISTEN_HOST:GRPC_PORT.
    #[arg(long = "listen", value_name = "URI")]
    listen: Vec<Listen>,
    /// Serve the Kubernetes Agent Sandbox (sandboxd) API: its gRPC services
    /// on every listener and its REST API on --rest-port.
    #[arg(long, default_value_t = true, action = clap::ArgAction::Set)]
    agent_sandbox: bool,
    /// Serve Agent Substrate's guest API (ateenv.v1alpha) on every listener.
    #[arg(long)]
    agent_substrate: bool,
    /// Serve the Model Context Protocol, tools for agents to run commands
    /// and handle files, at /mcp on this endpoint. Takes the same URIs as
    /// --listen. Repeatable. Off unless given.
    #[arg(long = "mcp-listen", value_name = "URI")]
    mcp_listen: Vec<Listen>,
    /// What SIGTERM does.
    #[arg(long, value_enum, default_value = "shutdown")]
    on_sigterm: OnSigterm,
    /// Interface for the default listeners. Use 127.0.0.1 for loopback only.
    #[arg(long, default_value = "0.0.0.0", value_parser = flags::listen_host)]
    listen_host: IpAddr,
    /// Port of the default gRPC listener.
    #[arg(long, default_value_t = 9090, value_parser = clap::value_parser!(u16).range(1..))]
    grpc_port: u16,
    /// Close gRPC connections that have no call open and receive nothing
    /// but keepalive pings for this long. 0 for no limit.
    #[arg(long, default_value = "5m", value_parser = duration::parse)]
    grpc_idle_timeout: Duration,
    /// Directory file operations and working directories are confined to.
    #[arg(long, default_value = "/workspace")]
    root_dir: PathBuf,
    /// Bound on graceful shutdown.
    #[arg(long, default_value = "10s", value_parser = duration::parse)]
    shutdown_timeout: Duration,
    /// How long processes get to exit after SIGTERM on shutdown before
    /// they are killed. At most --shutdown-timeout.
    #[arg(long, default_value = "2s", value_parser = duration::parse)]
    shutdown_grace: Duration,
    /// Hex SHA-256 of the bearer token required on every call except
    /// GET /v1/health.
    #[arg(long, conflicts_with = "auth_token_file")]
    auth_token_sha256: Option<String>,
    /// File holding the bearer token (for example a mounted Secret).
    #[arg(long)]
    auth_token_file: Option<PathBuf>,
    /// Whether to place each process in its own cgroup.
    #[arg(long, value_enum, default_value = "auto")]
    cgroups: CgroupMode,
    /// Output kept per process for replay, unless a client asks for more.
    #[arg(long, value_name = "SIZE", default_value = "1MiB", value_parser = size::parse_usize)]
    retain: usize,
    /// Most output a client may ask to keep per process.
    #[arg(long, value_name = "SIZE", default_value = "64MiB", value_parser = size::parse_usize)]
    max_retain: usize,
    /// Finished detached processes kept for reattach.
    #[arg(long, default_value_t = 256)]
    max_finished: usize,
    /// Ceiling on output retention reserved across all processes.
    #[arg(long, value_name = "SIZE", default_value = "256MiB", value_parser = size::parse_usize)]
    output_budget: usize,
    /// Ceiling on output buffered by all unary executions at once, on top
    /// of --output-budget.
    #[arg(long, value_name = "SIZE", default_value = "256MiB", value_parser = size::parse_usize)]
    capture_budget: usize,
    /// Most processes tracked at once, running or finished.
    #[arg(long, default_value_t = 1024)]
    max_processes: usize,
    /// oom_score_adj each supervised process sets for itself before it
    /// execs, so the kernel's OOM killer picks it before axed.
    #[arg(long, default_value_t = 500, allow_negative_numbers = true, value_parser = clap::value_parser!(i32).range(-1000..=1000))]
    child_oom_score_adj: i32,
    /// User to run processes as when a request names none: a name, uid
    /// or uid:gid. Checked at startup.
    #[arg(long, value_name = "USER")]
    default_user: Option<String>,
    /// Timeout for a process whose request sets none. Off by default.
    #[arg(long, value_name = "DURATION", value_parser = duration::parse)]
    default_timeout: Option<Duration>,
    /// Memory limit for a process whose request sets none. Off by default.
    #[arg(long, value_name = "SIZE", value_parser = size::parse)]
    default_memory: Option<u64>,
    /// Task limit for a process whose request sets none. Off by default.
    #[arg(long, value_name = "N")]
    default_max_tasks: Option<u32>,
    /// Longest timeout a request may set; a request asking for more fails.
    /// Also the timeout of a request that sets none, without
    /// --default-timeout.
    #[arg(long, value_name = "DURATION", value_parser = duration::parse)]
    max_timeout: Option<Duration>,
    /// Largest memory limit a request may set; a request asking for more
    /// fails. Also the limit of a request that sets none, without
    /// --default-memory.
    #[arg(long, value_name = "SIZE", value_parser = size::parse)]
    max_memory: Option<u64>,
    /// Log format. Defaults to json, or text under --zap-devel or
    /// --zap-encoder=console.
    #[arg(long, value_enum)]
    log_format: Option<LogFormat>,
    #[command(flatten)]
    sandboxd: flags::Args,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
enum LogFormat {
    Json,
    Text,
}

/// Shared daemon state.
pub struct Daemon {
    pub supervisor: Arc<Supervisor>,
    pub root: Arc<Root>,
    pub ready: AtomicBool,
    pub eviction_pending: AtomicBool,
    pub started: Instant,
    pub agent_sandbox: agent_sandbox::Settings,
    pub shutdown: watch::Receiver<bool>,
    pub watches: watching::WatchSlots,
    /// The soft descriptor limit axed started with, if it raised it.
    pub original_open_files: Option<u64>,
    pub policy: policy::Policy,
    /// `--default-user`, resolved.
    pub default_user: Option<User>,
    /// Provider protocols served next to axe.v1.
    pub adapters: Vec<&'static str>,
}

impl Daemon {
    /// The limits a supervised process gets for `requested`: the daemon's
    /// policy applied, and the soft descriptor limit axed started with
    /// unless the request sets one.
    pub fn child_limits(&self, requested: Limits) -> Result<Limits, axe::Error> {
        let limits = self.policy.apply(requested)?;
        Ok(Limits { open_files_soft: self.original_open_files, ..limits })
    }

    /// The user to run as: `spec` resolved, or `--default-user` when the
    /// request names none.
    pub async fn user(&self, spec: String) -> Result<Option<User>, tonic::Status> {
        if spec.is_empty() {
            return Ok(self.default_user.clone());
        }
        exec::user(spec).await.map(Some)
    }
}

/// How far below the kernel's default axed puts its own oom_score_adj when
/// it may (`CAP_SYS_RESOURCE`).
const OWN_OOM_SCORE_ADJ: i32 = -900;

/// Memory set aside for axed with `memory.min` on its own cgroup leaf.
const MEMORY_RESERVE: u64 = 16 << 20;

/// Threads in tokio's blocking pool, which never exit once started. Each
/// counts against the sandbox's process limit.
const BLOCKING_THREADS: usize = 64;

#[allow(clippy::expect_used, reason = "building the runtime fails only if the system cannot start threads")]
fn main() {
    let args = Args::parse_from(agent_sandbox::flags::normalize(std::env::args_os()));
    init_logging(&args);
    let original_open_files = raise_nofile();
    if let Err(e) = cloexec_inherited() {
        tracing::warn!(error = %e, "could not mark inherited descriptors close-on-exec; supervised processes may inherit them");
    }
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .thread_name("axed")
        // When the system refuses a new thread, as at the sandbox's process
        // limit, tokio queues a blocking task if its pool has a thread and
        // panics if it has none, which aborts axed. So the pool starts with
        // a thread and keeps every thread it starts.
        .thread_keep_alive(Duration::MAX)
        .max_blocking_threads(BLOCKING_THREADS)
        .build()
        .expect("build tokio runtime");
    let _ = runtime.block_on(runtime.spawn_blocking(|| ()));
    let result = runtime.block_on(run(args, original_open_files));
    // Dropping the runtime would wait for every blocking task, such as a
    // copy of a huge tree, however long that takes.
    match result {
        Ok(deadline) => runtime.shutdown_timeout(deadline.saturating_duration_since(Instant::now())),
        Err(e) => {
            runtime.shutdown_background();
            tracing::error!(error = %e, "axed exited with error");
            std::process::exit(1);
        }
    }
}

fn init_logging(args: &Args) {
    let level = args.sandboxd.log_level().unwrap_or(tracing::Level::INFO);
    let format = args.log_format.unwrap_or(if args.sandboxd.text_logs() { LogFormat::Text } else { LogFormat::Json });
    let filter = tracing_subscriber::EnvFilter::try_from_env("AXE_LOG")
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new(level.as_str()));
    let builder = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .with_ansi(std::io::IsTerminal::is_terminal(&std::io::stderr()));
    match format {
        LogFormat::Json => builder.json().init(),
        LogFormat::Text => builder.init(),
    }
}

/// Serves until a shutdown signal, then shuts down gracefully. Returns the
/// `--shutdown-timeout` deadline that the remaining work must meet.
#[allow(clippy::expect_used, reason = "a select arm guarded by is_some")]
async fn run(args: Args, original_open_files: Option<u64>) -> Result<Instant, Box<dyn std::error::Error>> {
    // Before anything is served: a signal that came before its handler
    // would kill axed outright, leaving its processes running.
    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    let mut int = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())?;
    let rest_port = args.sandboxd.rest_port;
    if args.listen.is_empty() && args.grpc_port == rest_port && rest_port != 0 {
        return Err(format!("--grpc-port and --rest-port must differ (both {})", args.grpc_port).into());
    }
    let token = auth::Token::from_args(args.auth_token_sha256.as_deref(), args.auth_token_file.as_deref())?;
    let policy = policy::Policy {
        defaults: Limits {
            timeout: args.default_timeout.filter(|d| !d.is_zero()),
            memory_bytes: args.default_memory.filter(|m| *m > 0),
            max_tasks: args.default_max_tasks.filter(|t| *t > 0),
            ..Limits::default()
        },
        max_timeout: args.max_timeout.filter(|d| !d.is_zero()),
        max_memory: args.max_memory.filter(|m| *m > 0),
    }
    .validated()?;
    let default_user = args
        .default_user
        .as_deref()
        .map(|spec| User::resolve(spec).map_err(|e| format!("--default-user {spec:?}: {e}")))
        .transpose()?;
    protect_self();

    let root = Root::new(&args.root_dir).map_err(|e| format!("root dir {}: {e}", args.root_dir.display()))?;
    let root = Arc::new(match &default_user {
        Some(user) => root.owned_by(user),
        None => root,
    });
    let lenient_root = Arc::new(root.lenient().map_err(|e| format!("root dir {}: {e}", args.root_dir.display()))?);
    let agent_sandbox_settings = args.sandboxd.settings(lenient_root)?;
    let cgroups = match args.cgroups {
        CgroupMode::Off => None,
        mode => match axe::cgroup::Cgroups::setup(std::path::Path::new("/sys/fs/cgroup"), "axed") {
            Ok(cg) => Some(cg),
            Err(e) if mode == CgroupMode::Auto => {
                tracing::info!(reason = %e, "cgroups unavailable; using process groups and rlimits");
                None
            }
            Err(e) => return Err(format!("cgroups required: {e}").into()),
        },
    };
    if let Some(cg) = &cgroups
        && let Err(e) = cg.reserve_memory(MEMORY_RESERVE)
    {
        tracing::info!(reason = %e, "no memory reserved for axed in its cgroup");
    }
    let supervisor = Supervisor::new(
        Config {
            default_retain_bytes: args.retain,
            max_retain_bytes: args.max_retain,
            max_finished: args.max_finished,
            output_budget_bytes: args.output_budget,
            max_processes: args.max_processes,
            chunk_size: args.sandboxd.chunk_size(),
            capture_budget_bytes: args.capture_budget,
            child_oom_score_adj: Some(args.child_oom_score_adj),
            ..Config::default()
        },
        cgroups,
    )?;

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let daemon = Arc::new(Daemon {
        supervisor: Arc::clone(&supervisor),
        root,
        ready: AtomicBool::new(true),
        eviction_pending: AtomicBool::new(false),
        started: Instant::now(),
        agent_sandbox: agent_sandbox_settings,
        shutdown: shutdown_rx.clone(),
        watches: watching::WatchSlots::new(64),
        original_open_files,
        policy,
        default_user,
        adapters: [
            (args.agent_sandbox, "agent-sandbox"),
            (args.agent_substrate, "agent-substrate"),
            (!args.mcp_listen.is_empty(), "mcp"),
        ]
        .into_iter()
        .filter_map(|(on, name)| on.then_some(name))
        .collect(),
    });
    if let Some(path) = &args.auth_token_file {
        tokio::spawn(auth::watch_file(token.clone(), path.clone()));
    }

    let listens = if args.listen.is_empty() {
        vec![Listen { endpoint: Endpoint::Tcp(SocketAddr::new(args.listen_host, args.grpc_port)), auth: true }]
    } else {
        args.listen.clone()
    };
    listen::check_unique(&[listens.as_slice(), &args.mcp_listen].concat())?;
    // Bind every endpoint before serving any, so a client that gets an
    // answer knows the daemon is fully up, and a bad endpoint fails startup.
    let mut acceptors = Vec::new();
    for l in &listens {
        acceptors.push((l, l.bind().await.map_err(|e| format!("listen {}: {e}", l.endpoint))?));
    }
    let mut mcp_acceptors = Vec::new();
    for l in &args.mcp_listen {
        mcp_acceptors.push((l, l.bind().await.map_err(|e| format!("mcp listen {}: {e}", l.endpoint))?));
    }
    let rest_listener = match args.agent_sandbox {
        true => {
            let rest_addr = SocketAddr::new(args.listen_host, rest_port);
            Some(TcpListener::bind(rest_addr).await.map_err(|e| format!("listen rest {rest_addr}: {e}"))?)
        }
        false => None,
    };
    let open_tcp =
        args.agent_sandbox || listens.iter().chain(&args.mcp_listen).any(|l| matches!(l.endpoint, Endpoint::Tcp(_)));
    if open_tcp && !token.enabled() {
        tracing::warn!(
            "no auth token configured: anyone who can reach the TCP ports can run commands; set --auth-token-file or --auth-token-sha256"
        );
    }
    let (health, health_service) = tonic_health::server::health_reporter();
    health.set_service_status("", tonic_health::ServingStatus::Serving).await;
    let mut limits = listen::ConnectionLimit::split_rlimit(
        acceptors.len() + mcp_acceptors.len() + usize::from(rest_listener.is_some()),
    );
    let rest_limit = rest_listener.as_ref().and_then(|_| limits.pop());
    let mcp_limits = limits.split_off(acceptors.len());
    let mut servers = tokio::task::JoinSet::new();
    let mut endpoints = Vec::new();
    for ((l, acceptor), limit) in acceptors.into_iter().zip(limits) {
        let token = if l.auth { token.clone() } else { auth::Token::default() };
        let router =
            grpc_router(&daemon, token, args.agent_sandbox, args.agent_substrate)?.add_service(health_service.clone());
        let incoming = acceptor.incoming(limit, nonzero(args.grpc_idle_timeout));
        let serve = router.serve_with_incoming_shutdown(incoming, wait_for(shutdown_rx.clone()));
        servers.spawn(async move { serve.await.map_err(|e| format!("grpc server stopped: {e}")) });
        endpoints.push(l.endpoint.to_string());
    }
    for ((l, acceptor), limit) in mcp_acceptors.into_iter().zip(mcp_limits) {
        let token = if l.auth { token.clone() } else { auth::Token::default() };
        let serve = adapters::mcp::serve(acceptor, Arc::clone(&daemon), token, limit, wait_for(shutdown_rx.clone()));
        servers.spawn(async move { serve.await.map_err(|e| format!("mcp server stopped: {e}")) });
        endpoints.push(format!("{}{}", l.endpoint, adapters::mcp::PATH));
    }
    let mut rest_task = if let (Some(rest_listener), Some(limit)) = (rest_listener, rest_limit) {
        endpoints.push(format!("rest://{}", rest_listener.local_addr()?));
        Some(tokio::spawn(agent_sandbox::rest::serve(
            rest_listener,
            Arc::clone(&daemon),
            token,
            limit,
            wait_for(shutdown_rx),
        )))
    } else {
        None
    };

    tracing::info!(
        version = env!("CARGO_PKG_VERSION"),
        listen = ?endpoints,
        agent_sandbox = args.agent_sandbox,
        agent_substrate = args.agent_substrate,
        mcp = !args.mcp_listen.is_empty(),
        root = %daemon.root.path().display(),
        instance = supervisor.lifecycle().instance(),
        pid1 = std::process::id() == 1,
        subreaper = axe::reaper::Reaper::global().is_subreaper(),
        cgroups = ?supervisor.cgroups().map(|c| c.base().display().to_string()),
        "axed listening"
    );

    // A server that stops on its own still takes the normal shutdown path,
    // so the processes it leaves are stopped rather than orphaned.
    let failure: Option<String> = loop {
        tokio::select! {
            _ = term.recv() => {
                if args.on_sigterm == OnSigterm::Stay {
                    daemon.eviction_pending.store(true, Ordering::SeqCst);
                    tracing::warn!("SIGTERM received: eviction pending, still running so the sandbox can be suspended");
                    continue;
                }
                break None;
            }
            _ = int.recv() => break None,
            Some(r) = servers.join_next() => break Some(match r {
                Ok(Err(e)) => e,
                r => format!("server stopped: {r:?}"),
            }),
            r = async { rest_task.as_mut().expect("guarded").await }, if rest_task.is_some() => {
                rest_task = None;
                break Some(format!("rest server stopped: {r:?}"));
            }
        }
    };

    match &failure {
        Some(e) => tracing::error!(error = %e, "shutting down"),
        None => tracing::info!("shutting down"),
    }
    daemon.ready.store(false, Ordering::SeqCst);
    health.set_service_status("", tonic_health::ServingStatus::NotServing).await;
    let deadline = Instant::now() + args.shutdown_timeout;
    let grace = args.shutdown_grace.min(args.shutdown_timeout);
    if tokio::time::timeout(args.shutdown_timeout, supervisor.shutdown(grace)).await.is_err() {
        tracing::warn!("processes still running after shutdown-timeout");
    }
    let _ = shutdown_tx.send(true);
    let remaining = deadline.saturating_duration_since(Instant::now());
    let drained = async {
        while servers.join_next().await.is_some() {}
        if let Some(t) = rest_task {
            let _ = t.await;
        }
    };
    if tokio::time::timeout(remaining, drained).await.is_err() {
        tracing::warn!("graceful shutdown exceeded shutdown-timeout; closing remaining connections");
    }
    tracing::info!(orphans_reaped = axe::reaper::Reaper::global().orphans_reaped(), "stopped");
    match failure {
        Some(e) => Err(e.into()),
        None => Ok(deadline),
    }
}

type GrpcRouter = tonic::transport::server::Router<
    tower::layer::util::Stack<listen::TrackStreamsLayer, tower::layer::util::Identity>,
>;

/// The gRPC services one listener serves.
fn grpc_router(
    daemon: &Arc<Daemon>,
    token: auth::Token,
    agent_sandbox: bool,
    agent_substrate: bool,
) -> Result<GrpcRouter, Box<dyn std::error::Error>> {
    use adapters::agent_substrate::{FileSystemService, ProcessService as SubstrateProcess};
    use axe_proto::ateenv::v1alpha::file_system_service_server::FileSystemServiceServer;
    use axe_proto::ateenv::v1alpha::process_service_server::ProcessServiceServer as SubstrateProcessServer;
    use tonic::server::NamedService;

    let auth = auth::GrpcAuth(token);
    let d = || Arc::clone(daemon);
    let mut services = vec![
        <ProcessesServer<native::processes::Processes> as NamedService>::NAME,
        <FilesServer<native::files::Files> as NamedService>::NAME,
        <SystemServer<native::system::System> as NamedService>::NAME,
    ];
    let mut router = tonic::transport::Server::builder()
        .http2_keepalive_interval(Some(Duration::from_secs(20)))
        .http2_keepalive_timeout(Some(Duration::from_secs(10)))
        .layer(listen::TrackStreamsLayer)
        .add_service(ProcessesServer::with_interceptor(native::processes::Processes::new(d()), auth.clone()))
        .add_service(FilesServer::with_interceptor(native::files::Files::new(d()), auth.clone()))
        .add_service(SystemServer::with_interceptor(native::system::System::new(d()), auth.clone()));
    if agent_sandbox {
        services.push(<ProcessServiceServer<agent_sandbox::process::ProcessService> as NamedService>::NAME);
        services.push(<FileWatcherServiceServer<agent_sandbox::watcher::WatcherService> as NamedService>::NAME);
        router = router
            .add_service(ProcessServiceServer::with_interceptor(
                agent_sandbox::process::ProcessService::new(d()),
                auth.clone(),
            ))
            .add_service(FileWatcherServiceServer::with_interceptor(
                agent_sandbox::watcher::WatcherService::new(d()),
                auth.clone(),
            ));
    }
    if agent_substrate {
        services.push(<SubstrateProcessServer<SubstrateProcess> as NamedService>::NAME);
        services.push(<FileSystemServiceServer<FileSystemService> as NamedService>::NAME);
        router = router
            .add_service(SubstrateProcessServer::with_interceptor(SubstrateProcess::new(d()), auth.clone()))
            .add_service(FileSystemServiceServer::with_interceptor(FileSystemService::new(d()), auth.clone()));
    }
    // Reflection lists only the services served, and needs the token like
    // they do, as in sandboxd.
    let reflection = services
        .into_iter()
        .fold(tonic_reflection::server::Builder::configure(), |b, name| b.with_service_name(name))
        .register_encoded_file_descriptor_set(axe_proto::FILE_DESCRIPTOR_SET)
        .build_v1()?;
    Ok(router.add_service(tonic::service::interceptor::InterceptedService::new(reflection, auth)))
}

/// Makes axed the OOM killer's last choice where it may: lowering its own
/// `oom_score_adj` needs `CAP_SYS_RESOURCE`. A platform that already set
/// it lower is left alone.
#[allow(clippy::disallowed_methods, reason = "the daemon's own /proc/self file")]
fn protect_self() {
    let path = "/proc/self/oom_score_adj";
    let current = std::fs::read_to_string(path).ok().and_then(|s| s.trim().parse::<i32>().ok());
    if current.is_some_and(|c| c <= OWN_OOM_SCORE_ADJ) {
        return;
    }
    match std::fs::write(path, OWN_OOM_SCORE_ADJ.to_string()) {
        Ok(()) => tracing::debug!(oom_score_adj = OWN_OOM_SCORE_ADJ, "lowered axed's own oom_score_adj"),
        Err(e) => tracing::debug!(error = %e, "kept axed's own oom_score_adj; lowering it needs CAP_SYS_RESOURCE"),
    }
}

/// Raises the soft descriptor limit to the hard limit, as Go programs such
/// as sandboxd do at startup: axed holds a descriptor per connection,
/// process pipe and open file, and the common default soft limit of 1024
/// is far below what the hard limit allows. Returns the original soft limit
/// if it was raised, for supervised processes to get back.
fn raise_nofile() -> Option<u64> {
    use rustix::process::{Resource, Rlimit, getrlimit, setrlimit};
    let lim = getrlimit(Resource::Nofile);
    if lim.current == lim.maximum {
        return None;
    }
    match setrlimit(Resource::Nofile, Rlimit { current: lim.maximum, maximum: lim.maximum }) {
        Ok(()) => lim.current,
        Err(e) => {
            tracing::warn!(error = %e, "could not raise the open file limit to its maximum");
            None
        }
    }
}

/// Marks every descriptor above stderr close-on-exec. Whatever started axed
/// may have left descriptors open, sockets included, and supervised
/// processes must not inherit them. axed still uses its own, `fd://`
/// listeners among them; close-on-exec only stops them crossing an exec.
#[allow(clippy::disallowed_methods, reason = "reads the daemon's own /proc/self/fd")]
fn cloexec_inherited() -> std::io::Result<()> {
    // SAFETY: close_range with CLOSE_RANGE_CLOEXEC closes nothing; it only sets a flag.
    if unsafe { libc::syscall(libc::SYS_close_range, 3u32, u32::MAX, libc::CLOSE_RANGE_CLOEXEC) } == 0 {
        return Ok(());
    }
    // Kernels before 5.11, and gVisor, lack the flag.
    for entry in std::fs::read_dir("/proc/self/fd")? {
        let Some(fd) = entry?.file_name().to_str().and_then(|n| n.parse::<i32>().ok()).filter(|fd| *fd > 2) else {
            continue;
        };
        // SAFETY: F_SETFD on a descriptor number; one that closed meanwhile just fails with EBADF.
        unsafe { libc::fcntl(fd, libc::F_SETFD, libc::FD_CLOEXEC) };
    }
    Ok(())
}

fn nonzero(d: Duration) -> Option<Duration> {
    (!d.is_zero()).then_some(d)
}

async fn wait_for(mut rx: watch::Receiver<bool>) {
    let _ = rx.wait_for(|stop| *stop).await;
}
