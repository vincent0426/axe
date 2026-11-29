//! axed: the AXE daemon.
//!
//! Serves the Kubernetes Agent Sandbox runtime API with sandboxd's flags,
//! ports and wire formats (gRPC ProcessService and FileWatcherService on
//! `--grpc-port`, the filesystem REST API on `--rest-port`), plus AXE's
//! native session API for detached, reattachable processes.

mod auth;
mod errors;
mod process_service;
mod rest;
mod sessions;
mod timefmt;
mod watcher_service;

use std::net::{IpAddr, SocketAddr};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use clap::Parser;
use axe::fs::Root;
use axe::{Config, Supervisor};
use axe_proto::axe::v1::sessions_server::SessionsServer;
use axe_proto::process::v1::process_service_server::ProcessServiceServer;
use axe_proto::watcher::v1::file_watcher_service_server::FileWatcherServiceServer;
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio_stream::StreamExt as _;
use tokio_stream::wrappers::TcpListenerStream;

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
    /// Interface for both listeners. Use 127.0.0.1 for loopback only.
    #[arg(long, default_value = "0.0.0.0")]
    listen_host: IpAddr,
    /// Port for gRPC (ProcessService, FileWatcherService, axe.v1.Sessions).
    #[arg(long, default_value_t = 9090, value_parser = clap::value_parser!(u16).range(1..))]
    grpc_port: u16,
    /// Port for the filesystem and runtime REST API.
    #[arg(long, default_value_t = 8080, value_parser = clap::value_parser!(u16).range(1..))]
    rest_port: u16,
    /// Directory file operations and working directories are confined to.
    #[arg(long, default_value = "/workspace")]
    root_dir: PathBuf,
    /// Only environment variables with this prefix appear on /v1/metadata.
    #[arg(long, default_value = "SANDBOX_")]
    metadata_env_prefix: String,
    /// Bound on graceful shutdown.
    #[arg(long, default_value = "10s", value_parser = humantime::parse_duration)]
    shutdown_timeout: Duration,
    /// Close idle HTTP keep-alive connections after this long.
    #[arg(long, default_value = "60s", value_parser = humantime::parse_duration)]
    http_idle_timeout: Duration,
    /// Largest stdout/stderr chunk read from a process. 0 selects 64 KiB.
    #[arg(long, default_value_t = 0)]
    stream_chunk_size: usize,
    #[arg(long, default_value = "0s", value_parser = humantime::parse_duration)]
    execute_default_time_limit: Duration,
    #[arg(long, default_value = "0s", value_parser = humantime::parse_duration)]
    execute_max_time_limit: Duration,
    #[arg(long, default_value_t = 0)]
    execute_default_stdout_limit_bytes: u64,
    #[arg(long, default_value_t = 0)]
    execute_max_stdout_limit_bytes: u64,
    #[arg(long, default_value_t = 0)]
    execute_default_stderr_limit_bytes: u64,
    #[arg(long, default_value_t = 0)]
    execute_max_stderr_limit_bytes: u64,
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
    /// Output bytes retained per process for replay, unless a client asks.
    #[arg(long, default_value_t = 1 << 20)]
    retain_bytes: usize,
    /// Most output bytes a client may ask to retain per process.
    #[arg(long, default_value_t = 64 << 20)]
    max_retain_bytes: usize,
    /// Finished detached processes kept for reattach.
    #[arg(long, default_value_t = 256)]
    max_finished: usize,
    /// Ceiling on output retained across all processes.
    #[arg(long, default_value_t = 256 << 20)]
    output_budget_bytes: usize,
    /// Most processes tracked at once, running or finished.
    #[arg(long, default_value_t = 1024)]
    max_processes: usize,
    /// Log format.
    #[arg(long, value_enum, default_value = "json")]
    log_format: LogFormat,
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
    pub policy: process_service::ExecutionPolicy,
    pub ready: AtomicBool,
    pub started: Instant,
    pub metadata_env_prefix: String,
    pub shutdown: watch::Receiver<bool>,
    pub watches: watcher_service::WatchSlots,
}

fn main() {
    let args = Args::parse();
    init_logging(args.log_format);
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .thread_name("axed")
        .build()
        .expect("build tokio runtime");
    if let Err(e) = runtime.block_on(run(args)) {
        tracing::error!(error = %e, "axed exited with error");
        std::process::exit(1);
    }
}

fn init_logging(format: LogFormat) {
    let filter = tracing_subscriber::EnvFilter::try_from_env("AXE_LOG").unwrap_or_else(|_| "info".into());
    let builder = tracing_subscriber::fmt().with_env_filter(filter).with_writer(std::io::stderr);
    match format {
        LogFormat::Json => builder.json().init(),
        LogFormat::Text => builder.init(),
    }
}

async fn run(args: Args) -> Result<(), Box<dyn std::error::Error>> {
    if args.grpc_port == args.rest_port {
        return Err(format!("--grpc-port and --rest-port must differ (both {})", args.grpc_port).into());
    }
    let policy = process_service::ExecutionPolicy {
        default_time_limit: nonzero(args.execute_default_time_limit),
        max_time_limit: nonzero(args.execute_max_time_limit),
        default_stdout: args.execute_default_stdout_limit_bytes,
        max_stdout: args.execute_max_stdout_limit_bytes,
        default_stderr: args.execute_default_stderr_limit_bytes,
        max_stderr: args.execute_max_stderr_limit_bytes,
    };
    policy.validate()?;
    let token = auth::Token::from_args(args.auth_token_sha256.as_deref(), args.auth_token_file.as_deref())?;

    let root = Arc::new(Root::new(&args.root_dir).map_err(|e| format!("root dir {}: {e}", args.root_dir.display()))?);
    let cgroups = match args.cgroups {
        CgroupMode::Off => None,
        mode => match axe::cgroup::Cgroups::setup(std::path::Path::new("/sys/fs/cgroup")) {
            Ok(cg) => Some(cg),
            Err(e) if mode == CgroupMode::Auto => {
                tracing::info!(reason = %e, "cgroups unavailable; using process groups and rlimits");
                None
            }
            Err(e) => return Err(format!("cgroups required: {e}").into()),
        },
    };
    let chunk_size = if args.stream_chunk_size == 0 { 64 << 10 } else { args.stream_chunk_size };
    let supervisor = Supervisor::new(
        Config {
            default_retain_bytes: args.retain_bytes,
            max_retain_bytes: args.max_retain_bytes,
            max_finished: args.max_finished,
            output_budget_bytes: args.output_budget_bytes,
            max_processes: args.max_processes,
            chunk_size,
            ..Config::default()
        },
        cgroups,
    );

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let daemon = Arc::new(Daemon {
        supervisor: Arc::clone(&supervisor),
        root,
        policy,
        ready: AtomicBool::new(true),
        started: Instant::now(),
        metadata_env_prefix: if args.metadata_env_prefix.is_empty() {
            "SANDBOX_".into()
        } else {
            args.metadata_env_prefix
        },
        shutdown: shutdown_rx.clone(),
        watches: watcher_service::WatchSlots::new(64),
    });

    let grpc_addr = SocketAddr::new(args.listen_host, args.grpc_port);
    let rest_addr = SocketAddr::new(args.listen_host, args.rest_port);
    let grpc_listener = TcpListener::bind(grpc_addr).await.map_err(|e| format!("listen grpc {grpc_addr}: {e}"))?;
    let rest_listener = TcpListener::bind(rest_addr).await.map_err(|e| format!("listen rest {rest_addr}: {e}"))?;

    let reflection = tonic_reflection::server::Builder::configure()
        .register_encoded_file_descriptor_set(axe_proto::FILE_DESCRIPTOR_SET)
        .build_v1()?;
    let interceptor = auth::GrpcAuth(token.clone());
    let grpc = tonic::transport::Server::builder()
        .tcp_nodelay(true)
        .http2_keepalive_interval(Some(Duration::from_secs(20)))
        .http2_keepalive_timeout(Some(Duration::from_secs(10)))
        .add_service(ProcessServiceServer::with_interceptor(
            process_service::ProcessService::new(Arc::clone(&daemon)),
            interceptor.clone(),
        ))
        .add_service(FileWatcherServiceServer::with_interceptor(
            watcher_service::WatcherService::new(Arc::clone(&daemon)),
            interceptor.clone(),
        ))
        .add_service(SessionsServer::with_interceptor(sessions::Sessions::new(Arc::clone(&daemon)), interceptor))
        .add_service(reflection);

    let stopped = wait_for(shutdown_rx.clone());
    let mut grpc_task = tokio::spawn(grpc.serve_with_incoming_shutdown(
        TcpListenerStream::new(grpc_listener).map(|r| r.inspect(|s| drop(s.set_nodelay(true)))),
        stopped,
    ));
    let mut rest_task = tokio::spawn(rest::serve(
        rest_listener,
        Arc::clone(&daemon),
        token,
        args.http_idle_timeout,
        wait_for(shutdown_rx),
    ));

    tracing::info!(
        version = env!("CARGO_PKG_VERSION"),
        grpc = %grpc_addr,
        rest = %rest_addr,
        root = %daemon.root.path().display(),
        pid1 = std::process::id() == 1,
        subreaper = axe::reaper::Reaper::global().is_subreaper(),
        cgroups = ?supervisor.cgroups().map(|c| c.base().display().to_string()),
        "axed listening"
    );

    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    let mut int = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())?;
    tokio::select! {
        _ = term.recv() => {}
        _ = int.recv() => {}
        r = &mut grpc_task => return Err(format!("grpc server stopped: {r:?}").into()),
        r = &mut rest_task => return Err(format!("rest server stopped: {r:?}").into()),
    }

    tracing::info!("shutting down");
    daemon.ready.store(false, Ordering::SeqCst);
    let deadline = Instant::now() + args.shutdown_timeout;
    let grace = Duration::from_secs(2).min(args.shutdown_timeout);
    if tokio::time::timeout(args.shutdown_timeout, supervisor.shutdown(grace)).await.is_err() {
        tracing::warn!("processes still running after shutdown-timeout");
    }
    let _ = shutdown_tx.send(true);
    let remaining = deadline.saturating_duration_since(Instant::now());
    let servers = async { (grpc_task.await, rest_task.await) };
    if tokio::time::timeout(remaining, servers).await.is_err() {
        tracing::warn!("graceful shutdown exceeded shutdown-timeout; closing remaining connections");
    }
    tracing::info!(orphans_reaped = axe::reaper::Reaper::global().orphans_reaped(), "stopped");
    Ok(())
}

fn nonzero(d: Duration) -> Option<Duration> {
    (!d.is_zero()).then_some(d)
}

async fn wait_for(mut rx: watch::Receiver<bool>) {
    let _ = rx.wait_for(|stop| *stop).await;
}
