//! The Kubernetes Agent Sandbox runtime API, wire-compatible with sandboxd:
//! `process.v1` and `watcher.v1` over gRPC, and the `/v1/files`,
//! `/v1/health` and `/v1/metadata` REST API.

pub mod flags;
pub mod process;
pub mod rest;
mod sendfile;
pub mod watcher;

/// Daemon settings and state only this protocol uses.
pub struct Settings {
    /// The sandbox root in the lenient mode sandboxd uses: an absolute path
    /// outside the root is taken relative to it.
    pub root: std::sync::Arc<axe::fs::Root>,
    /// This protocol's integer process ids.
    pub processes: process::Numbers,
    pub policy: process::ExecutionPolicy,
    /// Only environment variables with this prefix appear on /v1/metadata.
    pub metadata_env_prefix: String,
    /// `--http-idle-timeout`: how long a REST connection may wait for a
    /// request, sit with writes stuck, or stall an upload. `None` (from 0,
    /// as in sandboxd) means no limit.
    pub idle_timeout: Option<std::time::Duration>,
}
