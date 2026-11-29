//! The Kubernetes Agent Sandbox runtime API, wire-compatible with sandboxd:
//! `process.v1` and `watcher.v1` over gRPC, and the `/v1/files`,
//! `/v1/health` and `/v1/metadata` REST API.

pub mod process;
pub mod rest;
mod sendfile;
pub mod watcher;
