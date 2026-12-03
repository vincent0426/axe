//! Generated protocol types for AXE.
//!
//! `axe` is AXE's native API. The others are other projects' protocols,
//! copied verbatim for axed's adapters: `process` and `watcher` are the
//! Kubernetes Agent Sandbox runtime API (sandboxd), and `ateenv` is Agent
//! Substrate's guest API.

pub mod process {
    pub mod v1 {
        tonic::include_proto!("process.v1");
    }
}

pub mod watcher {
    pub mod v1 {
        tonic::include_proto!("watcher.v1");
    }
}

/// Agent Substrate's guest API (`agent-substrate/env`, alpha), verbatim.
pub mod ateenv {
    pub mod v1alpha {
        tonic::include_proto!("ateenv.v1alpha");
    }
}

pub mod axe {
    pub mod v1 {
        tonic::include_proto!("axe.v1");
    }
}

pub mod duration;
pub mod size;

/// Encoded `FileDescriptorSet` for gRPC server reflection.
pub const FILE_DESCRIPTOR_SET: &[u8] = include_bytes!(concat!(env!("OUT_DIR"), "/descriptor.bin"));
