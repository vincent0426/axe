//! Generated protocol types for AXE.
//!
//! `process` and `watcher` are the Kubernetes Agent Sandbox runtime API
//! (sandboxd) verbatim; `axe` is AXE's native session API.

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

pub mod axe {
    pub mod v1 {
        tonic::include_proto!("axe.v1");
    }
}

/// Encoded `FileDescriptorSet` for gRPC server reflection.
pub const FILE_DESCRIPTOR_SET: &[u8] = include_bytes!(concat!(env!("OUT_DIR"), "/descriptor.bin"));
