//! Generated bindings for the Franzoxide protocols.

#![allow(clippy::all, clippy::pedantic, missing_docs)]

/// Plugin protocol (`franzoxide.plugin.v1`).
pub mod plugin {
    pub mod v1 {
        tonic::include_proto!("franzoxide.plugin.v1");
    }
}

/// Admin protocol (`franzoxide.admin.v1`).
pub mod admin {
    pub mod v1 {
        tonic::include_proto!("franzoxide.admin.v1");
    }
}

/// Encoded file descriptor set, for gRPC server reflection.
pub const FILE_DESCRIPTOR_SET: &[u8] = tonic::include_file_descriptor_set!("franzoxide_descriptor");

/// Version of the plugin protocol implemented by this crate.
pub const PLUGIN_PROTOCOL_VERSION: u32 = 1;
