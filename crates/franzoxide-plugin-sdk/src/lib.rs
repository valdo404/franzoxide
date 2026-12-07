//! Franzoxide plugin SDK.
//!
//! * [`api`]: traits implemented by connector authors (`Connector`,
//!   `SinkTask`, `SourceTask`) and their contexts, close to the Kafka Connect
//!   Java API;
//! * [`PluginBundle`]: the set of connectors a plugin provides;
//! * [`serve`]: runs a bundle as an out-of-process gRPC plugin;
//! * [`host`]: what the runtime uses to drive connectors, whatever the
//!   transport (in-process native, gRPC, JNI).

pub mod api;
mod bundle;
pub mod convert;
pub mod host;
mod server;

pub use api::*;
pub use bundle::PluginBundle;
pub use server::{EXIT_ON_STDIN_EOF_ENV, HANDSHAKE_PREFIX, LISTEN_ENV, serve, serve_on};
