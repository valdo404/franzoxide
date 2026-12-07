//! NATS JetStream connectors:
//!
//! * [`source`]: a JetStream stream to Kafka, positioned by the Connect
//!   source offsets (exactly once with `exactly.once.source.support`);
//! * [`sink`]: Kafka records published to NATS subjects, acknowledged and
//!   deduplicated by JetStream.
//!
//! They are served to the workers as an out of process gRPC plugin (the
//! `franzoxide-nats` binary, `franzoxide.plugins.grpc=exec:...`), which
//! exercises the plugin protocol end to end.

pub mod connection;
pub mod sink;
pub mod source;

use franzoxide_plugin_sdk::PluginBundle;

/// Both connectors.
pub fn bundle() -> PluginBundle {
    PluginBundle::new()
        .source(
            source::descriptor(),
            source::JetStreamSourceConnector::default,
            source::JetStreamSourceTask::default,
        )
        .sink(
            sink::descriptor(),
            sink::JetStreamSinkConnector::default,
            sink::JetStreamSinkTask::default,
        )
}
