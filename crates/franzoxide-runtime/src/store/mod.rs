//! Internal topics in the Kafka Connect formats: `config.storage.topic`,
//! `offset.storage.topic` and `status.storage.topic`. Records are written
//! with the internal JsonConverter (`schemas.enable=false`), so a cluster
//! can move between Kafka Connect and Franzoxide on the same topics.

mod config;
mod log;
mod offsets;
mod status;

pub use config::{
    ClusterConfigState, ConfigChange, ConfigStore, ConnectorTaskId, RestartRequest, TargetState,
};
pub use log::{LogPosition, LogRecord, MemoryLog, TopicLog};
pub use offsets::{OffsetStore, offset_key, offset_value};
pub use status::{ConnectorState, StatusStore, TaskStatus};

/// Errors of the internal stores.
#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error("Kafka error on {topic}: {message}")]
    Kafka { topic: String, message: String },
    #[error("corrupt record in {topic} (key {key}): {message}")]
    Corrupt {
        topic: String,
        key: String,
        message: String,
    },
    #[error("{0}")]
    Other(String),
}

pub type StoreResult<T> = Result<T, StoreError>;
