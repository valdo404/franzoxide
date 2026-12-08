//! Internal logs of the worker, in the Kafka Connect formats: `config.storage.topic`,
//! `offset.storage.topic` and `status.storage.topic`. Records are written
//! with the internal JsonConverter (`schemas.enable=false`), so a cluster
//! can move between Kafka Connect and Franzoxide on the same topics. The
//! logs themselves come from the backbone ([`TopicLog`]).

mod config;
mod offsets;
mod status;

pub use config::{
    ClusterConfigState, ConfigChange, ConfigStore, ConnectorTaskId, RestartRequest, TargetState,
};
pub use franzoxide_backbone::{BackboneError, LogPosition, LogRecord, MemoryLog, TopicLog};
pub use offsets::{OffsetStore, offset_key, offset_value};
pub use status::{ConnectorState, StatusStore, TaskStatus};

/// Errors of the internal stores.
#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error(transparent)]
    Backbone(#[from] BackboneError),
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
