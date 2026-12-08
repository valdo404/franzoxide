//! The backbone of a Franzoxide worker: the message system that carries the
//! records of the connectors and the worker's own state.
//!
//! Franzoxide reads like a Kafka Connect clone, and is compatible with it
//! when it runs on Kafka, but the resemblance is incidental: Kafka is one
//! backbone among others. NATS JetStream, Redis Streams, Pulsar and RabbitMQ
//! Streams are meant to be handled exactly the same way, behind the same
//! traits:
//!
//! - [`TopicLog`]: a keyed, append-only log read from the beginning, for the
//!   internal configs, offsets and status logs (a compacted Kafka topic, a
//!   JetStream stream, a Redis stream...);
//! - [`GroupClient`]: membership of the group of workers, with a leader that
//!   assigns connectors and tasks, and generations that fence stale members;
//! - [`StreamConsumer`]: the records read by a sink task, by partition, with
//!   committed offsets and rebalances;
//! - [`StreamProducer`]: the records written by a source task, with
//!   transactions where the backbone has them.
//!
//! The traits come in two roles, provided by two separate objects:
//!
//! - a [`StateStore`] keeps the worker's state: it opens the internal logs
//!   ([`TopicLog`]) and coordinates the group of workers ([`GroupClient`]);
//! - a [`Backbone`] carries the records: it creates the consumers
//!   ([`StreamConsumer`]) and producers ([`StreamProducer`]) of the tasks.
//!
//! A message system with durable logs and a coordinator implements both
//! (Kafka, the in-memory backbone); the state can also live elsewhere, in a
//! SQL database (`franzoxide-sql-state`), for backbones that carry records
//! but keep no state well (NATS core, Redis...). [`MemoryBackbone`] keeps
//! everything in the process, for tests and single-process setups;
//! `franzoxide-kafka` implements both roles over Kafka.

pub mod group;
pub mod log;
pub mod memory;
pub mod stream;

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use franzoxide_config::ConfigMap;

pub use group::{GroupClient, GroupError, GroupResult, JoinOutcome};
pub use log::{LogPosition, LogRecord, TopicLog, murmur2};
pub use memory::{MemoryBackbone, MemoryCoordinator, MemoryLog};
pub use stream::{
    Delivered, OutgoingRecord, Polled, RawHeaders, Rebalance, Record, StreamConsumer,
    StreamProducer, Subscription,
};

/// Errors of a backbone operation.
#[derive(Debug, thiserror::Error)]
pub enum BackboneError {
    #[error("{backbone} error on {topic}: {message}")]
    Topic {
        backbone: &'static str,
        topic: String,
        message: String,
    },
    #[error("{0}")]
    Other(String),
}

impl BackboneError {
    pub fn topic(backbone: &'static str, topic: &str, e: impl std::fmt::Display) -> Self {
        BackboneError::Topic {
            backbone,
            topic: topic.to_owned(),
            message: e.to_string(),
        }
    }

    pub fn other(e: impl std::fmt::Display) -> Self {
        BackboneError::Other(e.to_string())
    }
}

pub type BackboneResult<T> = Result<T, BackboneError>;

/// An internal log of the worker (`config.storage.topic`...).
#[derive(Debug, Clone)]
pub struct LogSpec {
    pub topic: String,
    pub partitions: i32,
    pub replication: i16,
}

/// A member of the group of workers.
#[derive(Debug, Clone)]
pub struct GroupSpec {
    pub group_id: String,
    pub client_id: String,
    pub session_timeout: Duration,
    pub rebalance_timeout: Duration,
    /// Protocol type and name advertised to the coordinator
    /// (`connect`/`default` for the eager Connect protocol).
    pub protocol_type: String,
    pub protocol: String,
}

/// The consumer of a sink task.
#[derive(Debug, Clone)]
pub struct ConsumerSpec {
    /// Consumer group: the members share the partitions and the committed
    /// offsets (`connect-<connector>`).
    pub group: String,
    pub client_id: String,
    /// Client settings (worker `consumer.*` and connector
    /// `consumer.override.*`), interpreted by the backbone.
    pub settings: ConfigMap,
    pub subscription: Subscription,
}

/// The producer of a source task (or of a dead letter queue).
#[derive(Debug, Clone)]
pub struct ProducerSpec {
    pub client_id: String,
    pub settings: ConfigMap,
    /// Set for exactly-once delivery: one id per task, fencing zombies.
    pub transactional_id: Option<String>,
}

/// Where a worker keeps its state: the internal logs (connector configs,
/// source offsets, statuses) and the group of workers.
#[async_trait]
pub trait StateStore: Send + Sync {
    /// Short name (`kafka`, `memory`, `postgres`...), for logs and errors.
    fn name(&self) -> &'static str;

    /// Creates the internal log if it does not exist.
    async fn create_log(&self, spec: &LogSpec) -> BackboneResult<()>;

    /// Creates the internal log if it does not exist, then opens it.
    async fn open_log(&self, spec: &LogSpec) -> BackboneResult<Arc<dyn TopicLog>>;

    /// A member of the group of workers.
    fn group_member(&self, spec: &GroupSpec) -> BackboneResult<Box<dyn GroupClient>>;
}

/// The message system that carries the records of the tasks.
#[async_trait]
pub trait Backbone: Send + Sync {
    /// Short name (`kafka`, `memory`...), for logs and errors.
    fn name(&self) -> &'static str;

    /// Identifies the cluster, as `GET /` reports it (`kafka_cluster_id`).
    async fn cluster_id(&self) -> BackboneResult<String>;

    /// A consumer for a sink task, subscribed as asked.
    async fn consumer(&self, spec: &ConsumerSpec) -> BackboneResult<Box<dyn StreamConsumer>>;

    /// A producer for a source task; transactional when asked.
    async fn producer(&self, spec: &ProducerSpec) -> BackboneResult<Arc<dyn StreamProducer>>;
}
