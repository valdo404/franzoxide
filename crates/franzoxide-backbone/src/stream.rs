//! The records of the connectors: what sink tasks consume and source tasks
//! produce, as bytes (converters run in the runtime).

use std::collections::BTreeMap;
use std::time::Duration;

use async_trait::async_trait;
use franzoxide_connect_data::{TimestampType, TopicPartition};

use crate::BackboneResult;

/// Headers as key and optional bytes.
pub type RawHeaders = Vec<(String, Option<Vec<u8>>)>;

/// A consumed record.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Record {
    pub topic: String,
    pub partition: i32,
    pub offset: i64,
    pub timestamp: Option<i64>,
    pub timestamp_type: TimestampType,
    pub key: Option<Vec<u8>>,
    pub value: Option<Vec<u8>>,
    pub headers: RawHeaders,
}

impl Record {
    pub fn topic_partition(&self) -> TopicPartition {
        TopicPartition::new(self.topic.clone(), self.partition)
    }
}

/// A record to produce. Without a partition, the backbone picks one from
/// the key (murmur2, as the Java producer).
#[derive(Debug, Clone, PartialEq, Default)]
pub struct OutgoingRecord {
    pub topic: String,
    pub partition: Option<i32>,
    pub key: Option<Vec<u8>>,
    pub value: Option<Vec<u8>>,
    pub timestamp: Option<i64>,
    pub headers: RawHeaders,
}

/// Where a produced record was written.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Delivered {
    pub partition: i32,
    pub offset: i64,
}

/// What a sink task reads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Subscription {
    Topics(Vec<String>),
    /// A regular expression on topic names (`topics.regex`).
    Pattern(String),
}

/// A change of the partitions assigned to a consumer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Rebalance {
    Assigned(Vec<TopicPartition>),
    Revoked(Vec<TopicPartition>),
}

/// The result of a poll: the rebalances that happened during the poll
/// (to apply first), then the records.
#[derive(Debug, Default)]
pub struct Polled {
    pub rebalances: Vec<Rebalance>,
    pub records: Vec<Record>,
}

/// The consumer of a sink task, member of a consumer group.
#[async_trait]
pub trait StreamConsumer: Send {
    /// Waits up to `timeout` for records, returns at most `max`.
    async fn poll(&mut self, max: usize, timeout: Duration) -> BackboneResult<Polled>;
    fn pause(&mut self, partitions: &[TopicPartition]) -> BackboneResult<()>;
    fn resume(&mut self, partitions: &[TopicPartition]) -> BackboneResult<()>;
    /// The next record of `partition` read is the one at `offset`.
    fn seek(&mut self, partition: &TopicPartition, offset: i64) -> BackboneResult<()>;
    /// Commits the next offsets to read; `sync` waits for the ack. The
    /// offsets committed last are committed again before their partitions
    /// are revoked.
    async fn commit(
        &mut self,
        offsets: &BTreeMap<TopicPartition, i64>,
        sync: bool,
    ) -> BackboneResult<()>;
    /// Leaves the group.
    async fn close(&mut self);
}

/// The producer of a source task.
#[async_trait]
pub trait StreamProducer: Send + Sync {
    /// Sends records and waits for every ack; deliveries are in the order
    /// of the records.
    async fn send(&self, records: &[OutgoingRecord]) -> BackboneResult<Vec<Delivered>>;
    async fn begin_transaction(&self) -> BackboneResult<()>;
    async fn commit_transaction(&self) -> BackboneResult<()>;
    async fn abort_transaction(&self) -> BackboneResult<()>;
    /// Waits for the records in flight.
    async fn flush(&self, timeout: Duration) -> BackboneResult<()>;
}
