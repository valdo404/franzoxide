use std::fmt;

use crate::{SchemaRef, Value};

/// A partition of a topic of the backbone (a Kafka partition, a NATS
/// subject shard, a Pulsar partition...): the unit of ordering and of
/// offset tracking.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct TopicPartition {
    pub topic: String,
    pub partition: i32,
}

impl TopicPartition {
    pub fn new(topic: impl Into<String>, partition: i32) -> Self {
        TopicPartition {
            topic: topic.into(),
            partition,
        }
    }
}

impl fmt::Display for TopicPartition {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}-{}", self.topic, self.partition)
    }
}

/// Timestamp type of a consumed record (`CreateTime` when set by the
/// producer, `LogAppendTime` when set by the backbone).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum TimestampType {
    #[default]
    NoTimestampType,
    CreateTime,
    LogAppendTime,
}

/// A Connect header.
#[derive(Debug, Clone, PartialEq)]
pub struct Header {
    pub key: String,
    pub schema: Option<SchemaRef>,
    pub value: Value,
}

/// Ordered collection of headers (`ConnectHeaders`).
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Headers(pub Vec<Header>);

impl Headers {
    pub fn new() -> Self {
        Headers(Vec::new())
    }

    pub fn add(&mut self, key: impl Into<String>, schema: Option<SchemaRef>, value: Value) {
        self.0.push(Header {
            key: key.into(),
            schema,
            value,
        });
    }

    /// Last header with this key (`Headers.lastWithName`).
    pub fn last_with_name(&self, key: &str) -> Option<&Header> {
        self.0.iter().rev().find(|h| h.key == key)
    }

    pub fn remove(&mut self, key: &str) {
        self.0.retain(|h| h.key != key);
    }

    pub fn iter(&self) -> impl Iterator<Item = &Header> {
        self.0.iter()
    }

    pub fn len(&self) -> usize {
        self.0.len()
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

/// A Connect record. Covers both `SinkRecord` (with `offset` and
/// `timestamp_type`) and `SourceRecord` (with `source_partition` and
/// `source_offset`), like the common `ConnectRecord` base class in Java.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct ConnectRecord {
    pub topic: String,
    pub partition: Option<i32>,
    pub key_schema: Option<SchemaRef>,
    pub key: Value,
    pub value_schema: Option<SchemaRef>,
    pub value: Value,
    pub timestamp: Option<i64>,
    pub headers: Headers,
    pub offset: i64,
    pub timestamp_type: TimestampType,
    pub source_partition: Option<Value>,
    pub source_offset: Option<Value>,
}

impl ConnectRecord {
    /// A record carrying only a topic and a schemaless value.
    pub fn new(topic: impl Into<String>, value: Value) -> Self {
        ConnectRecord {
            topic: topic.into(),
            value,
            ..Default::default()
        }
    }

    /// `ConnectRecord.newRecord`: same metadata, new routing/key/value.
    #[allow(clippy::too_many_arguments)]
    pub fn new_record(
        &self,
        topic: String,
        partition: Option<i32>,
        key_schema: Option<SchemaRef>,
        key: Value,
        value_schema: Option<SchemaRef>,
        value: Value,
        timestamp: Option<i64>,
        headers: Headers,
    ) -> Self {
        ConnectRecord {
            topic,
            partition,
            key_schema,
            key,
            value_schema,
            value,
            timestamp,
            headers,
            ..self.clone()
        }
    }

    /// The topic partition, for sink records.
    pub fn topic_partition(&self) -> TopicPartition {
        TopicPartition::new(self.topic.clone(), self.partition.unwrap_or(0))
    }
}
