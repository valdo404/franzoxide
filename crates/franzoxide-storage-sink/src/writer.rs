//! `TopicPartitionWriter`: buffers the records of one Kafka partition per
//! encoded partition and writes them as objects on rotation.
//!
//! Object names start with the offset of their first record, and rotation
//! points only depend on the records (except for wall clock rotation), so
//! re-consuming from the last committed offset rewrites the same objects:
//! delivery to S3 is exactly once.

use std::collections::BTreeMap;
use std::sync::Arc;

use franzoxide_connect_data::{ConnectRecord, SchemaRef, TopicPartition};
use franzoxide_plugin_sdk::{ConnectError, ConnectResult};
use object_store::ObjectStore;
use tokio::time::Instant;

use crate::config::{NullBehavior, StorageSinkConfig};
use crate::format::{Format, RecordWriter};
use crate::partitioner::Partitioner;
use crate::storage;

struct OpenFile {
    start_offset: i64,
    schema: Option<SchemaRef>,
    writer: Box<dyn RecordWriter>,
}

/// Shared by the writers of a task.
pub struct Context {
    pub config: StorageSinkConfig,
    pub store: Arc<dyn ObjectStore>,
    pub format: Box<dyn Format>,
    pub partitioner: Partitioner,
}

pub struct TopicPartitionWriter {
    tp: TopicPartition,
    files: BTreeMap<String, OpenFile>,
    buffered: usize,
    /// Timestamp of the first buffered record (`rotate.interval.ms`).
    first_timestamp: Option<i64>,
    /// When the first buffered record arrived (`rotate.schedule.interval.ms`).
    opened_at: Option<Instant>,
    /// Offset of the last record handled.
    last_offset: Option<i64>,
    /// Next offset safe to commit.
    committable: Option<i64>,
    /// A previous write failed: retry before accepting records.
    failed_commit: bool,
}

fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

fn same_schema(a: Option<&SchemaRef>, b: Option<&SchemaRef>) -> bool {
    match (a, b) {
        (Some(a), Some(b)) => Arc::ptr_eq(a, b) || a == b,
        (None, None) => true,
        _ => false,
    }
}

impl TopicPartitionWriter {
    pub fn new(tp: TopicPartition) -> Self {
        TopicPartitionWriter {
            tp,
            files: BTreeMap::new(),
            buffered: 0,
            first_timestamp: None,
            opened_at: None,
            last_offset: None,
            committable: None,
            failed_commit: false,
        }
    }

    pub fn committable(&self) -> Option<i64> {
        self.committable
    }

    pub async fn put(&mut self, ctx: &Context, record: &ConnectRecord) -> ConnectResult<()> {
        if self.failed_commit {
            self.commit(ctx).await?;
        }
        // A batch retried after a failure: these records are buffered already.
        if self.last_offset.is_some_and(|o| record.kafka_offset <= o) {
            return Ok(());
        }
        if record.value.is_null() {
            match ctx.config.null_values {
                NullBehavior::Ignore => {
                    self.advance(record.kafka_offset);
                    return Ok(());
                }
                NullBehavior::Fail => {
                    return Err(ConnectError::new(format!(
                        "Null valued records are not writeable with current behavior.on.null.values 'fail' ({}-{}@{})",
                        record.topic, self.tp.partition, record.kafka_offset
                    )));
                }
            }
        }
        let timestamp = ctx.partitioner.timestamp(record, now_ms())?;
        if let (Some(interval), Some(first), Some(ts)) =
            (ctx.config.rotate_interval, self.first_timestamp, timestamp)
            && ts - first >= interval.as_millis() as i64
        {
            self.commit(ctx).await?;
        }
        let encoded = ctx.partitioner.encode(record, timestamp)?;
        if ctx.format.schema_bound()
            && let Some(f) = self.files.get(&encoded)
            && !same_schema(f.schema.as_ref(), record.value_schema.as_ref())
        {
            self.commit(ctx).await?;
        }
        let file = match self.files.get_mut(&encoded) {
            Some(f) => f,
            None => {
                let writer = ctx.format.writer(record.value_schema.as_ref())?;
                self.files.entry(encoded.clone()).or_insert(OpenFile {
                    start_offset: record.kafka_offset,
                    schema: record.value_schema.clone(),
                    writer,
                })
            }
        };
        file.writer.write(record)?;
        self.buffered += 1;
        self.last_offset = Some(record.kafka_offset);
        if self.first_timestamp.is_none() {
            self.first_timestamp = timestamp.or(record.timestamp);
        }
        self.opened_at.get_or_insert_with(Instant::now);
        if self.buffered >= ctx.config.flush_size {
            self.commit(ctx).await?;
        }
        Ok(())
    }

    /// Wall clock rotation (`rotate.schedule.interval.ms`).
    pub async fn rotate_if_due(&mut self, ctx: &Context) -> ConnectResult<()> {
        let due = match (ctx.config.rotate_schedule_interval, self.opened_at) {
            (Some(interval), Some(at)) => at.elapsed() >= interval,
            _ => false,
        };
        if due || self.failed_commit {
            self.commit(ctx).await?;
        }
        Ok(())
    }

    fn advance(&mut self, offset: i64) {
        self.last_offset = Some(offset);
        if self.files.is_empty() {
            self.committable = Some(offset + 1);
        }
    }

    fn key(&self, ctx: &Context, encoded: &str, start: i64) -> String {
        let c = &ctx.config;
        let d = &c.directory_delim;
        format!(
            "{dir}{d}{topic}{d}{encoded}{d}{topic}{f}{partition}{f}{start:0width$}{ext}",
            dir = c.topics_dir,
            topic = self.tp.topic,
            f = c.file_delim,
            partition = self.tp.partition,
            width = c.zero_pad,
            ext = ctx.format.extension(),
        )
    }

    /// Writes every open file, then makes their records committable.
    async fn commit(&mut self, ctx: &Context) -> ConnectResult<()> {
        self.failed_commit = true;
        while let Some((encoded, file)) = self.files.pop_first() {
            let key = self.key(ctx, &encoded, file.start_offset);
            let OpenFile {
                start_offset,
                schema,
                writer,
            } = file;
            let bytes = writer.finish()?;
            if let Err(e) = storage::put(ctx.store.as_ref(), &ctx.config, &key, bytes.clone()).await
            {
                // Keep the bytes for the retry.
                self.files.insert(
                    encoded,
                    OpenFile {
                        start_offset,
                        schema,
                        writer: Box::new(Written(bytes)),
                    },
                );
                return Err(e);
            }
            tracing::debug!(key, "object written");
        }
        self.failed_commit = false;
        self.buffered = 0;
        self.first_timestamp = None;
        self.opened_at = None;
        if let Some(o) = self.last_offset {
            self.committable = Some(o + 1);
        }
        Ok(())
    }
}

/// An object whose bytes are ready but not yet stored.
struct Written(Vec<u8>);

impl RecordWriter for Written {
    fn write(&mut self, _: &ConnectRecord) -> ConnectResult<()> {
        Err(ConnectError::new("object already finished"))
    }

    fn finish(self: Box<Self>) -> ConnectResult<Vec<u8>> {
        Ok(self.0)
    }
}
