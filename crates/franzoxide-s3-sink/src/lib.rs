//! Native S3 sink connector. It reads the configuration of the Confluent S3
//! sink (`io.confluent.connect.s3.S3SinkConnector`) and writes the same
//! object layout: `<topics.dir>/<topic>/<encoded partition>/<topic>+<partition>+<start offset>.<ext>`.
//!
//! Formats: JSON, Avro, Parquet and ByteArray. Partitioners: Default,
//! Field, TimeBased, Hourly and Daily. Offsets are committed only once
//! their records are stored, and object names are deterministic, so
//! restarts rewrite the same objects.

pub mod config;
pub mod format;
pub mod partitioner;
pub mod storage;
mod writer;

use std::collections::BTreeMap;

use async_trait::async_trait;
use franzoxide_config::ConfigMap;
use franzoxide_connect_data::{ConnectRecord, TopicPartition};
use franzoxide_plugin_sdk::*;

use crate::config::S3SinkConfig;
use crate::partitioner::Partitioner;
use crate::writer::{Context, TopicPartitionWriter};

/// Same class name as the Confluent connector, so existing configurations
/// run unchanged.
pub const CLASS: &str = "io.confluent.connect.s3.S3SinkConnector";

pub fn descriptor() -> ConnectorDescriptor {
    ConnectorDescriptor {
        class_name: CLASS.into(),
        aliases: vec!["FranzoxideS3Sink".into()],
        connector_type: ConnectorType::Sink,
        version: env!("CARGO_PKG_VERSION").into(),
        config_keys: config::config_keys(),
    }
}

/// The S3 sink, ready to register in a worker or to serve over gRPC.
pub fn bundle() -> PluginBundle {
    PluginBundle::new().sink(descriptor(), S3SinkConnector::default, S3SinkTask::default)
}

#[derive(Default)]
pub struct S3SinkConnector {
    config: ConfigMap,
}

#[async_trait]
impl Connector for S3SinkConnector {
    async fn start(&mut self, _ctx: ConnectorContext, config: ConfigMap) -> ConnectResult<()> {
        // Fail fast on invalid settings.
        let parsed = S3SinkConfig::parse(&config)?;
        format::create(&parsed)?;
        Partitioner::configure(&parsed.partitioner, &config)?;
        self.config = config;
        Ok(())
    }

    async fn task_configs(&mut self, max_tasks: u32) -> ConnectResult<Vec<ConfigMap>> {
        Ok(replicate_config(&self.config, max_tasks))
    }

    async fn stop(&mut self) -> ConnectResult<()> {
        Ok(())
    }
}

#[derive(Default)]
pub struct S3SinkTask {
    ctx: Option<Context>,
    writers: BTreeMap<TopicPartition, TopicPartitionWriter>,
}

#[async_trait]
impl SinkTask for S3SinkTask {
    async fn start(&mut self, _context: SinkTaskContext, config: ConfigMap) -> ConnectResult<()> {
        let parsed = S3SinkConfig::parse(&config)?;
        let ctx = Context {
            store: storage::open(&parsed)?,
            format: format::create(&parsed)?,
            partitioner: Partitioner::configure(&parsed.partitioner, &config)?,
            config: parsed,
        };
        tracing::info!(
            bucket = %ctx.config.bucket,
            format = %ctx.config.format,
            partitioner = %ctx.config.partitioner,
            "S3 sink task started"
        );
        self.ctx = Some(ctx);
        Ok(())
    }

    async fn open(&mut self, partitions: &[TopicPartition]) -> ConnectResult<()> {
        for tp in partitions {
            self.writers
                .insert(tp.clone(), TopicPartitionWriter::new(tp.clone()));
        }
        Ok(())
    }

    async fn put(&mut self, records: Vec<ConnectRecord>) -> ConnectResult<()> {
        let ctx = self
            .ctx
            .as_ref()
            .ok_or_else(|| ConnectError::new("task not started"))?;
        for record in &records {
            let tp = TopicPartition::new(
                record.topic.clone(),
                record.kafka_partition.unwrap_or_default(),
            );
            let writer = self
                .writers
                .entry(tp.clone())
                .or_insert_with(|| TopicPartitionWriter::new(tp));
            writer.put(ctx, record).await?;
        }
        Ok(())
    }

    async fn pre_commit(
        &mut self,
        _offsets: BTreeMap<TopicPartition, i64>,
    ) -> ConnectResult<BTreeMap<TopicPartition, i64>> {
        let ctx = self
            .ctx
            .as_ref()
            .ok_or_else(|| ConnectError::new("task not started"))?;
        let mut out = BTreeMap::new();
        for (tp, w) in &mut self.writers {
            if let Err(e) = w.rotate_if_due(ctx).await {
                tracing::warn!(%tp, "scheduled rotation failed: {e}");
            }
            if let Some(o) = w.committable() {
                out.insert(tp.clone(), o);
            }
        }
        Ok(out)
    }

    async fn close(&mut self, partitions: &[TopicPartition]) -> ConnectResult<()> {
        // Buffered records are dropped: the next owner re-consumes them from
        // the last committed offset.
        for tp in partitions {
            self.writers.remove(tp);
        }
        Ok(())
    }

    async fn stop(&mut self) -> ConnectResult<()> {
        self.writers.clear();
        Ok(())
    }
}
