//! Native object storage sinks: S3, Google Cloud Storage and Azure Blob
//! Storage. They read the configuration of the Confluent S3, GCS and Azure
//! Blob Storage sinks and write the same object layout:
//! `<topics.dir>/<topic>/<encoded partition>/<topic>+<partition>+<start offset>.<ext>`.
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

use crate::config::{Backend, StorageSinkConfig};
use crate::partitioner::Partitioner;
use crate::writer::{Context, TopicPartitionWriter};

/// Same class names as the Confluent connectors, so existing
/// configurations run unchanged.
pub const CLASS: &str = "io.confluent.connect.s3.S3SinkConnector";
pub const GCS_CLASS: &str = "io.confluent.connect.gcs.GcsSinkConnector";
pub const AZURE_CLASS: &str = "io.confluent.connect.azure.blob.AzureBlobStorageSinkConnector";

pub fn class(backend: Backend) -> &'static str {
    match backend {
        Backend::S3 => CLASS,
        Backend::Gcs => GCS_CLASS,
        Backend::Azure => AZURE_CLASS,
    }
}

pub fn descriptor_for(backend: Backend) -> ConnectorDescriptor {
    let alias = match backend {
        Backend::S3 => "FranzoxideS3Sink",
        Backend::Gcs => "FranzoxideGcsSink",
        Backend::Azure => "FranzoxideAzureBlobSink",
    };
    ConnectorDescriptor {
        class_name: class(backend).into(),
        aliases: vec![alias.into()],
        connector_type: ConnectorType::Sink,
        version: env!("CARGO_PKG_VERSION").into(),
        config_keys: config::config_keys(backend),
    }
}

/// The S3 sink descriptor.
pub fn descriptor() -> ConnectorDescriptor {
    descriptor_for(Backend::S3)
}

/// The S3, GCS and Azure Blob sinks, ready to register in a worker or to
/// serve over gRPC.
pub fn bundle() -> PluginBundle {
    [Backend::S3, Backend::Gcs, Backend::Azure]
        .into_iter()
        .fold(PluginBundle::new(), |bundle, backend| {
            bundle.sink(
                descriptor_for(backend),
                move || StorageSinkConnector::new(backend),
                move || StorageSinkTask::new(backend),
            )
        })
}

pub struct StorageSinkConnector {
    backend: Backend,
    config: ConfigMap,
}

impl StorageSinkConnector {
    pub fn new(backend: Backend) -> Self {
        StorageSinkConnector {
            backend,
            config: ConfigMap::new(),
        }
    }
}

/// The S3 sink connector.
pub type S3SinkConnector = StorageSinkConnector;

impl Default for StorageSinkConnector {
    fn default() -> Self {
        Self::new(Backend::S3)
    }
}

#[async_trait]
impl Connector for StorageSinkConnector {
    async fn start(&mut self, _ctx: ConnectorContext, config: ConfigMap) -> ConnectResult<()> {
        // Fail fast on invalid settings.
        let parsed = StorageSinkConfig::parse_for(self.backend, &config)?;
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

pub struct StorageSinkTask {
    backend: Backend,
    ctx: Option<Context>,
    writers: BTreeMap<TopicPartition, TopicPartitionWriter>,
}

impl StorageSinkTask {
    pub fn new(backend: Backend) -> Self {
        StorageSinkTask {
            backend,
            ctx: None,
            writers: BTreeMap::new(),
        }
    }
}

impl Default for StorageSinkTask {
    fn default() -> Self {
        Self::new(Backend::S3)
    }
}

/// The S3 sink task.
pub type S3SinkTask = StorageSinkTask;

#[async_trait]
impl SinkTask for StorageSinkTask {
    async fn start(&mut self, _context: SinkTaskContext, config: ConfigMap) -> ConnectResult<()> {
        let parsed = StorageSinkConfig::parse_for(self.backend, &config)?;
        let ctx = Context {
            store: storage::open(&parsed)?,
            format: format::create(&parsed)?,
            partitioner: Partitioner::configure(&parsed.partitioner, &config)?,
            config: parsed,
        };
        tracing::info!(
            store = ctx.config.backend.prefix(),
            bucket = %ctx.config.bucket,
            format = %ctx.config.format,
            partitioner = %ctx.config.partitioner,
            "storage sink task started"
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
