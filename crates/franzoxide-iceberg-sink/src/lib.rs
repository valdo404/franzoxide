//! Apache Iceberg sink connector. It reads the configuration of the Iceberg
//! Kafka Connect sink (`org.apache.iceberg.connect.IcebergSinkConnector`):
//! static, regex or dynamic routing to tables, auto-creation with a
//! partition spec, schema evolution, REST and AWS Glue catalogs.
//!
//! Each task commits its own data files to the tables every
//! `iceberg.control.commit.interval-ms` (there is no coordinator), with the
//! Kafka offsets in the snapshot summary: records are written exactly once
//! even when they are consumed again after a failure.

pub mod catalog;
pub mod config;
pub mod google;
pub mod table;

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Instant;

use async_trait::async_trait;
use franzoxide_config::ConfigMap;
use franzoxide_connect_data::{ConnectRecord, SchemaRef, TopicPartition, Value};
use franzoxide_plugin_sdk::*;

use crate::catalog::CatalogRef;
use crate::config::IcebergSinkConfig;
use crate::table::{CreateOptions, TableWriter};

/// Same class name as the Apache Iceberg connector.
pub const CLASS: &str = "org.apache.iceberg.connect.IcebergSinkConnector";

pub fn descriptor() -> ConnectorDescriptor {
    ConnectorDescriptor {
        class_name: CLASS.into(),
        aliases: vec!["FranzoxideIcebergSink".into()],
        connector_type: ConnectorType::Sink,
        version: env!("CARGO_PKG_VERSION").into(),
        config_keys: config::config_keys(),
    }
}

/// The Iceberg sink, ready to register in a worker or to serve over gRPC.
pub fn bundle() -> PluginBundle {
    PluginBundle::new().sink(
        descriptor(),
        IcebergSinkConnector::default,
        IcebergSinkTask::default,
    )
}

#[derive(Default)]
pub struct IcebergSinkConnector {
    config: ConfigMap,
}

#[async_trait]
impl Connector for IcebergSinkConnector {
    async fn start(&mut self, _ctx: ConnectorContext, config: ConfigMap) -> ConnectResult<()> {
        let parsed = IcebergSinkConfig::parse(&config)?;
        for t in &parsed.tables {
            table::table_ident(t)?;
        }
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

pub struct IcebergSinkTask {
    config: Option<IcebergSinkConfig>,
    catalog: Option<CatalogRef>,
    tables: HashMap<String, TableWriter>,
    /// Next offset of the records put, per partition.
    consumed: BTreeMap<TopicPartition, i64>,
    /// Offsets whose records are committed to every table.
    committed: BTreeMap<TopicPartition, i64>,
    last_commit: Instant,
}

impl Default for IcebergSinkTask {
    fn default() -> Self {
        IcebergSinkTask {
            config: None,
            catalog: None,
            tables: HashMap::new(),
            consumed: BTreeMap::new(),
            committed: BTreeMap::new(),
            last_commit: Instant::now(),
        }
    }
}

/// Records of one table, in order.
#[derive(Default)]
struct Batch {
    schemas: Vec<Option<SchemaRef>>,
    values: Vec<Value>,
    offsets: Vec<(TopicPartition, i64)>,
}

impl IcebergSinkTask {
    fn config(&self) -> ConnectResult<&IcebergSinkConfig> {
        self.config
            .as_ref()
            .ok_or_else(|| ConnectError::new("task not started"))
    }

    /// Tables a record goes to.
    fn route(&self, record: &ConnectRecord) -> ConnectResult<Vec<String>> {
        let config = self.config()?;
        let Some(field) = &config.route_field else {
            return Ok(config.tables.clone());
        };
        let Some(value) = route_value(&record.value, field) else {
            return Ok(Vec::new());
        };
        if config.dynamic {
            return Ok(vec![value.to_lowercase()]);
        }
        Ok(config
            .tables
            .iter()
            .filter(|t| {
                config
                    .table_config(t)
                    .route_regex
                    .is_some_and(|r| r.is_match(&value))
            })
            .cloned()
            .collect())
    }

    async fn writer(
        &mut self,
        name: &str,
        schema: Option<&SchemaRef>,
    ) -> ConnectResult<&mut TableWriter> {
        if !self.tables.contains_key(name) {
            let config = self.config()?;
            let create = config.auto_create.then(|| CreateOptions {
                partition_by: config.partition_by(name),
                properties: config.auto_create_props.clone(),
                force_optional: config.force_optional,
            });
            let writer = TableWriter::open(
                self.catalog.clone().expect("catalog"),
                name,
                &config.connector,
                config.evolve,
                schema.map(|s| &**s),
                create.as_ref(),
            )
            .await?;
            self.tables.insert(name.to_owned(), writer);
        }
        Ok(self.tables.get_mut(name).expect("table writer"))
    }

    /// Commits every table. Once all are committed, the records put so far
    /// are safe to commit to Kafka.
    async fn commit_all(&mut self) -> ConnectResult<()> {
        for writer in self.tables.values_mut() {
            if writer.has_pending() {
                writer.commit().await?;
            }
        }
        self.committed = self.consumed.clone();
        self.last_commit = Instant::now();
        Ok(())
    }

    async fn commit_if_due(&mut self) -> ConnectResult<()> {
        if self.last_commit.elapsed() >= self.config()?.commit_interval {
            self.commit_all().await?;
        }
        Ok(())
    }
}

/// The route field of a value (dotted path in structs and maps).
fn route_value(value: &Value, path: &str) -> Option<String> {
    let mut current = value;
    for name in path.split('.') {
        current = match current {
            Value::Struct(s) => s.get(name).ok()?,
            Value::Map(_) => current.map_get(name)?,
            _ => return None,
        };
    }
    match current {
        Value::Null => None,
        Value::String(s) => Some(s.clone()),
        other => Some(franzoxide_connect_data::json::value_to_json(other).to_string()),
    }
}

#[async_trait]
impl SinkTask for IcebergSinkTask {
    async fn start(&mut self, _context: SinkTaskContext, config: ConfigMap) -> ConnectResult<()> {
        let parsed = IcebergSinkConfig::parse(&config)?;
        let catalog = catalog::load(&parsed).await?;
        tracing::info!(
            catalog = %parsed.catalog_name,
            kind = ?parsed.catalog_kind,
            tables = ?parsed.tables,
            "Iceberg sink task started"
        );
        self.config = Some(parsed);
        self.catalog = Some(catalog);
        self.last_commit = Instant::now();
        Ok(())
    }

    async fn put(&mut self, records: Vec<ConnectRecord>) -> ConnectResult<()> {
        let mut batches: BTreeMap<String, Batch> = BTreeMap::new();
        for record in records {
            let tp = TopicPartition::new(
                record.topic.clone(),
                record.kafka_partition.unwrap_or_default(),
            );
            let offset = record.kafka_offset;
            let next = self.consumed.entry(tp.clone()).or_insert(offset + 1);
            *next = (*next).max(offset + 1);
            if record.value.is_null() {
                continue;
            }
            for name in self.route(&record)? {
                let writer = self.writer(&name, record.value_schema.as_ref()).await?;
                if writer.is_committed(&tp, offset).await? {
                    continue;
                }
                let batch = batches.entry(name).or_default();
                batch.schemas.push(record.value_schema.clone());
                batch.values.push(record.value.clone());
                batch.offsets.push((tp.clone(), offset));
            }
        }
        for (name, batch) in batches {
            let writer = self.tables.get_mut(&name).expect("table writer");
            // Consecutive records sharing a schema are written together.
            let mut start = 0;
            while start < batch.values.len() {
                let schema = &batch.schemas[start];
                let mut end = start + 1;
                while end < batch.values.len() && same_schema(&batch.schemas[end], schema) {
                    end += 1;
                }
                writer
                    .write(
                        schema.as_ref(),
                        &batch.values[start..end],
                        &batch.offsets[start..end],
                    )
                    .await?;
                start = end;
            }
        }
        self.commit_if_due().await
    }

    async fn pre_commit(
        &mut self,
        offsets: BTreeMap<TopicPartition, i64>,
    ) -> ConnectResult<BTreeMap<TopicPartition, i64>> {
        self.commit_if_due().await?;
        Ok(self
            .committed
            .iter()
            .filter(|(tp, _)| offsets.contains_key(*tp))
            .map(|(tp, o)| (tp.clone(), *o))
            .collect())
    }

    async fn close(&mut self, partitions: &[TopicPartition]) -> ConnectResult<()> {
        // Data files mix partitions: commit them all before giving some up.
        self.commit_all().await?;
        for writer in self.tables.values_mut() {
            writer.forget(partitions);
        }
        for tp in partitions {
            self.consumed.remove(tp);
            self.committed.remove(tp);
        }
        Ok(())
    }

    async fn stop(&mut self) -> ConnectResult<()> {
        for writer in self.tables.values_mut() {
            writer.abort();
        }
        self.tables.clear();
        Ok(())
    }
}

fn same_schema(a: &Option<SchemaRef>, b: &Option<SchemaRef>) -> bool {
    match (a, b) {
        (None, None) => true,
        (Some(a), Some(b)) => Arc::ptr_eq(a, b) || a == b,
        _ => false,
    }
}
