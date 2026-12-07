//! BigQuery sink connector. It reads the configuration of the WePay /
//! Confluent BigQuery sink (`com.wepay.kafka.connect.bigquery.BigQuerySinkConnector`)
//! and streams rows with `tabledata.insertAll`: tables are created and
//! their schemas extended from the record schemas, each row carries an
//! insert id (`topic-partition-offset`) for BigQuery's best effort
//! deduplication, and offsets are committed once their rows are inserted.
//!
//! To write Iceberg tables that BigQuery reads, use the Iceberg sink with
//! the BigLake catalog (`iceberg.catalog.type=biglake`).

pub mod config;
pub mod convert;

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use async_trait::async_trait;
use chrono::Utc;
use franzoxide_config::ConfigMap;
use franzoxide_connect_data::{ConnectRecord, Schema, SchemaRef};
use franzoxide_plugin_sdk::*;
use gcp_bigquery_client::Client;
use gcp_bigquery_client::auth::Authenticator;
use gcp_bigquery_client::client_builder::ClientBuilder;
use gcp_bigquery_client::error::BQError;
use gcp_bigquery_client::model::clustering::Clustering;
use gcp_bigquery_client::model::table::Table;
use gcp_bigquery_client::model::table_data_insert_all_request::TableDataInsertAllRequest;
use gcp_bigquery_client::model::table_field_schema::TableFieldSchema;
use gcp_bigquery_client::model::table_schema::TableSchema;
use gcp_bigquery_client::model::time_partitioning::TimePartitioning;
use serde_json::{Map, Value as Json};

use crate::config::{BigQuerySinkConfig, KeySource};
use crate::convert::{NULLABLE, Naming};

/// Same class name as the WePay / Confluent connector.
pub const CLASS: &str = "com.wepay.kafka.connect.bigquery.BigQuerySinkConnector";

/// Rows per `insertAll` request (BigQuery recommends at most 500).
const MAX_ROWS: usize = 500;

pub fn descriptor() -> ConnectorDescriptor {
    ConnectorDescriptor {
        class_name: CLASS.into(),
        aliases: vec!["FranzoxideBigQuerySink".into()],
        connector_type: ConnectorType::Sink,
        version: env!("CARGO_PKG_VERSION").into(),
        config_keys: config::config_keys(),
    }
}

/// The BigQuery sink, ready to register in a worker or to serve over gRPC.
pub fn bundle() -> PluginBundle {
    PluginBundle::new().sink(
        descriptor(),
        BigQuerySinkConnector::default,
        BigQuerySinkTask::default,
    )
}

#[derive(Default)]
pub struct BigQuerySinkConnector {
    config: ConfigMap,
}

#[async_trait]
impl Connector for BigQuerySinkConnector {
    async fn start(&mut self, _ctx: ConnectorContext, config: ConfigMap) -> ConnectResult<()> {
        BigQuerySinkConfig::parse(&config)?;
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

/// No credentials (emulators).
#[derive(Clone)]
struct NoAuth;

#[async_trait]
impl Authenticator for NoAuth {
    async fn access_token(&self) -> Result<String, BQError> {
        Ok("none".into())
    }
}

fn bq_err(e: BQError) -> ConnectError {
    let retriable = match &e {
        BQError::RequestError(_) => true,
        BQError::ResponseError { error } => {
            matches!(error.error.code, 408 | 429 | 500 | 502 | 503 | 504)
        }
        _ => false,
    };
    let message = format!("BigQuery: {e}");
    if retriable {
        ConnectError::retriable(message)
    } else {
        ConnectError::new(message)
    }
}

fn not_found(e: &BQError) -> bool {
    matches!(e, BQError::ResponseError { error } if error.error.code == 404)
}

pub async fn client(config: &BigQuerySinkConfig) -> ConnectResult<Client> {
    let mut builder = ClientBuilder::new();
    if let Some(url) = &config.url {
        builder.with_v2_base_url(url.trim_end_matches('/').to_owned());
    }
    match &config.key_source {
        KeySource::File(path) => builder.build_from_service_account_key_file(path).await,
        KeySource::Json(json) => {
            let key = gcp_bigquery_client::yup_oauth2::parse_service_account_key(json)
                .map_err(|e| ConnectError::new(format!("invalid service account key: {e}")))?;
            builder.build_from_service_account_key(key, false).await
        }
        KeySource::ApplicationDefault => builder.build_from_application_default_credentials().await,
        KeySource::None => builder.build_from_authenticator(Arc::new(NoAuth)).await,
    }
    .map_err(bq_err)
}

/// A destination table and the Connect schemas checked against it.
struct TableState {
    fields: Vec<TableFieldSchema>,
    known: Vec<SchemaRef>,
}

#[derive(Default)]
pub struct BigQuerySinkTask {
    config: Option<BigQuerySinkConfig>,
    client: Option<Client>,
    tables: HashMap<(String, String), TableState>,
}

impl BigQuerySinkTask {
    fn parts(&self) -> ConnectResult<(&BigQuerySinkConfig, &Client)> {
        match (&self.config, &self.client) {
            (Some(c), Some(b)) => Ok((c, b)),
            _ => Err(ConnectError::new("task not started")),
        }
    }

    /// Runs a BigQuery call with the `bigQueryRetry` policy.
    async fn retry<T, F, Fut>(&self, mut call: F) -> ConnectResult<T>
    where
        F: FnMut() -> Fut,
        Fut: std::future::Future<Output = Result<T, BQError>>,
    {
        let (config, _) = self.parts()?;
        let mut attempt = 0;
        loop {
            match call().await {
                Ok(v) => return Ok(v),
                Err(e) => {
                    let err = bq_err(e);
                    if !err.retriable || attempt >= config.retries {
                        return Err(err);
                    }
                    attempt += 1;
                    tracing::warn!(attempt, "BigQuery call failed, retrying: {}", err.message);
                    tokio::time::sleep(config.retry_wait).await;
                }
            }
        }
    }

    /// Columns of the records of a schema (with the Kafka key and metadata
    /// columns).
    fn record_fields(&self, record: &ConnectRecord) -> ConnectResult<Vec<TableFieldSchema>> {
        let (config, _) = self.parts()?;
        let naming = Naming {
            sanitize: config.sanitize_fields,
        };
        let mut fields = match &record.value_schema {
            Some(s) => convert::table_fields(s, naming),
            None => Vec::new(),
        };
        if let Some(name) = &config.kafka_key_field {
            let mut f = match &record.key_schema {
                Some(s) => convert::field(name, s, naming),
                None => TableFieldSchema::string(name),
            };
            if f.mode.as_deref() != Some(convert::REPEATED) {
                f.mode = Some(NULLABLE.into());
            }
            fields.push(f);
        }
        if let Some(name) = &config.kafka_data_field {
            let mut f = TableFieldSchema::record(
                name,
                vec![
                    TableFieldSchema::string("topic"),
                    TableFieldSchema::integer("partition"),
                    TableFieldSchema::integer("offset"),
                    TableFieldSchema::timestamp("insertTime"),
                ],
            );
            f.mode = Some(NULLABLE.into());
            fields.push(f);
        }
        Ok(fields)
    }

    /// Loads (or creates) the table, and extends its schema for `record`.
    async fn prepare(
        &mut self,
        key: &(String, String),
        record: &ConnectRecord,
    ) -> ConnectResult<()> {
        let schema = record.value_schema.clone();
        if let Some(state) = self.tables.get(key) {
            match &schema {
                None => return Ok(()),
                Some(s) if state.known.iter().any(|k| Arc::ptr_eq(k, s) || k == s) => {
                    return Ok(());
                }
                _ => {}
            }
        }
        let (config, client) = self.parts()?;
        let (project, (dataset, table)) = (config.project.clone(), key.clone());
        let incoming = self.record_fields(record)?;

        let existing = match client.table().get(&project, &dataset, &table, None).await {
            Ok(t) => Some(t),
            Err(e) if not_found(&e) => None,
            Err(e) => return Err(bq_err(e)),
        };
        let mut fields = match existing {
            Some(t) => t.schema.fields.unwrap_or_default(),
            None => {
                if !config.auto_create || schema.is_none() {
                    return Err(ConnectError::new(format!(
                        "table {project}.{dataset}.{table} does not exist{}",
                        if config.auto_create {
                            " and records without a schema cannot create it"
                        } else {
                            " (set autoCreateTables)"
                        }
                    )));
                }
                let mut t = Table::new(
                    &project,
                    &dataset,
                    &table,
                    TableSchema::new(incoming.clone()),
                );
                if let Some(kind) = &config.partitioning {
                    t = t.time_partitioning(TimePartitioning {
                        r#type: kind.clone(),
                        field: config.partition_field.clone(),
                        ..Default::default()
                    });
                }
                if !config.clustering.is_empty() {
                    t = t.clustering(Clustering {
                        fields: Some(config.clustering.clone()),
                    });
                }
                tracing::info!(%project, %dataset, %table, "creating table");
                match client.table().create(t).await {
                    Ok(t) => t.schema.fields.unwrap_or_default(),
                    // Created meanwhile by another task.
                    Err(e) => match client.table().get(&project, &dataset, &table, None).await {
                        Ok(t) => t.schema.fields.unwrap_or_default(),
                        Err(_) => return Err(bq_err(e)),
                    },
                }
            }
        };
        if schema.is_some()
            && (config.allow_new_fields || config.allow_relaxation)
            && convert::merge(
                &mut fields,
                &incoming,
                config.allow_new_fields,
                config.allow_relaxation,
            )
        {
            tracing::info!(%project, %dataset, %table, "updating the table schema");
            let mut t = client
                .table()
                .get(&project, &dataset, &table, None)
                .await
                .map_err(bq_err)?;
            t.schema = TableSchema::new(fields.clone());
            client
                .table()
                .patch(&project, &dataset, &table, t)
                .await
                .map_err(bq_err)?;
        }
        let state = self.tables.entry(key.clone()).or_insert(TableState {
            fields: Vec::new(),
            known: Vec::new(),
        });
        state.fields = fields;
        if let Some(s) = schema {
            state.known.push(s);
        }
        Ok(())
    }

    fn row(&self, record: &ConnectRecord) -> ConnectResult<Json> {
        let (config, _) = self.parts()?;
        let naming = Naming {
            sanitize: config.sanitize_fields,
        };
        let mut row =
            convert::row(record.value_schema.as_deref(), &record.value, naming).map_err(|e| {
                ConnectError::new(e).with_class("org.apache.kafka.connect.errors.DataException")
            })?;
        let object = row.as_object_mut().expect("rows are objects");
        if let Some(name) = &config.kafka_key_field {
            let key = convert::json(record.key_schema.as_deref(), &record.key, naming);
            let key = match (&record.key_schema, key) {
                (None, Json::String(s)) => Json::String(s),
                (None, Json::Null) => Json::Null,
                (None, other) => Json::String(other.to_string()),
                (Some(_), k) => k,
            };
            object.insert(name.clone(), key);
        }
        if let Some(name) = &config.kafka_data_field {
            let mut data = Map::new();
            data.insert("topic".into(), record.topic.clone().into());
            data.insert(
                "partition".into(),
                record.kafka_partition.unwrap_or_default().into(),
            );
            data.insert("offset".into(), record.kafka_offset.into());
            data.insert(
                "insertTime".into(),
                Utc::now()
                    .format("%Y-%m-%d %H:%M:%S%.3f")
                    .to_string()
                    .into(),
            );
            object.insert(name.clone(), Json::Object(data));
        }
        Ok(row)
    }

    async fn insert(&self, key: &(String, String), rows: Vec<(String, Json)>) -> ConnectResult<()> {
        let (config, client) = self.parts()?;
        let (dataset, table) = key;
        for chunk in rows.chunks(MAX_ROWS) {
            let mut request = TableDataInsertAllRequest::new();
            for (id, row) in chunk {
                request.add_row(Some(id.clone()), row).map_err(bq_err)?;
            }
            let response = self
                .retry(|| {
                    client
                        .tabledata()
                        .insert_all(&config.project, dataset, table, request.clone())
                })
                .await?;
            if let Some(errors) = response.insert_errors.filter(|e| !e.is_empty()) {
                let first: Vec<String> = errors
                    .iter()
                    .take(3)
                    .map(|e| {
                        let messages: Vec<String> = e
                            .errors
                            .iter()
                            .flatten()
                            .filter_map(|p| p.message.clone())
                            .collect();
                        format!("row {}: {}", e.index.unwrap_or(-1), messages.join("; "))
                    })
                    .collect();
                return Err(ConnectError::new(format!(
                    "{} rows rejected by {}.{}.{}: {}",
                    errors.len(),
                    config.project,
                    dataset,
                    table,
                    first.join(", ")
                ))
                .with_class("org.apache.kafka.connect.errors.DataException"));
            }
        }
        Ok(())
    }
}

#[async_trait]
impl SinkTask for BigQuerySinkTask {
    async fn start(&mut self, _context: SinkTaskContext, config: ConfigMap) -> ConnectResult<()> {
        let parsed = BigQuerySinkConfig::parse(&config)?;
        self.client = Some(client(&parsed).await?);
        tracing::info!(
            project = %parsed.project,
            dataset = %parsed.default_dataset,
            "BigQuery sink task started"
        );
        self.config = Some(parsed);
        Ok(())
    }

    async fn put(&mut self, records: Vec<ConnectRecord>) -> ConnectResult<()> {
        let mut rows: BTreeMap<(String, String), Vec<(String, Json)>> = BTreeMap::new();
        for record in &records {
            if record.value.is_null() {
                continue;
            }
            let key = self.parts()?.0.table_for(&record.topic);
            self.prepare(&key, record).await?;
            let id = format!(
                "{}-{}-{}",
                record.topic,
                record.kafka_partition.unwrap_or_default(),
                record.kafka_offset
            );
            let row = self.row(record)?;
            rows.entry(key).or_default().push((id, row));
        }
        // Inserted synchronously: the offsets of `put` records are safe to
        // commit when it returns.
        for (key, rows) in rows {
            self.insert(&key, rows).await?;
        }
        Ok(())
    }

    async fn stop(&mut self) -> ConnectResult<()> {
        self.tables.clear();
        Ok(())
    }
}

/// Connect schema of the rows of a table, for tests and tools.
pub fn columns(schema: &Schema) -> Vec<TableFieldSchema> {
    convert::table_fields(schema, Naming::default())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn describes_the_wepay_connector() {
        let d = descriptor();
        assert_eq!(d.class_name, CLASS);
        assert!(d.config_keys.iter().any(|k| k.name == "defaultDataset"));
    }
}
