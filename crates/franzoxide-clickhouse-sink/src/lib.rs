//! ClickHouse sink, configured like the ClickHouse Kafka Connect sink
//! (`com.clickhouse.kafka.connect.ClickHouseSinkConnector`).
//!
//! Records go through the HTTP interface as `JSONEachRow`, one insert per
//! table and Kafka partition in each `put`. Each insert carries an
//! `insert_deduplication_token` built from its offsets, so a retried insert
//! is not stored twice by MergeTree tables. `put` returns once ClickHouse
//! acknowledged every insert.

pub mod config;
pub mod json;

use std::collections::BTreeMap;

use async_trait::async_trait;
use franzoxide_config::ConfigMap;
use franzoxide_connect_data::ConnectRecord;
use franzoxide_plugin_sdk::*;

use crate::config::ClickHouseConfig;

pub const CLASS: &str = "com.clickhouse.kafka.connect.ClickHouseSinkConnector";

/// ClickHouse error codes worth retrying (those of the ClickHouse
/// connector): timeouts, network, memory, too many parts, Keeper...
const RETRIABLE_CODES: [u32; 14] = [
    3, 107, 159, 164, 202, 203, 209, 210, 241, 242, 252, 285, 319, 999,
];

pub fn descriptor() -> ConnectorDescriptor {
    ConnectorDescriptor {
        class_name: CLASS.into(),
        aliases: vec!["ClickHouseSink".into()],
        connector_type: ConnectorType::Sink,
        version: env!("CARGO_PKG_VERSION").into(),
        config_keys: config::config_keys(),
    }
}

/// The ClickHouse sink, ready to register in a worker or to serve over gRPC.
pub fn bundle() -> PluginBundle {
    PluginBundle::new().sink(
        descriptor(),
        ClickHouseSinkConnector::default,
        ClickHouseSinkTask::default,
    )
}

#[derive(Default)]
pub struct ClickHouseSinkConnector {
    config: ConfigMap,
}

#[async_trait]
impl Connector for ClickHouseSinkConnector {
    async fn start(&mut self, _ctx: ConnectorContext, config: ConfigMap) -> ConnectResult<()> {
        ClickHouseConfig::parse(&config)?;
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
pub struct ClickHouseSinkTask {
    config: Option<ClickHouseConfig>,
    http: Option<reqwest::Client>,
}

/// The error code in a ClickHouse error body (`Code: 60. DB::Exception...`).
pub fn error_code(body: &str) -> Option<u32> {
    let rest = &body[body.find("Code: ")? + 6..];
    rest.split(|c: char| !c.is_ascii_digit())
        .next()?
        .parse()
        .ok()
}

impl ClickHouseSinkTask {
    async fn insert(&self, table: &str, token: &str, rows: String) -> ConnectResult<()> {
        let config = self.config.as_ref().expect("started");
        let http = self.http.as_ref().expect("started");
        let query = format!(
            "INSERT INTO {}.{} FORMAT JSONEachRow",
            config::quote(&config.database),
            config::quote(table)
        );
        let mut params: Vec<(&str, &str)> = vec![
            ("query", query.as_str()),
            ("insert_deduplication_token", token),
        ];
        params.extend(
            config
                .settings
                .iter()
                .map(|(k, v)| (k.as_str(), v.as_str())),
        );
        let url = reqwest::Url::parse_with_params(&config.endpoint, &params)
            .map_err(|e| ConnectError::new(format!("invalid ClickHouse URL: {e}")))?;
        let response = http
            .post(url)
            .header("X-ClickHouse-User", &config.username)
            .header("X-ClickHouse-Key", &config.password)
            .body(rows)
            .send()
            .await
            .map_err(|e| ConnectError::retriable(format!("ClickHouse insert into {table}: {e}")))?;
        let status = response.status();
        if status.is_success() {
            return Ok(());
        }
        let body = response.text().await.unwrap_or_default();
        let message = format!(
            "ClickHouse insert into {table} failed ({status}): {}",
            body.trim()
        );
        let retriable = status.is_server_error()
            && error_code(&body).is_none_or(|c| RETRIABLE_CODES.contains(&c));
        Err(if retriable {
            ConnectError::retriable(message)
        } else {
            ConnectError::new(message)
        })
    }
}

#[async_trait]
impl SinkTask for ClickHouseSinkTask {
    async fn start(&mut self, _context: SinkTaskContext, config: ConfigMap) -> ConnectResult<()> {
        let config = ClickHouseConfig::parse(&config)?;
        self.http = Some(
            reqwest::Client::builder()
                .timeout(config.timeout)
                .build()
                .map_err(|e| ConnectError::new(format!("cannot build the HTTP client: {e}")))?,
        );
        tracing::info!(endpoint = %config.endpoint, database = %config.database, "ClickHouse sink task started");
        self.config = Some(config);
        Ok(())
    }

    async fn put(&mut self, records: Vec<ConnectRecord>) -> ConnectResult<()> {
        let config = self
            .config
            .as_ref()
            .ok_or_else(|| ConnectError::new("task not started"))?;
        // One insert per table and Kafka partition, in offset order.
        let mut groups: BTreeMap<(String, String, i32), Vec<&ConnectRecord>> = BTreeMap::new();
        for r in &records {
            if r.value.is_null() {
                continue;
            }
            groups
                .entry((
                    config.table_for(&r.topic),
                    r.topic.clone(),
                    r.kafka_partition.unwrap_or_default(),
                ))
                .or_default()
                .push(r);
        }
        for ((table, topic, partition), group) in groups {
            let mut rows = String::new();
            for r in &group {
                let row = json::record_to_json(r.value_schema.as_deref(), &r.value)?;
                rows.push_str(&row.to_string());
                rows.push('\n');
            }
            let token = format!(
                "{topic}-{partition}-{}-{}",
                group[0].kafka_offset,
                group[group.len() - 1].kafka_offset
            );
            self.insert(&table, &token, rows).await?;
        }
        Ok(())
    }

    async fn stop(&mut self) -> ConnectResult<()> {
        self.http = None;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_error_codes() {
        assert_eq!(
            error_code("Code: 60. DB::Exception: Table default.x does not exist"),
            Some(60)
        );
        assert_eq!(error_code("Internal Server Error"), None);
    }
}
