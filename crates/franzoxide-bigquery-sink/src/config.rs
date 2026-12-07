//! Configuration, with the keys of the WePay / Confluent BigQuery sink
//! (`com.wepay.kafka.connect.bigquery.BigQuerySinkConnector`).

use std::collections::HashMap;
use std::time::Duration;

use franzoxide_config::ConfigMap;
use franzoxide_plugin_sdk::{ConfigKey, ConfigType, ConnectError, ConnectResult};

pub const PROJECT: &str = "project";
pub const DEFAULT_DATASET: &str = "defaultDataset";
pub const KEYFILE: &str = "keyfile";
pub const KEY_SOURCE: &str = "keySource";
pub const TOPIC2TABLE: &str = "topic2TableMap";
pub const SANITIZE_TOPICS: &str = "sanitizeTopics";
pub const SANITIZE_FIELDS: &str = "sanitizeFieldNames";
pub const AUTO_CREATE: &str = "autoCreateTables";
pub const ALLOW_NEW_FIELDS: &str = "allowNewBigQueryFields";
pub const ALLOW_RELAXATION: &str = "allowBigQueryRequiredFieldRelaxation";
pub const PARTITIONING_TYPE: &str = "timePartitioningType";
pub const PARTITION_FIELD: &str = "timestampPartitionFieldName";
pub const CLUSTERING: &str = "clusteringPartitionFieldNames";
pub const KAFKA_KEY_FIELD: &str = "kafkaKeyFieldName";
pub const KAFKA_DATA_FIELD: &str = "kafkaDataFieldName";
pub const RETRIES: &str = "bigQueryRetry";
pub const RETRY_WAIT: &str = "bigQueryRetryWait";
/// Franzoxide extension: BigQuery API root (emulators).
pub const URL: &str = "franzoxide.bigquery.url";

/// How the connector authenticates.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KeySource {
    /// `keyfile` is the path of a service account key.
    File(String),
    /// `keyfile` is the service account key itself.
    Json(String),
    /// Application default credentials.
    ApplicationDefault,
    /// No authentication (emulators).
    None,
}

#[derive(Debug, Clone)]
pub struct BigQuerySinkConfig {
    pub project: String,
    pub default_dataset: String,
    pub key_source: KeySource,
    /// Topic → `table` or `dataset.table`.
    pub topic_tables: HashMap<String, String>,
    pub sanitize_topics: bool,
    pub sanitize_fields: bool,
    pub auto_create: bool,
    pub allow_new_fields: bool,
    pub allow_relaxation: bool,
    /// `DAY`, `HOUR`, `MONTH`, `YEAR`, or `None` for no partitioning.
    pub partitioning: Option<String>,
    pub partition_field: Option<String>,
    pub clustering: Vec<String>,
    pub kafka_key_field: Option<String>,
    pub kafka_data_field: Option<String>,
    pub retries: u32,
    pub retry_wait: Duration,
    pub url: Option<String>,
}

pub(crate) fn err(e: impl std::fmt::Display) -> ConnectError {
    ConnectError::new(e.to_string()).with_class("org.apache.kafka.common.config.ConfigException")
}

impl BigQuerySinkConfig {
    pub fn parse(config: &ConfigMap) -> ConnectResult<Self> {
        let project = config
            .get_non_blank(PROJECT)
            .ok_or_else(|| err(format!("{PROJECT} is required")))?
            .to_owned();
        let default_dataset = config
            .get_non_blank(DEFAULT_DATASET)
            .or_else(|| config.get_non_blank("datasets"))
            .ok_or_else(|| err(format!("{DEFAULT_DATASET} is required")))?
            .to_owned();
        let keyfile = config.get_non_blank(KEYFILE).map(str::to_owned);
        let key_source = match config
            .get_string_or(KEY_SOURCE, "FILE")
            .to_ascii_uppercase()
            .as_str()
        {
            "FILE" => match keyfile {
                Some(k) => KeySource::File(k),
                // As in Java: no key file means the default credentials.
                None => KeySource::ApplicationDefault,
            },
            "JSON" => KeySource::Json(
                keyfile.ok_or_else(|| err(format!("{KEYFILE} is required with JSON")))?,
            ),
            "APPLICATION_DEFAULT" => KeySource::ApplicationDefault,
            "NONE" => KeySource::None,
            other => return Err(err(format!("invalid {KEY_SOURCE} {other}"))),
        };
        for unsupported in ["upsertEnabled", "deleteEnabled"] {
            if config.get_bool(unsupported, false).map_err(err)? {
                return Err(err(format!("{unsupported} is not supported")));
            }
        }

        let mut topic_tables = HashMap::new();
        for entry in config.get_list(TOPIC2TABLE) {
            let (topic, table) = entry
                .split_once(':')
                .ok_or_else(|| err(format!("invalid {TOPIC2TABLE} entry {entry}")))?;
            topic_tables.insert(topic.trim().to_owned(), table.trim().to_owned());
        }
        let partitioning = match config
            .get_string_or(PARTITIONING_TYPE, "DAY")
            .to_ascii_uppercase()
            .as_str()
        {
            "NONE" => None,
            t @ ("DAY" | "HOUR" | "MONTH" | "YEAR") => Some(t.to_owned()),
            other => return Err(err(format!("invalid {PARTITIONING_TYPE} {other}"))),
        };
        let retry_wait = config.get_i64(RETRY_WAIT, 1000).map_err(err)?;
        Ok(BigQuerySinkConfig {
            project,
            default_dataset,
            key_source,
            topic_tables,
            sanitize_topics: config.get_bool(SANITIZE_TOPICS, false).map_err(err)?,
            sanitize_fields: config.get_bool(SANITIZE_FIELDS, false).map_err(err)?,
            auto_create: config.get_bool(AUTO_CREATE, false).map_err(err)?,
            allow_new_fields: config.get_bool(ALLOW_NEW_FIELDS, false).map_err(err)?,
            allow_relaxation: config.get_bool(ALLOW_RELAXATION, false).map_err(err)?,
            partitioning,
            partition_field: config.get_non_blank(PARTITION_FIELD).map(str::to_owned),
            clustering: config.get_list(CLUSTERING),
            kafka_key_field: config.get_non_blank(KAFKA_KEY_FIELD).map(str::to_owned),
            kafka_data_field: config.get_non_blank(KAFKA_DATA_FIELD).map(str::to_owned),
            retries: config.get_i64(RETRIES, 0).map_err(err)?.max(0) as u32,
            retry_wait: Duration::from_millis(retry_wait.max(0) as u64),
            url: config.get_non_blank(URL).map(str::to_owned),
        })
    }

    /// (dataset, table) of a topic.
    pub fn table_for(&self, topic: &str) -> (String, String) {
        let name = match self.topic_tables.get(topic) {
            Some(t) => t.clone(),
            None if self.sanitize_topics => sanitize(topic),
            None => topic.to_owned(),
        };
        match name.split_once('.') {
            Some((dataset, table)) => (dataset.to_owned(), table.to_owned()),
            None => (self.default_dataset.clone(), name),
        }
    }
}

/// A valid BigQuery name: letters, digits and `_`, not starting with a digit.
pub fn sanitize(name: &str) -> String {
    let mut out: String = name
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '_' })
        .collect();
    if out.starts_with(|c: char| c.is_ascii_digit()) {
        out.insert(0, '_');
    }
    out
}

pub fn config_keys() -> Vec<ConfigKey> {
    use ConfigType::*;
    vec![
        ConfigKey::required(PROJECT, String, "Project of the tables."),
        ConfigKey::required(DEFAULT_DATASET, String, "Dataset of the tables."),
        ConfigKey::optional(
            KEYFILE,
            Password,
            "",
            "Service account key file (or key, with keySource JSON).",
        ),
        ConfigKey::optional(
            KEY_SOURCE,
            String,
            "FILE",
            "FILE, JSON, APPLICATION_DEFAULT or NONE.",
        ),
        ConfigKey::optional(
            TOPIC2TABLE,
            List,
            "",
            "topic:table pairs (table may be dataset.table).",
        ),
        ConfigKey::optional(
            SANITIZE_TOPICS,
            Boolean,
            "false",
            "Make topic names valid table names.",
        ),
        ConfigKey::optional(
            SANITIZE_FIELDS,
            Boolean,
            "false",
            "Make field names valid column names.",
        ),
        ConfigKey::optional(
            AUTO_CREATE,
            Boolean,
            "false",
            "Create missing tables from the record schema.",
        ),
        ConfigKey::optional(
            ALLOW_NEW_FIELDS,
            Boolean,
            "false",
            "Add new record fields to the table schema.",
        ),
        ConfigKey::optional(
            ALLOW_RELAXATION,
            Boolean,
            "false",
            "Make required columns missing from records nullable.",
        ),
        ConfigKey::optional(
            PARTITIONING_TYPE,
            String,
            "DAY",
            "Time partitioning of created tables: DAY, HOUR, MONTH, YEAR or NONE.",
        ),
        ConfigKey::optional(
            PARTITION_FIELD,
            String,
            "",
            "Partitioning column (else ingestion time).",
        ),
        ConfigKey::optional(CLUSTERING, List, "", "Clustering columns."),
        ConfigKey::optional(
            KAFKA_KEY_FIELD,
            String,
            "",
            "Column receiving the record key.",
        ),
        ConfigKey::optional(
            KAFKA_DATA_FIELD,
            String,
            "",
            "Column receiving topic, partition, offset and insert time.",
        ),
        ConfigKey::optional(RETRIES, Int, "0", "Retries of failed BigQuery requests."),
        ConfigKey::optional(RETRY_WAIT, Long, "1000", "Wait between retries."),
        ConfigKey::optional(URL, String, "", "BigQuery API root (emulators)."),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    fn map(pairs: &[(&str, &str)]) -> ConfigMap {
        let mut m = ConfigMap::new();
        for (k, v) in pairs {
            m.insert(*k, *v);
        }
        m
    }

    #[test]
    fn parses_the_wepay_keys() {
        let c = BigQuerySinkConfig::parse(&map(&[
            (PROJECT, "p"),
            (DEFAULT_DATASET, "ds"),
            (KEYFILE, "/keys/sa.json"),
            (TOPIC2TABLE, "orders:sales.orders_v1,clicks:clicks"),
            (SANITIZE_TOPICS, "true"),
            (PARTITIONING_TYPE, "HOUR"),
        ]))
        .unwrap();
        assert_eq!(c.key_source, KeySource::File("/keys/sa.json".into()));
        assert_eq!(c.table_for("orders"), ("sales".into(), "orders_v1".into()));
        assert_eq!(c.table_for("clicks"), ("ds".into(), "clicks".into()));
        assert_eq!(
            c.table_for("app-logs.v2"),
            ("ds".into(), "app_logs_v2".into())
        );
        assert_eq!(c.partitioning.as_deref(), Some("HOUR"));
    }

    #[test]
    fn rejects_missing_or_unsupported_settings() {
        assert!(BigQuerySinkConfig::parse(&map(&[(PROJECT, "p")])).is_err());
        assert!(
            BigQuerySinkConfig::parse(&map(&[
                (PROJECT, "p"),
                (DEFAULT_DATASET, "d"),
                ("upsertEnabled", "true")
            ]))
            .is_err()
        );
    }
}
