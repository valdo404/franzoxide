//! Configuration, with the keys of the Apache Iceberg Kafka Connect sink
//! (`org.apache.iceberg.connect.IcebergSinkConnector`).

use std::collections::HashMap;
use std::time::Duration;

use franzoxide_config::ConfigMap;
use franzoxide_plugin_sdk::{ConfigKey, ConfigType, ConnectError, ConnectResult};
use regex::Regex;

pub const TABLES: &str = "iceberg.tables";
pub const DYNAMIC: &str = "iceberg.tables.dynamic-enabled";
pub const ROUTE_FIELD: &str = "iceberg.tables.route-field";
pub const AUTO_CREATE: &str = "iceberg.tables.auto-create-enabled";
pub const EVOLVE: &str = "iceberg.tables.evolve-schema-enabled";
pub const FORCE_OPTIONAL: &str = "iceberg.tables.schema-force-optional";
pub const DEFAULT_PARTITION_BY: &str = "iceberg.tables.default-partition-by";
pub const AUTO_CREATE_PROPS: &str = "iceberg.tables.auto-create-props.";
pub const COMMIT_INTERVAL: &str = "iceberg.control.commit.interval-ms";
pub const CATALOG_NAME: &str = "iceberg.catalog";
pub const CATALOG_PREFIX: &str = "iceberg.catalog.";
pub const TABLE_PREFIX: &str = "iceberg.table.";

/// Which catalog implementation to use.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CatalogKind {
    Rest,
    Glue,
    /// Google BigLake Iceberg REST catalog: tables in GCS, readable from
    /// BigQuery.
    BigLake,
    /// In-process catalog, shared by the connectors of the process (tests).
    Memory,
}

/// Settings of one table (`iceberg.table.<name>.*`).
#[derive(Debug, Clone, Default)]
pub struct TableConfig {
    /// Records whose route field matches go to this table (static routing
    /// with `iceberg.tables.route-field`).
    pub route_regex: Option<Regex>,
    /// Partition spec used when the table is created.
    pub partition_by: Vec<String>,
}

#[derive(Debug, Clone)]
pub struct IcebergSinkConfig {
    /// Connector name, part of the offsets key of the snapshots.
    pub connector: String,
    pub tables: Vec<String>,
    pub table_configs: HashMap<String, TableConfig>,
    pub dynamic: bool,
    pub route_field: Option<String>,
    pub auto_create: bool,
    pub evolve: bool,
    pub force_optional: bool,
    pub default_partition_by: Vec<String>,
    pub auto_create_props: HashMap<String, String>,
    pub commit_interval: Duration,
    pub catalog_name: String,
    pub catalog_kind: CatalogKind,
    /// `iceberg.catalog.*` settings, prefix removed.
    pub catalog_props: HashMap<String, String>,
}

pub(crate) fn err(e: impl std::fmt::Display) -> ConnectError {
    ConnectError::new(e.to_string()).with_class("org.apache.kafka.common.config.ConfigException")
}

impl IcebergSinkConfig {
    pub fn parse(config: &ConfigMap) -> ConnectResult<Self> {
        let tables: Vec<String> = config.get_list(TABLES);
        let dynamic = config.get_bool(DYNAMIC, false).map_err(err)?;
        let route_field = config.get_non_blank(ROUTE_FIELD).map(str::to_owned);
        if dynamic && route_field.is_none() {
            return Err(err(format!("{DYNAMIC} requires {ROUTE_FIELD}")));
        }
        if !dynamic && tables.is_empty() {
            return Err(err(format!(
                "{TABLES} is required unless {DYNAMIC} is true"
            )));
        }

        let mut catalog_props = HashMap::new();
        for (k, v) in config.iter() {
            if let Some(rest) = k.strip_prefix(CATALOG_PREFIX) {
                catalog_props.insert(rest.to_owned(), v.clone());
            }
        }
        let catalog_kind = catalog_kind(&catalog_props)?;

        let mut table_configs: HashMap<String, TableConfig> = HashMap::new();
        for (k, v) in config.iter() {
            let Some(rest) = k.strip_prefix(TABLE_PREFIX) else {
                continue;
            };
            let Some((table, key)) = rest.rsplit_once('.') else {
                continue;
            };
            let entry = table_configs.entry(table.to_owned()).or_default();
            match key {
                "route-regex" => {
                    entry.route_regex = Some(
                        Regex::new(&format!("^(?:{v})$"))
                            .map_err(|e| err(format!("invalid {k}: {e}")))?,
                    )
                }
                "partition-by" => entry.partition_by = split_list(v),
                _ => {}
            }
        }

        let interval = config.get_i64(COMMIT_INTERVAL, 300_000).map_err(err)?;
        Ok(IcebergSinkConfig {
            connector: config.get_string_or("name", "iceberg-sink").to_owned(),
            tables,
            table_configs,
            dynamic,
            route_field,
            auto_create: config.get_bool(AUTO_CREATE, false).map_err(err)?,
            evolve: config.get_bool(EVOLVE, false).map_err(err)?,
            force_optional: config.get_bool(FORCE_OPTIONAL, false).map_err(err)?,
            default_partition_by: config
                .get_non_blank(DEFAULT_PARTITION_BY)
                .map(split_list)
                .unwrap_or_default(),
            auto_create_props: config
                .iter()
                .filter_map(|(k, v)| {
                    k.strip_prefix(AUTO_CREATE_PROPS)
                        .map(|k| (k.to_owned(), v.clone()))
                })
                .collect(),
            commit_interval: Duration::from_millis(interval.max(0) as u64),
            catalog_name: config.get_string_or(CATALOG_NAME, "iceberg").to_owned(),
            catalog_kind,
            catalog_props,
        })
    }

    pub fn table_config(&self, table: &str) -> TableConfig {
        self.table_configs.get(table).cloned().unwrap_or_default()
    }

    /// Partition spec of a new table.
    pub fn partition_by(&self, table: &str) -> Vec<String> {
        match self.table_configs.get(table) {
            Some(t) if !t.partition_by.is_empty() => t.partition_by.clone(),
            _ => self.default_partition_by.clone(),
        }
    }
}

/// Splits a partition spec list on top level commas: `bucket(16, id), days(ts)`.
fn split_list(s: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut depth = 0;
    let mut current = String::new();
    for c in s.chars() {
        match c {
            '(' => depth += 1,
            ')' => depth -= 1,
            ',' if depth == 0 => {
                if !current.trim().is_empty() {
                    out.push(current.trim().to_owned());
                }
                current.clear();
                continue;
            }
            _ => {}
        }
        current.push(c);
    }
    if !current.trim().is_empty() {
        out.push(current.trim().to_owned());
    }
    out
}

fn catalog_kind(props: &HashMap<String, String>) -> ConnectResult<CatalogKind> {
    if let Some(t) = props.get("type") {
        return match t.to_ascii_lowercase().as_str() {
            "rest" => Ok(CatalogKind::Rest),
            "glue" => Ok(CatalogKind::Glue),
            "biglake" => Ok(CatalogKind::BigLake),
            "memory" => Ok(CatalogKind::Memory),
            other => Err(err(format!(
                "unsupported {CATALOG_PREFIX}type {other} (rest, glue, biglake or memory)"
            ))),
        };
    }
    match props.get("catalog-impl").map(String::as_str) {
        Some("org.apache.iceberg.aws.glue.GlueCatalog") => Ok(CatalogKind::Glue),
        Some("org.apache.iceberg.rest.RESTCatalog") | None => Ok(CatalogKind::Rest),
        Some(other) => Err(err(format!(
            "unsupported {CATALOG_PREFIX}catalog-impl {other}"
        ))),
    }
}

/// Config definitions shown by `/connector-plugins/.../config/validate`.
pub fn config_keys() -> Vec<ConfigKey> {
    use ConfigType::*;
    vec![
        ConfigKey::optional(TABLES, List, "", "Tables to write to (`db.table`)."),
        ConfigKey::optional(
            DYNAMIC,
            Boolean,
            "false",
            "Route each record to the table named by the route field.",
        ),
        ConfigKey::optional(
            ROUTE_FIELD,
            String,
            "",
            "Field used to route records (dynamic or regex routing).",
        ),
        ConfigKey::optional(
            AUTO_CREATE,
            Boolean,
            "false",
            "Create missing tables from the record schema.",
        ),
        ConfigKey::optional(
            EVOLVE,
            Boolean,
            "false",
            "Add the new fields of records to the table schema.",
        ),
        ConfigKey::optional(
            FORCE_OPTIONAL,
            Boolean,
            "false",
            "Make every column of created tables optional.",
        ),
        ConfigKey::optional(
            DEFAULT_PARTITION_BY,
            List,
            "",
            "Partition spec of created tables, e.g. `days(ts), bucket(16, id)`.",
        ),
        ConfigKey::optional(
            COMMIT_INTERVAL,
            Long,
            "300000",
            "Interval between commits to the tables.",
        ),
        ConfigKey::optional(CATALOG_NAME, String, "iceberg", "Catalog name."),
        ConfigKey::optional(
            "iceberg.catalog.type",
            String,
            "rest",
            "rest, glue, biglake or memory.",
        ),
        ConfigKey::optional(
            "iceberg.catalog.uri",
            String,
            "",
            "URI of the REST catalog.",
        ),
        ConfigKey::optional(
            "iceberg.catalog.warehouse",
            String,
            "",
            "Warehouse location (Glue) or name (REST).",
        ),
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
    fn parses_the_iceberg_keys() {
        let c = IcebergSinkConfig::parse(&map(&[
            ("name", "events"),
            (TABLES, "db.a, db.b"),
            (ROUTE_FIELD, "kind"),
            ("iceberg.table.db.a.route-regex", "click|view"),
            (
                "iceberg.table.db.a.partition-by",
                "days(ts), bucket(16, id)",
            ),
            (DEFAULT_PARTITION_BY, "identity(kind)"),
            (
                "iceberg.catalog.catalog-impl",
                "org.apache.iceberg.aws.glue.GlueCatalog",
            ),
            ("iceberg.catalog.warehouse", "s3://bucket/wh"),
            (COMMIT_INTERVAL, "1000"),
        ]))
        .unwrap();
        assert_eq!(c.tables, ["db.a", "db.b"]);
        assert_eq!(c.catalog_kind, CatalogKind::Glue);
        assert_eq!(c.catalog_props["warehouse"], "s3://bucket/wh");
        assert!(c.table_config("db.a").route_regex.unwrap().is_match("view"));
        assert_eq!(c.partition_by("db.a"), ["days(ts)", "bucket(16, id)"]);
        assert_eq!(c.partition_by("db.b"), ["identity(kind)"]);
        assert_eq!(c.commit_interval, Duration::from_secs(1));
    }

    #[test]
    fn rejects_inconsistent_routing() {
        assert!(IcebergSinkConfig::parse(&map(&[(DYNAMIC, "true")])).is_err());
        assert!(IcebergSinkConfig::parse(&map(&[])).is_err());
    }
}
