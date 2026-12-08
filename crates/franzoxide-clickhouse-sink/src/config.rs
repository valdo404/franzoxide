//! Settings, with the keys of the ClickHouse Kafka Connect sink.

use std::collections::HashMap;
use std::time::Duration;

use franzoxide_config::ConfigMap;
use franzoxide_plugin_sdk::{ConfigKey, ConfigType, ConnectError, ConnectResult};

pub const HOSTNAME: &str = "hostname";
pub const PORT: &str = "port";
pub const SSL: &str = "ssl";
pub const DATABASE: &str = "database";
pub const USERNAME: &str = "username";
pub const PASSWORD: &str = "password";
pub const TOPIC_TO_TABLE: &str = "topic2TableMap";
pub const SETTINGS: &str = "clickhouseSettings";
pub const EXACTLY_ONCE: &str = "exactlyOnce";
pub const TIMEOUT: &str = "franzoxide.clickhouse.timeout.ms";

fn err(e: impl std::fmt::Display) -> ConnectError {
    ConnectError::new(e.to_string()).with_class("org.apache.kafka.common.config.ConfigException")
}

#[derive(Debug, Clone)]
pub struct ClickHouseConfig {
    /// `http(s)://hostname:port/`.
    pub endpoint: String,
    pub database: String,
    pub username: String,
    pub password: String,
    pub topic_to_table: HashMap<String, String>,
    /// Query settings sent with every insert.
    pub settings: Vec<(String, String)>,
    pub timeout: Duration,
}

/// `a=b,c=d` pairs.
fn pairs(key: &str, s: &str) -> ConnectResult<Vec<(String, String)>> {
    s.split(',')
        .map(str::trim)
        .filter(|p| !p.is_empty())
        .map(|p| {
            p.split_once('=')
                .map(|(k, v)| (k.trim().to_owned(), v.trim().to_owned()))
                .ok_or_else(|| err(format!("invalid {key} entry {p} (expected key=value)")))
        })
        .collect()
}

impl ClickHouseConfig {
    pub fn parse(config: &ConfigMap) -> ConnectResult<Self> {
        let hostname = config.require(HOSTNAME).map_err(err)?.trim().to_owned();
        let ssl = config.get_bool(SSL, true).map_err(err)?;
        let port = config.get_i32(PORT, 8443).map_err(err)?;
        if config.get_bool(EXACTLY_ONCE, false).map_err(err)? {
            return Err(err(format!(
                "{EXACTLY_ONCE}=true (KeeperMap state) is not supported; inserts are deduplicated by token"
            )));
        }
        Ok(ClickHouseConfig {
            endpoint: format!(
                "{}://{hostname}:{port}/",
                if ssl { "https" } else { "http" }
            ),
            database: config.get_string_or(DATABASE, "default").to_owned(),
            username: config.get_string_or(USERNAME, "default").to_owned(),
            password: config.get_string_or(PASSWORD, "").to_owned(),
            topic_to_table: pairs(TOPIC_TO_TABLE, config.get_string_or(TOPIC_TO_TABLE, ""))?
                .into_iter()
                .collect(),
            settings: pairs(SETTINGS, config.get_string_or(SETTINGS, ""))?,
            timeout: Duration::from_millis(
                config.get_i64(TIMEOUT, 30_000).map_err(err)?.max(1) as u64
            ),
        })
    }

    /// The table of a topic: `topic2TableMap`, or the topic itself.
    pub fn table_for(&self, topic: &str) -> String {
        self.topic_to_table
            .get(topic)
            .cloned()
            .unwrap_or_else(|| topic.to_owned())
    }
}

/// A ClickHouse identifier between backquotes.
pub fn quote(name: &str) -> String {
    format!("`{}`", name.replace('\\', "\\\\").replace('`', "\\`"))
}

pub fn config_keys() -> Vec<ConfigKey> {
    use ConfigType::*;
    vec![
        ConfigKey::required(HOSTNAME, String, "ClickHouse host."),
        ConfigKey::optional(PORT, Int, "8443", "HTTP(S) port."),
        ConfigKey::optional(SSL, Boolean, "true", "HTTPS or HTTP."),
        ConfigKey::optional(DATABASE, String, "default", "Database of the tables."),
        ConfigKey::optional(USERNAME, String, "default", "User."),
        ConfigKey::optional(PASSWORD, Password, "", "Password."),
        ConfigKey::optional(
            TOPIC_TO_TABLE,
            String,
            "",
            "topic=table pairs; the table is the topic otherwise.",
        ),
        ConfigKey::optional(
            SETTINGS,
            String,
            "",
            "key=value ClickHouse settings sent with the inserts.",
        ),
        ConfigKey::optional(EXACTLY_ONCE, Boolean, "false", "Only false is supported."),
        ConfigKey::optional(TIMEOUT, Long, "30000", "HTTP request timeout."),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_settings() {
        let mut m = ConfigMap::new();
        m.insert(HOSTNAME, "ch");
        m.insert(SSL, "false");
        m.insert(PORT, "8123");
        m.insert(TOPIC_TO_TABLE, "orders=orders_v2, users=people");
        m.insert(SETTINGS, "async_insert=1,wait_for_async_insert=1");
        let c = ClickHouseConfig::parse(&m).unwrap();
        assert_eq!(c.endpoint, "http://ch:8123/");
        assert_eq!(c.table_for("users"), "people");
        assert_eq!(c.table_for("events"), "events");
        assert_eq!(c.settings[1], ("wait_for_async_insert".into(), "1".into()));
        assert_eq!(quote("my`table"), "`my\\`table`");
        m.insert(EXACTLY_ONCE, "true");
        assert!(ClickHouseConfig::parse(&m).is_err());
    }
}
