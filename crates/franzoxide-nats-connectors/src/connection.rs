//! Connection to NATS, shared by the source and the sink.

use std::time::Duration;

use franzoxide_config::ConfigMap;
use franzoxide_plugin_sdk::{ConfigKey, ConfigType, ConnectError, ConnectResult};

pub const URL: &str = "nats.url";
pub const CREDENTIALS_FILE: &str = "nats.credentials.file";
pub const TOKEN: &str = "nats.token";
pub const USERNAME: &str = "nats.username";
pub const PASSWORD: &str = "nats.password";
pub const CONNECTION_TIMEOUT: &str = "nats.connection.timeout.ms";

pub(crate) fn config_err(e: impl std::fmt::Display) -> ConnectError {
    ConnectError::new(e.to_string()).with_class("org.apache.kafka.common.config.ConfigException")
}

/// NATS errors are retriable: the server or the network may come back.
pub(crate) fn nats_err(context: &str, e: impl std::fmt::Display) -> ConnectError {
    ConnectError::retriable(format!("{context}: {e}"))
}

#[derive(Debug, Clone)]
pub struct ConnectionConfig {
    pub urls: Vec<String>,
    pub credentials_file: Option<String>,
    pub token: Option<String>,
    pub user: Option<(String, String)>,
    pub timeout: Duration,
}

impl ConnectionConfig {
    pub fn parse(config: &ConfigMap) -> ConnectResult<Self> {
        let mut urls = config.get_list(URL);
        if urls.is_empty() {
            urls.push("nats://localhost:4222".into());
        }
        let user = match (
            config.get_non_blank(USERNAME),
            config.get_non_blank(PASSWORD),
        ) {
            (Some(u), Some(p)) => Some((u.to_owned(), p.to_owned())),
            (None, None) => None,
            _ => return Err(config_err(format!("{USERNAME} and {PASSWORD} go together"))),
        };
        let timeout = config
            .get_i64(CONNECTION_TIMEOUT, 10_000)
            .map_err(config_err)?;
        Ok(ConnectionConfig {
            urls,
            credentials_file: config.get_non_blank(CREDENTIALS_FILE).map(str::to_owned),
            token: config.get_non_blank(TOKEN).map(str::to_owned),
            user,
            timeout: Duration::from_millis(timeout.max(1) as u64),
        })
    }

    pub async fn connect(&self, name: &str) -> ConnectResult<async_nats::Client> {
        let mut options = async_nats::ConnectOptions::new()
            .name(name)
            .connection_timeout(self.timeout);
        if let Some(path) = &self.credentials_file {
            options = options
                .credentials_file(path)
                .await
                .map_err(|e| config_err(format!("cannot read {CREDENTIALS_FILE}: {e}")))?;
        }
        if let Some(token) = &self.token {
            options = options.token(token.clone());
        }
        if let Some((u, p)) = &self.user {
            options = options.user_and_password(u.clone(), p.clone());
        }
        let client = tokio::time::timeout(self.timeout, options.connect(self.urls.join(",")))
            .await
            .map_err(|_| {
                ConnectError::retriable(format!(
                    "cannot connect to NATS {}: timeout",
                    self.urls.join(",")
                ))
            })?
            .map_err(|e| {
                nats_err(
                    &format!("cannot connect to NATS {}", self.urls.join(",")),
                    e,
                )
            })?;
        Ok(client)
    }
}

pub fn config_keys() -> Vec<ConfigKey> {
    use ConfigType::*;
    vec![
        ConfigKey::optional(URL, List, "nats://localhost:4222", "NATS servers."),
        ConfigKey::optional(CREDENTIALS_FILE, String, "", "Credentials (.creds) file."),
        ConfigKey::optional(TOKEN, Password, "", "Authentication token."),
        ConfigKey::optional(USERNAME, String, "", "User name."),
        ConfigKey::optional(PASSWORD, Password, "", "Password."),
        ConfigKey::optional(CONNECTION_TIMEOUT, Long, "10000", "Connection timeout."),
    ]
}
