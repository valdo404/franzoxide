//! The Franzoxide configuration file (TOML): a worker and, optionally, its
//! connectors, in the terms of the [model](crate::model) rather than those
//! of Kafka Connect.
//!
//! ```toml
//! [backbone]
//! kind = "kafka"
//! settings = { "bootstrap.servers" = "kafka:9092" }
//!
//! # Optional: keep the state (configs, offsets, statuses, group) in a
//! # database rather than on the backbone.
//! [state]
//! kind = "postgres"
//! settings = { url = "postgres://franzoxide@db/franzoxide" }
//!
//! [group]
//! id = "franzoxide"
//!
//! [[connectors]]
//! name = "orders-to-s3"
//! class = "io.confluent.connect.s3.S3SinkConnector"
//! topics = ["orders"]
//! properties = { "s3.bucket.name" = "orders", "flush.size" = 1000 }
//! ```

use std::collections::BTreeMap;
use std::path::Path;
use std::time::Duration;

use serde::Deserialize;

use crate::model::*;
use crate::{ConfigError, ConfigMap, Result};

/// Settings as TOML values: strings, numbers, booleans, lists of strings.
type Props = BTreeMap<String, toml::Value>;

fn props(p: &Props) -> Result<ConfigMap> {
    let mut out = ConfigMap::new();
    for (k, v) in p {
        let s = match v {
            toml::Value::String(s) => s.clone(),
            toml::Value::Integer(i) => i.to_string(),
            toml::Value::Float(f) => f.to_string(),
            toml::Value::Boolean(b) => b.to_string(),
            toml::Value::Array(a) => a
                .iter()
                .map(|v| match v {
                    toml::Value::String(s) => Ok(s.clone()),
                    other => Err(ConfigError::invalid(k, &other.to_string(), "not a string")),
                })
                .collect::<Result<Vec<_>>>()?
                .join(","),
            other => {
                return Err(ConfigError::invalid(
                    k,
                    &other.to_string(),
                    "settings are strings, numbers, booleans or lists of strings",
                ));
            }
        };
        out.insert(k.clone(), s);
    }
    Ok(out)
}

fn duration(name: &str, value: &str) -> Result<Duration> {
    humantime::parse_duration(value).map_err(|e| ConfigError::invalid(name, value, e.to_string()))
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields, default)]
struct File {
    backbone: Backbone,
    state: State,
    group: Group,
    storage: Storage,
    rest: Rest,
    admin_grpc_listener: Option<String>,
    worker_id: Option<String>,
    converters: Converters,
    offset_flush_interval: Option<String>,
    offset_flush_timeout: Option<String>,
    task_shutdown_timeout: Option<String>,
    exactly_once_source: Option<String>,
    client_override_policy: Option<String>,
    plugins: Plugins,
    connectors: Vec<Connector>,
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields, default)]
struct Backbone {
    kind: Option<String>,
    settings: Props,
    admin: Props,
    producer: Props,
    consumer: Props,
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields, default)]
struct State {
    kind: Option<String>,
    settings: Props,
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields, default)]
struct Group {
    id: Option<String>,
    client_id: Option<String>,
    session_timeout: Option<String>,
    heartbeat_interval: Option<String>,
    rebalance_timeout: Option<String>,
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields, default)]
struct Storage {
    configs: Log,
    offsets: Log,
    status: Log,
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields, default)]
struct Log {
    name: Option<String>,
    partitions: Option<i32>,
    replication: Option<i16>,
}

impl Log {
    fn settings(&self, name: &str, partitions: i32) -> LogSettings {
        LogSettings {
            name: self.name.clone().unwrap_or_else(|| name.to_owned()),
            partitions: self.partitions.unwrap_or(partitions),
            replication: self.replication.unwrap_or(-1),
        }
    }
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields, default)]
struct Rest {
    listeners: Vec<String>,
    advertised_host: Option<String>,
    advertised_port: Option<u16>,
    advertised_scheme: Option<String>,
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields, default)]
struct Converters {
    key: Converter,
    value: Converter,
    header: Converter,
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields, default)]
struct Converter {
    class: Option<String>,
    config: Props,
}

impl Converter {
    fn spec(&self, default: &str) -> Result<ComponentSpec> {
        Ok(ComponentSpec {
            class: self.class.clone().unwrap_or_else(|| default.to_owned()),
            config: props(&self.config)?,
        })
    }

    fn overrides(&self) -> Result<ConverterOverride> {
        Ok(ConverterOverride {
            class: self.class.clone(),
            config: props(&self.config)?,
        })
    }
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields, default)]
struct Plugins {
    path: Vec<String>,
    jvm: Jvm,
    grpc: Vec<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, default)]
struct Jvm {
    enabled: bool,
    command: Option<String>,
    home: Option<String>,
    options: Vec<String>,
}

impl Default for Jvm {
    fn default() -> Self {
        Jvm {
            enabled: true,
            command: None,
            home: None,
            options: Vec::new(),
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Connector {
    name: String,
    class: String,
    #[serde(default)]
    tasks_max: Option<u32>,
    #[serde(default)]
    topics: Vec<String>,
    #[serde(default)]
    topics_pattern: Option<String>,
    #[serde(default)]
    converters: Converters,
    #[serde(default)]
    transforms: Vec<Transform>,
    #[serde(default)]
    errors: Errors,
    #[serde(default)]
    client_overrides: BTreeMap<String, Props>,
    #[serde(default)]
    properties: Props,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Transform {
    alias: String,
    class: String,
    #[serde(default)]
    config: Props,
    #[serde(default)]
    predicate: Option<Predicate>,
    #[serde(default)]
    negate: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Predicate {
    alias: String,
    class: String,
    #[serde(default)]
    config: Props,
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields, default)]
struct Errors {
    /// `none` (default) or `all`.
    tolerance: Option<String>,
    /// A duration, or `forever`.
    retry_timeout: Option<String>,
    retry_delay_max: Option<String>,
    log: bool,
    log_messages: bool,
    dead_letter: Option<DeadLetter>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DeadLetter {
    topic: String,
    #[serde(default)]
    replication: Option<i16>,
    #[serde(default)]
    context_headers: bool,
}

const JSON_CONVERTER: &str = "org.apache.kafka.connect.json.JsonConverter";
const SIMPLE_HEADER_CONVERTER: &str = "org.apache.kafka.connect.storage.SimpleHeaderConverter";

fn opt_duration(name: &str, v: &Option<String>, default: Duration) -> Result<Duration> {
    v.as_deref().map_or(Ok(default), |v| duration(name, v))
}

impl File {
    fn worker(&self, mode: WorkerMode) -> Result<WorkerConfig> {
        let b = &self.backbone;
        let roles = [
            ("admin", &b.admin),
            ("producer", &b.producer),
            ("consumer", &b.consumer),
        ]
        .into_iter()
        .map(|(r, p)| Ok((r.to_owned(), props(p)?)))
        .collect::<Result<_>>()?;
        let g = &self.group;
        let exactly_once_source = match self
            .exactly_once_source
            .as_deref()
            .unwrap_or("disabled")
            .to_ascii_lowercase()
            .as_str()
        {
            "disabled" => ExactlyOnceSourceSupport::Disabled,
            "preparing" => ExactlyOnceSourceSupport::Preparing,
            "enabled" => ExactlyOnceSourceSupport::Enabled,
            other => {
                return Err(ConfigError::invalid(
                    "exactly_once_source",
                    other,
                    "must be one of disabled, preparing, enabled",
                ));
            }
        };
        let listeners = if self.rest.listeners.is_empty() {
            vec!["http://:8083".to_owned()]
        } else {
            self.rest.listeners.clone()
        };
        Ok(WorkerConfig {
            mode,
            backbone: BackboneSettings {
                kind: b
                    .kind
                    .as_deref()
                    .unwrap_or("kafka")
                    .trim()
                    .to_ascii_lowercase(),
                common: props(&b.settings)?,
                roles,
            },
            state: StateSettings {
                kind: self
                    .state
                    .kind
                    .as_deref()
                    .map(|k| k.trim().to_ascii_lowercase()),
                settings: props(&self.state.settings)?,
            },
            group: GroupSettings {
                id: g.id.clone().unwrap_or_else(|| "franzoxide".into()),
                client_id: g.client_id.clone(),
                session_timeout: opt_duration(
                    "group.session_timeout",
                    &g.session_timeout,
                    Duration::from_secs(10),
                )?,
                heartbeat_interval: opt_duration(
                    "group.heartbeat_interval",
                    &g.heartbeat_interval,
                    Duration::from_secs(3),
                )?,
                rebalance_timeout: opt_duration(
                    "group.rebalance_timeout",
                    &g.rebalance_timeout,
                    Duration::from_secs(60),
                )?,
            },
            storage: StorageSettings {
                configs: self.storage.configs.settings("franzoxide-configs", 1),
                offsets: self.storage.offsets.settings("franzoxide-offsets", 25),
                status: self.storage.status.settings("franzoxide-status", 5),
            },
            rest: RestSettings {
                listeners,
                advertised_host: self.rest.advertised_host.clone(),
                advertised_port: self.rest.advertised_port,
                advertised_scheme: self.rest.advertised_scheme.clone(),
            },
            admin_grpc_listener: self.admin_grpc_listener.clone(),
            worker_id: self.worker_id.clone(),
            converters: ConverterDefaults {
                key: self.converters.key.spec(JSON_CONVERTER)?,
                value: self.converters.value.spec(JSON_CONVERTER)?,
                header: self.converters.header.spec(SIMPLE_HEADER_CONVERTER)?,
            },
            offset_flush_interval: opt_duration(
                "offset_flush_interval",
                &self.offset_flush_interval,
                Duration::from_secs(60),
            )?,
            offset_flush_timeout: opt_duration(
                "offset_flush_timeout",
                &self.offset_flush_timeout,
                Duration::from_secs(5),
            )?,
            task_shutdown_graceful_timeout: opt_duration(
                "task_shutdown_timeout",
                &self.task_shutdown_timeout,
                Duration::from_secs(5),
            )?,
            exactly_once_source,
            client_override_policy: self
                .client_override_policy
                .clone()
                .unwrap_or_else(|| "All".into()),
            plugins: PluginSettings {
                path: self.plugins.path.clone(),
                jvm: JvmSettings {
                    enabled: self.plugins.jvm.enabled,
                    command: self.plugins.jvm.command.clone(),
                    home: self.plugins.jvm.home.clone(),
                    options: self.plugins.jvm.options.clone(),
                },
                grpc: self.plugins.grpc.clone(),
            },
        })
    }
}

impl Connector {
    fn config(&self) -> Result<ConnectorConfig> {
        let input = match (self.topics.is_empty(), &self.topics_pattern) {
            (true, None) => None,
            (false, None) => Some(Input::Topics(self.topics.clone())),
            (true, Some(p)) => Some(Input::Pattern(p.clone())),
            (false, Some(_)) => {
                return Err(ConfigError::Other(format!(
                    "connector {}: topics and topics_pattern are mutually exclusive",
                    self.name
                )));
            }
        };
        let e = &self.errors;
        let tolerance = match e.tolerance.as_deref().unwrap_or("none") {
            "none" => ErrorTolerance::None,
            "all" => ErrorTolerance::All,
            other => {
                return Err(ConfigError::invalid(
                    "errors.tolerance",
                    other,
                    "must be one of none, all",
                ));
            }
        };
        let retry_timeout = match e.retry_timeout.as_deref() {
            None => Some(Duration::ZERO),
            Some("forever") => None,
            Some(d) => Some(duration("errors.retry_timeout", d)?),
        };
        let config = ConnectorConfig {
            name: self.name.clone(),
            class: self.class.clone(),
            tasks_max: self.tasks_max.unwrap_or(1).max(1),
            input,
            converters: ConnectorConverters {
                key: self.converters.key.overrides()?,
                value: self.converters.value.overrides()?,
                header: self.converters.header.overrides()?,
            },
            transforms: self
                .transforms
                .iter()
                .map(|t| {
                    Ok(TransformSpec {
                        alias: t.alias.clone(),
                        class: t.class.clone(),
                        config: props(&t.config)?,
                        predicate: t
                            .predicate
                            .as_ref()
                            .map(|p| {
                                Ok::<_, ConfigError>(PredicateSpec {
                                    alias: p.alias.clone(),
                                    class: p.class.clone(),
                                    config: props(&p.config)?,
                                })
                            })
                            .transpose()?,
                        negate: t.negate,
                    })
                })
                .collect::<Result<_>>()?,
            errors: ErrorPolicy {
                tolerance,
                retry_timeout,
                retry_delay_max: opt_duration(
                    "errors.retry_delay_max",
                    &e.retry_delay_max,
                    Duration::from_secs(60),
                )?,
                log: e.log,
                log_messages: e.log_messages,
                dead_letter: e.dead_letter.as_ref().map(|d| DeadLetterQueue {
                    topic: d.topic.clone(),
                    replication: d.replication.unwrap_or(-1),
                    context_headers: d.context_headers,
                }),
            },
            client_overrides: self
                .client_overrides
                .iter()
                .map(|(r, p)| Ok((r.clone(), props(p)?)))
                .collect::<Result<_>>()?,
            properties: props(&self.properties)?,
        };
        Ok(config)
    }
}

fn parse(text: &str, origin: &str) -> Result<File> {
    toml::from_str(text).map_err(|e| ConfigError::Other(format!("{origin}: {e}")))
}

fn read(path: &Path) -> Result<File> {
    let text = std::fs::read_to_string(path).map_err(|source| ConfigError::Io {
        path: path.display().to_string(),
        source,
    })?;
    parse(&text, &path.display().to_string())
}

/// A worker and its connectors from TOML text.
pub fn from_str(text: &str, mode: WorkerMode) -> Result<(WorkerConfig, Vec<ConnectorConfig>)> {
    let file = parse(text, "configuration")?;
    let connectors = file
        .connectors
        .iter()
        .map(Connector::config)
        .collect::<Result<_>>()?;
    Ok((file.worker(mode)?, connectors))
}

/// A worker and its connectors from a TOML file.
pub fn load(
    path: impl AsRef<Path>,
    mode: WorkerMode,
) -> Result<(WorkerConfig, Vec<ConnectorConfig>)> {
    let file = read(path.as_ref())?;
    let connectors = file
        .connectors
        .iter()
        .map(Connector::config)
        .collect::<Result<_>>()?;
    Ok((file.worker(mode)?, connectors))
}

/// The connectors of a TOML file.
pub fn load_connectors(path: impl AsRef<Path>) -> Result<Vec<ConnectorConfig>> {
    read(path.as_ref())?
        .connectors
        .iter()
        .map(Connector::config)
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::connect;

    #[test]
    fn reads_a_worker_and_its_connectors() {
        let (worker, connectors) = from_str(
            r#"
            [backbone]
            kind = "Kafka"
            settings = { "bootstrap.servers" = "kafka:9092", "security.protocol" = "SSL" }
            producer = { "linger.ms" = 5 }

            [state]
            kind = "SQLite"
            settings = { url = "sqlite:///var/lib/franzoxide/state.db" }

            [group]
            id = "workers"
            session_timeout = "20s"

            [storage.offsets]
            partitions = 10

            [converters.value]
            class = "org.apache.kafka.connect.storage.StringConverter"

            [[connectors]]
            name = "orders"
            class = "io.confluent.connect.s3.S3SinkConnector"
            tasks_max = 2
            topics = ["orders", "refunds"]
            properties = { "s3.bucket.name" = "b", "flush.size" = 1000 }
            client_overrides.consumer = { "max.poll.records" = 50 }

            [[connectors.transforms]]
            alias = "route"
            class = "org.apache.kafka.connect.transforms.RegexRouter"
            config = { regex = "(.*)", replacement = "$1-copy" }
            predicate = { alias = "isOrders", class = "org.apache.kafka.connect.transforms.predicates.TopicNameMatches", config = { pattern = "orders" } }

            [connectors.errors]
            tolerance = "all"
            retry_timeout = "forever"
            dead_letter = { topic = "orders-dlq", context_headers = true }
            "#,
            WorkerMode::Distributed,
        )
        .unwrap();
        assert_eq!(worker.backbone.kind, "kafka");
        assert_eq!(worker.state_kind(), "sqlite");
        assert_eq!(
            worker.state.settings.get("url"),
            Some("sqlite:///var/lib/franzoxide/state.db")
        );
        assert_eq!(worker.client_config("producer").get("linger.ms"), Some("5"));
        assert_eq!(
            worker.client_config("producer").get("bootstrap.servers"),
            Some("kafka:9092")
        );
        assert_eq!(worker.group.id, "workers");
        assert_eq!(worker.group.session_timeout, Duration::from_secs(20));
        assert_eq!(worker.storage.offsets.partitions, 10);
        assert_eq!(worker.storage.configs.name, "franzoxide-configs");
        assert_eq!(
            worker.converters.value.class,
            "org.apache.kafka.connect.storage.StringConverter"
        );

        let c = &connectors[0];
        assert_eq!(c.topics(), ["orders", "refunds"]);
        assert_eq!(c.errors.retry_timeout, None);
        assert_eq!(c.properties.get("flush.size"), Some("1000"));
        c.validate_sink().unwrap();

        // The same connector in the Kafka Connect form, and back.
        let flat = connect::connector_properties(c);
        assert_eq!(flat.get("topics"), Some("orders,refunds"));
        assert_eq!(flat.get("transforms.route.predicate"), Some("isOrders"));
        assert_eq!(flat.get("errors.retry.timeout"), Some("-1"));
        assert_eq!(flat.get("consumer.override.max.poll.records"), Some("50"));
        let back = connect::connector_config(flat).unwrap();
        assert_eq!(back.transforms, c.transforms);
        assert_eq!(back.errors, c.errors);
        assert_eq!(back.client_overrides, c.client_overrides);
    }

    #[test]
    fn rejects_unknown_keys() {
        assert!(from_str("[group]\nidd = \"x\"\n", WorkerMode::Distributed).is_err());
    }
}
