use std::path::Path;
use std::time::Duration;

use crate::providers::ConfigProviders;
use crate::{ConfigError, ConfigMap, Result, properties};

/// Standalone (`connect-standalone`) or distributed (`connect-distributed`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkerMode {
    Standalone,
    Distributed,
}

/// `exactly.once.source.support` (KIP-618).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExactlyOnceSourceSupport {
    Disabled,
    Preparing,
    Enabled,
}

/// Kafka client settings that the Java worker forwards from its top-level
/// configuration to every client it creates.
const CLIENT_KEYS: &[&str] = &[
    "bootstrap.servers",
    "security.protocol",
    "client.dns.lookup",
    "request.timeout.ms",
    "metadata.max.age.ms",
    "retry.backoff.ms",
    "retry.backoff.max.ms",
    "reconnect.backoff.ms",
    "reconnect.backoff.max.ms",
    "connections.max.idle.ms",
    "socket.connection.setup.timeout.ms",
    "socket.connection.setup.timeout.max.ms",
];
const CLIENT_PREFIXES: &[&str] = &["sasl.", "ssl."];

/// Worker configuration, with the key names and defaults of Kafka Connect.
#[derive(Debug, Clone)]
pub struct WorkerConfig {
    /// All (resolved) properties, including unknown ones.
    pub raw: ConfigMap,
    pub mode: WorkerMode,
    /// `franzoxide.backbone`: the message system the worker runs on (`kafka`,
    /// the default, or `memory` for a single process without a broker).
    pub backbone: String,
    pub bootstrap_servers: String,
    pub client_id: Option<String>,
    pub group_id: String,
    pub config_storage_topic: String,
    pub offset_storage_topic: String,
    pub status_storage_topic: String,
    pub config_storage_replication_factor: i16,
    pub offset_storage_replication_factor: i16,
    pub status_storage_replication_factor: i16,
    pub offset_storage_partitions: i32,
    pub status_storage_partitions: i32,
    pub offset_storage_file_filename: Option<String>,
    pub key_converter: String,
    pub value_converter: String,
    pub header_converter: String,
    pub listeners: Vec<String>,
    pub rest_advertised_host_name: Option<String>,
    pub rest_advertised_port: Option<u16>,
    pub rest_advertised_listener: Option<String>,
    pub plugin_path: Vec<String>,
    pub offset_flush_interval: Duration,
    pub offset_flush_timeout: Duration,
    pub task_shutdown_graceful_timeout: Duration,
    pub session_timeout: Duration,
    pub heartbeat_interval: Duration,
    pub rebalance_timeout: Duration,
    pub scheduled_rebalance_max_delay: Duration,
    pub worker_sync_timeout: Duration,
    pub exactly_once_source_support: ExactlyOnceSourceSupport,
    pub connector_client_config_override_policy: String,
    /// `franzoxide.admin.grpc.listener`: address of the gRPC admin API.
    pub admin_grpc_listener: Option<String>,
    /// `franzoxide.worker.id`: overrides the advertised worker id.
    pub worker_id_override: Option<String>,
    /// `franzoxide.jvm.enabled`: run the connectors of the `plugin.path` JARs
    /// in a `franzoxide-jvm` process (default `true`).
    pub jvm_enabled: bool,
    /// `franzoxide.jvm.command`: the `franzoxide-jvm` binary (default: next
    /// to `franzoxide`, else on the `PATH`).
    pub jvm_command: Option<String>,
    /// `franzoxide.jvm.home`: directory of the bridge jar and its libraries.
    pub jvm_home: Option<String>,
    /// `franzoxide.jvm.options`: extra JVM options (space separated).
    pub jvm_options: Vec<String>,
    /// `franzoxide.plugins.grpc`: external gRPC plugins (`unix:/path`,
    /// `http://host:port` or `exec:/path/to/binary`), comma separated.
    pub grpc_plugins: Vec<String>,
    pub providers: ConfigProviders,
}

impl WorkerConfig {
    /// Loads a `.properties` file, applies `CONNECT_*` environment overrides
    /// and resolves config providers.
    pub fn load(path: impl AsRef<Path>, mode: WorkerMode) -> Result<Self> {
        let path = path.as_ref();
        let text = std::fs::read_to_string(path).map_err(|source| ConfigError::Io {
            path: path.display().to_string(),
            source,
        })?;
        let mut map = ConfigMap(properties::parse(&text));
        apply_env_overrides(&mut map, std::env::vars());
        Self::from_map(map, mode)
    }

    pub fn from_map(map: ConfigMap, mode: WorkerMode) -> Result<Self> {
        let providers = ConfigProviders::from_worker_config(&map)?;
        let raw = providers.resolve(&map)?;
        let m = &raw;
        let group_id = match mode {
            WorkerMode::Distributed => m.require("group.id")?.to_owned(),
            WorkerMode::Standalone => m.get_string_or("group.id", "connect-standalone").into(),
        };
        let (config_topic, offset_topic, status_topic) = match mode {
            WorkerMode::Distributed => (
                m.require("config.storage.topic")?.to_owned(),
                m.require("offset.storage.topic")?.to_owned(),
                m.require("status.storage.topic")?.to_owned(),
            ),
            WorkerMode::Standalone => (
                m.get_string_or("config.storage.topic", "").to_owned(),
                // Source offsets are kept in Kafka, not in
                // `offset.storage.file.filename`.
                m.get_string_or("offset.storage.topic", "connect-offsets")
                    .to_owned(),
                m.get_string_or("status.storage.topic", "").to_owned(),
            ),
        };
        let eos = match m
            .get_string_or("exactly.once.source.support", "disabled")
            .to_ascii_lowercase()
            .as_str()
        {
            "disabled" => ExactlyOnceSourceSupport::Disabled,
            "preparing" => ExactlyOnceSourceSupport::Preparing,
            "enabled" => ExactlyOnceSourceSupport::Enabled,
            other => {
                return Err(ConfigError::invalid(
                    "exactly.once.source.support",
                    other,
                    "must be one of disabled, preparing, enabled",
                ));
            }
        };
        let rf = |k: &str| -> Result<i16> {
            let default = match mode {
                WorkerMode::Distributed => 3,
                // The broker default: standalone workers often run on one broker.
                WorkerMode::Standalone => -1,
            };
            let v = m.get_i32(k, default)?;
            if v == 0 || v < -1 || v > i16::MAX as i32 {
                return Err(ConfigError::invalid(
                    k,
                    &v.to_string(),
                    "must be -1 or a positive replication factor",
                ));
            }
            Ok(v as i16)
        };
        let mut listeners = m.get_list("listeners");
        if listeners.is_empty() {
            listeners.push("http://:8083".to_owned());
        }
        let plugin_path = m.get_list("plugin.path");
        Ok(WorkerConfig {
            mode,
            bootstrap_servers: m
                .get_string_or("bootstrap.servers", "localhost:9092")
                .into(),
            client_id: m.get_non_blank("client.id").map(Into::into),
            group_id,
            config_storage_topic: config_topic,
            offset_storage_topic: offset_topic,
            status_storage_topic: status_topic,
            config_storage_replication_factor: rf("config.storage.replication.factor")?,
            offset_storage_replication_factor: rf("offset.storage.replication.factor")?,
            status_storage_replication_factor: rf("status.storage.replication.factor")?,
            offset_storage_partitions: m.get_i32("offset.storage.partitions", 25)?,
            status_storage_partitions: m.get_i32("status.storage.partitions", 5)?,
            offset_storage_file_filename: m
                .get_non_blank("offset.storage.file.filename")
                .map(Into::into),
            key_converter: m
                .get_string_or(
                    "key.converter",
                    "org.apache.kafka.connect.json.JsonConverter",
                )
                .into(),
            value_converter: m
                .get_string_or(
                    "value.converter",
                    "org.apache.kafka.connect.json.JsonConverter",
                )
                .into(),
            header_converter: m
                .get_string_or(
                    "header.converter",
                    "org.apache.kafka.connect.storage.SimpleHeaderConverter",
                )
                .into(),
            listeners,
            rest_advertised_host_name: m.get_non_blank("rest.advertised.host.name").map(Into::into),
            rest_advertised_port: m
                .get_non_blank("rest.advertised.port")
                .map(|p| {
                    p.parse()
                        .map_err(|_| ConfigError::invalid("rest.advertised.port", p, "not a port"))
                })
                .transpose()?,
            rest_advertised_listener: m.get_non_blank("rest.advertised.listener").map(Into::into),
            plugin_path,
            offset_flush_interval: m.get_duration_ms("offset.flush.interval.ms", 60_000)?,
            offset_flush_timeout: m.get_duration_ms("offset.flush.timeout.ms", 5_000)?,
            task_shutdown_graceful_timeout: m
                .get_duration_ms("task.shutdown.graceful.timeout.ms", 5_000)?,
            session_timeout: m.get_duration_ms("session.timeout.ms", 10_000)?,
            heartbeat_interval: m.get_duration_ms("heartbeat.interval.ms", 3_000)?,
            rebalance_timeout: m.get_duration_ms("rebalance.timeout.ms", 60_000)?,
            scheduled_rebalance_max_delay: m
                .get_duration_ms("scheduled.rebalance.max.delay.ms", 300_000)?,
            worker_sync_timeout: m.get_duration_ms("worker.sync.timeout.ms", 3_000)?,
            exactly_once_source_support: eos,
            connector_client_config_override_policy: m
                .get_string_or("connector.client.config.override.policy", "All")
                .into(),
            admin_grpc_listener: m
                .get_non_blank("franzoxide.admin.grpc.listener")
                .map(Into::into),
            worker_id_override: m.get_non_blank("franzoxide.worker.id").map(Into::into),
            jvm_enabled: m.get_bool("franzoxide.jvm.enabled", true)?,
            jvm_command: m.get_non_blank("franzoxide.jvm.command").map(Into::into),
            jvm_home: m.get_non_blank("franzoxide.jvm.home").map(Into::into),
            jvm_options: m
                .get("franzoxide.jvm.options")
                .map(|s| s.split_whitespace().map(Into::into).collect())
                .unwrap_or_default(),
            grpc_plugins: m.get_list("franzoxide.plugins.grpc"),
            backbone: m
                .get_string_or("franzoxide.backbone", "kafka")
                .trim()
                .to_ascii_lowercase(),
            providers,
            raw,
        })
    }

    /// Client configuration of the backbone for a client kind (`producer`, `consumer`,
    /// `admin`): forwarded top-level settings plus `<kind>.`-prefixed overrides.
    pub fn client_config(&self, kind: &str) -> ConfigMap {
        let mut out = ConfigMap::new();
        for (k, v) in self.raw.iter() {
            if CLIENT_KEYS.contains(&k.as_str()) || CLIENT_PREFIXES.iter().any(|p| k.starts_with(p))
            {
                out.insert(k.clone(), v.clone());
            }
        }
        out.insert("bootstrap.servers", self.bootstrap_servers.clone());
        out.merged(&self.raw.with_prefix(&format!("{kind}.")))
    }

    /// Host and port advertised to other workers, derived like Kafka Connect.
    pub fn advertised_url(&self) -> String {
        let first = self
            .listeners
            .first()
            .map(String::as_str)
            .unwrap_or("http://:8083");
        let (scheme, rest) = first.split_once("://").unwrap_or(("http", first));
        let (host, port) = rest.rsplit_once(':').unwrap_or((rest, "8083"));
        let scheme = self.rest_advertised_listener.as_deref().unwrap_or(scheme);
        let host = self
            .rest_advertised_host_name
            .clone()
            .or_else(|| (!host.is_empty() && host != "0.0.0.0").then(|| host.to_owned()))
            .or_else(|| std::env::var("HOSTNAME").ok())
            .unwrap_or_else(|| "localhost".into());
        let port = self
            .rest_advertised_port
            .map(|p| p.to_string())
            .unwrap_or_else(|| port.to_owned());
        format!("{scheme}://{host}:{port}/")
    }

    /// Socket address to bind the REST server to.
    pub fn rest_bind_address(&self) -> String {
        let first = self
            .listeners
            .first()
            .map(String::as_str)
            .unwrap_or("http://:8083");
        let rest = first.split_once("://").map_or(first, |(_, r)| r);
        let (host, port) = rest.rsplit_once(':').unwrap_or((rest, "8083"));
        let host = if host.is_empty() { "0.0.0.0" } else { host };
        format!("{host}:{port}")
    }
}

/// Applies `CONNECT_*` environment variables like the Confluent images:
/// `CONNECT_` is stripped, the rest lower-cased, `___` becomes `-`, `__`
/// becomes `_` and `_` becomes `.`. `CONNECT_BOOTSTRAP_SERVERS` overrides
/// `bootstrap.servers`.
pub fn apply_env_overrides(map: &mut ConfigMap, vars: impl IntoIterator<Item = (String, String)>) {
    for (k, v) in vars {
        let Some(rest) = k.strip_prefix("CONNECT_") else {
            continue;
        };
        if rest.is_empty() {
            continue;
        }
        let key = rest
            .to_ascii_lowercase()
            .replace("___", "\u{1}")
            .replace("__", "\u{2}")
            .replace('_', ".")
            .replace('\u{1}', "-")
            .replace('\u{2}', "_");
        map.insert(key, v);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn distributed() -> ConfigMap {
        properties::parse(
            "bootstrap.servers=kafka:9092\n\
             group.id=connect-cluster\n\
             config.storage.topic=connect-configs\n\
             offset.storage.topic=connect-offsets\n\
             status.storage.topic=connect-status\n\
             config.storage.replication.factor=1\n\
             security.protocol=SASL_SSL\n\
             sasl.mechanism=PLAIN\n\
             producer.linger.ms=5\n\
             consumer.max.poll.records=100\n\
             listeners=http://0.0.0.0:8083\n\
             rest.advertised.host.name=worker-1\n",
        )
        .into()
    }

    #[test]
    fn parses_connect_distributed_properties() {
        let w = WorkerConfig::from_map(distributed(), WorkerMode::Distributed).unwrap();
        assert_eq!(w.group_id, "connect-cluster");
        assert_eq!(w.config_storage_replication_factor, 1);
        assert_eq!(w.offset_storage_replication_factor, 3);
        assert_eq!(w.offset_storage_partitions, 25);
        assert_eq!(w.advertised_url(), "http://worker-1:8083/");
        assert_eq!(w.rest_bind_address(), "0.0.0.0:8083");
        let p = w.client_config("producer");
        assert_eq!(p.get("linger.ms"), Some("5"));
        assert_eq!(p.get("sasl.mechanism"), Some("PLAIN"));
        assert_eq!(p.get("max.poll.records"), None);
        assert_eq!(
            w.client_config("consumer").get("max.poll.records"),
            Some("100")
        );
    }

    #[test]
    fn distributed_requires_internal_topics() {
        let mut m = distributed();
        m.remove("status.storage.topic");
        assert!(WorkerConfig::from_map(m, WorkerMode::Distributed).is_err());
    }

    #[test]
    fn env_overrides_follow_confluent_rules() {
        let mut m = ConfigMap::new();
        apply_env_overrides(
            &mut m,
            [
                ("CONNECT_BOOTSTRAP_SERVERS".to_owned(), "b:9092".to_owned()),
                (
                    "CONNECT_CONFIG_STORAGE_REPLICATION_FACTOR".into(),
                    "1".into(),
                ),
                ("CONNECT_SOME__UNDERSCORE___DASH".into(), "x".into()),
                ("OTHER".into(), "y".into()),
            ],
        );
        assert_eq!(m.get("bootstrap.servers"), Some("b:9092"));
        assert_eq!(m.get("config.storage.replication.factor"), Some("1"));
        assert_eq!(m.get("some_underscore-dash"), Some("x"));
        assert_eq!(m.0.len(), 3);
    }
}
