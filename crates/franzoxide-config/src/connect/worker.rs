//! The worker configuration of Kafka Connect
//! (`connect-distributed.properties`, `connect-standalone.properties`,
//! `CONNECT_*` variables of the Confluent images), read into the model.

use std::collections::BTreeMap;
use std::path::Path;

use crate::model::*;
use crate::providers::ConfigProviders;
use crate::{ConfigError, ConfigMap, Result, properties};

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

/// Loads a `.properties` file, applies `CONNECT_*` environment overrides
/// and resolves config providers.
pub fn load_worker(path: impl AsRef<Path>, mode: WorkerMode) -> Result<WorkerConfig> {
    let path = path.as_ref();
    let text = std::fs::read_to_string(path).map_err(|source| ConfigError::Io {
        path: path.display().to_string(),
        source,
    })?;
    let mut map = ConfigMap(properties::parse(&text));
    apply_env_overrides(&mut map, std::env::vars());
    worker_config(map, mode)
}

/// The model of a Kafka Connect worker configuration, config providers
/// (`${file:...}`...) resolved.
pub fn worker_config(map: ConfigMap, mode: WorkerMode) -> Result<WorkerConfig> {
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
    let converter = |which: &str, default: &str| ComponentSpec {
        class: m
            .get_string_or(&format!("{which}.converter"), default)
            .to_owned(),
        config: m.with_prefix(&format!("{which}.converter.")),
    };
    let log = |name: String, partitions: i32, replication: i16| LogSettings {
        name,
        partitions,
        replication,
    };
    Ok(WorkerConfig {
        mode,
        backbone: backbone_settings(m),
        state: StateSettings {
            kind: m
                .get("franzoxide.state")
                .map(|k| k.trim().to_ascii_lowercase())
                .filter(|k| !k.is_empty()),
            settings: m.with_prefix("franzoxide.state."),
        },
        group: GroupSettings {
            id: group_id,
            client_id: m.get_non_blank("client.id").map(Into::into),
            session_timeout: m.get_duration_ms("session.timeout.ms", 10_000)?,
            heartbeat_interval: m.get_duration_ms("heartbeat.interval.ms", 3_000)?,
            rebalance_timeout: m.get_duration_ms("rebalance.timeout.ms", 60_000)?,
        },
        storage: StorageSettings {
            configs: log(config_topic, 1, rf("config.storage.replication.factor")?),
            offsets: log(
                offset_topic,
                m.get_i32("offset.storage.partitions", 25)?,
                rf("offset.storage.replication.factor")?,
            ),
            status: log(
                status_topic,
                m.get_i32("status.storage.partitions", 5)?,
                rf("status.storage.replication.factor")?,
            ),
        },
        rest: RestSettings {
            listeners,
            advertised_host: m.get_non_blank("rest.advertised.host.name").map(Into::into),
            advertised_port: m
                .get_non_blank("rest.advertised.port")
                .map(|p| {
                    p.parse()
                        .map_err(|_| ConfigError::invalid("rest.advertised.port", p, "not a port"))
                })
                .transpose()?,
            advertised_scheme: m.get_non_blank("rest.advertised.listener").map(Into::into),
        },
        admin_grpc_listener: m
            .get_non_blank("franzoxide.admin.grpc.listener")
            .map(Into::into),
        worker_id: m.get_non_blank("franzoxide.worker.id").map(Into::into),
        converters: ConverterDefaults {
            key: converter("key", JSON_CONVERTER),
            value: converter("value", JSON_CONVERTER),
            header: converter("header", SIMPLE_HEADER_CONVERTER),
        },
        offset_flush_interval: m.get_duration_ms("offset.flush.interval.ms", 60_000)?,
        offset_flush_timeout: m.get_duration_ms("offset.flush.timeout.ms", 5_000)?,
        task_shutdown_graceful_timeout: m
            .get_duration_ms("task.shutdown.graceful.timeout.ms", 5_000)?,
        exactly_once_source: eos,
        client_override_policy: m
            .get_string_or("connector.client.config.override.policy", "All")
            .into(),
        plugins: PluginSettings {
            path: m.get_list("plugin.path"),
            jvm: JvmSettings {
                enabled: m.get_bool("franzoxide.jvm.enabled", true)?,
                command: m.get_non_blank("franzoxide.jvm.command").map(Into::into),
                home: m.get_non_blank("franzoxide.jvm.home").map(Into::into),
                options: m
                    .get("franzoxide.jvm.options")
                    .map(|s| s.split_whitespace().map(Into::into).collect())
                    .unwrap_or_default(),
            },
            grpc: m.get_list("franzoxide.plugins.grpc"),
        },
    })
}

const JSON_CONVERTER: &str = "org.apache.kafka.connect.json.JsonConverter";
const SIMPLE_HEADER_CONVERTER: &str = "org.apache.kafka.connect.storage.SimpleHeaderConverter";

/// The backbone (`franzoxide.backbone`, Kafka by default) and its clients:
/// the settings the Java worker forwards to every client, then the
/// `admin.`, `producer.` and `consumer.` ones.
fn backbone_settings(m: &ConfigMap) -> BackboneSettings {
    let mut common = ConfigMap::new();
    for (k, v) in m.iter() {
        if CLIENT_KEYS.contains(&k.as_str()) || CLIENT_PREFIXES.iter().any(|p| k.starts_with(p)) {
            common.insert(k.clone(), v.clone());
        }
    }
    common.insert(
        "bootstrap.servers",
        m.get_string_or("bootstrap.servers", "localhost:9092"),
    );
    let roles: BTreeMap<String, ConfigMap> = ["admin", "producer", "consumer"]
        .into_iter()
        .map(|r| (r.to_owned(), m.with_prefix(&format!("{r}."))))
        .collect();
    BackboneSettings {
        kind: m
            .get_string_or("franzoxide.backbone", "kafka")
            .trim()
            .to_ascii_lowercase(),
        common,
        roles,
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
        let w = worker_config(distributed(), WorkerMode::Distributed).unwrap();
        assert_eq!(w.group.id, "connect-cluster");
        assert_eq!(w.storage.configs.replication, 1);
        assert_eq!(w.storage.offsets.replication, 3);
        assert_eq!(w.storage.offsets.partitions, 25);
        assert_eq!(w.backbone.kind, "kafka");
        assert_eq!(w.state_kind(), "kafka");
        assert!(w.state_on_backbone());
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
    fn state_store_apart_from_the_backbone() {
        let mut m = distributed();
        m.insert("franzoxide.state", "Postgres");
        m.insert("franzoxide.state.url", "postgres://db/franzoxide");
        let w = worker_config(m, WorkerMode::Distributed).unwrap();
        assert_eq!(w.state_kind(), "postgres");
        assert!(!w.state_on_backbone());
        assert_eq!(
            w.state.settings.get("url"),
            Some("postgres://db/franzoxide")
        );
    }

    #[test]
    fn distributed_requires_internal_topics() {
        let mut m = distributed();
        m.remove("status.storage.topic");
        assert!(worker_config(m, WorkerMode::Distributed).is_err());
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
