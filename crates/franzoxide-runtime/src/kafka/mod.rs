//! Kafka clients (librdkafka through `rdkafka`) configured from Java-style
//! worker and connector properties.

mod log;

pub use log::{KafkaLog, ensure_topic};

use franzoxide_config::ConfigMap;
use rdkafka::ClientConfig;

/// Java client keys with the same name and meaning in librdkafka.
const SAME: &[&str] = &[
    "bootstrap.servers",
    "client.id",
    "security.protocol",
    "sasl.username",
    "sasl.password",
    "sasl.kerberos.service.name",
    "acks",
    "compression.type",
    "linger.ms",
    "batch.size",
    "enable.idempotence",
    "transactional.id",
    "transaction.timeout.ms",
    "request.timeout.ms",
    "retry.backoff.ms",
    "max.in.flight.requests.per.connection",
    "message.max.bytes",
    "group.id",
    "group.instance.id",
    "session.timeout.ms",
    "heartbeat.interval.ms",
    "max.poll.interval.ms",
    "auto.offset.reset",
    "enable.auto.commit",
    "isolation.level",
    "fetch.min.bytes",
    "fetch.max.bytes",
    "max.partition.fetch.bytes",
    "partition.assignment.strategy",
    "client.rack",
    "metadata.max.age.ms",
    "reconnect.backoff.ms",
    "reconnect.backoff.max.ms",
    "socket.connection.setup.timeout.ms",
    "ssl.endpoint.identification.algorithm",
    "ssl.key.password",
];

/// Prefix for raw librdkafka properties, passed through unchanged.
pub const LIBRDKAFKA_PREFIX: &str = "franzoxide.librdkafka.";

/// Extracts `username`/`password` from a PLAIN or SCRAM `sasl.jaas.config`.
fn jaas_credentials(jaas: &str) -> (Option<String>, Option<String>) {
    let field = |name: &str| {
        let start = jaas.find(&format!("{name}="))? + name.len() + 1;
        let rest = &jaas[start..];
        let rest = rest.trim_start();
        if let Some(q) = rest.strip_prefix('"') {
            q.split('"').next().map(String::from)
        } else {
            rest.split([' ', ';']).next().map(String::from)
        }
    };
    (field("username"), field("password"))
}

/// Translates Java client properties into a librdkafka configuration.
/// Keys without a librdkafka equivalent are dropped (and logged).
pub fn client_config(java: &ConfigMap) -> ClientConfig {
    let mut cfg = ClientConfig::new();
    for (k, v) in java.iter() {
        let k = k.as_str();
        if let Some(raw) = k.strip_prefix(LIBRDKAFKA_PREFIX) {
            cfg.set(raw, v);
        } else if SAME.contains(&k) {
            cfg.set(k, v);
        } else {
            match k {
                "sasl.mechanism" => {
                    cfg.set("sasl.mechanisms", v);
                }
                "sasl.jaas.config" => {
                    let (user, pass) = jaas_credentials(v);
                    if let Some(u) = user {
                        cfg.set("sasl.username", u);
                    }
                    if let Some(p) = pass {
                        cfg.set("sasl.password", p);
                    }
                }
                "ssl.truststore.location" if v.ends_with(".pem") || v.ends_with(".crt") => {
                    cfg.set("ssl.ca.location", v);
                }
                "ssl.keystore.location" if v.ends_with(".pem") => {
                    cfg.set("ssl.certificate.location", v);
                }
                "ssl.key.location" => {
                    cfg.set("ssl.key.location", v);
                }
                "max.poll.records" | "key.serializer" | "value.serializer" | "key.deserializer"
                | "value.deserializer" => {}
                _ => tracing::debug!(
                    key = k,
                    "Kafka client property not supported by librdkafka, ignored"
                ),
            }
        }
    }
    if cfg.get("ssl.endpoint.identification.algorithm") == Some("") {
        cfg.set("ssl.endpoint.identification.algorithm", "none");
    }
    cfg
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn translates_java_properties() {
        let java: ConfigMap = [
            ("bootstrap.servers", "b:9092"),
            ("security.protocol", "SASL_SSL"),
            ("sasl.mechanism", "SCRAM-SHA-512"),
            (
                "sasl.jaas.config",
                r#"org.apache.kafka.common.security.scram.ScramLoginModule required username="connect" password="s3cr3t";"#,
            ),
            ("ssl.truststore.location", "/etc/ca.pem"),
            ("max.poll.records", "500"),
            ("franzoxide.librdkafka.statistics.interval.ms", "1000"),
        ]
        .into_iter()
        .collect();
        let c = client_config(&java);
        assert_eq!(c.get("sasl.mechanisms"), Some("SCRAM-SHA-512"));
        assert_eq!(c.get("sasl.username"), Some("connect"));
        assert_eq!(c.get("sasl.password"), Some("s3cr3t"));
        assert_eq!(c.get("ssl.ca.location"), Some("/etc/ca.pem"));
        assert_eq!(c.get("statistics.interval.ms"), Some("1000"));
        assert_eq!(c.get("max.poll.records"), None);
    }
}
