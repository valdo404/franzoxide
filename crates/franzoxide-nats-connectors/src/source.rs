//! JetStream source: reads a stream with an ordered consumer and writes its
//! messages to Kafka.
//!
//! The position lives in the Connect offsets (`{"stream": <name>}` →
//! `{"sequence": <stream sequence>}`), not in a durable consumer: a
//! restarted task resumes after the last sequence written to Kafka, and
//! with exactly once source support the offsets are committed in the same
//! transaction as the records.

use std::time::Duration;

use async_nats::jetstream;
use async_nats::jetstream::consumer::DeliverPolicy;
use async_nats::jetstream::consumer::pull::{Ordered, OrderedConfig};
use async_trait::async_trait;
use franzoxide_config::ConfigMap;
use franzoxide_connect_data::{ConnectRecord, Schema, Value};
use franzoxide_plugin_sdk::*;
use futures::StreamExt;

use crate::connection::{ConnectionConfig, config_err, nats_err};

pub const CLASS: &str = "io.franzoxide.connect.nats.JetStreamSourceConnector";

pub const STREAM: &str = "nats.stream";
pub const SUBJECTS: &str = "nats.subjects";
pub const TOPIC: &str = "kafka.topic";
pub const DELIVER_POLICY: &str = "nats.deliver.policy";
pub const VALUE_FORMAT: &str = "value.format";
pub const BATCH_SIZE: &str = "nats.batch.size";
pub const POLL_TIMEOUT: &str = "nats.poll.timeout.ms";

pub const PARTITION_FIELD: &str = "stream";
pub const OFFSET_FIELD: &str = "sequence";

/// Type of the record values.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ValueFormat {
    /// `bytes` schema (use the ByteArrayConverter to keep the payload as is).
    Bytes,
    /// UTF-8 `string` schema.
    String,
}

#[derive(Debug, Clone)]
pub struct SourceConfig {
    pub connection: ConnectionConfig,
    pub stream: String,
    pub subjects: Vec<String>,
    /// Kafka topic; `${subject}` and `${stream}` are replaced.
    pub topic: String,
    pub deliver_policy: DeliverPolicy,
    pub value_format: ValueFormat,
    pub batch_size: usize,
    pub poll_timeout: Duration,
}

impl SourceConfig {
    pub fn parse(config: &ConfigMap) -> ConnectResult<Self> {
        let stream = config
            .get_non_blank(STREAM)
            .ok_or_else(|| config_err(format!("{STREAM} is required")))?
            .to_owned();
        let topic = config
            .get_non_blank(TOPIC)
            .ok_or_else(|| config_err(format!("{TOPIC} is required")))?
            .to_owned();
        let deliver_policy = match config
            .get_string_or(DELIVER_POLICY, "all")
            .to_ascii_lowercase()
            .as_str()
        {
            "all" => DeliverPolicy::All,
            "new" => DeliverPolicy::New,
            "last" => DeliverPolicy::Last,
            "last_per_subject" => DeliverPolicy::LastPerSubject,
            other => {
                return Err(config_err(format!(
                    "invalid {DELIVER_POLICY} {other} (all, new, last, last_per_subject)"
                )));
            }
        };
        let value_format = match config
            .get_string_or(VALUE_FORMAT, "bytes")
            .to_ascii_lowercase()
            .as_str()
        {
            "bytes" => ValueFormat::Bytes,
            "string" => ValueFormat::String,
            other => return Err(config_err(format!("invalid {VALUE_FORMAT} {other}"))),
        };
        Ok(SourceConfig {
            connection: ConnectionConfig::parse(config)?,
            stream,
            subjects: config.get_list(SUBJECTS),
            topic,
            deliver_policy,
            value_format,
            batch_size: config.get_i64(BATCH_SIZE, 500).map_err(config_err)?.max(1) as usize,
            poll_timeout: Duration::from_millis(
                config
                    .get_i64(POLL_TIMEOUT, 1000)
                    .map_err(config_err)?
                    .max(1) as u64,
            ),
        })
    }

    pub fn topic_for(&self, subject: &str) -> String {
        self.topic
            .replace("${subject}", subject)
            .replace("${stream}", &self.stream)
    }
}

pub fn descriptor() -> ConnectorDescriptor {
    use ConfigType::*;
    let mut keys = vec![
        ConfigKey::required(STREAM, String, "JetStream stream to read."),
        ConfigKey::required(
            TOPIC,
            String,
            "Kafka topic; ${subject} and ${stream} are replaced.",
        ),
        ConfigKey::optional(SUBJECTS, List, "", "Subjects to read (default: all)."),
        ConfigKey::optional(
            DELIVER_POLICY,
            String,
            "all",
            "Start without offsets: all, new, last or last_per_subject.",
        ),
        ConfigKey::optional(
            VALUE_FORMAT,
            String,
            "bytes",
            "Record values: bytes or string.",
        ),
        ConfigKey::optional(BATCH_SIZE, Int, "500", "Maximum records per poll."),
        ConfigKey::optional(POLL_TIMEOUT, Long, "1000", "Wait for messages per poll."),
    ];
    keys.extend(crate::connection::config_keys());
    ConnectorDescriptor {
        class_name: CLASS.into(),
        aliases: vec!["JetStreamSource".into()],
        connector_type: ConnectorType::Source,
        version: env!("CARGO_PKG_VERSION").into(),
        config_keys: keys,
    }
}

#[derive(Default)]
pub struct JetStreamSourceConnector {
    config: ConfigMap,
}

#[async_trait]
impl Connector for JetStreamSourceConnector {
    async fn start(&mut self, _ctx: ConnectorContext, config: ConfigMap) -> ConnectResult<()> {
        SourceConfig::parse(&config)?;
        self.config = config;
        Ok(())
    }

    /// One task: the stream sequence is a single position.
    async fn task_configs(&mut self, _max_tasks: u32) -> ConnectResult<Vec<ConfigMap>> {
        Ok(vec![self.config.clone()])
    }

    async fn stop(&mut self) -> ConnectResult<()> {
        Ok(())
    }
}

#[derive(Default)]
pub struct JetStreamSourceTask {
    config: Option<SourceConfig>,
    messages: Option<Ordered>,
}

impl JetStreamSourceTask {
    fn record(&self, message: &jetstream::Message) -> ConnectResult<ConnectRecord> {
        let config = self.config.as_ref().expect("started");
        let info = message
            .info()
            .map_err(|e| ConnectError::new(format!("invalid JetStream message: {e}")))?;
        let subject = message.subject.as_str();
        let (schema, value) = match config.value_format {
            ValueFormat::Bytes => (Schema::bytes(), Value::Bytes(message.payload.to_vec())),
            ValueFormat::String => (
                Schema::string(),
                Value::String(String::from_utf8_lossy(&message.payload).into_owned()),
            ),
        };
        let mut record = ConnectRecord::new(config.topic_for(subject), value);
        record.value_schema = Some(schema);
        record.key = Value::String(subject.to_owned());
        record.key_schema = Some(Schema::string());
        record.timestamp = Some((info.published.unix_timestamp_nanos() / 1_000_000) as i64);
        if let Some(headers) = &message.headers {
            for (name, values) in headers.iter() {
                for v in values {
                    record.headers.add(
                        name.to_string(),
                        Some(Schema::string()),
                        Value::String(v.to_string()),
                    );
                }
            }
        }
        record.source_partition = Some(Value::string_map([(
            PARTITION_FIELD,
            Value::String(config.stream.clone()),
        )]));
        record.source_offset = Some(Value::string_map([(
            OFFSET_FIELD,
            Value::Int64(info.stream_sequence as i64),
        )]));
        Ok(record)
    }
}

#[async_trait]
impl SourceTask for JetStreamSourceTask {
    async fn start(&mut self, ctx: SourceTaskContext, config: ConfigMap) -> ConnectResult<()> {
        let config = SourceConfig::parse(&config)?;
        let partition =
            Value::string_map([(PARTITION_FIELD, Value::String(config.stream.clone()))]);
        let deliver_policy = match ctx
            .offset(&partition)
            .and_then(|o| o.map_get(OFFSET_FIELD).and_then(Value::as_i64))
        {
            Some(seq) => DeliverPolicy::ByStartSequence {
                start_sequence: seq as u64 + 1,
            },
            None => config.deliver_policy,
        };
        let client = config
            .connection
            .connect("franzoxide-jetstream-source")
            .await?;
        let js = jetstream::new(client);
        let stream = js
            .get_stream(&config.stream)
            .await
            .map_err(|e| nats_err(&format!("cannot open stream {}", config.stream), e))?;
        let consumer = stream
            .create_consumer(OrderedConfig {
                filter_subjects: config.subjects.clone(),
                deliver_policy,
                ..Default::default()
            })
            .await
            .map_err(|e| nats_err("cannot create the consumer", e))?;
        let messages = consumer
            .messages()
            .await
            .map_err(|e| nats_err("cannot read the stream", e))?;
        tracing::info!(stream = %config.stream, ?deliver_policy, "JetStream source task started");
        self.messages = Some(messages);
        self.config = Some(config);
        Ok(())
    }

    async fn poll(&mut self, max_records: u32) -> ConnectResult<Vec<ConnectRecord>> {
        let config = self
            .config
            .as_ref()
            .ok_or_else(|| ConnectError::new("task not started"))?;
        let limit = config.batch_size.min(max_records.max(1) as usize);
        let mut wait = config.poll_timeout;
        let mut batch = Vec::new();
        while batch.len() < limit {
            let messages = self.messages.as_mut().expect("started");
            match tokio::time::timeout(wait, messages.next()).await {
                Err(_) => break,
                Ok(None) => return Err(ConnectError::retriable("the JetStream consumer ended")),
                Ok(Some(Err(e))) => return Err(nats_err("cannot read the stream", e)),
                Ok(Some(Ok(message))) => batch.push(message),
            }
            // Take what is already there, without waiting again.
            wait = Duration::from_millis(1);
        }
        batch.iter().map(|m| self.record(m)).collect()
    }

    async fn stop(&mut self) -> ConnectResult<()> {
        self.messages = None;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_the_source_settings() {
        let mut m = ConfigMap::new();
        m.insert(STREAM, "ORDERS");
        m.insert(TOPIC, "nats.${stream}.${subject}");
        m.insert(SUBJECTS, "orders.eu.>,orders.us.>");
        m.insert(DELIVER_POLICY, "new");
        let c = SourceConfig::parse(&m).unwrap();
        assert_eq!(c.topic_for("orders.eu.1"), "nats.ORDERS.orders.eu.1");
        assert_eq!(c.subjects.len(), 2);
        assert_eq!(c.deliver_policy, DeliverPolicy::New);
        assert_eq!(c.connection.urls, ["nats://localhost:4222"]);
        m.insert(VALUE_FORMAT, "avro");
        assert!(SourceConfig::parse(&m).is_err());
    }
}
