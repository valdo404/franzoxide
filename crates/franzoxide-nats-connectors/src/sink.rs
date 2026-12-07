//! JetStream sink: publishes records to NATS subjects.
//!
//! With JetStream (the default), every message carries the id
//! `<topic>-<partition>-<offset>` (`Nats-Msg-Id`): records consumed again
//! after a failure are dropped by the stream's duplicate window. `put`
//! returns once every publication is acknowledged, so the offsets the
//! runtime commits are those of stored messages.

use async_nats::HeaderMap;
use async_nats::jetstream;
use async_nats::jetstream::context::PublishAckFuture;
use async_nats::jetstream::message::PublishMessage;
use async_trait::async_trait;
use bytes::Bytes;
use franzoxide_config::ConfigMap;
use franzoxide_connect_data::{ConnectRecord, Value};
use franzoxide_plugin_sdk::*;

use crate::connection::{ConnectionConfig, config_err, nats_err};

pub const CLASS: &str = "io.franzoxide.connect.nats.JetStreamSinkConnector";

pub const SUBJECT: &str = "nats.subject";
pub const JETSTREAM: &str = "nats.jetstream.enabled";

pub const MSG_ID: &str = "Nats-Msg-Id";

#[derive(Debug, Clone)]
pub struct SinkConfig {
    pub connection: ConnectionConfig,
    /// Subject; `${topic}`, `${partition}` and `${key}` are replaced.
    pub subject: String,
    pub jetstream: bool,
}

impl SinkConfig {
    pub fn parse(config: &ConfigMap) -> ConnectResult<Self> {
        Ok(SinkConfig {
            connection: ConnectionConfig::parse(config)?,
            subject: config.get_string_or(SUBJECT, "${topic}").to_owned(),
            jetstream: config.get_bool(JETSTREAM, true).map_err(config_err)?,
        })
    }

    pub fn subject_for(&self, record: &ConnectRecord) -> String {
        let mut subject = self.subject.replace("${topic}", &record.topic).replace(
            "${partition}",
            &record.kafka_partition.unwrap_or_default().to_string(),
        );
        if subject.contains("${key}") {
            let key = match &record.key {
                Value::Null => "_".to_owned(),
                Value::String(s) => s.clone(),
                Value::Bytes(b) => String::from_utf8_lossy(b).into_owned(),
                other => franzoxide_connect_data::json::value_to_json(other).to_string(),
            };
            subject = subject.replace("${key}", &key);
        }
        subject
    }
}

/// The payload of a value: bytes as is, strings in UTF-8, anything else in
/// JSON.
pub fn payload(value: &Value) -> Bytes {
    match value {
        Value::Bytes(b) => Bytes::copy_from_slice(b),
        Value::String(s) => Bytes::copy_from_slice(s.as_bytes()),
        other => Bytes::from(franzoxide_connect_data::json::value_to_json(other).to_string()),
    }
}

fn headers(record: &ConnectRecord) -> HeaderMap {
    let mut headers = HeaderMap::new();
    for h in record.headers.iter() {
        let value = match &h.value {
            Value::String(s) => s.clone(),
            Value::Bytes(b) => String::from_utf8_lossy(b).into_owned(),
            other => franzoxide_connect_data::json::value_to_json(other).to_string(),
        };
        headers.append(h.key.as_str(), value.as_str());
    }
    headers
}

pub fn message_id(record: &ConnectRecord) -> String {
    format!(
        "{}-{}-{}",
        record.topic,
        record.kafka_partition.unwrap_or_default(),
        record.kafka_offset
    )
}

pub fn descriptor() -> ConnectorDescriptor {
    use ConfigType::*;
    let mut keys = vec![
        ConfigKey::optional(
            SUBJECT,
            String,
            "${topic}",
            "Subject; ${topic}, ${partition} and ${key} are replaced.",
        ),
        ConfigKey::optional(
            JETSTREAM,
            Boolean,
            "true",
            "Publish to JetStream (acknowledged, deduplicated) or core NATS.",
        ),
    ];
    keys.extend(crate::connection::config_keys());
    ConnectorDescriptor {
        class_name: CLASS.into(),
        aliases: vec!["JetStreamSink".into()],
        connector_type: ConnectorType::Sink,
        version: env!("CARGO_PKG_VERSION").into(),
        config_keys: keys,
    }
}

#[derive(Default)]
pub struct JetStreamSinkConnector {
    config: ConfigMap,
}

#[async_trait]
impl Connector for JetStreamSinkConnector {
    async fn start(&mut self, _ctx: ConnectorContext, config: ConfigMap) -> ConnectResult<()> {
        SinkConfig::parse(&config)?;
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
pub struct JetStreamSinkTask {
    config: Option<SinkConfig>,
    client: Option<async_nats::Client>,
    jetstream: Option<jetstream::Context>,
}

#[async_trait]
impl SinkTask for JetStreamSinkTask {
    async fn start(&mut self, _context: SinkTaskContext, config: ConfigMap) -> ConnectResult<()> {
        let config = SinkConfig::parse(&config)?;
        let client = config
            .connection
            .connect("franzoxide-jetstream-sink")
            .await?;
        self.jetstream = config.jetstream.then(|| jetstream::new(client.clone()));
        tracing::info!(subject = %config.subject, jetstream = config.jetstream, "NATS sink task started");
        self.client = Some(client);
        self.config = Some(config);
        Ok(())
    }

    async fn put(&mut self, records: Vec<ConnectRecord>) -> ConnectResult<()> {
        let (Some(config), Some(client)) = (&self.config, &self.client) else {
            return Err(ConnectError::new("task not started"));
        };
        let mut acks: Vec<PublishAckFuture> = Vec::new();
        for record in &records {
            if record.value.is_null() {
                continue;
            }
            let subject = config.subject_for(record);
            let payload = payload(&record.value);
            let headers = headers(record);
            match &self.jetstream {
                Some(js) => {
                    let message = PublishMessage::build()
                        .payload(payload)
                        .headers(headers)
                        .message_id(message_id(record));
                    acks.push(
                        js.send_publish(subject, message)
                            .await
                            .map_err(|e| nats_err("cannot publish", e))?,
                    );
                }
                None => client
                    .publish_with_headers(subject, headers, payload)
                    .await
                    .map_err(|e| nats_err("cannot publish", e))?,
            }
        }
        // Acknowledgements are awaited together: publications are pipelined.
        for result in futures::future::join_all(acks.into_iter().map(|a| a.into_future())).await {
            result.map_err(|e| nats_err("publication not acknowledged", e))?;
        }
        if self.jetstream.is_none() {
            client
                .flush()
                .await
                .map_err(|e| nats_err("cannot flush", e))?;
        }
        Ok(())
    }

    async fn stop(&mut self) -> ConnectResult<()> {
        self.jetstream = None;
        self.client = None;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use franzoxide_connect_data::{Schema, SchemaBuilder, Struct};

    #[test]
    fn builds_subjects_payloads_and_ids() {
        let mut m = ConfigMap::new();
        m.insert(SUBJECT, "kafka.${topic}.${key}");
        let c = SinkConfig::parse(&m).unwrap();
        let schema = SchemaBuilder::struct_()
            .field("id", Schema::int64())
            .build();
        let mut s = Struct::new(schema.clone());
        s.put("id", 7_i64).unwrap();
        let mut r = ConnectRecord::new("orders", Value::Struct(s));
        r.key = Value::String("eu".into());
        r.kafka_partition = Some(2);
        r.kafka_offset = 41;
        assert_eq!(c.subject_for(&r), "kafka.orders.eu");
        assert_eq!(payload(&r.value), Bytes::from_static(br#"{"id":7}"#));
        assert_eq!(
            payload(&Value::String("hi".into())),
            Bytes::from_static(b"hi")
        );
        assert_eq!(message_id(&r), "orders-2-41");
    }
}
