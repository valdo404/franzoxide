//! Connector author API, modelled after `org.apache.kafka.connect`.

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use franzoxide_config::ConfigMap;
use franzoxide_connect_data::{ConnectRecord, TopicPartition, Value};
use tokio::sync::mpsc;

/// Error returned by connectors and tasks (`ConnectException`).
#[derive(Debug, Clone, PartialEq, Default)]
pub struct ConnectError {
    pub message: String,
    /// Java exception class or Rust error kind.
    pub error_class: String,
    pub stack_trace: String,
    /// `RetriableException`: the runtime retries the operation later.
    pub retriable: bool,
    /// Back-off requested through `SinkTaskContext.timeout(ms)`.
    pub retry_after_ms: Option<i64>,
}

impl ConnectError {
    pub fn new(message: impl Into<String>) -> Self {
        ConnectError {
            message: message.into(),
            error_class: "org.apache.kafka.connect.errors.ConnectException".into(),
            ..Default::default()
        }
    }

    pub fn retriable(message: impl Into<String>) -> Self {
        ConnectError {
            message: message.into(),
            error_class: "org.apache.kafka.connect.errors.RetriableException".into(),
            retriable: true,
            ..Default::default()
        }
    }

    pub fn with_class(mut self, class: impl Into<String>) -> Self {
        self.error_class = class.into();
        self
    }
}

impl fmt::Display for ConnectError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for ConnectError {}

macro_rules! into_connect_error {
    ($($t:ty),*) => {$(
        impl From<$t> for ConnectError {
            fn from(e: $t) -> Self { ConnectError::new(e.to_string()) }
        }
    )*};
}
into_connect_error!(
    std::io::Error,
    franzoxide_config::ConfigError,
    franzoxide_connect_data::DataError,
    serde_json::Error
);

pub type ConnectResult<T> = Result<T, ConnectError>;

/// Source or sink.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ConnectorType {
    Source,
    Sink,
}

impl ConnectorType {
    pub fn as_str(self) -> &'static str {
        match self {
            ConnectorType::Source => "source",
            ConnectorType::Sink => "sink",
        }
    }
}

/// `ConfigDef.Type`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConfigType {
    Boolean,
    String,
    Int,
    Short,
    Long,
    Double,
    List,
    Class,
    Password,
}

impl ConfigType {
    pub fn as_str(self) -> &'static str {
        match self {
            ConfigType::Boolean => "BOOLEAN",
            ConfigType::String => "STRING",
            ConfigType::Int => "INT",
            ConfigType::Short => "SHORT",
            ConfigType::Long => "LONG",
            ConfigType::Double => "DOUBLE",
            ConfigType::List => "LIST",
            ConfigType::Class => "CLASS",
            ConfigType::Password => "PASSWORD",
        }
    }

    pub fn parse(s: &str) -> Self {
        match s {
            "BOOLEAN" => ConfigType::Boolean,
            "INT" => ConfigType::Int,
            "SHORT" => ConfigType::Short,
            "LONG" => ConfigType::Long,
            "DOUBLE" => ConfigType::Double,
            "LIST" => ConfigType::List,
            "CLASS" => ConfigType::Class,
            "PASSWORD" => ConfigType::Password,
            _ => ConfigType::String,
        }
    }
}

/// `ConfigDef.ConfigKey`.
#[derive(Debug, Clone, PartialEq)]
pub struct ConfigKey {
    pub name: String,
    pub config_type: ConfigType,
    pub default_value: Option<String>,
    pub required: bool,
    pub importance: String,
    pub documentation: String,
    pub group: String,
    pub order_in_group: i32,
    pub width: String,
    pub display_name: String,
    pub dependents: Vec<String>,
}

impl ConfigKey {
    /// A required key without default.
    pub fn required(name: &str, config_type: ConfigType, documentation: &str) -> Self {
        ConfigKey {
            name: name.into(),
            config_type,
            default_value: None,
            required: true,
            importance: "HIGH".into(),
            documentation: documentation.into(),
            group: String::new(),
            order_in_group: -1,
            width: "NONE".into(),
            display_name: name.into(),
            dependents: Vec::new(),
        }
    }

    /// An optional key with a default value.
    pub fn optional(
        name: &str,
        config_type: ConfigType,
        default: &str,
        documentation: &str,
    ) -> Self {
        ConfigKey {
            default_value: Some(default.into()),
            required: false,
            importance: "MEDIUM".into(),
            ..Self::required(name, config_type, documentation)
        }
    }

    pub fn group(mut self, group: &str, order: i32) -> Self {
        self.group = group.into();
        self.order_in_group = order;
        self
    }

    pub fn importance(mut self, importance: &str) -> Self {
        self.importance = importance.into();
        self
    }
}

/// Validation result for one key (`ConfigValue`).
#[derive(Debug, Clone, PartialEq, Default)]
pub struct ConfigValue {
    pub name: String,
    pub value: Option<String>,
    pub recommended_values: Vec<String>,
    pub errors: Vec<String>,
    pub visible: bool,
}

/// Validates a config against definitions: required keys and value types.
pub fn validate_against(keys: &[ConfigKey], config: &ConfigMap) -> Vec<ConfigValue> {
    keys.iter()
        .map(|k| {
            let value = config.get(&k.name).map(str::to_owned);
            let mut errors = Vec::new();
            match value.as_deref().map(str::trim) {
                None | Some("") if k.required && k.default_value.is_none() => errors.push(format!(
                    "Missing required configuration \"{}\" which has no default value.",
                    k.name
                )),
                Some(v) if !v.is_empty() => {
                    let ok = match k.config_type {
                        ConfigType::Boolean => {
                            v.eq_ignore_ascii_case("true") || v.eq_ignore_ascii_case("false")
                        }
                        ConfigType::Int => v.parse::<i32>().is_ok(),
                        ConfigType::Short => v.parse::<i16>().is_ok(),
                        ConfigType::Long => v.parse::<i64>().is_ok(),
                        ConfigType::Double => v.parse::<f64>().is_ok(),
                        _ => true,
                    };
                    if !ok {
                        errors.push(format!(
                            "Invalid value {v} for configuration {}: Not a valid {}",
                            k.name,
                            k.config_type.as_str()
                        ));
                    }
                }
                _ => {}
            }
            ConfigValue {
                name: k.name.clone(),
                value: if k.config_type == ConfigType::Password {
                    value.map(|_| "[hidden]".into())
                } else {
                    value
                },
                recommended_values: Vec::new(),
                errors,
                visible: true,
            }
        })
        .collect()
}

/// Static description of a connector class.
#[derive(Debug, Clone, PartialEq)]
pub struct ConnectorDescriptor {
    pub class_name: String,
    pub aliases: Vec<String>,
    pub connector_type: ConnectorType,
    pub version: String,
    pub config_keys: Vec<ConfigKey>,
}

impl ConnectorDescriptor {
    /// Whether `name` designates this connector (class name or alias).
    pub fn matches(&self, name: &str) -> bool {
        self.class_name == name || self.aliases.iter().any(|a| a == name)
    }
}

/// `ConnectorContext`.
#[derive(Clone)]
pub struct ConnectorContext {
    reconfigure: mpsc::UnboundedSender<()>,
}

impl ConnectorContext {
    pub fn new(reconfigure: mpsc::UnboundedSender<()>) -> Self {
        ConnectorContext { reconfigure }
    }

    /// `requestTaskReconfiguration()`.
    pub fn request_task_reconfiguration(&self) {
        let _ = self.reconfigure.send(());
    }
}

/// `org.apache.kafka.connect.connector.Connector`.
#[async_trait]
pub trait Connector: Send {
    async fn start(&mut self, context: ConnectorContext, config: ConfigMap) -> ConnectResult<()>;
    /// `taskConfigs(maxTasks)`.
    async fn task_configs(&mut self, max_tasks: u32) -> ConnectResult<Vec<ConfigMap>>;
    async fn stop(&mut self) -> ConnectResult<()>;
}

/// Actions requested by a sink task through its context.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct SinkContextActions {
    pub seek: BTreeMap<TopicPartition, i64>,
    pub pause: Vec<TopicPartition>,
    pub resume: Vec<TopicPartition>,
    pub request_commit: bool,
    pub retry_timeout_ms: Option<i64>,
}

impl SinkContextActions {
    pub fn is_empty(&self) -> bool {
        *self == SinkContextActions::default()
    }
}

/// `SinkTaskContext`.
#[derive(Clone, Default)]
pub struct SinkTaskContext {
    actions: Arc<Mutex<SinkContextActions>>,
    assignment: Arc<Mutex<Vec<TopicPartition>>>,
}

impl SinkTaskContext {
    pub fn new() -> Self {
        Self::default()
    }

    /// `offset(tp, offset)`: rewind/skip a partition.
    pub fn offset(&self, tp: TopicPartition, offset: i64) {
        self.actions.lock().expect("ctx").seek.insert(tp, offset);
    }

    pub fn pause(&self, partitions: &[TopicPartition]) {
        self.actions
            .lock()
            .expect("ctx")
            .pause
            .extend_from_slice(partitions);
    }

    pub fn resume(&self, partitions: &[TopicPartition]) {
        self.actions
            .lock()
            .expect("ctx")
            .resume
            .extend_from_slice(partitions);
    }

    pub fn request_commit(&self) {
        self.actions.lock().expect("ctx").request_commit = true;
    }

    /// `timeout(ms)`: back-off before retrying after a retriable error.
    pub fn timeout(&self, ms: i64) {
        self.actions.lock().expect("ctx").retry_timeout_ms = Some(ms);
    }

    pub fn assignment(&self) -> Vec<TopicPartition> {
        self.assignment.lock().expect("ctx").clone()
    }

    /// Runtime side: records assignment changes.
    pub fn set_assignment(&self, partitions: Vec<TopicPartition>) {
        *self.assignment.lock().expect("ctx") = partitions;
    }

    /// Runtime side: takes the actions accumulated since the last call.
    pub fn take_actions(&self) -> SinkContextActions {
        std::mem::take(&mut *self.actions.lock().expect("ctx"))
    }
}

/// `org.apache.kafka.connect.sink.SinkTask`.
#[async_trait]
pub trait SinkTask: Send {
    async fn start(&mut self, context: SinkTaskContext, config: ConfigMap) -> ConnectResult<()>;

    async fn open(&mut self, _partitions: &[TopicPartition]) -> ConnectResult<()> {
        Ok(())
    }

    async fn put(&mut self, records: Vec<ConnectRecord>) -> ConnectResult<()>;

    /// `flush(currentOffsets)`.
    async fn flush(&mut self, _offsets: &BTreeMap<TopicPartition, i64>) -> ConnectResult<()> {
        Ok(())
    }

    /// `preCommit(currentOffsets)`: offsets safe to commit. Defaults to
    /// flushing and committing everything consumed.
    async fn pre_commit(
        &mut self,
        offsets: BTreeMap<TopicPartition, i64>,
    ) -> ConnectResult<BTreeMap<TopicPartition, i64>> {
        self.flush(&offsets).await?;
        Ok(offsets)
    }

    async fn close(&mut self, _partitions: &[TopicPartition]) -> ConnectResult<()> {
        Ok(())
    }

    async fn stop(&mut self) -> ConnectResult<()>;
}

/// `SourceTaskContext` / `OffsetStorageReader`.
#[derive(Clone, Default)]
pub struct SourceTaskContext {
    /// (partition, offset) by partition key.
    offsets: Arc<HashMap<String, (Value, Value)>>,
}

impl SourceTaskContext {
    /// Builds a context from the committed (partition, offset) pairs.
    pub fn new(offsets: Vec<(Value, Value)>) -> Self {
        SourceTaskContext {
            offsets: Arc::new(
                offsets
                    .into_iter()
                    .map(|(p, o)| (partition_key(&p), (p, o)))
                    .collect(),
            ),
        }
    }

    /// `offsetStorageReader().offset(partition)`.
    pub fn offset(&self, partition: &Value) -> Option<Value> {
        self.offsets
            .get(&partition_key(partition))
            .map(|(_, o)| o.clone())
    }

    /// Every committed (partition, offset) pair.
    pub fn entries(&self) -> Vec<(Value, Value)> {
        self.offsets.values().cloned().collect()
    }
}

fn partition_key(v: &Value) -> String {
    franzoxide_connect_data::json::value_to_json(v).to_string()
}

/// Kafka coordinates of a record written by a source task.
#[derive(Debug, Clone, PartialEq)]
pub struct RecordMetadata {
    pub topic: String,
    pub partition: i32,
    pub offset: i64,
    pub timestamp: Option<i64>,
}

/// `org.apache.kafka.connect.source.SourceTask`.
#[async_trait]
pub trait SourceTask: Send {
    async fn start(&mut self, context: SourceTaskContext, config: ConfigMap) -> ConnectResult<()>;

    /// Returns available records; may return an empty batch. Implementations
    /// should not block for long (the runtime polls in a loop).
    async fn poll(&mut self, max_records: u32) -> ConnectResult<Vec<ConnectRecord>>;

    /// `commit()`: everything returned so far was written.
    async fn commit(&mut self) -> ConnectResult<()> {
        Ok(())
    }

    /// `commitRecord(record, metadata)`.
    async fn commit_record(&mut self, _metadata: &RecordMetadata) -> ConnectResult<()> {
        Ok(())
    }

    async fn stop(&mut self) -> ConnectResult<()>;
}

/// Default `taskConfigs`: the connector config replicated to each task, as
/// most single-task connectors do.
pub fn replicate_config(config: &ConfigMap, count: u32) -> Vec<ConfigMap> {
    (0..count.max(1)).map(|_| config.clone()).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validation_reports_missing_and_bad_types() {
        let keys = vec![
            ConfigKey::required("file", ConfigType::String, "file"),
            ConfigKey::optional("batch.size", ConfigType::Int, "2000", "batch"),
        ];
        let cfg: ConfigMap = [("batch.size", "x")].into_iter().collect();
        let v = validate_against(&keys, &cfg);
        assert_eq!(v[0].errors.len(), 1);
        assert_eq!(v[1].errors.len(), 1);
    }

    #[test]
    fn source_context_lookup() {
        let p = Value::string_map([("filename", Value::from("a"))]);
        let ctx = SourceTaskContext::new(vec![(
            p.clone(),
            Value::string_map([("position", Value::Int64(3))]),
        )]);
        assert!(ctx.offset(&p).is_some());
        assert!(ctx.offset(&Value::Null).is_none());
    }
}
