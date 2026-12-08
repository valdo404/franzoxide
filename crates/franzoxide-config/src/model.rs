//! The configuration model of Franzoxide, independent of where it comes
//! from: a Kafka Connect worker or connector configuration
//! ([`crate::connect`]), a Franzoxide TOML file ([`crate::native`]), or any
//! other source that fills these types.

use std::collections::BTreeMap;
use std::time::Duration;

use crate::ConfigMap;

/// One worker, or a group of workers sharing the internal logs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkerMode {
    Standalone,
    Distributed,
}

/// Exactly-once delivery of source records (KIP-618 on Kafka).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExactlyOnceSourceSupport {
    Disabled,
    Preparing,
    Enabled,
}

/// A pluggable component: converter, transform, predicate.
#[derive(Debug, Clone, PartialEq)]
pub struct ComponentSpec {
    pub class: String,
    pub config: ConfigMap,
}

/// The message system and its client settings.
#[derive(Debug, Clone, PartialEq)]
pub struct BackboneSettings {
    /// `kafka`, `memory`... (lower case).
    pub kind: String,
    /// Settings of every client.
    pub common: ConfigMap,
    /// Settings of one client role (`admin`, `producer`, `consumer`), over
    /// the common ones.
    pub roles: BTreeMap<String, ConfigMap>,
}

impl BackboneSettings {
    /// The client settings of a role.
    pub fn client(&self, role: &str) -> ConfigMap {
        match self.roles.get(role) {
            Some(r) => self.common.merged(r),
            None => self.common.clone(),
        }
    }
}

/// Where the worker keeps its state: internal logs and the group of
/// workers.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct StateSettings {
    /// `postgres`, `mysql`, `sqlite`, `kafka`, `memory`... (lower case);
    /// `None` keeps the state on the backbone.
    pub kind: Option<String>,
    /// Settings of the store (`url`...).
    pub settings: ConfigMap,
}

/// The group of workers.
#[derive(Debug, Clone, PartialEq)]
pub struct GroupSettings {
    pub id: String,
    pub client_id: Option<String>,
    pub session_timeout: Duration,
    pub heartbeat_interval: Duration,
    pub rebalance_timeout: Duration,
}

/// An internal log of the worker.
#[derive(Debug, Clone, PartialEq)]
pub struct LogSettings {
    pub name: String,
    pub partitions: i32,
    /// `-1` for the default of the backbone.
    pub replication: i16,
}

/// The internal logs: connector configurations, source offsets, statuses.
#[derive(Debug, Clone, PartialEq)]
pub struct StorageSettings {
    pub configs: LogSettings,
    pub offsets: LogSettings,
    pub status: LogSettings,
}

/// The REST API and how other workers reach it.
#[derive(Debug, Clone, PartialEq)]
pub struct RestSettings {
    pub listeners: Vec<String>,
    pub advertised_host: Option<String>,
    pub advertised_port: Option<u16>,
    pub advertised_scheme: Option<String>,
}

impl RestSettings {
    fn first_listener(&self) -> &str {
        self.listeners
            .first()
            .map(String::as_str)
            .unwrap_or("http://:8083")
    }

    /// URL advertised to other workers.
    pub fn advertised_url(&self) -> String {
        let first = self.first_listener();
        let (scheme, rest) = first.split_once("://").unwrap_or(("http", first));
        let (host, port) = rest.rsplit_once(':').unwrap_or((rest, "8083"));
        let scheme = self.advertised_scheme.as_deref().unwrap_or(scheme);
        let host = self
            .advertised_host
            .clone()
            .or_else(|| (!host.is_empty() && host != "0.0.0.0").then(|| host.to_owned()))
            .or_else(|| std::env::var("HOSTNAME").ok())
            .unwrap_or_else(|| "localhost".into());
        let port = self
            .advertised_port
            .map(|p| p.to_string())
            .unwrap_or_else(|| port.to_owned());
        format!("{scheme}://{host}:{port}/")
    }

    /// Socket address to bind the REST server to.
    pub fn bind_address(&self) -> String {
        let first = self.first_listener();
        let rest = first.split_once("://").map_or(first, |(_, r)| r);
        let (host, port) = rest.rsplit_once(':').unwrap_or((rest, "8083"));
        let host = if host.is_empty() { "0.0.0.0" } else { host };
        format!("{host}:{port}")
    }
}

/// The converters of the connectors that do not set their own.
#[derive(Debug, Clone, PartialEq)]
pub struct ConverterDefaults {
    pub key: ComponentSpec,
    pub value: ComponentSpec,
    pub header: ComponentSpec,
}

/// The `franzoxide-jvm` process that runs connector JARs.
#[derive(Debug, Clone, PartialEq)]
pub struct JvmSettings {
    pub enabled: bool,
    pub command: Option<String>,
    pub home: Option<String>,
    pub options: Vec<String>,
}

/// Where connectors come from, besides the built-in ones.
#[derive(Debug, Clone, PartialEq)]
pub struct PluginSettings {
    /// Directories of connector JARs.
    pub path: Vec<String>,
    pub jvm: JvmSettings,
    /// External gRPC plugins (`unix:/path`, `http://host:port`, `exec:/path`).
    pub grpc: Vec<String>,
}

/// A worker.
#[derive(Debug, Clone, PartialEq)]
pub struct WorkerConfig {
    pub mode: WorkerMode,
    pub backbone: BackboneSettings,
    pub state: StateSettings,
    pub group: GroupSettings,
    pub storage: StorageSettings,
    pub rest: RestSettings,
    /// Address of the gRPC admin API.
    pub admin_grpc_listener: Option<String>,
    /// Overrides the worker id (by default the advertised host and port).
    pub worker_id: Option<String>,
    pub converters: ConverterDefaults,
    pub offset_flush_interval: Duration,
    pub offset_flush_timeout: Duration,
    pub task_shutdown_graceful_timeout: Duration,
    pub exactly_once_source: ExactlyOnceSourceSupport,
    /// Which client overrides connectors may set (`All`, `None`, `Principal`).
    pub client_override_policy: String,
    pub plugins: PluginSettings,
}

impl WorkerConfig {
    /// The kind of the state store: the backbone's unless set.
    pub fn state_kind(&self) -> &str {
        self.state.kind.as_deref().unwrap_or(&self.backbone.kind)
    }

    /// The state lives on the backbone itself.
    pub fn state_on_backbone(&self) -> bool {
        self.state_kind() == self.backbone.kind
    }

    /// The backbone client settings of a role.
    pub fn client_config(&self, role: &str) -> ConfigMap {
        self.backbone.client(role)
    }

    pub fn advertised_url(&self) -> String {
        self.rest.advertised_url()
    }

    pub fn rest_bind_address(&self) -> String {
        self.rest.bind_address()
    }
}

/// What to do with a record that fails conversion or transformation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorTolerance {
    /// Fail the task.
    None,
    /// Skip the record.
    All,
}

/// One transform of a connector, with its predicate if any.
#[derive(Debug, Clone, PartialEq)]
pub struct TransformSpec {
    pub alias: String,
    pub class: String,
    pub config: ConfigMap,
    pub predicate: Option<PredicateSpec>,
    pub negate: bool,
}

/// A predicate of a transform.
#[derive(Debug, Clone, PartialEq)]
pub struct PredicateSpec {
    pub alias: String,
    pub class: String,
    pub config: ConfigMap,
}

/// A converter of a connector: its class and settings override the worker's.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ConverterOverride {
    pub class: Option<String>,
    pub config: ConfigMap,
}

/// The converters of a connector.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ConnectorConverters {
    pub key: ConverterOverride,
    pub value: ConverterOverride,
    pub header: ConverterOverride,
}

impl ConnectorConverters {
    pub fn get(&self, which: &str) -> &ConverterOverride {
        match which {
            "key" => &self.key,
            "value" => &self.value,
            _ => &self.header,
        }
    }
}

/// Where failed records go.
#[derive(Debug, Clone, PartialEq)]
pub struct DeadLetterQueue {
    pub topic: String,
    pub replication: i16,
    /// Adds the error context as headers.
    pub context_headers: bool,
}

/// Error handling of a connector.
#[derive(Debug, Clone, PartialEq)]
pub struct ErrorPolicy {
    pub tolerance: ErrorTolerance,
    /// `None` retries forever.
    pub retry_timeout: Option<Duration>,
    pub retry_delay_max: Duration,
    pub log: bool,
    pub log_messages: bool,
    pub dead_letter: Option<DeadLetterQueue>,
}

impl Default for ErrorPolicy {
    fn default() -> Self {
        ErrorPolicy {
            tolerance: ErrorTolerance::None,
            retry_timeout: Some(Duration::ZERO),
            retry_delay_max: Duration::from_secs(60),
            log: false,
            log_messages: false,
            dead_letter: None,
        }
    }
}

/// What a sink connector reads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Input {
    Topics(Vec<String>),
    /// A regular expression on topic names.
    Pattern(String),
}

/// A connector.
#[derive(Debug, Clone, PartialEq)]
pub struct ConnectorConfig {
    pub name: String,
    pub class: String,
    pub tasks_max: u32,
    /// Sink connectors only.
    pub input: Option<Input>,
    pub converters: ConnectorConverters,
    pub transforms: Vec<TransformSpec>,
    pub errors: ErrorPolicy,
    /// Backbone client settings by role (`producer`, `consumer`, `admin`),
    /// over the worker's.
    pub client_overrides: BTreeMap<String, ConfigMap>,
    /// Every setting, as the connector plugin receives it.
    pub properties: ConfigMap,
}

impl ConnectorConfig {
    /// The topics of a sink connector given by name.
    pub fn topics(&self) -> &[String] {
        match &self.input {
            Some(Input::Topics(t)) => t,
            _ => &[],
        }
    }

    /// Client overrides of a role.
    pub fn client_overrides(&self, role: &str) -> ConfigMap {
        self.client_overrides.get(role).cloned().unwrap_or_default()
    }

    /// Validation rules of sink connectors.
    pub fn validate_sink(&self) -> crate::Result<()> {
        match &self.input {
            None => Err(crate::ConfigError::Other(
                "Must configure one of topics or topics.regex".into(),
            )),
            Some(Input::Topics(topics)) => {
                if let Some(dlq) = &self.errors.dead_letter
                    && topics.contains(&dlq.topic)
                {
                    return Err(crate::ConfigError::invalid(
                        "errors.deadletterqueue.topic.name",
                        &dlq.topic,
                        "The DLQ topic cannot also be a topic to consume from",
                    ));
                }
                Ok(())
            }
            Some(Input::Pattern(_)) => Ok(()),
        }
    }
}
