//! Kafka Connect compatible configuration.
//!
//! * [`properties`]: a `java.util.Properties` compatible parser;
//! * [`ConfigMap`] typed accessors with Kafka `ConfigDef` parsing rules;
//! * [`WorkerConfig`]: `connect-distributed.properties` / `connect-standalone.properties`;
//! * [`ConnectorConfig`]: connector definitions in REST JSON or `.properties` form;
//! * [`providers`]: `${file:...}`, `${env:...}` and `${directory:...}` config providers.

mod connector;
mod error;
mod map;
pub mod properties;
pub mod providers;
mod worker;

pub use connector::{
    ConnectorConfig, ConnectorDefinition, ErrorTolerance, PredicateSpec, TransformSpec,
    json_object_to_config,
};
pub use error::ConfigError;
pub use map::{ConfigMap, split_list};
pub use worker::{ExactlyOnceSourceSupport, WorkerConfig, WorkerMode};

pub type Result<T, E = ConfigError> = std::result::Result<T, E>;
