//! Franzoxide configuration: a [model] of workers and connectors that does
//! not depend on where it comes from, and its sources.
//!
//! * [`model`]: [`WorkerConfig`], [`ConnectorConfig`] and their parts;
//! * [`connect`]: Kafka Connect as a source (`connect-distributed.properties`,
//!   `CONNECT_*` variables, REST JSON and `.properties` connectors), and the
//!   flat connector form the worker stores;
//! * [`native`]: the Franzoxide TOML file;
//! * [`properties`]: a `java.util.Properties` compatible parser;
//! * [`ConfigMap`]: flat settings with Kafka `ConfigDef` parsing rules;
//! * [`providers`]: `${file:...}`, `${env:...}` and `${directory:...}`.

pub mod connect;
mod error;
mod map;
pub mod model;
pub mod native;
pub mod properties;
pub mod providers;

use std::path::Path;

pub use connect::{ConnectorDefinition, json_object_to_config};
pub use error::ConfigError;
pub use map::{ConfigMap, split_list};
pub use model::{
    BackboneSettings, ComponentSpec, ConnectorConfig, ConnectorConverters, ConverterDefaults,
    ConverterOverride, DeadLetterQueue, ErrorPolicy, ErrorTolerance, ExactlyOnceSourceSupport,
    GroupSettings, Input, JvmSettings, LogSettings, PluginSettings, PredicateSpec, RestSettings,
    StateSettings, StorageSettings, TransformSpec, WorkerConfig, WorkerMode,
};

pub type Result<T, E = ConfigError> = std::result::Result<T, E>;

fn is_toml(path: &Path) -> bool {
    path.extension().is_some_and(|e| e == "toml")
}

impl WorkerConfig {
    /// Loads a worker configuration: a Franzoxide `.toml` file, or else a
    /// Kafka Connect `.properties` file. Returns the connectors the file
    /// declares (TOML only).
    pub fn load(
        path: impl AsRef<Path>,
        mode: WorkerMode,
    ) -> Result<(WorkerConfig, Vec<ConnectorDefinition>)> {
        let path = path.as_ref();
        if is_toml(path) {
            let (worker, connectors) = native::load(path, mode)?;
            Ok((
                worker,
                connectors.iter().map(ConnectorDefinition::from).collect(),
            ))
        } else {
            Ok((connect::load_worker(path, mode)?, Vec::new()))
        }
    }

    /// A worker from Kafka Connect worker properties.
    pub fn from_connect(map: ConfigMap, mode: WorkerMode) -> Result<WorkerConfig> {
        connect::worker_config(map, mode)
    }
}

impl ConnectorConfig {
    /// A connector from its flat Kafka Connect configuration.
    pub fn from_connect(map: ConfigMap) -> Result<ConnectorConfig> {
        connect::connector_config(map)
    }

    /// The flat Kafka Connect form of this connector.
    pub fn to_connect(&self) -> ConfigMap {
        connect::connector_properties(self)
    }
}

impl From<&ConnectorConfig> for ConnectorDefinition {
    fn from(c: &ConnectorConfig) -> Self {
        ConnectorDefinition {
            name: c.name.clone(),
            config: c.to_connect(),
        }
    }
}

impl ConnectorDefinition {
    /// Loads connectors: a `.toml` file (any number), or a Kafka Connect
    /// `.json` or `.properties` file (one).
    pub fn load_all(path: impl AsRef<Path>) -> Result<Vec<ConnectorDefinition>> {
        let path = path.as_ref();
        if is_toml(path) {
            Ok(native::load_connectors(path)?
                .iter()
                .map(ConnectorDefinition::from)
                .collect())
        } else {
            Ok(vec![ConnectorDefinition::load(path)?])
        }
    }
}
