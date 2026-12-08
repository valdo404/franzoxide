//! Kafka Connect connector JARs for franzoxide workers.
//!
//! `franzoxide-jvm` is a gRPC plugin server written in Rust: it starts a JVM
//! in its own process through JNI, finds the connectors of `plugin.path` and
//! serves them over the plugin protocol, like any other gRPC plugin. The
//! Java side is one bridge class (`io.franzoxide.jvm.Bridge`) with a single
//! entry point; Connect data crosses JNI in the `JsonConverter` envelope.

pub mod connectors;
pub mod data;
pub mod jvm;

use franzoxide_plugin_sdk::{
    ConfigKey, ConfigType, ConnectError, ConnectResult, ConnectorDescriptor, ConnectorType,
    PluginBundle,
};
use serde_json::Value as Json;

pub use connectors::{JvmConnector, JvmSinkTask, JvmSourceTask};
pub use jvm::{Jvm, JvmOptions, default_home};

fn config_key(k: &Json) -> ConfigKey {
    let text = |name: &str| {
        k.get(name)
            .and_then(Json::as_str)
            .unwrap_or_default()
            .to_owned()
    };
    ConfigKey {
        name: text("name"),
        config_type: ConfigType::parse(&text("type")),
        default_value: k.get("default").and_then(Json::as_str).map(str::to_owned),
        required: k.get("required").and_then(Json::as_bool).unwrap_or(false),
        importance: text("importance"),
        documentation: text("documentation"),
        group: text("group"),
        order_in_group: k.get("orderInGroup").and_then(Json::as_i64).unwrap_or(-1) as i32,
        width: text("width"),
        display_name: text("displayName"),
        dependents: k
            .get("dependents")
            .and_then(Json::as_array)
            .map(|a| {
                a.iter()
                    .filter_map(|d| d.as_str().map(str::to_owned))
                    .collect()
            })
            .unwrap_or_default(),
    }
}

/// The connectors the bridge found, as descriptors.
pub fn descriptors(json: &Json) -> Vec<ConnectorDescriptor> {
    json.as_array()
        .into_iter()
        .flatten()
        .filter_map(|d| {
            let connector_type = match d.get("type")?.as_str()? {
                "sink" => ConnectorType::Sink,
                "source" => ConnectorType::Source,
                _ => return None,
            };
            Some(ConnectorDescriptor {
                class_name: d.get("class")?.as_str()?.to_owned(),
                aliases: Vec::new(),
                connector_type,
                version: d
                    .get("version")
                    .and_then(Json::as_str)
                    .unwrap_or("undefined")
                    .to_owned(),
                config_keys: d
                    .get("configKeys")
                    .and_then(Json::as_array)
                    .map(|keys| keys.iter().map(config_key).collect())
                    .unwrap_or_default(),
            })
        })
        .collect()
}

/// Starts the JVM, scans `plugin_path` and bundles the connectors found.
pub fn bundle(options: &JvmOptions, plugin_path: &[String]) -> ConnectResult<PluginBundle> {
    let jvm = Jvm::start(options)?;
    let found = jvm.init(plugin_path)?;
    let descriptors = descriptors(&found);
    if descriptors.is_empty() {
        return Err(ConnectError::new(format!(
            "no connector found in plugin.path {}",
            plugin_path.join(",")
        )));
    }
    let mut bundle = PluginBundle::new();
    for d in descriptors {
        tracing::info!(class = %d.class_name, version = %d.version, "found a Java connector");
        let class = d.class_name.clone();
        let (j1, j2) = (jvm.clone(), jvm.clone());
        let (c1, c2) = (class.clone(), class);
        bundle = match d.connector_type {
            ConnectorType::Sink => bundle.sink(
                d,
                move || JvmConnector::new(j1.clone(), c1.clone()),
                move || JvmSinkTask::new(j2.clone(), c2.clone()),
            ),
            ConnectorType::Source => bundle.source(
                d,
                move || JvmConnector::new(j1.clone(), c1.clone()),
                move || JvmSourceTask::new(j2.clone(), c2.clone()),
            ),
        };
    }
    Ok(bundle)
}
