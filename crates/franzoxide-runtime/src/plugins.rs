//! Connector classes known to the worker, whatever their transport.

use std::sync::Arc;

use franzoxide_plugin_sdk::host::{NativePlugin, Plugin};
use franzoxide_plugin_sdk::{ConnectorDescriptor, ConnectorType};

/// A resolved connector class.
#[derive(Clone)]
pub struct ResolvedConnector {
    pub plugin: Arc<dyn Plugin>,
    pub descriptor: ConnectorDescriptor,
}

impl ResolvedConnector {
    pub fn class(&self) -> &str {
        &self.descriptor.class_name
    }

    pub fn connector_type(&self) -> ConnectorType {
        self.descriptor.connector_type
    }
}

/// One entry of `GET /connector-plugins`.
#[derive(Debug, Clone, PartialEq, serde::Serialize)]
pub struct PluginInfo {
    #[serde(rename = "class")]
    pub class_name: String,
    #[serde(rename = "type")]
    pub connector_type: String,
    pub version: String,
    #[serde(skip)]
    pub transport: String,
    #[serde(skip)]
    pub location: String,
}

/// Plugins in resolution order: earlier plugins win on class conflicts.
#[derive(Clone, Default)]
pub struct PluginRegistry {
    plugins: Vec<Arc<dyn Plugin>>,
}

/// `org.foo.FileStreamSinkConnector` also answers to `FileStreamSinkConnector`
/// and `FileStreamSink`, like the Java plugin aliases.
fn aliases(class: &str) -> [&str; 2] {
    let simple = class.rsplit('.').next().unwrap_or(class);
    [simple, simple.strip_suffix("Connector").unwrap_or(simple)]
}

impl PluginRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    /// The connectors compiled into the binary.
    pub fn with_builtins() -> Self {
        let mut r = Self::new();
        r.add(Arc::new(NativePlugin::new(
            "file-connectors",
            franzoxide_file_connectors::bundle(),
        )));
        r.add(Arc::new(NativePlugin::new(
            "s3-sink",
            franzoxide_storage_sink::bundle(),
        )));
        r.add(Arc::new(NativePlugin::new(
            "iceberg-sink",
            franzoxide_iceberg_sink::bundle(),
        )));
        r.add(Arc::new(NativePlugin::new(
            "bigquery-sink",
            franzoxide_bigquery_sink::bundle(),
        )));
        r.add(Arc::new(NativePlugin::new(
            "jdbc-connectors",
            franzoxide_jdbc_connectors::bundle(),
        )));
        r.add(Arc::new(NativePlugin::new(
            "clickhouse-sink",
            franzoxide_clickhouse_sink::bundle(),
        )));
        r
    }

    pub fn add(&mut self, plugin: Arc<dyn Plugin>) {
        self.plugins.push(plugin);
    }

    pub fn plugins(&self) -> &[Arc<dyn Plugin>] {
        &self.plugins
    }

    /// Resolves a `connector.class` value (class name or alias).
    pub fn resolve(&self, class: &str) -> Option<ResolvedConnector> {
        let class = class.trim();
        let found = |pred: &dyn Fn(&ConnectorDescriptor) -> bool| {
            self.plugins.iter().find_map(|p| {
                p.descriptors()
                    .into_iter()
                    .find(|d| pred(d))
                    .map(|descriptor| ResolvedConnector {
                        plugin: p.clone(),
                        descriptor,
                    })
            })
        };
        found(&|d| d.matches(class)).or_else(|| found(&|d| aliases(&d.class_name).contains(&class)))
    }

    pub fn list(&self) -> Vec<PluginInfo> {
        let mut out: Vec<PluginInfo> = Vec::new();
        for p in &self.plugins {
            for d in p.descriptors() {
                if out.iter().any(|i| i.class_name == d.class_name) {
                    continue;
                }
                out.push(PluginInfo {
                    class_name: d.class_name.clone(),
                    connector_type: d.connector_type.as_str().to_string(),
                    version: d.version.clone(),
                    transport: p.transport().to_string(),
                    location: p.location(),
                });
            }
        }
        out.sort_by(|a, b| a.class_name.cmp(&b.class_name));
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolves_class_names_and_aliases() {
        let r = PluginRegistry::with_builtins();
        let full = "io.franzoxide.connect.file.FileStreamSinkConnector";
        for name in [
            full,
            "FileStreamSinkConnector",
            "FileStreamSink",
            "FranzoxideFileStreamSink",
        ] {
            assert_eq!(
                r.resolve(name).map(|c| c.class().to_string()).as_deref(),
                Some(full),
                "{name}"
            );
        }
        assert!(r.resolve("com.example.Missing").is_none());
        assert_eq!(
            r.resolve("S3SinkConnector")
                .map(|c| c.class().to_string())
                .as_deref(),
            Some("io.confluent.connect.s3.S3SinkConnector")
        );
        assert_eq!(
            r.resolve("GcsSinkConnector")
                .map(|c| c.class().to_string())
                .as_deref(),
            Some("io.confluent.connect.gcs.GcsSinkConnector")
        );
        assert_eq!(
            r.resolve("FranzoxideAzureBlobSink")
                .map(|c| c.class().to_string())
                .as_deref(),
            Some("io.confluent.connect.azure.blob.AzureBlobStorageSinkConnector")
        );
        let list = r.list();
        assert_eq!(
            r.resolve("JdbcSinkConnector")
                .map(|c| c.class().to_string())
                .as_deref(),
            Some("io.confluent.connect.jdbc.JdbcSinkConnector")
        );
        assert_eq!(list.len(), 10);
        assert_eq!(list[0].connector_type, "sink");
        assert_eq!(list[0].transport, "native");
    }
}
