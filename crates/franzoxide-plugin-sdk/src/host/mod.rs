//! Runtime side: uniform handles over every plugin transport.

mod grpc;
mod native;
mod proto;

use std::collections::BTreeMap;

use async_trait::async_trait;
use franzoxide_config::ConfigMap;
use franzoxide_connect_data::{ConnectRecord, TopicPartition, Value};
use tokio::sync::mpsc;

use crate::api::{
    ConfigValue, ConnectResult, ConnectorDescriptor, RecordMetadata, SinkContextActions,
};

pub use grpc::{GrpcPlugin, PluginAddress};
pub use native::NativePlugin;
pub use proto::{
    Exchange, ProtoConnectorHandle, ProtoSinkHandle, ProtoSourceHandle, handle_connector_request,
    handle_sink_request, handle_source_request,
};

/// A loaded plugin, whatever its transport.
#[async_trait]
pub trait Plugin: Send + Sync {
    /// `native`, `grpc` or `jvm`.
    fn transport(&self) -> &'static str;
    /// Human readable location (binary path, address, jar directory...).
    fn location(&self) -> String;
    fn descriptors(&self) -> Vec<ConnectorDescriptor>;
    async fn validate(&self, class: &str, config: &ConfigMap) -> ConnectResult<Vec<ConfigValue>>;
    async fn connector(&self) -> ConnectResult<Box<dyn ConnectorHandle>>;
    async fn sink_task(&self) -> ConnectResult<Box<dyn SinkTaskHandle>>;
    async fn source_task(&self) -> ConnectResult<Box<dyn SourceTaskHandle>>;
}

/// Drives one connector instance.
#[async_trait]
pub trait ConnectorHandle: Send {
    async fn start(&mut self, class: &str, name: &str, config: &ConfigMap) -> ConnectResult<()>;
    async fn task_configs(&mut self, max_tasks: u32) -> ConnectResult<Vec<ConfigMap>>;
    async fn stop(&mut self) -> ConnectResult<()>;
    /// Notifications of `requestTaskReconfiguration()` (taken once).
    fn take_reconfiguration_events(&mut self) -> Option<mpsc::UnboundedReceiver<()>>;
}

/// Drives one sink task.
#[async_trait]
pub trait SinkTaskHandle: Send {
    async fn start(
        &mut self,
        class: &str,
        connector: &str,
        task_id: i32,
        config: &ConfigMap,
    ) -> ConnectResult<SinkContextActions>;
    async fn open(&mut self, partitions: &[TopicPartition]) -> ConnectResult<SinkContextActions>;
    async fn close(&mut self, partitions: &[TopicPartition]) -> ConnectResult<SinkContextActions>;
    async fn put(&mut self, records: Vec<ConnectRecord>) -> ConnectResult<SinkContextActions>;
    async fn pre_commit(
        &mut self,
        offsets: BTreeMap<TopicPartition, i64>,
    ) -> ConnectResult<(BTreeMap<TopicPartition, i64>, SinkContextActions)>;
    async fn stop(&mut self) -> ConnectResult<()>;
}

/// Drives one source task.
#[async_trait]
pub trait SourceTaskHandle: Send {
    async fn start(
        &mut self,
        class: &str,
        connector: &str,
        task_id: i32,
        config: &ConfigMap,
        offsets: Vec<(Value, Value)>,
    ) -> ConnectResult<()>;
    async fn poll(&mut self, max_records: u32) -> ConnectResult<Vec<ConnectRecord>>;
    async fn commit(&mut self, metadata: Vec<RecordMetadata>) -> ConnectResult<()>;
    async fn stop(&mut self) -> ConnectResult<()>;
}
