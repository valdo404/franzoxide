//! In-process transport: connectors linked into the binary, called directly.

use std::collections::BTreeMap;

use async_trait::async_trait;
use franzoxide_config::ConfigMap;
use franzoxide_connect_data::{ConnectRecord, TopicPartition, Value};
use tokio::sync::mpsc;

use super::{ConnectorHandle, Plugin, SinkTaskHandle, SourceTaskHandle};
use crate::api::*;
use crate::bundle::{PluginBundle, TaskFactory};

/// Native plugin: a [`PluginBundle`] linked into the runtime binary.
#[derive(Clone)]
pub struct NativePlugin {
    bundle: PluginBundle,
    name: String,
}

impl NativePlugin {
    pub fn new(name: impl Into<String>, bundle: PluginBundle) -> Self {
        NativePlugin {
            bundle,
            name: name.into(),
        }
    }

    pub fn bundle(&self) -> &PluginBundle {
        &self.bundle
    }

    /// Concrete handles, used by the gRPC server.
    pub fn native_connector(&self) -> NativeConnectorHandle {
        NativeConnectorHandle::new(self.bundle.clone())
    }

    pub fn native_sink_task(&self) -> NativeSinkHandle {
        NativeSinkHandle {
            bundle: self.bundle.clone(),
            task: None,
            ctx: SinkTaskContext::new(),
        }
    }

    pub fn native_source_task(&self) -> NativeSourceHandle {
        NativeSourceHandle {
            bundle: self.bundle.clone(),
            task: None,
        }
    }
}

fn unknown(class: &str) -> ConnectError {
    ConnectError::new(format!(
        "Failed to find any class that implements Connector and which name matches {class}"
    ))
}

#[async_trait]
impl Plugin for NativePlugin {
    fn transport(&self) -> &'static str {
        "native"
    }

    fn location(&self) -> String {
        format!("builtin:{}", self.name)
    }

    fn descriptors(&self) -> Vec<ConnectorDescriptor> {
        self.bundle.descriptors()
    }

    async fn validate(&self, class: &str, config: &ConfigMap) -> ConnectResult<Vec<ConfigValue>> {
        let reg = self.bundle.find(class).ok_or_else(|| unknown(class))?;
        Ok(validate_against(&reg.descriptor.config_keys, config))
    }

    async fn connector(&self) -> ConnectResult<Box<dyn ConnectorHandle>> {
        Ok(Box::new(self.native_connector()))
    }

    async fn sink_task(&self) -> ConnectResult<Box<dyn SinkTaskHandle>> {
        Ok(Box::new(self.native_sink_task()))
    }

    async fn source_task(&self) -> ConnectResult<Box<dyn SourceTaskHandle>> {
        Ok(Box::new(self.native_source_task()))
    }
}

/// Connector instance running in-process.
pub struct NativeConnectorHandle {
    bundle: PluginBundle,
    connector: Option<Box<dyn Connector>>,
    events_tx: mpsc::UnboundedSender<()>,
    events_rx: Option<mpsc::UnboundedReceiver<()>>,
}

impl NativeConnectorHandle {
    fn new(bundle: PluginBundle) -> Self {
        let (events_tx, events_rx) = mpsc::unbounded_channel();
        NativeConnectorHandle {
            bundle,
            connector: None,
            events_tx,
            events_rx: Some(events_rx),
        }
    }
}

#[async_trait]
impl ConnectorHandle for NativeConnectorHandle {
    async fn start(&mut self, class: &str, _name: &str, config: &ConfigMap) -> ConnectResult<()> {
        let reg = self.bundle.find(class).ok_or_else(|| unknown(class))?;
        let mut c = (reg.connector)();
        c.start(
            ConnectorContext::new(self.events_tx.clone()),
            config.clone(),
        )
        .await?;
        self.connector = Some(c);
        Ok(())
    }

    async fn task_configs(&mut self, max_tasks: u32) -> ConnectResult<Vec<ConfigMap>> {
        self.connector
            .as_mut()
            .ok_or_else(|| ConnectError::new("connector not started"))?
            .task_configs(max_tasks)
            .await
    }

    async fn stop(&mut self) -> ConnectResult<()> {
        match self.connector.take() {
            Some(mut c) => c.stop().await,
            None => Ok(()),
        }
    }

    fn take_reconfiguration_events(&mut self) -> Option<mpsc::UnboundedReceiver<()>> {
        self.events_rx.take()
    }
}

/// Sink task running in-process.
pub struct NativeSinkHandle {
    bundle: PluginBundle,
    task: Option<Box<dyn SinkTask>>,
    ctx: SinkTaskContext,
}

impl NativeSinkHandle {
    fn task(&mut self) -> ConnectResult<&mut Box<dyn SinkTask>> {
        self.task
            .as_mut()
            .ok_or_else(|| ConnectError::new("sink task not started"))
    }

    fn finish<T>(&self, r: ConnectResult<T>) -> ConnectResult<(T, SinkContextActions)> {
        let actions = self.ctx.take_actions();
        match r {
            Ok(v) => Ok((v, actions)),
            Err(mut e) => {
                e.retry_after_ms = actions.retry_timeout_ms;
                Err(e)
            }
        }
    }
}

#[async_trait]
impl SinkTaskHandle for NativeSinkHandle {
    async fn start(
        &mut self,
        class: &str,
        _connector: &str,
        _task_id: i32,
        config: &ConfigMap,
    ) -> ConnectResult<SinkContextActions> {
        let reg = self.bundle.find(class).ok_or_else(|| unknown(class))?;
        let TaskFactory::Sink(factory) = &reg.task else {
            return Err(ConnectError::new(format!(
                "{class} is not a sink connector"
            )));
        };
        let mut task = factory();
        let r = task.start(self.ctx.clone(), config.clone()).await;
        self.task = Some(task);
        self.finish(r).map(|(_, a)| a)
    }

    async fn open(&mut self, partitions: &[TopicPartition]) -> ConnectResult<SinkContextActions> {
        let mut assigned = self.ctx.assignment();
        assigned.extend_from_slice(partitions);
        self.ctx.set_assignment(assigned);
        let r = self.task()?.open(partitions).await;
        self.finish(r).map(|(_, a)| a)
    }

    async fn close(&mut self, partitions: &[TopicPartition]) -> ConnectResult<SinkContextActions> {
        let r = self.task()?.close(partitions).await;
        let mut assigned = self.ctx.assignment();
        assigned.retain(|tp| !partitions.contains(tp));
        self.ctx.set_assignment(assigned);
        self.finish(r).map(|(_, a)| a)
    }

    async fn put(&mut self, records: Vec<ConnectRecord>) -> ConnectResult<SinkContextActions> {
        let r = self.task()?.put(records).await;
        self.finish(r).map(|(_, a)| a)
    }

    async fn pre_commit(
        &mut self,
        offsets: BTreeMap<TopicPartition, i64>,
    ) -> ConnectResult<(BTreeMap<TopicPartition, i64>, SinkContextActions)> {
        let r = self.task()?.pre_commit(offsets).await;
        self.finish(r)
    }

    async fn stop(&mut self) -> ConnectResult<()> {
        match self.task.take() {
            Some(mut t) => t.stop().await,
            None => Ok(()),
        }
    }
}

/// Source task running in-process.
pub struct NativeSourceHandle {
    bundle: PluginBundle,
    task: Option<Box<dyn SourceTask>>,
}

#[async_trait]
impl SourceTaskHandle for NativeSourceHandle {
    async fn start(
        &mut self,
        class: &str,
        _connector: &str,
        _task_id: i32,
        config: &ConfigMap,
        offsets: Vec<(Value, Value)>,
    ) -> ConnectResult<()> {
        let reg = self.bundle.find(class).ok_or_else(|| unknown(class))?;
        let TaskFactory::Source(factory) = &reg.task else {
            return Err(ConnectError::new(format!(
                "{class} is not a source connector"
            )));
        };
        let mut task = factory();
        task.start(SourceTaskContext::new(offsets), config.clone())
            .await?;
        self.task = Some(task);
        Ok(())
    }

    async fn poll(&mut self, max_records: u32) -> ConnectResult<Vec<ConnectRecord>> {
        self.task
            .as_mut()
            .ok_or_else(|| ConnectError::new("source task not started"))?
            .poll(max_records)
            .await
    }

    async fn commit(&mut self, metadata: Vec<RecordMetadata>) -> ConnectResult<()> {
        let task = self
            .task
            .as_mut()
            .ok_or_else(|| ConnectError::new("source task not started"))?;
        for m in &metadata {
            task.commit_record(m).await?;
        }
        task.commit().await
    }

    async fn stop(&mut self) -> ConnectResult<()> {
        match self.task.take() {
            Some(mut t) => t.stop().await,
            None => Ok(()),
        }
    }
}
