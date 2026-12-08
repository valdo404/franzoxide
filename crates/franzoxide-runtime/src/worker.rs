//! Connector and task instances running on this worker.

use std::collections::BTreeMap;
use std::sync::Arc;

use async_trait::async_trait;
use franzoxide_config::{ConfigMap, ConnectorConfig};
use franzoxide_plugin_sdk::host::ConnectorHandle;
use tokio::sync::mpsc;

use crate::plugins::{PluginRegistry, ResolvedConnector};
use crate::store::{ConnectorState, ConnectorTaskId, TargetState};

/// What a status update is about.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StatusTarget {
    Connector(String),
    Task(ConnectorTaskId),
}

/// A state change reported by a running instance.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StatusEvent {
    pub target: StatusTarget,
    pub state: ConnectorState,
    pub trace: Option<String>,
}

/// Channel through which instances report their state.
#[derive(Clone)]
pub struct StatusReporter(mpsc::UnboundedSender<StatusEvent>);

impl StatusReporter {
    pub fn new() -> (Self, mpsc::UnboundedReceiver<StatusEvent>) {
        let (tx, rx) = mpsc::unbounded_channel();
        (StatusReporter(tx), rx)
    }

    pub fn task(&self, id: &ConnectorTaskId, state: ConnectorState, trace: Option<String>) {
        let _ = self.0.send(StatusEvent {
            target: StatusTarget::Task(id.clone()),
            state,
            trace,
        });
    }

    pub fn connector(&self, name: &str, state: ConnectorState, trace: Option<String>) {
        let _ = self.0.send(StatusEvent {
            target: StatusTarget::Connector(name.to_string()),
            state,
            trace,
        });
    }
}

/// Everything needed to run one task.
#[derive(Clone)]
pub struct TaskSpec {
    pub id: ConnectorTaskId,
    pub connector: ResolvedConnector,
    pub connector_config: ConfigMap,
    pub task_config: ConfigMap,
    pub target_state: TargetState,
}

/// Starts task runners (Kafka consumers/producers around plugin tasks).
#[async_trait]
pub trait TaskSpawner: Send + Sync {
    async fn spawn(
        &self,
        spec: TaskSpec,
        reporter: StatusReporter,
    ) -> Result<Box<dyn TaskControl>, String>;
}

/// Control of a running task.
#[async_trait]
pub trait TaskControl: Send + Sync {
    fn set_target_state(&self, state: TargetState);
    async fn stop(self: Box<Self>);
}

struct LocalConnector {
    resolved: ResolvedConnector,
    config: ConfigMap,
    handle: Option<Box<dyn ConnectorHandle>>,
    events: Option<mpsc::UnboundedReceiver<()>>,
}

/// The instances this worker runs.
pub struct Worker {
    registry: Arc<PluginRegistry>,
    spawner: Arc<dyn TaskSpawner>,
    reporter: StatusReporter,
    connectors: BTreeMap<String, LocalConnector>,
    tasks: BTreeMap<ConnectorTaskId, Box<dyn TaskControl>>,
}

fn not_found(class: &str) -> String {
    format!("Failed to find any class that implements Connector and which name matches {class}")
}

impl Worker {
    pub fn new(
        registry: Arc<PluginRegistry>,
        spawner: Arc<dyn TaskSpawner>,
        reporter: StatusReporter,
    ) -> Self {
        Worker {
            registry,
            spawner,
            reporter,
            connectors: BTreeMap::new(),
            tasks: BTreeMap::new(),
        }
    }

    pub fn registry(&self) -> &PluginRegistry {
        &self.registry
    }

    pub fn registry_arc(&self) -> Arc<PluginRegistry> {
        self.registry.clone()
    }

    pub fn has_connector(&self, name: &str) -> bool {
        self.connectors.contains_key(name)
    }

    pub fn has_task(&self, id: &ConnectorTaskId) -> bool {
        self.tasks.contains_key(id)
    }

    pub fn connector_names(&self) -> Vec<String> {
        self.connectors.keys().cloned().collect()
    }

    pub fn task_ids(&self) -> Vec<ConnectorTaskId> {
        self.tasks.keys().cloned().collect()
    }

    /// Registers a connector and starts it unless its target state says
    /// otherwise. Reports its status.
    pub async fn start_connector(&mut self, name: &str, config: &ConfigMap, target: TargetState) {
        self.stop_connector(name).await;
        let class = config.get("connector.class").unwrap_or_default();
        let Some(resolved) = self.registry.resolve(class) else {
            self.reporter
                .connector(name, ConnectorState::Failed, Some(not_found(class)));
            return;
        };
        self.connectors.insert(
            name.to_string(),
            LocalConnector {
                resolved,
                config: config.clone(),
                handle: None,
                events: None,
            },
        );
        self.set_connector_target(name, target).await;
    }

    /// Starts, pauses or stops a local connector instance.
    pub async fn set_connector_target(&mut self, name: &str, target: TargetState) {
        let Some(local) = self.connectors.get_mut(name) else {
            return;
        };
        match target {
            TargetState::Started => {
                if local.handle.is_some() {
                    return;
                }
                let result = async {
                    let mut handle = local.resolved.plugin.connector().await?;
                    handle
                        .start(local.resolved.class(), name, &local.config)
                        .await?;
                    Ok::<_, franzoxide_plugin_sdk::ConnectError>(handle)
                }
                .await;
                match result {
                    Ok(mut handle) => {
                        local.events = handle.take_reconfiguration_events();
                        local.handle = Some(handle);
                        self.reporter.connector(name, ConnectorState::Running, None);
                    }
                    Err(e) => {
                        tracing::error!(
                            connector = name,
                            "connector failed to start: {}",
                            e.message
                        );
                        self.reporter
                            .connector(name, ConnectorState::Failed, Some(e.message));
                    }
                }
            }
            TargetState::Paused | TargetState::Stopped => {
                if let Some(mut h) = local.handle.take()
                    && let Err(e) = h.stop().await
                {
                    tracing::warn!(connector = name, "error stopping connector: {}", e.message);
                }
                local.events = None;
                let state = if target == TargetState::Paused {
                    ConnectorState::Paused
                } else {
                    ConnectorState::Stopped
                };
                self.reporter.connector(name, state, None);
            }
        }
    }

    /// `taskConfigs(tasks.max)` of a started local connector.
    pub async fn task_configs(&mut self, name: &str) -> Result<Vec<ConfigMap>, String> {
        let local = self
            .connectors
            .get_mut(name)
            .ok_or_else(|| format!("connector {name} is not running here"))?;
        let max = ConnectorConfig::from_connect(local.config.clone())
            .map(|c| c.tasks_max)
            .unwrap_or(1);
        let handle = local
            .handle
            .as_mut()
            .ok_or_else(|| format!("connector {name} is not started"))?;
        handle.task_configs(max).await.map_err(|e| e.message)
    }

    pub async fn stop_connector(&mut self, name: &str) {
        if let Some(mut local) = self.connectors.remove(name)
            && let Some(mut h) = local.handle.take()
            && let Err(e) = h.stop().await
        {
            tracing::warn!(connector = name, "error stopping connector: {}", e.message);
        }
    }

    /// Names of local connectors that asked for task reconfiguration.
    pub fn reconfiguration_requests(&mut self) -> Vec<String> {
        let mut out = Vec::new();
        for (name, local) in &mut self.connectors {
            if let Some(rx) = local.events.as_mut() {
                let mut requested = false;
                while rx.try_recv().is_ok() {
                    requested = true;
                }
                if requested {
                    out.push(name.clone());
                }
            }
        }
        out
    }

    pub async fn start_task(
        &mut self,
        id: &ConnectorTaskId,
        connector_config: &ConfigMap,
        task_config: &ConfigMap,
        target: TargetState,
    ) {
        self.stop_task(id).await;
        let class = connector_config.get("connector.class").unwrap_or_default();
        let Some(connector) = self.registry.resolve(class) else {
            self.reporter
                .task(id, ConnectorState::Failed, Some(not_found(class)));
            return;
        };
        let spec = TaskSpec {
            id: id.clone(),
            connector,
            connector_config: connector_config.clone(),
            task_config: task_config.clone(),
            target_state: target,
        };
        match self.spawner.spawn(spec, self.reporter.clone()).await {
            Ok(control) => {
                self.tasks.insert(id.clone(), control);
            }
            Err(e) => {
                tracing::error!(task = %id, "task failed to start: {e}");
                self.reporter.task(id, ConnectorState::Failed, Some(e));
            }
        }
    }

    pub fn set_task_target(&self, id: &ConnectorTaskId, target: TargetState) {
        if let Some(t) = self.tasks.get(id) {
            t.set_target_state(target);
        }
    }

    pub async fn stop_task(&mut self, id: &ConnectorTaskId) {
        if let Some(t) = self.tasks.remove(id) {
            t.stop().await;
        }
    }

    /// Stops every instance (eager rebalance or shutdown).
    pub async fn stop_all(&mut self) {
        let tasks: Vec<_> = std::mem::take(&mut self.tasks).into_values().collect();
        futures::future::join_all(tasks.into_iter().map(|t| t.stop())).await;
        for name in self.connector_names() {
            self.stop_connector(&name).await;
        }
    }
}
