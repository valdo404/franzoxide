//! Task runners: the consumers and producers of the backbone around plugin
//! tasks, with converters, transforms and error handling in the runtime.

mod sink;
mod source;

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use franzoxide_backbone::{Backbone, RawHeaders, StateStore};
use franzoxide_config::{ComponentSpec, ConfigMap, ConnectorConfig, ErrorTolerance, WorkerConfig};
use franzoxide_connect_data::{ConnectRecord, Headers, SchemaRef, Value};
use franzoxide_converters::{
    Converter, HeaderConverter, create_converter, create_header_converter,
};
use franzoxide_plugin_sdk::ConnectorType;
use franzoxide_transforms::TransformChain;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::store::{ConnectorState, TargetState};
use crate::worker::{StatusReporter, TaskControl, TaskSpawner, TaskSpec};

/// Spawns task runners on a backbone, keeping source offsets in a state
/// store.
pub struct BackboneTaskSpawner {
    worker: Arc<WorkerConfig>,
    backbone: Arc<dyn Backbone>,
    state: Arc<dyn StateStore>,
}

impl BackboneTaskSpawner {
    pub fn new(
        worker: Arc<WorkerConfig>,
        backbone: Arc<dyn Backbone>,
        state: Arc<dyn StateStore>,
    ) -> Self {
        BackboneTaskSpawner {
            worker,
            backbone,
            state,
        }
    }
}

#[async_trait]
impl TaskSpawner for BackboneTaskSpawner {
    async fn spawn(
        &self,
        spec: TaskSpec,
        reporter: StatusReporter,
    ) -> Result<Box<dyn TaskControl>, String> {
        let ctx = TaskContext::new(
            self.worker.clone(),
            self.backbone.clone(),
            self.state.clone(),
            spec,
            reporter,
        )?;
        let (state_tx, state_rx) = watch::channel(ctx.spec.target_state);
        let cancel = CancellationToken::new();
        let token = cancel.clone();
        let join = match ctx.spec.connector.connector_type() {
            ConnectorType::Sink => tokio::spawn(sink::run(ctx, state_rx, token)),
            ConnectorType::Source => tokio::spawn(source::run(ctx, state_rx, token)),
        };
        Ok(Box::new(RunningTask {
            state: state_tx,
            cancel,
            join,
            grace: self.worker.task_shutdown_graceful_timeout,
        }))
    }
}

struct RunningTask {
    state: watch::Sender<TargetState>,
    cancel: CancellationToken,
    join: JoinHandle<()>,
    grace: Duration,
}

#[async_trait]
impl TaskControl for RunningTask {
    fn set_target_state(&self, state: TargetState) {
        let _ = self.state.send(state);
    }

    async fn stop(self: Box<Self>) {
        self.cancel.cancel();
        let abort = self.join.abort_handle();
        if tokio::time::timeout(self.grace, self.join).await.is_err() {
            tracing::warn!("task did not stop within the graceful timeout, aborting");
            abort.abort();
        }
    }
}

/// A task that could not start, with its context to report the failure.
pub(crate) type StartError = Box<(TaskContext, String)>;

/// Converters of one connector.
pub(crate) struct Converters {
    pub key: Arc<dyn Converter>,
    pub value: Arc<dyn Converter>,
    pub header: Arc<dyn HeaderConverter>,
}

/// Everything a runner needs, resolved once.
pub(crate) struct TaskContext {
    pub worker: Arc<WorkerConfig>,
    pub backbone: Arc<dyn Backbone>,
    pub state: Arc<dyn StateStore>,
    pub spec: TaskSpec,
    pub config: ConnectorConfig,
    pub converters: Converters,
    pub transforms: TransformChain,
    pub reporter: StatusReporter,
}

impl TaskContext {
    fn new(
        worker: Arc<WorkerConfig>,
        backbone: Arc<dyn Backbone>,
        state: Arc<dyn StateStore>,
        spec: TaskSpec,
        reporter: StatusReporter,
    ) -> Result<Self, String> {
        let config = ConnectorConfig::from_connect(spec.connector_config.clone())
            .map_err(|e| e.to_string())?;
        // The connector's converter and settings over the worker's.
        let resolve = |which: &str, defaults: &ComponentSpec| {
            let own = config.converters.get(which);
            let class = own.class.clone().unwrap_or_else(|| defaults.class.clone());
            (class, defaults.config.merged(&own.config))
        };
        let (class, settings) = resolve("key", &worker.converters.key);
        let key = create_converter(&class, &settings, true).map_err(|e| e.to_string())?;
        let (class, settings) = resolve("value", &worker.converters.value);
        let value = create_converter(&class, &settings, false).map_err(|e| e.to_string())?;
        let (class, settings) = resolve("header", &worker.converters.header);
        let header = create_header_converter(&class, &settings).map_err(|e| e.to_string())?;
        let transforms =
            TransformChain::from_specs(&config.transforms).map_err(|e| e.to_string())?;
        Ok(TaskContext {
            worker,
            backbone,
            state,
            spec,
            config,
            converters: Converters { key, value, header },
            transforms,
            reporter,
        })
    }

    pub fn connector(&self) -> &str {
        &self.spec.id.connector
    }

    pub fn running(&self) {
        self.reporter
            .task(&self.spec.id, ConnectorState::Running, None);
    }

    pub fn paused(&self) {
        self.reporter
            .task(&self.spec.id, ConnectorState::Paused, None);
    }

    pub fn failed(&self, trace: impl Into<String>) {
        let trace = trace.into();
        tracing::error!(task = %self.spec.id, "task failed: {trace}");
        self.reporter
            .task(&self.spec.id, ConnectorState::Failed, Some(trace));
    }

    /// Tolerance `all`: log and skip; `none`: fail.
    pub fn tolerate(&self, stage: &str, error: &str) -> bool {
        match self.config.errors.tolerance {
            ErrorTolerance::All => {
                if self.config.errors.log {
                    tracing::warn!(task = %self.spec.id, stage, "skipping record: {error}");
                }
                true
            }
            ErrorTolerance::None => false,
        }
    }

    /// Backbone client settings: the worker's, then the connector's overrides.
    pub fn client(&self, kind: &str) -> ConfigMap {
        self.worker
            .client_config(kind)
            .merged(&self.config.client_overrides(kind))
    }

    /// Converts the headers of a consumed record to Connect headers.
    pub fn headers_from_raw(&self, topic: &str, raw: &RawHeaders) -> Result<Headers, String> {
        let mut headers = Headers::new();
        for (k, v) in raw {
            let sv = self
                .converters
                .header
                .to_connect_header(topic, k, v.as_deref())
                .map_err(|e| e.to_string())?;
            headers.add(k.clone(), sv.schema, sv.value);
        }
        Ok(headers)
    }

    /// Serializes Connect headers.
    pub fn headers_to_raw(&self, record: &ConnectRecord) -> Result<RawHeaders, String> {
        record
            .headers
            .iter()
            .map(|h| {
                self.converters
                    .header
                    .from_connect_header(&record.topic, &h.key, h.schema.as_ref(), &h.value)
                    .map(|b| (h.key.clone(), b))
                    .map_err(|e| e.to_string())
            })
            .collect()
    }
}

/// Serializes key or value of a record with a converter.
pub(crate) async fn serialize(
    converter: &dyn Converter,
    topic: &str,
    headers: &Headers,
    schema: Option<&SchemaRef>,
    value: &Value,
) -> Result<Option<Vec<u8>>, String> {
    converter
        .from_connect_data(topic, headers, schema, value)
        .await
        .map_err(|e| e.to_string())
}

/// Waits until the target state is `Started` (or cancellation); returns
/// false when cancelled.
pub(crate) async fn wait_started(
    state: &mut watch::Receiver<TargetState>,
    cancel: &CancellationToken,
) -> bool {
    loop {
        if *state.borrow() == TargetState::Started {
            return true;
        }
        tokio::select! {
            _ = cancel.cancelled() => return false,
            r = state.changed() => if r.is_err() { return false },
        }
    }
}
