//! `DistributedHerder`: joins the worker group, runs what the leader assigns,
//! keeps task configs up to date and serves the REST/admin requests.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use franzoxide_config::{ConfigMap, ConnectorConfig};
use franzoxide_plugin_sdk::ConfigValue;
use serde::Serialize;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::time::Instant;

use crate::group::protocol::{Assignment, WorkerState};
use crate::group::{GroupClient, GroupError, assign};
use crate::plugins::PluginInfo;
use crate::store::{
    ConfigChange, ConfigStore, ConnectorState, ConnectorTaskId, RestartRequest, StatusStore,
    StoreError, TargetState, TaskStatus,
};
use crate::worker::{StatusEvent, StatusTarget, Worker};

/// Errors returned to API clients.
#[derive(Debug, thiserror::Error)]
pub enum HerderError {
    #[error("{0}")]
    NotFound(String),
    #[error("{0}")]
    Conflict(String),
    #[error("{0}")]
    BadRequest(String),
    /// The request must be handled by another worker (its URL).
    #[error("request must be handled by {0}")]
    NotOwner(String),
    #[error("{0}")]
    Internal(String),
}

impl From<StoreError> for HerderError {
    fn from(e: StoreError) -> Self {
        HerderError::Internal(e.to_string())
    }
}

pub type HerderResult<T> = Result<T, HerderError>;

/// `ConnectorInfo`.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct ConnectorInfo {
    pub name: String,
    pub config: BTreeMap<String, String>,
    pub tasks: Vec<ConnectorTaskId>,
    #[serde(rename = "type")]
    pub connector_type: String,
}

/// State of a connector or task in `ConnectorStateInfo`.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct StateInfo {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<u32>,
    pub state: String,
    pub worker_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub trace: Option<String>,
}

/// `ConnectorStateInfo`.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct ConnectorStatusInfo {
    pub name: String,
    pub connector: StateInfo,
    pub tasks: Vec<StateInfo>,
    #[serde(rename = "type")]
    pub connector_type: String,
}

/// `ConfigInfos` (validation result).
#[derive(Debug, Clone, PartialEq)]
pub struct Validation {
    pub class: String,
    pub keys: Vec<franzoxide_plugin_sdk::ConfigKey>,
    pub values: Vec<ConfigValue>,
    pub error_count: usize,
}

type Reply<T> = oneshot::Sender<HerderResult<T>>;

enum Command {
    ServerInfo(Reply<(String, String)>),
    Connectors(Reply<Vec<String>>),
    ConnectorInfo(String, Reply<ConnectorInfo>),
    ConnectorStatus(String, Reply<ConnectorStatusInfo>),
    TaskStatus(ConnectorTaskId, Reply<StateInfo>),
    PutConnectorConfig {
        name: String,
        config: ConfigMap,
        allow_replace: bool,
        initial_state: Option<TargetState>,
        reply: Reply<(bool, ConnectorInfo)>,
    },
    DeleteConnector(String, Reply<()>),
    SetTargetState(String, TargetState, Reply<()>),
    RestartConnector(RestartRequest, Reply<()>),
    RestartTask(ConnectorTaskId, Reply<()>),
    TaskConfigs(String, Reply<Vec<(ConnectorTaskId, ConfigMap)>>),
    Validate(String, ConfigMap, Reply<Validation>),
    Plugins(Reply<Vec<PluginInfo>>),
}

/// Cheap, cloneable access to a running herder.
#[derive(Clone)]
pub struct HerderHandle {
    tx: mpsc::Sender<Command>,
}

impl HerderHandle {
    async fn call<T>(&self, make: impl FnOnce(Reply<T>) -> Command) -> HerderResult<T> {
        let (tx, rx) = oneshot::channel();
        self.tx
            .send(make(tx))
            .await
            .map_err(|_| HerderError::Internal("herder is not running".into()))?;
        rx.await
            .map_err(|_| HerderError::Internal("herder stopped".into()))?
    }

    /// (worker id, Kafka cluster id or group id)
    pub async fn server_info(&self) -> HerderResult<(String, String)> {
        self.call(Command::ServerInfo).await
    }

    pub async fn connectors(&self) -> HerderResult<Vec<String>> {
        self.call(Command::Connectors).await
    }

    pub async fn connector_info(&self, name: &str) -> HerderResult<ConnectorInfo> {
        self.call(|r| Command::ConnectorInfo(name.into(), r)).await
    }

    pub async fn connector_status(&self, name: &str) -> HerderResult<ConnectorStatusInfo> {
        self.call(|r| Command::ConnectorStatus(name.into(), r))
            .await
    }

    pub async fn task_status(&self, id: &ConnectorTaskId) -> HerderResult<StateInfo> {
        self.call(|r| Command::TaskStatus(id.clone(), r)).await
    }

    /// Creates or updates a connector; returns whether it was created.
    pub async fn put_connector_config(
        &self,
        name: &str,
        config: ConfigMap,
        allow_replace: bool,
        initial_state: Option<TargetState>,
    ) -> HerderResult<(bool, ConnectorInfo)> {
        self.call(|reply| Command::PutConnectorConfig {
            name: name.into(),
            config,
            allow_replace,
            initial_state,
            reply,
        })
        .await
    }

    pub async fn delete_connector(&self, name: &str) -> HerderResult<()> {
        self.call(|r| Command::DeleteConnector(name.into(), r))
            .await
    }

    pub async fn set_target_state(&self, name: &str, state: TargetState) -> HerderResult<()> {
        self.call(|r| Command::SetTargetState(name.into(), state, r))
            .await
    }

    pub async fn restart_connector(&self, request: RestartRequest) -> HerderResult<()> {
        self.call(|r| Command::RestartConnector(request, r)).await
    }

    pub async fn restart_task(&self, id: &ConnectorTaskId) -> HerderResult<()> {
        self.call(|r| Command::RestartTask(id.clone(), r)).await
    }

    pub async fn task_configs(
        &self,
        name: &str,
    ) -> HerderResult<Vec<(ConnectorTaskId, ConfigMap)>> {
        self.call(|r| Command::TaskConfigs(name.into(), r)).await
    }

    pub async fn validate(&self, class: &str, config: ConfigMap) -> HerderResult<Validation> {
        self.call(|r| Command::Validate(class.into(), config, r))
            .await
    }

    pub async fn plugins(&self) -> HerderResult<Vec<PluginInfo>> {
        self.call(Command::Plugins).await
    }
}

/// Herder settings.
#[derive(Debug, Clone)]
pub struct HerderConfig {
    /// `host:port` this worker advertises (status `worker_id`).
    pub worker_id: String,
    /// REST URL advertised to the group.
    pub url: String,
    pub cluster_id: String,
    pub heartbeat_interval: Duration,
    /// How often the internal topics are re-read.
    pub refresh_interval: Duration,
}

/// The herder state, owned by its task.
pub struct Herder {
    config: HerderConfig,
    group: Box<dyn GroupClient>,
    configs: ConfigStore,
    statuses: StatusStore,
    worker: Worker,
    status_rx: mpsc::UnboundedReceiver<StatusEvent>,
    commands: mpsc::Receiver<Command>,
    generation: i32,
    assignment: Assignment,
    member_id: String,
    need_rejoin: bool,
    last_heartbeat: Instant,
    /// Config changes read but not applied yet.
    pending: Vec<ConfigChange>,
}

impl Herder {
    pub fn new(
        config: HerderConfig,
        group: Box<dyn GroupClient>,
        configs: ConfigStore,
        statuses: StatusStore,
        worker: Worker,
        status_rx: mpsc::UnboundedReceiver<StatusEvent>,
    ) -> (Self, HerderHandle) {
        let (tx, commands) = mpsc::channel(64);
        (
            Herder {
                config,
                group,
                configs,
                statuses,
                worker,
                status_rx,
                commands,
                generation: -1,
                assignment: Assignment::default(),
                member_id: String::new(),
                need_rejoin: true,
                last_heartbeat: Instant::now(),
                pending: Vec::new(),
            },
            HerderHandle { tx },
        )
    }

    /// Runs until `shutdown` turns true, then stops everything and leaves
    /// the group.
    pub async fn run(mut self, mut shutdown: watch::Receiver<bool>) {
        if let Err(e) = self.refresh().await {
            tracing::error!("cannot read internal topics: {e}");
        }
        let mut tick = tokio::time::interval(self.config.refresh_interval);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut backoff = Duration::from_millis(100);
        loop {
            if *shutdown.borrow() {
                break;
            }
            if self.need_rejoin {
                match self.rebalance().await {
                    Ok(()) => backoff = Duration::from_millis(100),
                    Err(e) => {
                        tracing::warn!("rebalance failed: {e}");
                        tokio::select! {
                            _ = tokio::time::sleep(backoff) => {}
                            _ = shutdown.changed() => {}
                        }
                        backoff = (backoff * 2).min(Duration::from_secs(5));
                        continue;
                    }
                }
            }
            tokio::select! {
                // Statuses first, so requests see the latest ones.
                biased;
                _ = shutdown.changed() => {}
                Some(ev) = self.status_rx.recv() => self.write_status(ev).await,
                Some(cmd) = self.commands.recv() => self.handle(cmd).await,
                _ = tick.tick() => self.tick().await,
            }
        }
        self.worker.stop_all().await;
        while let Ok(ev) = self.status_rx.try_recv() {
            self.write_status(ev).await;
        }
        if let Err(e) = self.group.leave().await {
            tracing::warn!("leave group failed: {e}");
        }
    }

    /// Re-reads the internal topics; config changes are queued for
    /// [`Self::apply_pending`].
    async fn refresh(&mut self) -> Result<(), StoreError> {
        let changes = self.configs.refresh().await?;
        self.pending.extend(changes);
        self.statuses.refresh().await?;
        Ok(())
    }

    /// Refreshes and applies every queued change.
    async fn sync_changes(&mut self) -> Result<(), StoreError> {
        self.refresh().await?;
        while !self.pending.is_empty() {
            for c in std::mem::take(&mut self.pending) {
                self.apply_change(c).await;
            }
            // Our own reactions (task configs...) may have queued more.
            self.refresh().await?;
        }
        Ok(())
    }

    // -----------------------------------------------------------------
    // Group
    // -----------------------------------------------------------------

    async fn rebalance(&mut self) -> Result<(), String> {
        // Eager protocol: everything is revoked before joining.
        self.worker.stop_all().await;
        self.assignment = Assignment::default();
        self.refresh().await.map_err(|e| e.to_string())?;
        let metadata = WorkerState {
            url: self.config.url.clone(),
            config_offset: self.configs.snapshot().offset,
        }
        .encode();
        // An expired member id is reset by the client: rejoin as a new member.
        let mut attempts = 0;
        let join = loop {
            match self.group.join(metadata.clone()).await {
                Ok(j) => break j,
                Err(GroupError::UnknownMember) if attempts < 3 => {
                    attempts += 1;
                    tracing::info!("member id expired, rejoining as a new member");
                }
                Err(e) => return Err(e.to_string()),
            }
        };
        let assignments = if join.is_leader() {
            self.refresh().await.map_err(|e| e.to_string())?;
            let members: BTreeMap<String, WorkerState> = join
                .members
                .iter()
                .filter_map(|(id, md)| Some((id.clone(), WorkerState::decode(md.clone()).ok()?)))
                .collect();
            assign(&join.member_id, &members, self.configs.snapshot())
                .into_iter()
                .map(|(id, a)| (id, a.encode()))
                .collect()
        } else {
            Vec::new()
        };
        let bytes = self
            .group
            .sync(join.generation, assignments)
            .await
            .map_err(|e| e.to_string())?;
        let assignment = Assignment::decode(bytes).map_err(|e| e.to_string())?;
        // Catch up with the leader's view of the config topic.
        let deadline = Instant::now() + Duration::from_secs(30);
        while self.configs.snapshot().offset < assignment.config_offset {
            if Instant::now() > deadline {
                return Err("could not catch up with the config topic".into());
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
            self.refresh().await.map_err(|e| e.to_string())?;
        }
        if assignment.failed() {
            return Err("leader's config is outdated (CONFIG_MISMATCH)".into());
        }
        // The assignment reflects every change read so far, except restarts.
        self.pending
            .retain(|c| matches!(c, ConfigChange::Restart(_)));
        self.generation = join.generation;
        self.member_id = join.member_id;
        self.need_rejoin = false;
        self.last_heartbeat = Instant::now();
        tracing::info!(
            generation = self.generation,
            leader = %assignment.leader,
            connectors = ?assignment.connectors,
            tasks = assignment.tasks.len(),
            "joined group"
        );
        self.assignment = assignment;
        self.start_assigned().await;
        Ok(())
    }

    async fn start_assigned(&mut self) {
        for name in self.assignment.connectors.clone() {
            self.start_connector(&name).await;
        }
        for id in self.assignment.tasks.clone() {
            self.start_task(&id).await;
        }
    }

    async fn start_connector(&mut self, name: &str) {
        let snap = self.configs.snapshot();
        let (Some(config), Some(target)) =
            (snap.connectors.get(name).cloned(), snap.target_state(name))
        else {
            return;
        };
        self.worker.start_connector(name, &config, target).await;
        self.reconcile_task_configs(name).await;
    }

    async fn start_task(&mut self, id: &ConnectorTaskId) {
        let snap = self.configs.snapshot();
        let (Some(cc), Some(tc), Some(target)) = (
            snap.connectors.get(&id.connector).cloned(),
            snap.task_config(id).cloned(),
            snap.target_state(&id.connector),
        ) else {
            return;
        };
        self.worker.start_task(id, &cc, &tc, target).await;
    }

    /// Writes a new task generation when the local connector's task configs
    /// differ from the committed ones (or empty ones when stopped).
    async fn reconcile_task_configs(&mut self, name: &str) {
        if !self.worker.has_connector(name) {
            return;
        }
        let snap = self.configs.snapshot();
        let wanted = match snap.target_state(name) {
            Some(TargetState::Started) => match self.worker.task_configs(name).await {
                Ok(c) => c,
                Err(e) => {
                    tracing::error!(connector = name, "taskConfigs failed: {e}");
                    self.statuses
                        .put_connector(
                            name,
                            &TaskStatus::failed(&self.config.worker_id, self.generation, e),
                        )
                        .await
                        .ok();
                    return;
                }
            },
            Some(TargetState::Stopped) => Vec::new(),
            _ => return,
        };
        let current: Vec<ConfigMap> = snap
            .tasks(name)
            .iter()
            .filter_map(|id| snap.task_config(id).cloned())
            .collect();
        if current != wanted || snap.inconsistent.contains(name) {
            tracing::info!(
                connector = name,
                tasks = wanted.len(),
                "writing task configs"
            );
            if let Err(e) = self.configs.put_task_configs(name, &wanted).await {
                tracing::error!(connector = name, "cannot write task configs: {e}");
            }
        }
    }

    async fn tick(&mut self) {
        tracing::trace!(generation = self.generation, "tick");
        if self.last_heartbeat.elapsed() >= self.config.heartbeat_interval {
            self.last_heartbeat = Instant::now();
            match self.group.heartbeat(self.generation).await {
                Ok(()) => {}
                Err(GroupError::Rebalance | GroupError::UnknownMember) => {
                    tracing::info!("rebalance requested by the group");
                    self.need_rejoin = true;
                    return;
                }
                Err(e) => tracing::warn!("heartbeat failed: {e}"),
            }
        }
        if let Err(e) = self.sync_changes().await {
            tracing::warn!("cannot refresh internal topics: {e}");
        }
        for name in self.worker.reconfiguration_requests() {
            self.reconcile_task_configs(&name).await;
        }
    }

    async fn apply_change(&mut self, change: ConfigChange) {
        tracing::debug!(?change, "config change");
        match change {
            ConfigChange::ConnectorConfig(name) => {
                if self.worker.has_connector(&name) {
                    // Reconfiguration of a connector we own.
                    self.start_connector(&name).await;
                } else if !self.assignment.connectors.contains(&name) {
                    self.need_rejoin = true;
                }
            }
            ConfigChange::ConnectorRemoved(name) => {
                self.worker.stop_connector(&name).await;
                for id in self.worker.task_ids() {
                    if id.connector == name {
                        self.worker.stop_task(&id).await;
                    }
                }
                self.need_rejoin = true;
            }
            ConfigChange::TaskConfigs(_) => self.need_rejoin = true,
            ConfigChange::TargetState(name) => {
                let Some(target) = self.configs.snapshot().target_state(&name) else {
                    return;
                };
                if self.worker.has_connector(&name) {
                    self.worker.set_connector_target(&name, target).await;
                    self.reconcile_task_configs(&name).await;
                }
                for id in self.worker.task_ids() {
                    if id.connector == name {
                        self.worker.set_task_target(&id, target);
                    }
                }
            }
            ConfigChange::Restart(req) => self.restart(&req).await,
        }
    }

    async fn restart(&mut self, req: &RestartRequest) {
        let failed = |s: Option<&TaskStatus>| s.is_some_and(|s| s.state == ConnectorState::Failed);
        if self.worker.has_connector(&req.connector)
            && (!req.only_failed || failed(self.statuses.connector(&req.connector)))
        {
            tracing::info!(connector = %req.connector, "restarting connector");
            self.write_status(StatusEvent {
                target: StatusTarget::Connector(req.connector.clone()),
                state: ConnectorState::Restarting,
                trace: None,
            })
            .await;
            self.start_connector(&req.connector).await;
        }
        if req.include_tasks {
            for id in self.worker.task_ids() {
                if id.connector == req.connector
                    && (!req.only_failed || failed(self.statuses.task(&id)))
                {
                    self.start_task(&id).await;
                }
            }
        }
    }

    async fn write_status(&mut self, ev: StatusEvent) {
        let status = TaskStatus {
            state: ev.state,
            trace: ev.trace,
            worker_id: self.config.worker_id.clone(),
            generation: self.generation,
        };
        let result = match &ev.target {
            StatusTarget::Connector(name) => self.statuses.put_connector(name, &status).await,
            StatusTarget::Task(id) => self.statuses.put_task_safe(id, &status).await,
        };
        if let Err(e) = result {
            tracing::warn!("cannot write status: {e}");
        }
    }

    // -----------------------------------------------------------------
    // Requests
    // -----------------------------------------------------------------

    fn connector_type(&self, config: &ConfigMap) -> String {
        config
            .get("connector.class")
            .and_then(|c| self.worker.registry().resolve(c))
            .map(|r| r.connector_type().as_str().to_string())
            .unwrap_or_else(|| "unknown".into())
    }

    fn info(&self, name: &str) -> HerderResult<ConnectorInfo> {
        let snap = self.configs.snapshot();
        let config = snap
            .connectors
            .get(name)
            .ok_or_else(|| HerderError::NotFound(format!("Connector {name} not found")))?;
        Ok(ConnectorInfo {
            name: name.to_string(),
            config: config.0.clone(),
            tasks: snap.tasks(name),
            connector_type: self.connector_type(config),
        })
    }

    fn state_info(&self, id: Option<u32>, status: Option<&TaskStatus>) -> StateInfo {
        match status {
            Some(s) => StateInfo {
                id,
                state: s.state.as_str().to_string(),
                worker_id: s.worker_id.clone(),
                trace: s.trace.clone(),
            },
            None => StateInfo {
                id,
                state: ConnectorState::Unassigned.as_str().to_string(),
                worker_id: String::new(),
                trace: None,
            },
        }
    }

    fn status(&self, name: &str) -> HerderResult<ConnectorStatusInfo> {
        let info = self.info(name)?;
        Ok(ConnectorStatusInfo {
            connector: self.state_info(None, self.statuses.connector(name)),
            tasks: info
                .tasks
                .iter()
                .map(|id| self.state_info(Some(id.task), self.statuses.task(id)))
                .collect(),
            name: info.name,
            connector_type: info.connector_type,
        })
    }
}

/// Validation without borrowing the herder across awaits.
async fn validate(
    registry: Arc<crate::plugins::PluginRegistry>,
    class: &str,
    config: &ConfigMap,
) -> HerderResult<Validation> {
    {
        let resolved = registry.resolve(class).ok_or_else(|| {
            HerderError::BadRequest(format!(
                "Failed to find any class that implements Connector and which name matches {class}"
            ))
        })?;
        let mut values = resolved
            .plugin
            .validate(resolved.class(), config)
            .await
            .map_err(|e| HerderError::BadRequest(e.message))?;
        if let Err(e) = ConnectorConfig::from_connect(config.clone()) {
            values.push(ConfigValue {
                name: "connector".into(),
                value: None,
                recommended_values: Vec::new(),
                errors: vec![e.to_string()],
                visible: true,
            });
        }
        let error_count = values.iter().map(|v| v.errors.len()).sum();
        Ok(Validation {
            class: resolved.class().to_string(),
            keys: resolved.descriptor.config_keys.clone(),
            values,
            error_count,
        })
    }
}

impl Herder {
    async fn put_config(
        &mut self,
        name: String,
        mut config: ConfigMap,
        allow_replace: bool,
        initial_state: Option<TargetState>,
    ) -> HerderResult<(bool, ConnectorInfo)> {
        self.refresh().await?;
        let exists = self.configs.snapshot().contains(&name);
        if exists && !allow_replace {
            return Err(HerderError::Conflict(format!(
                "Connector {name} already exists"
            )));
        }
        config.insert("name", name.clone());
        let class = config
            .get("connector.class")
            .unwrap_or_default()
            .to_string();
        let validation = validate(self.worker.registry_arc(), &class, &config).await?;
        if validation.error_count > 0 {
            let messages: Vec<String> = validation
                .values
                .iter()
                .flat_map(|v| {
                    v.errors
                        .iter()
                        .map(move |e| format!("Invalid value for {}: {e}", v.name))
                })
                .collect();
            return Err(HerderError::BadRequest(format!(
                "Connector configuration is invalid and contains the following {} error(s):\n{}\nYou can also find the above list of errors at the endpoint `/connector-plugins/{{connectorType}}/config/validate`",
                validation.error_count,
                messages.join("\n")
            )));
        }
        let initial = if exists { None } else { initial_state };
        self.configs
            .put_connector_config(&name, &config, initial)
            .await?;
        self.sync_changes().await?;
        Ok((!exists, self.info(&name)?))
    }

    async fn handle(&mut self, cmd: Command) {
        match cmd {
            Command::ServerInfo(r) => {
                let _ = r.send(Ok((
                    self.config.worker_id.clone(),
                    self.config.cluster_id.clone(),
                )));
            }
            Command::Connectors(r) => {
                let _ = r.send(Ok(self
                    .configs
                    .snapshot()
                    .connectors
                    .keys()
                    .cloned()
                    .collect()));
            }
            Command::ConnectorInfo(name, r) => {
                let _ = r.send(self.info(&name));
            }
            Command::ConnectorStatus(name, r) => {
                let _ = r.send(self.status(&name));
            }
            Command::TaskStatus(id, r) => {
                let result = self.info(&id.connector).and_then(|info| {
                    if info.tasks.contains(&id) {
                        Ok(self.state_info(Some(id.task), self.statuses.task(&id)))
                    } else {
                        Err(HerderError::NotFound(format!(
                            "No status found for task {id}"
                        )))
                    }
                });
                let _ = r.send(result);
            }
            Command::PutConnectorConfig {
                name,
                config,
                allow_replace,
                initial_state,
                reply,
            } => {
                let result = self
                    .put_config(name, config, allow_replace, initial_state)
                    .await;
                let _ = reply.send(result);
            }
            Command::DeleteConnector(name, r) => {
                let result = async {
                    self.refresh().await?;
                    let tasks = self.info(&name)?.tasks.len() as u32;
                    self.configs.remove_connector_config(&name).await?;
                    self.statuses.remove_connector(&name, tasks).await?;
                    self.sync_changes().await?;
                    Ok(())
                }
                .await;
                let _ = r.send(result);
            }
            Command::SetTargetState(name, state, r) => {
                let result = async {
                    self.info(&name)?;
                    self.configs.put_target_state(&name, state).await?;
                    self.sync_changes().await?;
                    Ok(())
                }
                .await;
                let _ = r.send(result);
            }
            Command::RestartConnector(req, r) => {
                let result = async {
                    self.info(&req.connector)?;
                    self.configs.put_restart_request(&req).await?;
                    self.sync_changes().await?;
                    Ok(())
                }
                .await;
                let _ = r.send(result);
            }
            Command::RestartTask(id, r) => {
                let result = if !self
                    .info(&id.connector)
                    .is_ok_and(|i| i.tasks.contains(&id))
                {
                    Err(HerderError::NotFound(format!("Task {id} not found")))
                } else if self.worker.has_task(&id) {
                    self.start_task(&id).await;
                    Ok(())
                } else {
                    match self.statuses.task(&id) {
                        Some(s) if s.worker_id != self.config.worker_id => {
                            Err(HerderError::NotOwner(s.worker_id.clone()))
                        }
                        _ => Err(HerderError::Conflict(format!(
                            "Task {id} is not assigned to a running worker"
                        ))),
                    }
                };
                let _ = r.send(result);
            }
            Command::TaskConfigs(name, r) => {
                let result = self.info(&name).map(|info| {
                    let snap = self.configs.snapshot();
                    info.tasks
                        .into_iter()
                        .filter_map(|id| snap.task_config(&id).cloned().map(|c| (id, c)))
                        .collect()
                });
                let _ = r.send(result);
            }
            Command::Validate(class, config, r) => {
                let _ = r.send(validate(self.worker.registry_arc(), &class, &config).await);
            }
            Command::Plugins(r) => {
                let _ = r.send(Ok(self.worker.registry().list()));
            }
        }
    }
}

/// Builds a herder with its worker and stores.
pub struct HerderParts {
    pub config: HerderConfig,
    pub group: Box<dyn GroupClient>,
    pub configs: ConfigStore,
    pub statuses: StatusStore,
    pub registry: Arc<crate::plugins::PluginRegistry>,
    pub spawner: Arc<dyn crate::worker::TaskSpawner>,
}

impl HerderParts {
    pub fn build(self) -> (Herder, HerderHandle) {
        let (reporter, status_rx) = crate::worker::StatusReporter::new();
        let worker = Worker::new(self.registry, self.spawner, reporter);
        Herder::new(
            self.config,
            self.group,
            self.configs,
            self.statuses,
            worker,
            status_rx,
        )
    }
}
