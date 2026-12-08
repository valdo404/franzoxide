//! `config.storage.topic`, as written by `KafkaConfigBackingStore`:
//!
//! | key                        | value                                         |
//! |----------------------------|-----------------------------------------------|
//! | `connector-<name>`         | `{"properties": {...}}`, tombstone = deleted  |
//! | `task-<name>-<n>`          | `{"properties": {...}}`                       |
//! | `commit-<name>`            | `{"tasks": <count>}`                          |
//! | `target-state-<name>`      | `{"state": "PAUSED", "state.v2": "STOPPED"}`  |
//! | `restart-connector-<name>` | `{"include-tasks": b, "only-failed": b}`      |
//! | `task-count-record-<name>` | `{"task-count": <count>}`                     |
//! | `session-key`              | `{"key", "algorithm", "creation-timestamp"}`  |
//!
//! Task configs only become visible when their `commit-` record is read, and
//! only if every task of the generation was written before it.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::Arc;

use franzoxide_config::ConfigMap;
use serde_json::{Value as Json, json};

use super::{StoreError, StoreResult};
use franzoxide_backbone::{LogPosition, LogRecord, TopicLog};

const CONNECTOR_PREFIX: &str = "connector-";
const TASK_PREFIX: &str = "task-";
const COMMIT_PREFIX: &str = "commit-";
const TARGET_STATE_PREFIX: &str = "target-state-";
const RESTART_PREFIX: &str = "restart-connector-";
const TASK_COUNT_PREFIX: &str = "task-count-record-";
const SESSION_KEY: &str = "session-key";
const LOGGER_PREFIX: &str = "logger-cluster-";

/// `ConnectorTaskId`.
#[derive(
    Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
pub struct ConnectorTaskId {
    pub connector: String,
    pub task: u32,
}

impl ConnectorTaskId {
    pub fn new(connector: impl Into<String>, task: u32) -> Self {
        ConnectorTaskId {
            connector: connector.into(),
            task,
        }
    }
}

impl fmt::Display for ConnectorTaskId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}-{}", self.connector, self.task)
    }
}

/// `TargetState`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum TargetState {
    Started,
    Paused,
    Stopped,
}

impl TargetState {
    pub fn as_str(self) -> &'static str {
        match self {
            TargetState::Started => "STARTED",
            TargetState::Paused => "PAUSED",
            TargetState::Stopped => "STOPPED",
        }
    }

    fn parse(s: &str) -> Option<Self> {
        match s {
            "STARTED" => Some(TargetState::Started),
            "PAUSED" => Some(TargetState::Paused),
            "STOPPED" => Some(TargetState::Stopped),
            _ => None,
        }
    }
}

/// A restart request (`RestartRequest`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RestartRequest {
    pub connector: String,
    pub include_tasks: bool,
    pub only_failed: bool,
}

/// What a refresh of the config topic changed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConfigChange {
    ConnectorConfig(String),
    ConnectorRemoved(String),
    TaskConfigs(String),
    TargetState(String),
    Restart(RestartRequest),
}

/// Snapshot of the config topic (`ClusterConfigState`).
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ClusterConfigState {
    /// Offset of the last record applied (sum over partitions, -1 if empty).
    pub offset: i64,
    pub connectors: BTreeMap<String, ConfigMap>,
    pub target_states: BTreeMap<String, TargetState>,
    pub task_configs: BTreeMap<ConnectorTaskId, ConfigMap>,
    pub task_counts: BTreeMap<String, u32>,
    /// Connectors whose last task generation was incomplete.
    pub inconsistent: BTreeSet<String>,
    /// Task count of the last fenced generation (exactly-once source).
    pub fenced_task_counts: BTreeMap<String, u32>,
    pub session_key: Option<Json>,
}

impl ClusterConfigState {
    pub fn contains(&self, connector: &str) -> bool {
        self.connectors.contains_key(connector)
    }

    pub fn target_state(&self, connector: &str) -> Option<TargetState> {
        self.connectors.contains_key(connector).then(|| {
            self.target_states
                .get(connector)
                .copied()
                .unwrap_or(TargetState::Started)
        })
    }

    pub fn task_count(&self, connector: &str) -> u32 {
        self.task_counts.get(connector).copied().unwrap_or(0)
    }

    pub fn tasks(&self, connector: &str) -> Vec<ConnectorTaskId> {
        (0..self.task_count(connector))
            .map(|i| ConnectorTaskId::new(connector, i))
            .collect()
    }

    pub fn task_config(&self, id: &ConnectorTaskId) -> Option<&ConfigMap> {
        self.task_configs.get(id)
    }

    pub fn all_tasks(&self) -> Vec<ConnectorTaskId> {
        self.connectors.keys().flat_map(|c| self.tasks(c)).collect()
    }
}

/// Reads and writes `config.storage.topic`.
pub struct ConfigStore {
    log: Arc<dyn TopicLog>,
    position: LogPosition,
    state: ClusterConfigState,
    /// Task configs read but not yet committed.
    deferred: BTreeMap<String, BTreeMap<u32, ConfigMap>>,
}

fn encode(v: &Json) -> Option<Vec<u8>> {
    Some(serde_json::to_vec(v).expect("serializable"))
}

fn properties(config: &ConfigMap) -> Json {
    json!({ "properties": config.0 })
}

impl ConfigStore {
    pub fn new(log: Arc<dyn TopicLog>) -> Self {
        ConfigStore {
            log,
            position: LogPosition::new(),
            state: ClusterConfigState {
                offset: -1,
                ..Default::default()
            },
            deferred: BTreeMap::new(),
        }
    }

    pub fn snapshot(&self) -> &ClusterConfigState {
        &self.state
    }

    /// Reads the topic to its end and applies the new records.
    pub async fn refresh(&mut self) -> StoreResult<Vec<ConfigChange>> {
        let records = self.log.read_to_end(&mut self.position).await?;
        let mut changes = Vec::new();
        for r in &records {
            if let Some(c) = self.apply(r)? {
                changes.push(c);
            }
        }
        if !records.is_empty() {
            self.state.offset = self.position.values().sum::<i64>() - 1;
        }
        Ok(changes)
    }

    fn corrupt(&self, key: &str, message: impl Into<String>) -> StoreError {
        StoreError::Corrupt {
            topic: self.log.topic().to_string(),
            key: key.to_string(),
            message: message.into(),
        }
    }

    fn apply(&mut self, record: &LogRecord) -> StoreResult<Option<ConfigChange>> {
        let key = record.key_str();
        tracing::trace!(%key, offset = record.offset, "config record");
        let value: Option<Json> = match &record.value {
            None => None,
            Some(bytes) => {
                Some(serde_json::from_slice(bytes).map_err(|e| self.corrupt(&key, e.to_string()))?)
            }
        };
        let props = |v: &Option<Json>| -> Option<ConfigMap> {
            let obj = v.as_ref()?.get("properties")?.as_object()?;
            Some(
                obj.iter()
                    .map(|(k, v)| {
                        let s = match v {
                            Json::String(s) => s.clone(),
                            Json::Null => String::new(),
                            other => other.to_string(),
                        };
                        (k.clone(), s)
                    })
                    .collect(),
            )
        };

        if let Some(name) = key.strip_prefix(TASK_COUNT_PREFIX) {
            if let Some(n) = value.as_ref().and_then(|v| v.get("task-count")?.as_u64()) {
                self.state
                    .fenced_task_counts
                    .insert(name.to_string(), n as u32);
            }
            return Ok(None);
        }
        if let Some(name) = key.strip_prefix(CONNECTOR_PREFIX) {
            let name = name.to_string();
            return Ok(Some(match props(&value) {
                Some(config) => {
                    self.state.connectors.insert(name.clone(), config);
                    ConfigChange::ConnectorConfig(name)
                }
                None => {
                    self.state.connectors.remove(&name);
                    self.state.target_states.remove(&name);
                    self.state.task_configs.retain(|id, _| id.connector != name);
                    self.state.task_counts.remove(&name);
                    self.state.inconsistent.remove(&name);
                    self.deferred.remove(&name);
                    ConfigChange::ConnectorRemoved(name)
                }
            }));
        }
        if let Some(rest) = key.strip_prefix(TASK_PREFIX) {
            let Some((name, n)) = rest.rsplit_once('-') else {
                return Err(self.corrupt(&key, "invalid task id"));
            };
            let n: u32 = n
                .parse()
                .map_err(|_| self.corrupt(&key, "invalid task number"))?;
            match props(&value) {
                Some(config) => {
                    self.deferred
                        .entry(name.to_string())
                        .or_default()
                        .insert(n, config);
                }
                None => tracing::debug!(%key, "ignoring task config tombstone"),
            }
            return Ok(None);
        }
        if let Some(name) = key.strip_prefix(COMMIT_PREFIX) {
            let name = name.to_string();
            let Some(count) = value.as_ref().and_then(|v| v.get("tasks")?.as_u64()) else {
                return Err(self.corrupt(&key, "missing 'tasks' in commit record"));
            };
            let count = count as u32;
            let deferred = self.deferred.remove(&name).unwrap_or_default();
            let complete = (0..count).all(|i| deferred.contains_key(&i));
            if !complete {
                tracing::warn!(connector = %name, "incomplete task configs, ignoring commit");
                self.state.inconsistent.insert(name);
                return Ok(None);
            }
            self.state.task_configs.retain(|id, _| id.connector != name);
            for (i, config) in deferred {
                if i < count {
                    self.state
                        .task_configs
                        .insert(ConnectorTaskId::new(name.clone(), i), config);
                }
            }
            self.state.task_counts.insert(name.clone(), count);
            self.state.inconsistent.remove(&name);
            return Ok(Some(ConfigChange::TaskConfigs(name)));
        }
        if let Some(name) = key.strip_prefix(TARGET_STATE_PREFIX) {
            let name = name.to_string();
            match value {
                None => {
                    self.state.target_states.remove(&name);
                    return Ok(None);
                }
                Some(v) => {
                    let s = v
                        .get("state.v2")
                        .and_then(Json::as_str)
                        .or_else(|| v.get("state").and_then(Json::as_str))
                        .and_then(TargetState::parse)
                        .ok_or_else(|| self.corrupt(&key, "invalid target state"))?;
                    self.state.target_states.insert(name.clone(), s);
                    return Ok(Some(ConfigChange::TargetState(name)));
                }
            }
        }
        if let Some(name) = key.strip_prefix(RESTART_PREFIX) {
            let Some(v) = value else { return Ok(None) };
            let flag = |k: &str| v.get(k).and_then(Json::as_bool).unwrap_or(false);
            return Ok(Some(ConfigChange::Restart(RestartRequest {
                connector: name.to_string(),
                include_tasks: flag("include-tasks"),
                only_failed: flag("only-failed"),
            })));
        }
        if key == SESSION_KEY {
            self.state.session_key = value;
            return Ok(None);
        }
        if key.starts_with(LOGGER_PREFIX) {
            return Ok(None);
        }
        tracing::warn!(%key, "unknown record in config topic, ignoring");
        Ok(None)
    }

    async fn send(&self, key: String, value: Option<Json>) -> StoreResult<()> {
        self.log
            .send(key.into_bytes(), value.as_ref().and_then(encode))
            .await?;
        Ok(())
    }

    /// Creates or updates a connector config, optionally with its initial
    /// target state (written first, as the Java worker does).
    pub async fn put_connector_config(
        &self,
        name: &str,
        config: &ConfigMap,
        target_state: Option<TargetState>,
    ) -> StoreResult<()> {
        if let Some(s) = target_state {
            self.put_target_state(name, s).await?;
        }
        self.send(
            format!("{CONNECTOR_PREFIX}{name}"),
            Some(properties(config)),
        )
        .await
    }

    /// Deletes a connector: tombstones for its config and target state.
    pub async fn remove_connector_config(&self, name: &str) -> StoreResult<()> {
        self.send(format!("{CONNECTOR_PREFIX}{name}"), None).await?;
        self.send(format!("{TARGET_STATE_PREFIX}{name}"), None)
            .await
    }

    /// Writes a new task generation then its commit record.
    pub async fn put_task_configs(&self, name: &str, configs: &[ConfigMap]) -> StoreResult<()> {
        for (i, c) in configs.iter().enumerate() {
            self.send(format!("{TASK_PREFIX}{name}-{i}"), Some(properties(c)))
                .await?;
        }
        self.send(
            format!("{COMMIT_PREFIX}{name}"),
            Some(json!({ "tasks": configs.len() })),
        )
        .await
    }

    /// `STOPPED` is written as `PAUSED` with `state.v2` for older readers.
    pub async fn put_target_state(&self, name: &str, state: TargetState) -> StoreResult<()> {
        let value = match state {
            TargetState::Stopped => json!({ "state": "PAUSED", "state.v2": "STOPPED" }),
            s => json!({ "state": s.as_str(), "state.v2": s.as_str() }),
        };
        self.send(format!("{TARGET_STATE_PREFIX}{name}"), Some(value))
            .await
    }

    pub async fn put_restart_request(&self, request: &RestartRequest) -> StoreResult<()> {
        self.send(
            format!("{RESTART_PREFIX}{}", request.connector),
            Some(json!({
                "include-tasks": request.include_tasks,
                "only-failed": request.only_failed,
            })),
        )
        .await
    }

    pub async fn put_task_count_record(&self, name: &str, count: u32) -> StoreResult<()> {
        self.send(
            format!("{TASK_COUNT_PREFIX}{name}"),
            Some(json!({ "task-count": count })),
        )
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::MemoryLog;

    fn cfg(pairs: &[(&str, &str)]) -> ConfigMap {
        pairs.iter().map(|(k, v)| (*k, *v)).collect()
    }

    /// Records as written by a Kafka Connect 3.9 worker.
    #[tokio::test]
    async fn reads_java_records() {
        let log = MemoryLog::new("connect-configs", 1);
        let java = [
            (
                "target-state-s3",
                Some(r#"{"state":"STARTED","state.v2":"STARTED"}"#),
            ),
            (
                "connector-s3",
                Some(
                    r#"{"properties":{"connector.class":"io.confluent.connect.s3.S3SinkConnector","tasks.max":"2","name":"s3"}}"#,
                ),
            ),
            (
                "task-s3-0",
                Some(
                    r#"{"properties":{"connector.class":"io.confluent.connect.s3.S3SinkConnector","task.class":"io.confluent.connect.s3.S3SinkTask"}}"#,
                ),
            ),
            (
                "task-s3-1",
                Some(
                    r#"{"properties":{"connector.class":"io.confluent.connect.s3.S3SinkConnector","task.class":"io.confluent.connect.s3.S3SinkTask"}}"#,
                ),
            ),
            ("commit-s3", Some(r#"{"tasks":2}"#)),
            (
                "target-state-s3",
                Some(r#"{"state":"PAUSED","state.v2":"STOPPED"}"#),
            ),
            (
                "restart-connector-s3",
                Some(r#"{"include-tasks":true,"only-failed":false}"#),
            ),
            (
                "session-key",
                Some(
                    r#"{"key":"c2VjcmV0","algorithm":"HmacSHA256","creation-timestamp":1700000000000}"#,
                ),
            ),
        ];
        for (k, v) in java {
            log.send(k.as_bytes().to_vec(), v.map(|v| v.as_bytes().to_vec()))
                .await
                .unwrap();
        }
        let mut store = ConfigStore::new(Arc::new(log.clone()));
        let changes = store.refresh().await.unwrap();
        assert!(changes.contains(&ConfigChange::TaskConfigs("s3".into())));
        assert!(changes.contains(&ConfigChange::Restart(RestartRequest {
            connector: "s3".into(),
            include_tasks: true,
            only_failed: false
        })));
        let s = store.snapshot();
        assert_eq!(s.offset, 7);
        assert_eq!(s.connectors["s3"].get("tasks.max"), Some("2"));
        assert_eq!(s.task_count("s3"), 2);
        assert_eq!(s.target_state("s3"), Some(TargetState::Stopped));
        assert!(s.session_key.is_some());
        assert_eq!(
            s.task_config(&ConnectorTaskId::new("s3", 1))
                .unwrap()
                .get("task.class"),
            Some("io.confluent.connect.s3.S3SinkTask")
        );

        // Deletion: tombstones remove everything about the connector.
        store.remove_connector_config("s3").await.unwrap();
        let changes = store.refresh().await.unwrap();
        assert_eq!(changes, vec![ConfigChange::ConnectorRemoved("s3".into())]);
        assert!(store.snapshot().all_tasks().is_empty());
        assert_eq!(store.snapshot().target_state("s3"), None);
    }

    #[tokio::test]
    async fn writes_java_format_and_defers_task_configs() {
        let log = MemoryLog::new("connect-configs", 1);
        let mut store = ConfigStore::new(Arc::new(log.clone()));
        let c = cfg(&[("connector.class", "FileStreamSink"), ("name", "f")]);
        store
            .put_connector_config("f", &c, Some(TargetState::Paused))
            .await
            .unwrap();
        store
            .put_task_configs("f", &[c.clone(), c.clone()])
            .await
            .unwrap();
        let raw: Vec<_> = log
            .records()
            .iter()
            .map(|r| {
                (
                    r.key_str(),
                    String::from_utf8(r.value.clone().unwrap()).unwrap(),
                )
            })
            .collect();
        assert_eq!(raw[0].0, "target-state-f");
        assert_eq!(raw[0].1, r#"{"state":"PAUSED","state.v2":"PAUSED"}"#);
        assert_eq!(
            raw[1].1,
            r#"{"properties":{"connector.class":"FileStreamSink","name":"f"}}"#
        );
        assert_eq!(raw[2].0, "task-f-0");
        assert_eq!(raw[4], ("commit-f".into(), r#"{"tasks":2}"#.into()));

        store.refresh().await.unwrap();
        assert_eq!(store.snapshot().task_count("f"), 2);

        // A generation whose task records are missing is not applied.
        log.send(b"commit-f".to_vec(), Some(br#"{"tasks":3}"#.to_vec()))
            .await
            .unwrap();
        store.refresh().await.unwrap();
        assert_eq!(store.snapshot().task_count("f"), 2);
        assert!(store.snapshot().inconsistent.contains("f"));

        // A smaller generation replaces the previous one.
        store.put_task_configs("f", &[c]).await.unwrap();
        store.refresh().await.unwrap();
        assert_eq!(
            store.snapshot().all_tasks(),
            vec![ConnectorTaskId::new("f", 0)]
        );
        assert!(store.snapshot().inconsistent.is_empty());
    }

    #[test]
    fn connector_names_with_dashes() {
        let mut store = ConfigStore::new(Arc::new(MemoryLog::new("c", 1)));
        let rec = |k: &str, v: &str| LogRecord {
            partition: 0,
            offset: 0,
            key: Some(k.as_bytes().to_vec()),
            value: Some(v.as_bytes().to_vec()),
        };
        store
            .apply(&rec("task-my-conn-12", r#"{"properties":{}}"#))
            .unwrap();
        assert!(store.deferred["my-conn"].contains_key(&12));
        store
            .apply(&rec("task-count-record-my-conn", r#"{"task-count":3}"#))
            .unwrap();
        assert_eq!(store.state.fenced_task_counts["my-conn"], 3);
    }
}
