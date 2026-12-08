//! `status.storage.topic`, as written by `KafkaStatusBackingStore`:
//! `status-connector-<name>` and `status-task-<name>-<n>` keys, value
//! `{"state", "trace", "worker_id", "generation"}`.

use std::collections::BTreeMap;
use std::sync::Arc;

use serde_json::{Value as Json, json};

use super::StoreResult;
use super::config::ConnectorTaskId;
use franzoxide_backbone::{LogPosition, TopicLog};

const CONNECTOR_PREFIX: &str = "status-connector-";
const TASK_PREFIX: &str = "status-task-";
const TOPIC_PREFIX: &str = "status-topic-";

/// `AbstractStatus.State`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum ConnectorState {
    Unassigned,
    Running,
    Paused,
    Failed,
    Destroyed,
    Restarting,
    Stopped,
}

impl ConnectorState {
    pub fn as_str(self) -> &'static str {
        match self {
            ConnectorState::Unassigned => "UNASSIGNED",
            ConnectorState::Running => "RUNNING",
            ConnectorState::Paused => "PAUSED",
            ConnectorState::Failed => "FAILED",
            ConnectorState::Destroyed => "DESTROYED",
            ConnectorState::Restarting => "RESTARTING",
            ConnectorState::Stopped => "STOPPED",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        Some(match s {
            "UNASSIGNED" => ConnectorState::Unassigned,
            "RUNNING" => ConnectorState::Running,
            "PAUSED" => ConnectorState::Paused,
            "FAILED" => ConnectorState::Failed,
            "DESTROYED" => ConnectorState::Destroyed,
            "RESTARTING" => ConnectorState::Restarting,
            "STOPPED" => ConnectorState::Stopped,
            _ => return None,
        })
    }
}

/// Status of a connector or a task.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskStatus {
    pub state: ConnectorState,
    pub trace: Option<String>,
    pub worker_id: String,
    pub generation: i32,
}

impl TaskStatus {
    pub fn new(state: ConnectorState, worker_id: impl Into<String>, generation: i32) -> Self {
        TaskStatus {
            state,
            trace: None,
            worker_id: worker_id.into(),
            generation,
        }
    }

    pub fn failed(worker_id: impl Into<String>, generation: i32, trace: impl Into<String>) -> Self {
        TaskStatus {
            trace: Some(trace.into()),
            ..Self::new(ConnectorState::Failed, worker_id, generation)
        }
    }

    fn to_json(&self) -> Json {
        json!({
            "state": self.state.as_str(),
            "trace": self.trace,
            "worker_id": self.worker_id,
            "generation": self.generation,
        })
    }

    fn from_json(v: &Json) -> Option<Self> {
        Some(TaskStatus {
            state: ConnectorState::parse(v.get("state")?.as_str()?)?,
            trace: v.get("trace").and_then(Json::as_str).map(String::from),
            worker_id: v.get("worker_id")?.as_str()?.to_string(),
            generation: v.get("generation").and_then(Json::as_i64).unwrap_or(-1) as i32,
        })
    }
}

/// Reads and writes connector and task statuses.
pub struct StatusStore {
    log: Arc<dyn TopicLog>,
    position: LogPosition,
    connectors: BTreeMap<String, TaskStatus>,
    tasks: BTreeMap<ConnectorTaskId, TaskStatus>,
}

impl StatusStore {
    pub fn new(log: Arc<dyn TopicLog>) -> Self {
        StatusStore {
            log,
            position: LogPosition::new(),
            connectors: BTreeMap::new(),
            tasks: BTreeMap::new(),
        }
    }

    pub async fn refresh(&mut self) -> StoreResult<()> {
        for r in self.log.read_to_end(&mut self.position).await? {
            let key = r.key_str();
            let status = r
                .value
                .as_deref()
                .and_then(|v| serde_json::from_slice::<Json>(v).ok())
                .and_then(|v| TaskStatus::from_json(&v))
                .filter(|s| s.state != ConnectorState::Destroyed);
            if let Some(name) = key.strip_prefix(CONNECTOR_PREFIX) {
                match status {
                    Some(s) => {
                        self.connectors.insert(name.to_string(), s);
                    }
                    None => {
                        self.connectors.remove(name);
                    }
                }
            } else if let Some(rest) = key.strip_prefix(TASK_PREFIX) {
                let Some((name, n)) = rest.rsplit_once('-') else {
                    continue;
                };
                let Ok(n) = n.parse() else { continue };
                let id = ConnectorTaskId::new(name, n);
                match status {
                    Some(s) => {
                        self.tasks.insert(id, s);
                    }
                    None => {
                        self.tasks.remove(&id);
                    }
                }
            } else if !key.starts_with(TOPIC_PREFIX) {
                tracing::debug!(%key, "ignoring unknown status record");
            }
        }
        Ok(())
    }

    pub fn connector(&self, name: &str) -> Option<&TaskStatus> {
        self.connectors.get(name)
    }

    pub fn task(&self, id: &ConnectorTaskId) -> Option<&TaskStatus> {
        self.tasks.get(id)
    }

    pub fn tasks(&self, connector: &str) -> Vec<(ConnectorTaskId, TaskStatus)> {
        self.tasks
            .iter()
            .filter(|(id, _)| id.connector == connector)
            .map(|(id, s)| (id.clone(), s.clone()))
            .collect()
    }

    pub async fn put_connector(&self, name: &str, status: &TaskStatus) -> StoreResult<()> {
        self.log
            .send(
                format!("{CONNECTOR_PREFIX}{name}").into_bytes(),
                Some(status.to_json().to_string().into_bytes()),
            )
            .await?;
        Ok(())
    }

    pub async fn put_task(&self, id: &ConnectorTaskId, status: &TaskStatus) -> StoreResult<()> {
        self.log
            .send(
                format!("{TASK_PREFIX}{}-{}", id.connector, id.task).into_bytes(),
                Some(status.to_json().to_string().into_bytes()),
            )
            .await?;
        Ok(())
    }

    /// Like `putSafe`: skipped when a newer generation from another worker
    /// already owns the entry.
    pub async fn put_task_safe(
        &self,
        id: &ConnectorTaskId,
        status: &TaskStatus,
    ) -> StoreResult<()> {
        if let Some(cur) = self.tasks.get(id)
            && cur.worker_id != status.worker_id
            && cur.generation > status.generation
        {
            return Ok(());
        }
        self.put_task(id, status).await
    }

    /// Tombstones the statuses of a deleted connector and its tasks.
    pub async fn remove_connector(&self, name: &str, tasks: u32) -> StoreResult<()> {
        self.log
            .send(format!("{CONNECTOR_PREFIX}{name}").into_bytes(), None)
            .await?;
        for i in 0..tasks {
            self.log
                .send(format!("{TASK_PREFIX}{name}-{i}").into_bytes(), None)
                .await?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::MemoryLog;

    #[tokio::test]
    async fn java_status_records() {
        let log = MemoryLog::new("connect-status", 5);
        log.send(
            b"status-connector-s3".to_vec(),
            Some(
                br#"{"state":"RUNNING","trace":null,"worker_id":"10.0.0.1:8083","generation":7}"#
                    .to_vec(),
            ),
        )
        .await
        .unwrap();
        log.send(
            b"status-task-s3-0".to_vec(),
            Some(br#"{"state":"FAILED","trace":"java.lang.RuntimeException: boom","worker_id":"10.0.0.1:8083","generation":7}"#.to_vec()),
        )
        .await
        .unwrap();
        log.send(
            b"status-topic-orders:connector-s3".to_vec(),
            Some(
                br#"{"topic":{"name":"orders","connector":"s3","task":0,"discoverTimestamp":1}}"#
                    .to_vec(),
            ),
        )
        .await
        .unwrap();
        let mut store = StatusStore::new(Arc::new(log.clone()));
        store.refresh().await.unwrap();
        assert_eq!(
            store.connector("s3").unwrap().state,
            ConnectorState::Running
        );
        let t = store.task(&ConnectorTaskId::new("s3", 0)).unwrap();
        assert_eq!(t.state, ConnectorState::Failed);
        assert_eq!(t.trace.as_deref(), Some("java.lang.RuntimeException: boom"));

        let id = ConnectorTaskId::new("s3", 0);
        store
            .put_task_safe(
                &id,
                &TaskStatus::new(ConnectorState::Running, "old:8083", 3),
            )
            .await
            .unwrap();
        store
            .put_task(&id, &TaskStatus::new(ConnectorState::Running, "w2:8083", 8))
            .await
            .unwrap();
        let last = log
            .records()
            .into_iter()
            .rev()
            .find(|r| r.key_str() == "status-task-s3-0")
            .unwrap();
        assert_eq!(
            String::from_utf8(last.value.unwrap()).unwrap(),
            r#"{"state":"RUNNING","trace":null,"worker_id":"w2:8083","generation":8}"#
        );
        store.refresh().await.unwrap();
        assert_eq!(store.task(&id).unwrap().worker_id, "w2:8083");

        store.remove_connector("s3", 1).await.unwrap();
        store.refresh().await.unwrap();
        assert!(store.connector("s3").is_none());
        assert!(store.tasks("s3").is_empty());
    }
}
