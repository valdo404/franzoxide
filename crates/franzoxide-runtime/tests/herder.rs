//! Several herders sharing in-memory internal topics and coordinator.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use franzoxide_config::ConfigMap;
use franzoxide_connect_data::ConnectRecord;
use franzoxide_plugin_sdk::host::NativePlugin;
use franzoxide_plugin_sdk::*;
use franzoxide_runtime::group::MemoryCoordinator;
use franzoxide_runtime::herder::{HerderConfig, HerderHandle, HerderParts};
use franzoxide_runtime::plugins::PluginRegistry;
use franzoxide_runtime::store::{
    ConfigStore, ConnectorTaskId, MemoryLog, RestartRequest, StatusStore, TargetState,
};
use franzoxide_runtime::worker::{StatusReporter, TaskControl, TaskSpawner, TaskSpec};
use tokio::sync::watch;

const CLASS: &str = "test.MultiTaskSource";

/// A source connector producing `tasks.max` tasks.
#[derive(Default)]
struct MultiTask {
    config: ConfigMap,
}

#[async_trait]
impl Connector for MultiTask {
    async fn start(&mut self, _ctx: ConnectorContext, config: ConfigMap) -> ConnectResult<()> {
        if config.get("fail") == Some("true") {
            return Err(ConnectError::new("asked to fail"));
        }
        self.config = config;
        Ok(())
    }
    async fn task_configs(&mut self, max: u32) -> ConnectResult<Vec<ConfigMap>> {
        Ok((0..max)
            .map(|i| {
                let mut c = ConfigMap::new();
                c.insert("slot", i.to_string());
                c
            })
            .collect())
    }
    async fn stop(&mut self) -> ConnectResult<()> {
        Ok(())
    }
}

#[derive(Default)]
struct NoopTask;

#[async_trait]
impl SourceTask for NoopTask {
    async fn start(&mut self, _: SourceTaskContext, _: ConfigMap) -> ConnectResult<()> {
        Ok(())
    }
    async fn poll(&mut self, _: u32) -> ConnectResult<Vec<ConnectRecord>> {
        Ok(Vec::new())
    }
    async fn stop(&mut self) -> ConnectResult<()> {
        Ok(())
    }
}

fn registry() -> Arc<PluginRegistry> {
    let bundle = PluginBundle::new().source(
        ConnectorDescriptor {
            class_name: CLASS.into(),
            aliases: vec![],
            connector_type: ConnectorType::Source,
            version: "1".into(),
            config_keys: vec![],
        },
        MultiTask::default,
        NoopTask::default,
    );
    let mut r = PluginRegistry::with_builtins();
    r.add(Arc::new(NativePlugin::new("test", bundle)));
    Arc::new(r)
}

/// Where each task runs, and in which state.
type Running = Arc<Mutex<BTreeMap<ConnectorTaskId, (String, TargetState)>>>;

struct FakeSpawner {
    worker: String,
    running: Running,
}

struct FakeTask {
    id: ConnectorTaskId,
    running: Running,
    reporter: StatusReporter,
}

#[async_trait]
impl TaskSpawner for FakeSpawner {
    async fn spawn(
        &self,
        spec: TaskSpec,
        reporter: StatusReporter,
    ) -> Result<Box<dyn TaskControl>, String> {
        let prev = self
            .running
            .lock()
            .unwrap()
            .insert(spec.id.clone(), (self.worker.clone(), spec.target_state));
        assert!(
            prev.is_none_or(|(w, _)| w == self.worker),
            "task {} running twice",
            spec.id
        );
        let task = FakeTask {
            id: spec.id,
            running: self.running.clone(),
            reporter,
        };
        task.set_target_state(spec.target_state);
        Ok(Box::new(task))
    }
}

#[async_trait]
impl TaskControl for FakeTask {
    fn set_target_state(&self, state: TargetState) {
        if let Some(e) = self.running.lock().unwrap().get_mut(&self.id) {
            e.1 = state;
        }
        let s = match state {
            TargetState::Started => franzoxide_runtime::store::ConnectorState::Running,
            TargetState::Paused => franzoxide_runtime::store::ConnectorState::Paused,
            TargetState::Stopped => franzoxide_runtime::store::ConnectorState::Stopped,
        };
        self.reporter.task(&self.id, s, None);
    }
    async fn stop(self: Box<Self>) {
        self.running.lock().unwrap().remove(&self.id);
    }
}

struct Cluster {
    coordinator: MemoryCoordinator,
    configs: MemoryLog,
    statuses: MemoryLog,
    running: Running,
}

struct Node {
    handle: HerderHandle,
    shutdown: watch::Sender<bool>,
    join: tokio::task::JoinHandle<()>,
}

impl Cluster {
    fn new() -> Self {
        Cluster {
            coordinator: MemoryCoordinator::new(Duration::from_millis(600), Duration::from_secs(3)),
            configs: MemoryLog::new("connect-configs", 1),
            statuses: MemoryLog::new("connect-status", 5),
            running: Running::default(),
        }
    }

    fn start(&self, name: &str) -> Node {
        let (herder, handle) = HerderParts {
            config: HerderConfig {
                worker_id: format!("{name}:8083"),
                url: format!("http://{name}:8083/"),
                cluster_id: "test".into(),
                heartbeat_interval: Duration::from_millis(50),
                refresh_interval: Duration::from_millis(20),
            },
            group: Box::new(self.coordinator.client()),
            configs: ConfigStore::new(Arc::new(self.configs.clone())),
            statuses: StatusStore::new(Arc::new(self.statuses.clone())),
            registry: registry(),
            spawner: Arc::new(FakeSpawner {
                worker: name.into(),
                running: self.running.clone(),
            }),
        }
        .build();
        let (shutdown, rx) = watch::channel(false);
        let join = tokio::spawn(herder.run(rx));
        Node {
            handle,
            shutdown,
            join,
        }
    }

    fn placement(&self) -> BTreeMap<ConnectorTaskId, (String, TargetState)> {
        self.running.lock().unwrap().clone()
    }

    async fn wait_for(
        &self,
        what: &str,
        cond: impl Fn(&BTreeMap<ConnectorTaskId, (String, TargetState)>) -> bool,
    ) {
        for _ in 0..300 {
            if cond(&self.placement()) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("timed out waiting for {what}: {:?}", self.placement());
    }
}

fn config(tasks: u32) -> ConfigMap {
    [
        ("connector.class", CLASS.to_string()),
        ("tasks.max", tasks.to_string()),
    ]
    .into_iter()
    .collect()
}

#[tokio::test]
async fn tasks_spread_and_follow_failures() {
    let cluster = Cluster::new();
    let a = cluster.start("a");
    let b = cluster.start("b");

    let (created, info) = a
        .handle
        .put_connector_config("multi", config(4), false, None)
        .await
        .unwrap();
    assert!(created);
    assert_eq!(info.connector_type, "source");
    // Duplicate create is a conflict.
    assert!(
        b.handle
            .put_connector_config("multi", config(4), false, None)
            .await
            .is_err()
    );

    cluster
        .wait_for("4 tasks on 2 workers", |p| {
            p.len() == 4 && p.values().any(|(w, _)| w == "a") && p.values().any(|(w, _)| w == "b")
        })
        .await;
    let status = b.handle.connector_status("multi").await.unwrap();
    assert_eq!(status.connector.state, "RUNNING");
    assert_eq!(status.tasks.len(), 4);

    // Scale down through a config update.
    a.handle
        .put_connector_config("multi", config(2), true, None)
        .await
        .unwrap();
    cluster.wait_for("2 tasks", |p| p.len() == 2).await;

    // Pause, then resume.
    b.handle
        .set_target_state("multi", TargetState::Paused)
        .await
        .unwrap();
    cluster
        .wait_for("paused tasks", |p| {
            p.values().all(|(_, s)| *s == TargetState::Paused)
        })
        .await;
    b.handle
        .set_target_state("multi", TargetState::Started)
        .await
        .unwrap();
    cluster
        .wait_for("resumed tasks", |p| {
            p.len() == 2 && p.values().all(|(_, s)| *s == TargetState::Started)
        })
        .await;

    // Stopped: tasks are removed (empty task generation), then restored.
    a.handle
        .set_target_state("multi", TargetState::Stopped)
        .await
        .unwrap();
    cluster
        .wait_for("no tasks when stopped", |p| p.is_empty())
        .await;
    a.handle
        .set_target_state("multi", TargetState::Started)
        .await
        .unwrap();
    cluster.wait_for("tasks back", |p| p.len() == 2).await;

    // Worker b dies without leaving: its tasks move to a.
    b.join.abort();
    let _ = b.join.await;
    // The process is gone, and its tasks with it.
    cluster.running.lock().unwrap().retain(|_, (w, _)| w != "b");
    cluster
        .wait_for("all tasks on a", |p| {
            p.len() == 2 && p.values().all(|(w, _)| w == "a")
        })
        .await;
    let _ = b.shutdown;

    // Delete.
    a.handle.delete_connector("multi").await.unwrap();
    cluster
        .wait_for("no tasks after delete", |p| p.is_empty())
        .await;
    assert!(a.handle.connectors().await.unwrap().is_empty());
    assert!(a.handle.connector_status("multi").await.is_err());

    a.shutdown.send(true).unwrap();
    a.join.await.unwrap();
}

#[tokio::test]
async fn validation_failures_and_restart() {
    let cluster = Cluster::new();
    let a = cluster.start("a");

    let err = a
        .handle
        .put_connector_config(
            "bad",
            [("connector.class", "com.example.Missing")]
                .into_iter()
                .collect(),
            false,
            None,
        )
        .await
        .unwrap_err();
    assert!(err.to_string().contains("Failed to find any class"));

    let mut failing = config(1);
    failing.insert("fail", "true");
    a.handle
        .put_connector_config("failing", failing, false, None)
        .await
        .unwrap();
    let mut state = String::new();
    for _ in 0..100 {
        state = a
            .handle
            .connector_status("failing")
            .await
            .unwrap()
            .connector
            .state;
        if state == "FAILED" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(state, "FAILED");

    // Fixed config + restart.
    a.handle
        .put_connector_config("failing", config(1), true, None)
        .await
        .unwrap();
    a.handle
        .restart_connector(RestartRequest {
            connector: "failing".into(),
            include_tasks: true,
            only_failed: false,
        })
        .await
        .unwrap();
    cluster.wait_for("task running", |p| p.len() == 1).await;
    let mut state = String::new();
    for _ in 0..100 {
        state = a
            .handle
            .connector_status("failing")
            .await
            .unwrap()
            .connector
            .state;
        if state == "RUNNING" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(state, "RUNNING");

    // Created stopped (KIP-980 initial_state).
    a.handle
        .put_connector_config("stopped", config(3), false, Some(TargetState::Stopped))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        cluster
            .placement()
            .keys()
            .all(|id| id.connector != "stopped")
    );
    assert_eq!(
        a.handle
            .connector_status("stopped")
            .await
            .unwrap()
            .connector
            .state,
        "STOPPED"
    );

    a.shutdown.send(true).unwrap();
    a.join.await.unwrap();
}
