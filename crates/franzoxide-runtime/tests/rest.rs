//! REST API on a single in-memory worker.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use axum::Router;
use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use franzoxide_runtime::group::MemoryCoordinator;
use franzoxide_runtime::herder::{HerderConfig, HerderParts};
use franzoxide_runtime::plugins::PluginRegistry;
use franzoxide_runtime::rest::router;
use franzoxide_runtime::store::{ConfigStore, ConnectorState, MemoryLog, StatusStore, TargetState};
use franzoxide_runtime::worker::{StatusReporter, TaskControl, TaskSpawner, TaskSpec};
use http_body_util::BodyExt;
use serde_json::{Value, json};
use tower::ServiceExt;

struct Spawner;
struct Task;

#[async_trait]
impl TaskSpawner for Spawner {
    async fn spawn(
        &self,
        spec: TaskSpec,
        reporter: StatusReporter,
    ) -> Result<Box<dyn TaskControl>, String> {
        reporter.task(&spec.id, ConnectorState::Running, None);
        Ok(Box::new(Task))
    }
}

#[async_trait]
impl TaskControl for Task {
    fn set_target_state(&self, _: TargetState) {}
    async fn stop(self: Box<Self>) {}
}

fn app() -> Router {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_test_writer()
        .try_init();
    let (herder, handle) = HerderParts {
        config: HerderConfig {
            worker_id: "w1:8083".into(),
            url: "http://w1:8083/".into(),
            cluster_id: "cluster-1".into(),
            heartbeat_interval: Duration::from_millis(50),
            refresh_interval: Duration::from_millis(20),
        },
        group: Box::new(
            MemoryCoordinator::new(Duration::from_secs(1), Duration::from_secs(1)).client(),
        ),
        configs: ConfigStore::new(Arc::new(MemoryLog::new("configs", 1))),
        statuses: StatusStore::new(Arc::new(MemoryLog::new("status", 1))),
        registry: Arc::new(PluginRegistry::with_builtins()),
        spawner: Arc::new(Spawner),
    }
    .build();
    let (_tx, rx) = tokio::sync::watch::channel(false);
    tokio::spawn(async move {
        let _keep = _tx;
        herder.run(rx).await
    });
    router(handle)
}

async fn call(app: &Router, method: Method, uri: &str, body: Option<Value>) -> (StatusCode, Value) {
    let req = Request::builder()
        .method(method)
        .uri(uri)
        .header("content-type", "application/json")
        .body(body.map_or_else(Body::empty, |b| Body::from(b.to_string())))
        .unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let json = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes)
            .unwrap_or(Value::String(String::from_utf8_lossy(&bytes).into()))
    };
    (status, json)
}

const SINK: &str = "io.franzoxide.connect.file.FileStreamSinkConnector";

#[tokio::test]
async fn connector_lifecycle() {
    let app = app();
    let (s, root) = call(&app, Method::GET, "/", None).await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(root["kafka_cluster_id"], "cluster-1");

    let (s, plugins) = call(&app, Method::GET, "/connector-plugins", None).await;
    assert_eq!(s, StatusCode::OK);
    assert!(
        plugins
            .as_array()
            .unwrap()
            .iter()
            .any(|p| p["class"] == SINK && p["type"] == "sink")
    );

    // Validation with a missing required key.
    let (s, v) = call(
        &app,
        Method::PUT,
        "/connector-plugins/FileStreamSink/config/validate",
        Some(json!({ "connector.class": "FileStreamSink", "topics": "t", "name": "x" })),
    )
    .await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(v["error_count"], 1);
    assert_eq!(v["name"], SINK);

    // Invalid create.
    let (s, err) = call(
        &app,
        Method::POST,
        "/connectors",
        Some(json!({ "name": "f", "config": { "connector.class": "FileStreamSink", "topics": "t" } })),
    )
    .await;
    assert_eq!(s, StatusCode::BAD_REQUEST);
    assert_eq!(err["error_code"], 400);

    let config = json!({
        "connector.class": "FileStreamSink",
        "topics": "t",
        "file": "/tmp/fx-out.txt",
        "tasks.max": 1,
    });
    let (s, info) = call(
        &app,
        Method::POST,
        "/connectors",
        Some(json!({ "name": "f", "config": config })),
    )
    .await;
    assert_eq!(s, StatusCode::CREATED, "{info}");
    assert_eq!(info["name"], "f");
    assert_eq!(info["config"]["tasks.max"], "1");
    assert_eq!(info["type"], "sink");

    let (s, _) = call(
        &app,
        Method::POST,
        "/connectors",
        Some(json!({ "name": "f", "config": config })),
    )
    .await;
    assert_eq!(s, StatusCode::CONFLICT);

    // Tasks get generated, assigned and reported.
    let mut status = Value::Null;
    for _ in 0..100 {
        let (_, st) = call(&app, Method::GET, "/connectors/f/status", None).await;
        status = st.clone();
        if st["tasks"]
            .as_array()
            .is_some_and(|t| t.len() == 1 && t[0]["state"] == "RUNNING")
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(status["connector"]["state"], "RUNNING", "{status}");
    assert_eq!(status["connector"]["worker_id"], "w1:8083");
    assert_eq!(status["tasks"][0]["id"], 0);

    let (_, tasks) = call(&app, Method::GET, "/connectors/f/tasks", None).await;
    assert_eq!(tasks[0]["id"], json!({ "connector": "f", "task": 0 }));
    assert_eq!(tasks[0]["config"]["file"], "/tmp/fx-out.txt");

    let (_, list) = call(&app, Method::GET, "/connectors", None).await;
    assert_eq!(list, json!(["f"]));
    let (_, expanded) = call(
        &app,
        Method::GET,
        "/connectors?expand=status&expand=info",
        None,
    )
    .await;
    assert_eq!(expanded["f"]["status"]["connector"]["state"], "RUNNING");
    assert_eq!(expanded["f"]["info"]["name"], "f");

    // PUT (update) then PATCH.
    let mut updated = config.clone();
    updated["file"] = json!("/tmp/fx-out2.txt");
    let (s, _) = call(&app, Method::PUT, "/connectors/f/config", Some(updated)).await;
    assert_eq!(s, StatusCode::OK);
    let (s, patched) = call(
        &app,
        Method::PATCH,
        "/connectors/f/config",
        Some(json!({ "file": "/tmp/fx-out3.txt" })),
    )
    .await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(patched["config"]["file"], "/tmp/fx-out3.txt");
    let (_, cfg) = call(&app, Method::GET, "/connectors/f/config", None).await;
    assert_eq!(cfg["file"], "/tmp/fx-out3.txt");

    // Pause / resume / stop / restart.
    let (s, _) = call(&app, Method::PUT, "/connectors/f/pause", None).await;
    assert_eq!(s, StatusCode::ACCEPTED);
    let (s, _) = call(&app, Method::PUT, "/connectors/f/resume", None).await;
    assert_eq!(s, StatusCode::ACCEPTED);
    let (s, _) = call(&app, Method::POST, "/connectors/f/restart", None).await;
    assert_eq!(s, StatusCode::NO_CONTENT);
    let (s, body) = call(
        &app,
        Method::POST,
        "/connectors/f/restart?includeTasks=true",
        None,
    )
    .await;
    assert_eq!(s, StatusCode::ACCEPTED);
    assert_eq!(body["name"], "f");
    let (s, _) = call(&app, Method::PUT, "/connectors/f/stop", None).await;
    assert_eq!(s, StatusCode::NO_CONTENT);

    let (s, _) = call(&app, Method::GET, "/connectors/f/tasks/x/status", None).await;
    assert_eq!(s, StatusCode::BAD_REQUEST);

    // Delete.
    let (s, _) = call(&app, Method::DELETE, "/connectors/f", None).await;
    assert_eq!(s, StatusCode::NO_CONTENT);
    let (s, err) = call(&app, Method::GET, "/connectors/f", None).await;
    assert_eq!(s, StatusCode::NOT_FOUND);
    assert_eq!(err["message"], "Connector f not found");
}
