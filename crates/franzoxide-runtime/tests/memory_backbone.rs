//! The task runners on the in-memory backbone: a file to a topic and back
//! to a file, with source offsets and committed sink offsets, no broker.

use std::sync::Arc;
use std::time::Duration;

use franzoxide_backbone::{Backbone, GroupSpec, LogSpec, MemoryBackbone};
use franzoxide_config::{ConfigMap, WorkerConfig, WorkerMode};
use franzoxide_connect_data::TopicPartition;
use franzoxide_runtime::group::protocol::{EAGER_PROTOCOL, PROTOCOL_TYPE};
use franzoxide_runtime::herder::{HerderConfig, HerderParts};
use franzoxide_runtime::plugins::PluginRegistry;
use franzoxide_runtime::store::{ConfigStore, StatusStore};
use franzoxide_runtime::tasks::BackboneTaskSpawner;

fn map(pairs: &[(&str, &str)]) -> ConfigMap {
    pairs.iter().map(|(k, v)| (*k, *v)).collect()
}

async fn log(backbone: &MemoryBackbone, topic: &str) -> Arc<dyn franzoxide_backbone::TopicLog> {
    backbone
        .open_log(&LogSpec {
            topic: topic.into(),
            partitions: 1,
            replication: 1,
        })
        .await
        .unwrap()
}

async fn eventually(what: &str, mut check: impl FnMut() -> bool) {
    for _ in 0..200 {
        if check() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("timed out waiting for {what}");
}

/// A worker from Kafka Connect properties.
#[tokio::test]
async fn file_to_topic_to_file() {
    let worker = WorkerConfig::from_connect(
        map(&[
            ("franzoxide.backbone", "memory"),
            ("group.id", "workers"),
            ("config.storage.topic", "configs"),
            ("offset.storage.topic", "offsets"),
            ("status.storage.topic", "status"),
            (
                "key.converter",
                "org.apache.kafka.connect.storage.StringConverter",
            ),
            (
                "value.converter",
                "org.apache.kafka.connect.storage.StringConverter",
            ),
            ("offset.flush.interval.ms", "100"),
        ]),
        WorkerMode::Distributed,
    )
    .unwrap();
    run(worker).await;
}

/// A worker from a Franzoxide TOML file, without any Kafka Connect key,
/// with exactly-once sources.
#[tokio::test]
async fn file_to_topic_to_file_exactly_once() {
    let (worker, _) = franzoxide_config::native::from_str(
        r#"
        exactly_once_source = "enabled"
        offset_flush_interval = "100ms"

        [backbone]
        kind = "memory"

        [group]
        id = "workers"

        [storage]
        configs = { name = "configs" }
        offsets = { name = "offsets", partitions = 1 }
        status = { name = "status" }

        [converters]
        key = { class = "org.apache.kafka.connect.storage.StringConverter" }
        value = { class = "org.apache.kafka.connect.storage.StringConverter" }
        "#,
        WorkerMode::Distributed,
    )
    .unwrap();
    run(worker).await;
}

async fn run(worker: WorkerConfig) {
    let backbone = MemoryBackbone::new();
    let worker = Arc::new(worker);
    assert_eq!(worker.backbone.kind, "memory");
    let group = backbone
        .group_member(&GroupSpec {
            group_id: "workers".into(),
            client_id: "w1".into(),
            session_timeout: Duration::from_secs(2),
            rebalance_timeout: Duration::from_secs(2),
            protocol_type: PROTOCOL_TYPE.into(),
            protocol: EAGER_PROTOCOL.into(),
        })
        .unwrap();
    let (herder, handle) = HerderParts {
        config: HerderConfig {
            worker_id: "w1:8083".into(),
            url: "http://w1:8083/".into(),
            cluster_id: "memory".into(),
            heartbeat_interval: Duration::from_millis(50),
            refresh_interval: Duration::from_millis(20),
        },
        group,
        configs: ConfigStore::new(log(&backbone, "configs").await),
        statuses: StatusStore::new(log(&backbone, "status").await),
        registry: Arc::new(PluginRegistry::with_builtins()),
        spawner: Arc::new(BackboneTaskSpawner::new(
            worker.clone(),
            Arc::new(backbone.clone()),
        )),
    }
    .build();
    let (_shutdown, rx) = tokio::sync::watch::channel(false);
    tokio::spawn(herder.run(rx));

    let dir = tempfile::tempdir().unwrap();
    let input = dir.path().join("in.txt");
    let output = dir.path().join("out.txt");
    std::fs::write(&input, "alpha\nbeta\ngamma\n").unwrap();

    let put = |name: &str, config: ConfigMap| {
        let handle = handle.clone();
        let name = name.to_owned();
        async move {
            for _ in 0..100 {
                match handle
                    .put_connector_config(&name, config.clone(), true, None)
                    .await
                {
                    Ok(_) => return,
                    Err(e) => eprintln!("{name}: {e:?}"),
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            panic!("cannot create {name}");
        }
    };
    put(
        "source",
        map(&[
            ("connector.class", franzoxide_file_connectors::SOURCE_CLASS),
            ("topic", "lines"),
            ("file", &input.display().to_string()),
        ]),
    )
    .await;
    put(
        "sink",
        map(&[
            ("connector.class", franzoxide_file_connectors::SINK_CLASS),
            ("topics", "lines"),
            ("file", &output.display().to_string()),
        ]),
    )
    .await;

    eventually("the sink file", || {
        std::fs::read_to_string(&output).unwrap_or_default() == "alpha\nbeta\ngamma\n"
    })
    .await;
    let lines: Vec<_> = backbone
        .records("lines")
        .into_iter()
        .map(|r| r.value.unwrap())
        .collect();
    assert_eq!(lines, [&b"alpha"[..], b"beta", b"gamma"]);
    eventually("the sink offsets", || {
        backbone
            .committed("connect-sink")
            .get(&TopicPartition::new("lines", 0))
            == Some(&3)
    })
    .await;
    eventually("the source offsets", || {
        !backbone.records("offsets").is_empty()
    })
    .await;
}
