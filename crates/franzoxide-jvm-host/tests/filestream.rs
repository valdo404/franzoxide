//! The Kafka Connect `FileStreamSinkConnector` and
//! `FileStreamSourceConnector` (the `connect-file` jar) run by the
//! `franzoxide-jvm` binary, spawned as a gRPC plugin.
//!
//! Needs a JDK and the bridge built with `mvn -f crates/franzoxide-jvm-host/java package`
//! (or `FRANZOXIDE_JVM_HOME` and `FRANZOXIDE_TEST_PLUGIN_PATH`); skipped otherwise.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

use franzoxide_config::ConfigMap;
use franzoxide_connect_data::{
    ConnectRecord, Schema, SchemaBuilder, Struct, TopicPartition, Value,
};
use franzoxide_plugin_sdk::host::{GrpcPlugin, Plugin, PluginAddress, SourceTaskHandle};
use franzoxide_plugin_sdk::{ConnectorType, RecordMetadata};

const SINK: &str = "org.apache.kafka.connect.file.FileStreamSinkConnector";
const SOURCE: &str = "org.apache.kafka.connect.file.FileStreamSourceConnector";

fn java_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("java/target")
}

/// The JVM home and plugin path, when the bridge is built.
fn setup() -> Option<(PathBuf, PathBuf)> {
    let home = std::env::var_os("FRANZOXIDE_JVM_HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|| java_dir().join("jvm-home"));
    let plugins = std::env::var_os("FRANZOXIDE_TEST_PLUGIN_PATH")
        .map(PathBuf::from)
        .unwrap_or_else(|| java_dir().join("test-plugins"));
    if home.join("franzoxide-jvm-bridge.jar").is_file() && plugins.is_dir() {
        Some((home, plugins))
    } else {
        eprintln!(
            "skipped: build the bridge with `mvn -f crates/franzoxide-jvm-host/java package`"
        );
        None
    }
}

async fn plugin(home: &Path, plugins: &Path) -> GrpcPlugin {
    // The spawned plugin inherits the environment.
    unsafe { std::env::set_var("FRANZOXIDE_JVM_HOME", home) };
    let address = PluginAddress::Exec(
        PathBuf::from(env!("CARGO_BIN_EXE_franzoxide-jvm")),
        vec![plugins.display().to_string()],
    );
    GrpcPlugin::connect(&address).await.unwrap()
}

fn config(pairs: &[(&str, &str)]) -> ConfigMap {
    pairs.iter().map(|(k, v)| (*k, *v)).collect()
}

async fn poll_n(task: &mut dyn SourceTaskHandle, n: usize) -> Vec<ConnectRecord> {
    let mut out = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    while out.len() < n {
        assert!(tokio::time::Instant::now() < deadline, "timed out polling");
        out.extend(task.poll(100).await.unwrap());
    }
    out
}

#[tokio::test]
async fn filestream_connectors_over_jni() {
    let Some((home, plugins)) = setup() else {
        return;
    };
    let plugin = plugin(&home, &plugins).await;
    let descriptors = plugin.descriptors();
    let sink = descriptors
        .iter()
        .find(|d| d.class_name == SINK)
        .expect("FileStreamSinkConnector found");
    assert_eq!(sink.connector_type, ConnectorType::Sink);
    assert!(sink.version.starts_with("3.9"), "{}", sink.version);
    assert!(sink.config_keys.iter().any(|k| k.name == "file"));
    assert!(descriptors.iter().any(|d| d.class_name == SOURCE));

    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("out.txt");
    let file_name = file.display().to_string();

    // Connector: one task config per task (as the Java connector does).
    let sink_cfg = config(&[("topics", "orders"), ("file", &file_name)]);
    let mut connector = plugin.connector().await.unwrap();
    connector.start(SINK, "file-sink", &sink_cfg).await.unwrap();
    let tasks = connector.task_configs(3).await.unwrap();
    assert_eq!(tasks.len(), 3);
    assert_eq!(tasks[0].get("file"), Some(file_name.as_str()));
    connector.stop().await.unwrap();

    // Sink task: a string record and a struct record (schemas cross JNI).
    let schema = SchemaBuilder::struct_()
        .field("id", Schema::int64())
        .field("name", Schema::optional_string())
        .build();
    let mut s = Struct::new(schema.clone());
    s.put("id", 7_i64).unwrap();
    s.put("name", "bob").unwrap();
    let mut first = ConnectRecord::new("orders", Value::String("alice".into()));
    first.value_schema = Some(Schema::string());
    first.kafka_partition = Some(0);
    first.kafka_offset = 0;
    let mut second = ConnectRecord::new("orders", Value::Struct(s));
    second.value_schema = Some(schema);
    second.kafka_partition = Some(0);
    second.kafka_offset = 1;

    let mut task = plugin.sink_task().await.unwrap();
    task.start(SINK, "file-sink", 0, &tasks[0]).await.unwrap();
    let tp = TopicPartition::new("orders", 0);
    task.open(std::slice::from_ref(&tp)).await.unwrap();
    task.put(vec![first, second]).await.unwrap();
    let offsets = BTreeMap::from([(tp.clone(), 2)]);
    let (committable, _) = task.pre_commit(offsets.clone()).await.unwrap();
    assert_eq!(committable, offsets);
    task.close(&[tp]).await.unwrap();
    task.stop().await.unwrap();
    let written = std::fs::read_to_string(&file).unwrap();
    assert_eq!(written, "alice\nStruct{id=7,name=bob}\n");

    // Source task: the file back, line by line, with its offsets.
    std::fs::write(&file, "one\ntwo\nthree\n").unwrap();
    let source_cfg = config(&[("topic", "lines"), ("file", &file_name)]);
    let mut task = plugin.source_task().await.unwrap();
    task.start(SOURCE, "file-source", 0, &source_cfg, Vec::new())
        .await
        .unwrap();
    let records = poll_n(task.as_mut(), 3).await;
    let values: Vec<_> = records.iter().map(|r| r.value.clone()).collect();
    assert_eq!(
        values,
        ["one", "two", "three"].map(|v| Value::String(v.into()))
    );
    assert_eq!(records[0].topic, "lines");
    assert_eq!(
        records[0].source_partition,
        Some(Value::string_map([(
            "filename",
            Value::String(file_name.clone())
        )]))
    );
    task.commit(
        records
            .iter()
            .enumerate()
            .map(|(i, r)| RecordMetadata {
                topic: r.topic.clone(),
                partition: 0,
                offset: i as i64,
                timestamp: None,
            })
            .collect(),
    )
    .await
    .unwrap();
    task.stop().await.unwrap();

    // Restart from the offset of the second line: only the third comes back.
    std::fs::write(&file, "one\ntwo\nthree\nfour\n").unwrap();
    let mut task = plugin.source_task().await.unwrap();
    task.start(
        SOURCE,
        "file-source",
        0,
        &source_cfg,
        vec![(
            records[1].source_partition.clone().unwrap(),
            records[1].source_offset.clone().unwrap(),
        )],
    )
    .await
    .unwrap();
    let rest = poll_n(task.as_mut(), 2).await;
    let values: Vec<_> = rest.iter().map(|r| r.value.clone()).collect();
    assert_eq!(values, ["three", "four"].map(|v| Value::String(v.into())));
    task.stop().await.unwrap();

    // Java exceptions come back as Connect errors.
    let mut task = plugin.sink_task().await.unwrap();
    let err = task
        .start(
            SINK,
            "file-sink",
            0,
            &config(&[("file", "/nonexistent/dir/out.txt")]),
        )
        .await
        .unwrap_err();
    assert!(err.message.contains("/nonexistent/dir/out.txt"), "{err:?}");
}
