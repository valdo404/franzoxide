//! The same scenario on the native (in-process) and gRPC (spawned binary)
//! transports.

use std::collections::BTreeMap;
use std::io::Write;
use std::path::PathBuf;
use std::time::Duration;

use franzoxide_config::ConfigMap;
use franzoxide_connect_data::{ConnectRecord, TopicPartition, Value};
use franzoxide_file_connectors::{SINK_CLASS, SOURCE_CLASS, bundle};
use franzoxide_plugin_sdk::RecordMetadata;
use franzoxide_plugin_sdk::host::{
    GrpcPlugin, NativePlugin, Plugin, PluginAddress, SourceTaskHandle,
};

fn config(pairs: &[(&str, &str)]) -> ConfigMap {
    pairs.iter().map(|(k, v)| (*k, *v)).collect()
}

async fn poll_n(task: &mut dyn SourceTaskHandle, n: usize) -> Vec<ConnectRecord> {
    let mut out = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while out.len() < n {
        assert!(tokio::time::Instant::now() < deadline, "timed out polling");
        out.extend(task.poll(100).await.unwrap());
    }
    out
}

async fn scenario(plugin: &dyn Plugin, dir: PathBuf) {
    let classes: Vec<_> = plugin
        .descriptors()
        .into_iter()
        .map(|d| d.class_name)
        .collect();
    assert!(classes.contains(&SOURCE_CLASS.to_string()));
    assert!(classes.contains(&SINK_CLASS.to_string()));

    // Validation reports the missing required key.
    let values = plugin
        .validate(SOURCE_CLASS, &config(&[("file", "/x")]))
        .await
        .unwrap();
    let topic = values.iter().find(|v| v.name == "topic").unwrap();
    assert!(!topic.errors.is_empty());

    let input = dir.join("in.txt");
    let output = dir.join("out.txt");
    std::fs::write(&input, "alpha\nbeta\ngamma\n").unwrap();
    let in_s = input.to_str().unwrap();
    let source_cfg = config(&[("file", in_s), ("topic", "lines"), ("batch.size", "2")]);

    // Connector lifecycle.
    let mut connector = plugin.connector().await.unwrap();
    connector
        .start(SOURCE_CLASS, "src", &source_cfg)
        .await
        .unwrap();
    let tasks = connector.task_configs(4).await.unwrap();
    assert_eq!(tasks.len(), 1);
    assert_eq!(tasks[0].get("topic"), Some("lines"));
    connector.stop().await.unwrap();

    // Unknown class is a connect error, not a transport failure.
    let mut bad = plugin.connector().await.unwrap();
    assert!(
        bad.start("com.example.Nope", "x", &source_cfg)
            .await
            .is_err()
    );

    // Source: batches limited by batch.size, offsets in the Java format.
    let mut source = plugin.source_task().await.unwrap();
    source
        .start(SOURCE_CLASS, "src", 0, &tasks[0], Vec::new())
        .await
        .unwrap();
    let records = poll_n(source.as_mut(), 3).await;
    assert_eq!(records.len(), 3);
    let values: Vec<_> = records.iter().map(|r| r.value.clone()).collect();
    assert_eq!(
        values,
        vec![
            Value::String("alpha".into()),
            Value::String("beta".into()),
            Value::String("gamma".into())
        ]
    );
    assert_eq!(
        records[0]
            .source_partition
            .as_ref()
            .unwrap()
            .map_get("filename"),
        Some(&Value::String(in_s.into()))
    );
    assert_eq!(
        records[2]
            .source_offset
            .as_ref()
            .unwrap()
            .map_get("position")
            .and_then(Value::as_i64),
        Some(17)
    );
    source
        .commit(vec![RecordMetadata {
            topic: "lines".into(),
            partition: 0,
            offset: 2,
            timestamp: None,
        }])
        .await
        .unwrap();
    source.stop().await.unwrap();

    // Restart from the committed offset: only new lines come back.
    let mut source = plugin.source_task().await.unwrap();
    source
        .start(
            SOURCE_CLASS,
            "src",
            0,
            &tasks[0],
            vec![(
                records[2].source_partition.clone().unwrap(),
                records[2].source_offset.clone().unwrap(),
            )],
        )
        .await
        .unwrap();
    std::fs::OpenOptions::new()
        .append(true)
        .open(&input)
        .unwrap()
        .write_all(b"delta\n")
        .unwrap();
    let more = poll_n(source.as_mut(), 1).await;
    assert_eq!(more[0].value, Value::String("delta".into()));
    source.stop().await.unwrap();

    // Sink: put, preCommit flushes and returns the offsets.
    let mut sink = plugin.sink_task().await.unwrap();
    let sink_cfg = config(&[("file", output.to_str().unwrap())]);
    sink.start(SINK_CLASS, "sink", 0, &sink_cfg).await.unwrap();
    let tp = TopicPartition::new("lines", 0);
    sink.open(std::slice::from_ref(&tp)).await.unwrap();
    let mut batch = records.clone();
    batch.extend(more);
    for (i, r) in batch.iter_mut().enumerate() {
        r.kafka_partition = Some(0);
        r.kafka_offset = i as i64;
    }
    sink.put(batch).await.unwrap();
    let offsets = BTreeMap::from([(tp.clone(), 4)]);
    let (committable, _) = sink.pre_commit(offsets.clone()).await.unwrap();
    assert_eq!(committable, offsets);
    sink.close(&[tp]).await.unwrap();
    sink.stop().await.unwrap();
    assert_eq!(
        std::fs::read_to_string(&output).unwrap(),
        "alpha\nbeta\ngamma\ndelta\n"
    );

    // A sink class cannot run as a source task.
    let mut wrong = plugin.source_task().await.unwrap();
    assert!(
        wrong
            .start(SINK_CLASS, "x", 0, &sink_cfg, Vec::new())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn native_transport() {
    let dir = tempfile::tempdir().unwrap();
    let plugin = NativePlugin::new("file", bundle());
    assert_eq!(plugin.transport(), "native");
    scenario(&plugin, dir.path().to_path_buf()).await;
}

#[tokio::test]
async fn grpc_transport() {
    let dir = tempfile::tempdir().unwrap();
    let address = PluginAddress::Exec(
        PathBuf::from(env!("CARGO_BIN_EXE_franzoxide-file-connectors")),
        Vec::new(),
    );
    let plugin = GrpcPlugin::connect(&address).await.unwrap();
    assert_eq!(plugin.transport(), "grpc");
    scenario(&plugin, dir.path().to_path_buf()).await;
}

#[tokio::test]
async fn grpc_reconnect_by_address() {
    // A plugin started on its own (e.g. a sidecar) and reached over TCP.
    let (tx, rx) = tokio::sync::oneshot::channel::<()>();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    drop(listener);
    let server = tokio::spawn(franzoxide_plugin_sdk::serve_on(
        bundle(),
        format!("tcp:{addr}"),
        async {
            let _ = rx.await;
        },
    ));
    let address = PluginAddress::parse(&format!("tcp:{addr}")).unwrap();
    let mut plugin = None;
    for _ in 0..50 {
        match GrpcPlugin::connect(&address).await {
            Ok(p) => {
                plugin = Some(p);
                break;
            }
            Err(_) => tokio::time::sleep(Duration::from_millis(50)).await,
        }
    }
    let plugin = plugin.expect("plugin server reachable");
    assert_eq!(plugin.descriptors().len(), 2);
    let dir = tempfile::tempdir().unwrap();
    scenario(&plugin, dir.path().to_path_buf()).await;
    tx.send(()).unwrap();
    server.await.unwrap().unwrap();
}
