//! The JetStream source and sink against a NATS server, through the native
//! transport and through the gRPC transport (the `franzoxide-nats` binary
//! spawned as a plugin).
//!
//! Needs a NATS server with JetStream: `NATS_URL=nats://localhost:4222`
//! (`docker run -p 4222:4222 nats:2.12 -js`); skipped otherwise.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_nats::jetstream;
use franzoxide_config::ConfigMap;
use franzoxide_connect_data::{ConnectRecord, Schema, TopicPartition, Value};
use franzoxide_nats_connectors::{bundle, sink, source};
use franzoxide_plugin_sdk::host::{
    GrpcPlugin, NativePlugin, Plugin, PluginAddress, SourceTaskHandle,
};

fn nats_url() -> Option<String> {
    std::env::var("NATS_URL").ok()
}

fn config(pairs: &[(&str, &str)]) -> ConfigMap {
    pairs.iter().map(|(k, v)| (*k, *v)).collect()
}

async fn poll_n(task: &mut dyn SourceTaskHandle, n: usize) -> Vec<ConnectRecord> {
    let mut out = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    while out.len() < n {
        assert!(tokio::time::Instant::now() < deadline, "timed out polling");
        out.extend(task.poll(100).await.unwrap());
    }
    out
}

fn record(value: &str, offset: i64) -> ConnectRecord {
    let mut r = ConnectRecord::new("orders", Value::String(value.into()));
    r.value_schema = Some(Schema::string());
    r.key = Value::String("eu".into());
    r.kafka_partition = Some(0);
    r.kafka_offset = offset;
    r.headers.add(
        "trace",
        Some(Schema::string()),
        Value::String(format!("t{offset}")),
    );
    r
}

async fn scenario(plugin: &dyn Plugin, url: &str, label: &str) {
    let suffix = format!(
        "{label}{}",
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );
    let stream_name = format!("FZ_{suffix}");
    let prefix = format!("fz.{suffix}");

    let client = async_nats::connect(url).await.unwrap();
    let js = jetstream::new(client);
    let mut stream = js
        .create_stream(jetstream::stream::Config {
            name: stream_name.clone(),
            subjects: vec![format!("{prefix}.>")],
            ..Default::default()
        })
        .await
        .unwrap();

    // Sink: three records, then the same records again (a replay after a
    // failure): JetStream keeps one copy of each.
    let subject = format!("{prefix}.${{topic}}.${{key}}");
    let sink_cfg = config(&[("nats.url", url), ("nats.subject", &subject)]);
    let mut task = plugin.sink_task().await.unwrap();
    task.start(sink::CLASS, "nats-sink", 0, &sink_cfg)
        .await
        .unwrap();
    let tp = TopicPartition::new("orders", 0);
    task.open(std::slice::from_ref(&tp)).await.unwrap();
    let batch: Vec<_> = ["alpha", "beta", "gamma"]
        .iter()
        .enumerate()
        .map(|(i, v)| record(v, i as i64))
        .collect();
    task.put(batch.clone()).await.unwrap();
    task.put(batch).await.unwrap();
    let offsets = BTreeMap::from([(tp.clone(), 3)]);
    let (committable, _) = task.pre_commit(offsets.clone()).await.unwrap();
    assert_eq!(committable, offsets);
    task.close(&[tp]).await.unwrap();
    task.stop().await.unwrap();
    assert_eq!(stream.info().await.unwrap().state.messages, 3);

    // Source: the stream back as records.
    let topic = "nats-${subject}";
    let source_cfg = config(&[
        ("nats.url", url),
        ("nats.stream", &stream_name),
        ("kafka.topic", topic),
        ("value.format", "string"),
    ]);
    let mut connector = plugin.connector().await.unwrap();
    connector
        .start(source::CLASS, "nats-source", &source_cfg)
        .await
        .unwrap();
    assert_eq!(connector.task_configs(4).await.unwrap().len(), 1);
    connector.stop().await.unwrap();

    let mut task = plugin.source_task().await.unwrap();
    task.start(source::CLASS, "nats-source", 0, &source_cfg, Vec::new())
        .await
        .unwrap();
    let records = poll_n(task.as_mut(), 3).await;
    let values: Vec<_> = records.iter().map(|r| r.value.clone()).collect();
    assert_eq!(
        values,
        ["alpha", "beta", "gamma"].map(|v| Value::String(v.into()))
    );
    let subject = format!("{prefix}.orders.eu");
    assert_eq!(records[0].topic, format!("nats-{subject}"));
    assert_eq!(records[0].key, Value::String(subject));
    assert!(
        records[1]
            .headers
            .iter()
            .any(|h| h.key == "trace" && h.value == Value::String("t1".into()))
    );
    let sequence = |r: &ConnectRecord| {
        r.source_offset
            .as_ref()
            .and_then(|o| o.map_get("sequence"))
            .and_then(Value::as_i64)
    };
    assert_eq!(
        records.iter().map(sequence).collect::<Vec<_>>(),
        [Some(1), Some(2), Some(3)]
    );
    task.stop().await.unwrap();

    // Restart after the second record: only the third comes back.
    let mut task = plugin.source_task().await.unwrap();
    task.start(
        source::CLASS,
        "nats-source",
        0,
        &source_cfg,
        vec![(
            records[1].source_partition.clone().unwrap(),
            records[1].source_offset.clone().unwrap(),
        )],
    )
    .await
    .unwrap();
    let rest = poll_n(task.as_mut(), 1).await;
    assert_eq!(rest.len(), 1);
    assert_eq!(rest[0].value, Value::String("gamma".into()));
    task.stop().await.unwrap();

    js.delete_stream(&stream_name).await.unwrap();
}

#[tokio::test]
async fn native_transport() {
    let Some(url) = nats_url() else {
        eprintln!("skipped: set NATS_URL to a NATS server with JetStream");
        return;
    };
    let plugin = NativePlugin::new("nats", bundle());
    scenario(&plugin, &url, "native").await;
}

#[tokio::test]
async fn grpc_transport() {
    let Some(url) = nats_url() else {
        eprintln!("skipped: set NATS_URL to a NATS server with JetStream");
        return;
    };
    let address = PluginAddress::Exec(
        PathBuf::from(env!("CARGO_BIN_EXE_franzoxide-nats")),
        Vec::new(),
    );
    let plugin = GrpcPlugin::connect(&address).await.unwrap();
    assert_eq!(plugin.transport(), "grpc");
    let classes: Vec<_> = plugin
        .descriptors()
        .into_iter()
        .map(|d| d.class_name)
        .collect();
    assert!(classes.contains(&source::CLASS.to_string()));
    assert!(classes.contains(&sink::CLASS.to_string()));
    scenario(&plugin, &url, "grpc").await;
}
