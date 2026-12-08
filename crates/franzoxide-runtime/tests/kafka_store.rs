//! The internal stores on Kafka topics. Runs when
//! `FRANZOXIDE_TEST_BOOTSTRAP` is set (e.g. `localhost:9092`).

#[tokio::test]
async fn internal_topics_on_kafka() {
    use franzoxide_config::ConfigMap;
    use franzoxide_kafka::{KafkaLog, ensure_topic};
    use franzoxide_runtime::store::{ConfigStore, OffsetStore, TargetState};
    use std::sync::Arc;

    let Ok(bootstrap) = std::env::var("FRANZOXIDE_TEST_BOOTSTRAP") else {
        eprintln!("FRANZOXIDE_TEST_BOOTSTRAP not set, skipping");
        return;
    };
    let client: ConfigMap = [("bootstrap.servers", bootstrap.as_str())]
        .into_iter()
        .collect();
    let suffix = uuid::Uuid::new_v4();
    let configs_topic = format!("fx-configs-{suffix}");
    let offsets_topic = format!("fx-offsets-{suffix}");
    ensure_topic(&client, &configs_topic, 1, 1).await.unwrap();
    ensure_topic(&client, &offsets_topic, 5, 1).await.unwrap();
    // Idempotent.
    ensure_topic(&client, &configs_topic, 1, 1).await.unwrap();

    let log = Arc::new(
        KafkaLog::open(&client, &client, &configs_topic)
            .await
            .unwrap(),
    );
    let mut store = ConfigStore::new(log.clone());
    let config: ConfigMap = [("connector.class", "FileStreamSink"), ("topics", "t")]
        .into_iter()
        .collect();
    store
        .put_connector_config("c", &config, Some(TargetState::Paused))
        .await
        .unwrap();
    store
        .put_task_configs("c", std::slice::from_ref(&config))
        .await
        .unwrap();
    store.refresh().await.unwrap();
    assert_eq!(store.snapshot().task_count("c"), 1);
    assert_eq!(
        store.snapshot().target_state("c"),
        Some(TargetState::Paused)
    );
    assert_eq!(store.snapshot().offset, 3);

    // A second reader (another worker) sees the same state.
    let other = Arc::new(
        KafkaLog::open(&client, &client, &configs_topic)
            .await
            .unwrap(),
    );
    let mut store2 = ConfigStore::new(other);
    store2.refresh().await.unwrap();
    assert_eq!(store2.snapshot(), store.snapshot());

    let olog = Arc::new(
        KafkaLog::open(&client, &client, &offsets_topic)
            .await
            .unwrap(),
    );
    assert_eq!(olog.partitions().len(), 5);
    let mut offsets = OffsetStore::new(olog);
    let partition = franzoxide_connect_data::Value::string_map([(
        "filename",
        franzoxide_connect_data::Value::String("/in".into()),
    )]);
    let offset = franzoxide_connect_data::Value::string_map([(
        "position",
        franzoxide_connect_data::Value::Int64(7),
    )]);
    offsets
        .write("src", &[(partition.clone(), offset.clone())])
        .await
        .unwrap();
    offsets.refresh().await.unwrap();
    assert_eq!(offsets.offset("src", &partition), Some(&offset));
}
