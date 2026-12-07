//! Group membership against a real broker. Runs when
//! `FRANZOXIDE_TEST_BOOTSTRAP` is set (e.g. `localhost:9092`).

use std::time::Duration;

use bytes::Bytes;
use franzoxide_runtime::group::{GroupClient, GroupError, KafkaGroupClient, KafkaGroupConfig};

fn client(bootstrap: &str, group: &str, name: &str) -> KafkaGroupClient {
    KafkaGroupClient::new(KafkaGroupConfig {
        bootstrap_servers: vec![bootstrap.to_string()],
        group_id: group.to_string(),
        client_id: name.to_string(),
        session_timeout: Duration::from_secs(10),
        rebalance_timeout: Duration::from_secs(10),
        request_timeout: Duration::from_secs(10),
    })
}

/// Retries retriable errors (coordinator still loading), as the herder does.
async fn join(
    c: &mut KafkaGroupClient,
    md: &'static [u8],
) -> franzoxide_runtime::group::JoinOutcome {
    for _ in 0..100 {
        match c.join(Bytes::from_static(md)).await {
            Ok(j) => return j,
            Err(GroupError::Retriable(e)) => {
                eprintln!("retrying: {e}");
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
            Err(e) => panic!("{e}"),
        }
    }
    panic!("join never succeeded")
}

#[tokio::test]
async fn two_workers_share_a_generation() {
    let Ok(bootstrap) = std::env::var("FRANZOXIDE_TEST_BOOTSTRAP") else {
        eprintln!("FRANZOXIDE_TEST_BOOTSTRAP not set, skipping");
        return;
    };
    let group = format!("fx-test-{}", uuid::Uuid::new_v4());
    let mut a = client(&bootstrap, &group, "a");
    let ja = join(&mut a, b"meta-a").await;
    assert!(ja.is_leader());
    let mine = a
        .sync(
            ja.generation,
            vec![(ja.member_id.clone(), Bytes::from_static(b"assign-a"))],
        )
        .await
        .unwrap();
    assert_eq!(&mine[..], b"assign-a");
    a.heartbeat(ja.generation).await.unwrap();

    let mut b = client(&bootstrap, &group, "b");
    let jb = tokio::spawn(async move {
        let j = join(&mut b, b"meta-b").await;
        let assignment = b.sync(j.generation, Vec::new()).await.unwrap();
        (b, j, assignment)
    });
    // The first member learns about the rebalance through its heartbeat.
    let mut rebalance = false;
    for _ in 0..50 {
        match a.heartbeat(ja.generation).await {
            Err(GroupError::Rebalance) => {
                rebalance = true;
                break;
            }
            Ok(()) => tokio::time::sleep(Duration::from_millis(200)).await,
            Err(e) => panic!("{e}"),
        }
    }
    assert!(rebalance);
    let ja2 = join(&mut a, b"meta-a").await;
    assert_eq!(ja2.members.len(), 2);
    let assignments = ja2
        .members
        .iter()
        .map(|(id, md)| (id.clone(), md.clone()))
        .collect();
    let mine = a.sync(ja2.generation, assignments).await.unwrap();
    assert_eq!(&mine[..], b"meta-a");
    let (mut b, j, theirs) = jb.await.unwrap();
    assert_eq!(j.generation, ja2.generation);
    assert_eq!(&theirs[..], b"meta-b");
    b.leave().await.unwrap();
    a.leave().await.unwrap();
}

#[tokio::test]
async fn internal_topics_on_kafka() {
    use franzoxide_config::ConfigMap;
    use franzoxide_runtime::kafka::{KafkaLog, ensure_topic};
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
