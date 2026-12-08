//! Group membership against a real broker. Runs when
//! `FRANZOXIDE_TEST_BOOTSTRAP` is set (e.g. `localhost:9092`).

use std::time::Duration;

use bytes::Bytes;
use franzoxide_backbone::{GroupClient, GroupError, JoinOutcome};
use franzoxide_kafka::{KafkaGroupClient, KafkaGroupConfig};

fn client(bootstrap: &str, group: &str, name: &str) -> KafkaGroupClient {
    KafkaGroupClient::new(KafkaGroupConfig {
        bootstrap_servers: vec![bootstrap.to_string()],
        group_id: group.to_string(),
        client_id: name.to_string(),
        session_timeout: Duration::from_secs(10),
        rebalance_timeout: Duration::from_secs(10),
        request_timeout: Duration::from_secs(10),
        protocol_type: "connect".into(),
        protocol: "default".into(),
    })
}

/// Retries retriable errors (coordinator still loading), as the herder does.
async fn join(c: &mut KafkaGroupClient, md: &'static [u8]) -> JoinOutcome {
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
