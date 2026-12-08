//! The SQL state store on SQLite, and on PostgreSQL or MySQL when
//! `FRANZOXIDE_TEST_POSTGRES_URL` or `FRANZOXIDE_TEST_MYSQL_URL` is set.

use std::time::Duration;

use bytes::Bytes;
use franzoxide_backbone::{
    GroupClient, GroupError, GroupSpec, JoinOutcome, LogPosition, LogSpec, StateStore,
};
use franzoxide_config::ConfigMap;
use franzoxide_sql_state::SqlStateStore;

async fn store(url: &str) -> SqlStateStore {
    let mut m = ConfigMap::new();
    m.insert("url", url);
    // A fresh set of tables per test run.
    m.insert(
        "table.prefix",
        format!("t{}_", uuid::Uuid::new_v4().simple()).as_str(),
    );
    m.insert("poll.interval.ms", "10");
    m.insert("initial.rebalance.delay.ms", "100");
    SqlStateStore::from_config(&m).await.unwrap()
}

fn spec(group: &str) -> GroupSpec {
    GroupSpec {
        group_id: group.to_owned(),
        client_id: "test".into(),
        session_timeout: Duration::from_millis(600),
        rebalance_timeout: Duration::from_secs(3),
        protocol_type: "connect".into(),
        protocol: "default".into(),
    }
}

async fn logs(store: &SqlStateStore) {
    let spec = LogSpec {
        topic: "configs".into(),
        partitions: 1,
        replication: -1,
    };
    let log = store.open_log(&spec).await.unwrap();
    let again = store.open_log(&spec).await.unwrap();
    let mut pos = LogPosition::new();
    assert!(log.read_to_end(&mut pos).await.unwrap().is_empty());
    log.send(b"a".to_vec(), Some(b"1".to_vec())).await.unwrap();
    log.send(b"b".to_vec(), Some(b"2".to_vec())).await.unwrap();
    let read = log.read_to_end(&mut pos).await.unwrap();
    assert_eq!(read.len(), 2);
    assert_eq!(read[1].value.as_deref(), Some(&b"2"[..]));
    // A second handle on the same log sees the writes; older records of a
    // key are compacted away.
    again.send(b"a".to_vec(), None).await.unwrap();
    let read = log.read_to_end(&mut pos).await.unwrap();
    assert_eq!(read.len(), 1);
    assert_eq!(read[0].key_str(), "a");
    assert_eq!(read[0].value, None);
    let mut from_start = LogPosition::new();
    let all = again.read_to_end(&mut from_start).await.unwrap();
    assert_eq!(
        all.iter().map(|r| r.key_str()).collect::<Vec<_>>(),
        ["b", "a"]
    );
    assert_eq!(from_start, pos);

    // Concurrent writers: every record is read once, in order.
    let mut writers = Vec::new();
    for w in 0..4 {
        let log = store.open_log(&spec).await.unwrap();
        writers.push(tokio::spawn(async move {
            for i in 0..10 {
                log.send(format!("k{w}-{i}").into_bytes(), Some(vec![w]))
                    .await
                    .unwrap();
            }
        }));
    }
    for w in writers {
        w.await.unwrap();
    }
    let read = log.read_to_end(&mut pos).await.unwrap();
    assert_eq!(read.len(), 40);
    assert!(read.windows(2).all(|w| w[0].offset < w[1].offset));
}

/// Joins and syncs; the leader gives every member its own metadata.
async fn rejoin(member: &mut dyn GroupClient, metadata: &'static [u8]) -> (JoinOutcome, Bytes) {
    let j = member.join(Bytes::from_static(metadata)).await.unwrap();
    let assignment = member.sync(j.generation, j.members.clone()).await.unwrap();
    (j, assignment)
}

async fn group(store: &SqlStateStore) {
    let spec = spec("workers");
    let mut a = store.group_member(&spec).unwrap();
    let ja = a.join(Bytes::from_static(b"a")).await.unwrap();
    assert!(ja.is_leader());
    assert_eq!(ja.generation, 1);
    let mine = a.sync(1, ja.members.clone()).await.unwrap();
    assert_eq!(&mine[..], b"a");
    a.heartbeat(1).await.unwrap();

    // A second member starts a rebalance, seen by the first heartbeat.
    let mut b = store.group_member(&spec).unwrap();
    let jb = tokio::spawn(async move {
        let (j, assignment) = rejoin(b.as_mut(), b"b").await;
        (j, assignment, b)
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(matches!(a.heartbeat(1).await, Err(GroupError::Rebalance)));
    let (ja, mine) = rejoin(a.as_mut(), b"a").await;
    let (jb, theirs, mut b) = jb.await.unwrap();
    assert_eq!((ja.generation, jb.generation), (2, 2));
    assert_eq!(ja.leader_id, jb.leader_id);
    assert_eq!(ja.members.len() + jb.members.len(), 2);
    assert_eq!((&mine[..], &theirs[..]), (&b"a"[..], &b"b"[..]));

    // b leaves: a rebalances alone.
    b.leave().await.unwrap();
    assert!(matches!(a.heartbeat(2).await, Err(GroupError::Rebalance)));
    let (ja, mine) = rejoin(a.as_mut(), b"a").await;
    assert_eq!(ja.generation, 3);
    assert_eq!(ja.members.len(), 1);
    assert_eq!(&mine[..], b"a");

    // A silent member is evicted after the session timeout.
    let mut c = store.group_member(&spec).unwrap();
    let jc = tokio::spawn(async move {
        let (j, _) = rejoin(c.as_mut(), b"c").await;
        (j.generation, c)
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(matches!(a.heartbeat(3).await, Err(GroupError::Rebalance)));
    let (ja, _) = rejoin(a.as_mut(), b"a").await;
    let (g, mut c) = jc.await.unwrap();
    assert_eq!(g, ja.generation);
    for _ in 0..20 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        if a.heartbeat(g).await.is_err() {
            break;
        }
    }
    let (ja, _) = rejoin(a.as_mut(), b"a").await;
    assert_eq!(ja.members.len(), 1);
    assert!(matches!(
        c.heartbeat(g).await,
        Err(GroupError::UnknownMember)
    ));
}

async fn check(url: &str) {
    let s = store(url).await;
    logs(&s).await;
    group(&s).await;
}

#[tokio::test]
async fn sqlite() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!(
        "sqlite://{}?mode=rwc",
        dir.path().join("state.db").display()
    );
    check(&url).await;
}

#[tokio::test]
async fn postgres() {
    match std::env::var("FRANZOXIDE_TEST_POSTGRES_URL") {
        Ok(url) => check(&url).await,
        Err(_) => eprintln!("FRANZOXIDE_TEST_POSTGRES_URL not set, skipping"),
    }
}

#[tokio::test]
async fn mysql() {
    match std::env::var("FRANZOXIDE_TEST_MYSQL_URL") {
        Ok(url) => check(&url).await,
        Err(_) => eprintln!("FRANZOXIDE_TEST_MYSQL_URL not set, skipping"),
    }
}
