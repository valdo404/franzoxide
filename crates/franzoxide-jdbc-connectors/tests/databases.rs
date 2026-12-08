//! The JDBC sink and source against real databases: SQLite always,
//! PostgreSQL with `POSTGRES_URL` and MySQL with `MYSQL_URL`
//! (`jdbc:postgresql://localhost:5432/franzoxide?user=...&password=...`).
//!
//! The sink creates and evolves a table, upserts and deletes rows; the
//! source reads them back, and resumes from its offsets.

use std::time::Duration;

use franzoxide_config::ConfigMap;
use franzoxide_connect_data::logical::{self, Decimal};
use franzoxide_connect_data::{ConnectRecord, Schema, SchemaBuilder, SchemaRef, Struct, Value};
use franzoxide_jdbc_connectors::config::translate_url;
use franzoxide_jdbc_connectors::db::{Db, SqlValue, Statement};
use franzoxide_jdbc_connectors::sink::JdbcSinkTask;
use franzoxide_jdbc_connectors::source::{JdbcSourceConnector, JdbcSourceTask};
use franzoxide_plugin_sdk::{
    Connector, ConnectorContext, SinkTask, SinkTaskContext, SourceTask, SourceTaskContext,
};

fn schema(with_note: bool) -> SchemaRef {
    let b = SchemaBuilder::struct_()
        .name("Order")
        .field("id", Schema::int64())
        .field("customer", Schema::string())
        .field("amount", logical::decimal_builder(2).optional().build())
        .field("paid", Schema::boolean())
        .field("updated_at", logical::timestamp_builder().build());
    if with_note {
        b.field("note", Schema::optional_string()).build()
    } else {
        b.build()
    }
}

fn order(schema: &SchemaRef, id: i64, customer: &str, amount: &str, at: i64) -> Struct {
    let mut s = Struct::new(schema.clone());
    s.put("id", id).unwrap();
    s.put("customer", customer).unwrap();
    s.put(
        "amount",
        Value::Bytes(Decimal::parse(amount, 2).unwrap().to_bytes()),
    )
    .unwrap();
    s.put("paid", id % 2 == 0).unwrap();
    s.put("updated_at", Value::Int64(at)).unwrap();
    if schema.field("note").is_some() {
        s.put("note", "evolved").unwrap();
    }
    s
}

fn record(topic: &str, offset: i64, value: Struct) -> ConnectRecord {
    let mut key = Struct::new(
        SchemaBuilder::struct_()
            .field("id", Schema::int64())
            .build(),
    );
    key.put("id", value.get("id").unwrap().clone()).unwrap();
    let mut r = ConnectRecord::new(topic, Value::Struct(value.clone()));
    r.value_schema = Some(value.schema().clone());
    r.key_schema = Some(key.schema().clone());
    r.key = Value::Struct(key);
    r.kafka_partition = Some(0);
    r.kafka_offset = offset;
    r
}

fn tombstone(topic: &str, offset: i64, id: i64) -> ConnectRecord {
    let mut r = record(topic, offset, order(&schema(true), id, "", "0", 0));
    r.value = Value::Null;
    r.value_schema = None;
    r
}

fn config(url: &str, pairs: &[(&str, &str)]) -> ConfigMap {
    let mut c: ConfigMap = pairs.iter().map(|(k, v)| (*k, *v)).collect();
    c.insert("connection.url", url);
    c
}

async fn poll_n(task: &mut JdbcSourceTask, n: usize) -> Vec<ConnectRecord> {
    let mut out = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    while out.len() < n {
        assert!(tokio::time::Instant::now() < deadline, "timed out: {out:?}");
        out.extend(task.poll(100).await.unwrap());
    }
    out
}

fn field<'a>(r: &'a ConnectRecord, name: &str) -> &'a Value {
    r.value.as_struct().unwrap().get(name).unwrap()
}

async fn scenario(url: &str, label: &str) {
    let topic = format!("orders_{label}");
    // Clean slate.
    let (kind, sqlx_url) = translate_url(url).unwrap();
    let conn = franzoxide_jdbc_connectors::config::ConnectionConfig {
        kind,
        url: sqlx_url,
        user: None,
        password: None,
        attempts: 30,
        backoff: Duration::from_secs(1),
        quote: true,
    };
    let db = Db::connect(&conn).await.unwrap();
    let quoted = match kind {
        franzoxide_jdbc_connectors::dialect::Kind::MySql => format!("`{topic}`"),
        _ => format!("\"{topic}\""),
    };
    db.execute(vec![Statement {
        sql: format!("DROP TABLE IF EXISTS {quoted}"),
        params: Vec::new(),
    }])
    .await
    .unwrap();

    // Sink: create, upsert, replay, evolve, delete.
    let mut sink = JdbcSinkTask::default();
    sink.start(
        SinkTaskContext::new(),
        config(
            url,
            &[
                ("insert.mode", "upsert"),
                ("pk.mode", "record_key"),
                ("delete.enabled", "true"),
                ("auto.create", "true"),
                ("auto.evolve", "true"),
            ],
        ),
    )
    .await
    .unwrap();
    let s1 = schema(false);
    let t0 = 1_700_000_000_000;
    let batch: Vec<_> = [(1, "ada", "10.50"), (2, "bob", "-3.25"), (3, "cyd", "0.01")]
        .iter()
        .enumerate()
        .map(|(i, (id, c, a))| record(&topic, i as i64, order(&s1, *id, c, a, t0 + *id * 1000)))
        .collect();
    sink.put(batch.clone()).await.unwrap();
    sink.put(batch).await.unwrap();
    let s2 = schema(true);
    sink.put(vec![
        record(&topic, 3, order(&s2, 2, "bob", "99.99", t0 + 5000)),
        record(&topic, 4, order(&s2, 4, "dan", "1.00", t0 + 6000)),
        tombstone(&topic, 5, 3),
    ])
    .await
    .unwrap();
    sink.stop().await.unwrap();

    let rows = db
        .query(
            &format!("SELECT id, customer, note FROM {quoted} ORDER BY id"),
            Vec::new(),
        )
        .await
        .unwrap();
    let ids: Vec<_> = rows
        .iter()
        .map(|r| franzoxide_jdbc_connectors::convert::integer(r.get("id").unwrap()))
        .collect();
    assert_eq!(ids, [Some(1), Some(2), Some(4)], "{label}");
    assert_eq!(
        rows[1].get("note"),
        Some(&SqlValue::Text(Some("evolved".into())))
    );
    assert_eq!(rows[0].get("note"), Some(&SqlValue::Text(None)));

    // Source: incrementing on id.
    let source_cfg = config(
        url,
        &[
            ("mode", "incrementing"),
            ("incrementing.column.name", "id"),
            ("table.whitelist", &topic),
            ("topic.prefix", "jdbc-"),
            ("poll.interval.ms", "100"),
        ],
    );
    let mut connector = JdbcSourceConnector::default();
    connector
        .start(
            ConnectorContext::new(tokio::sync::mpsc::unbounded_channel().0),
            source_cfg.clone(),
        )
        .await
        .unwrap();
    let tasks = connector.task_configs(4).await.unwrap();
    assert_eq!(tasks.len(), 1);
    let mut source = JdbcSourceTask::default();
    source
        .start(SourceTaskContext::new(Vec::new()), tasks[0].clone())
        .await
        .unwrap();
    let records = poll_n(&mut source, 3).await;
    source.stop().await.unwrap();
    assert_eq!(records[0].topic, format!("jdbc-{topic}"));
    assert_eq!(field(&records[0], "customer"), &Value::String("ada".into()));
    let amount = if label == "sqlite" {
        Value::String("10.50".into())
    } else {
        Value::Bytes(Decimal::parse("10.50", 2).unwrap().to_bytes())
    };
    assert_eq!(field(&records[0], "amount"), &amount, "{label}");
    assert_eq!(field(&records[1], "updated_at"), &Value::Int64(t0 + 5000));
    assert_eq!(field(&records[2], "note"), &Value::String("evolved".into()));
    let ids: Vec<_> = records.iter().map(|r| field(r, "id").as_i64()).collect();
    assert_eq!(ids, [Some(1), Some(2), Some(4)]);

    // Restart after the second row.
    let offsets = Vec::from([(
        records[1].source_partition.clone().unwrap(),
        records[1].source_offset.clone().unwrap(),
    )]);
    let mut source = JdbcSourceTask::default();
    source
        .start(SourceTaskContext::new(offsets), tasks[0].clone())
        .await
        .unwrap();
    let rest = poll_n(&mut source, 1).await;
    assert_eq!(field(&rest[0], "id").as_i64(), Some(4));
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert!(source.poll(100).await.unwrap().is_empty());
    source.stop().await.unwrap();

    // timestamp+incrementing: every row once, in time order.
    let mut source = JdbcSourceTask::default();
    source
        .start(
            SourceTaskContext::new(Vec::new()),
            config(
                url,
                &[
                    ("mode", "timestamp+incrementing"),
                    ("incrementing.column.name", "id"),
                    ("timestamp.column.name", "updated_at"),
                    ("table.whitelist", &topic),
                    ("batch.max.rows", "2"),
                    ("poll.interval.ms", "100"),
                ],
            ),
        )
        .await
        .unwrap();
    let records = poll_n(&mut source, 3).await;
    let ids: Vec<_> = records.iter().map(|r| field(r, "id").as_i64()).collect();
    assert_eq!(ids, [Some(1), Some(2), Some(4)], "{label}");
    assert_eq!(
        records[2]
            .source_offset
            .as_ref()
            .and_then(|o| o.map_get("timestamp"))
            .and_then(Value::as_i64),
        Some(t0 + 6000)
    );
    source.stop().await.unwrap();
}

#[tokio::test]
async fn sqlite() {
    let path = std::env::temp_dir().join(format!("franzoxide-jdbc-{}.db", std::process::id()));
    let _ = std::fs::remove_file(&path);
    scenario(&format!("jdbc:sqlite:{}", path.display()), "sqlite").await;
    let _ = std::fs::remove_file(&path);
}

#[tokio::test]
async fn postgres() {
    let Ok(url) = std::env::var("POSTGRES_URL") else {
        eprintln!("skipped: set POSTGRES_URL");
        return;
    };
    scenario(&url, "pg").await;
}

#[tokio::test]
async fn mysql() {
    let Ok(url) = std::env::var("MYSQL_URL") else {
        eprintln!("skipped: set MYSQL_URL");
        return;
    };
    scenario(&url, "mysql").await;
}
