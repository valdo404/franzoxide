//! End to end test against the docker compose stack with
//! `docker-compose.databases.yml`: Avro orders are inserted by the
//! ClickHouse sink into a MergeTree table.
//!
//! `scripts/e2e.sh` starts the stack and runs it; against a running stack
//! (with `COMPOSE_FILE` naming the overlays):
//! `FRANZOXIDE_E2E=1 cargo test -p franzoxide-clickhouse-sink --test e2e`.

use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::time::Duration;

use serde_json::json;

const WORKER: &str = "http://localhost:8083";
const CLICKHOUSE: &str = "http://localhost:8123/";

const AVRO_SCHEMA: &str = r#"{
  "type": "record", "name": "Order", "namespace": "io.franzoxide.e2e",
  "fields": [
    {"name": "id", "type": "long"},
    {"name": "customer", "type": "string"},
    {"name": "tags", "type": {"type": "array", "items": "string"}},
    {"name": "created_at", "type": {"type": "long", "logicalType": "timestamp-millis"}}
  ]
}"#;

async fn sql(http: &reqwest::Client, query: &str) -> String {
    let res = http
        .post(CLICKHOUSE)
        .header("X-ClickHouse-User", "franzoxide")
        .header("X-ClickHouse-Key", "franzoxide")
        .header("X-ClickHouse-Database", "franzoxide")
        .body(query.to_owned())
        .send()
        .await
        .expect("ClickHouse");
    let status = res.status();
    let body = res.text().await.unwrap_or_default();
    assert!(status.is_success(), "{query}: {body}");
    body
}

fn produce(topic: &str) {
    let lines: String = ["alice", "bob", "carol"]
        .iter()
        .enumerate()
        .map(|(i, c)| {
            format!(
                "{}\n",
                json!({"id": i + 1, "customer": c, "tags": [format!("t{i}")],
                       "created_at": 1_700_000_000_000_i64 + i as i64})
            )
        })
        .collect();
    let schema = format!("value.schema={AVRO_SCHEMA}");
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
    let mut child = Command::new("docker")
        .args([
            "compose",
            "exec",
            "-T",
            "schema-registry",
            "kafka-avro-console-producer",
            "--bootstrap-server",
            "kafka:9092",
            "--topic",
            topic,
            "--property",
            "schema.registry.url=http://schema-registry:8081",
            "--property",
            &schema,
        ])
        .current_dir(root)
        .stdin(Stdio::piped())
        .spawn()
        .expect("docker compose");
    use std::io::Write as _;
    child
        .stdin
        .take()
        .unwrap()
        .write_all(lines.as_bytes())
        .unwrap();
    assert!(child.wait().unwrap().success(), "producer failed");
}

#[tokio::test]
async fn avro_to_clickhouse() {
    if std::env::var_os("FRANZOXIDE_E2E").is_none() {
        eprintln!("skipped: set FRANZOXIDE_E2E=1 with the compose stack up (scripts/e2e.sh)");
        return;
    }
    let run = chrono::Utc::now().timestamp_millis();
    let http = reqwest::Client::new();
    let topic = format!("e2e-clickhouse-{run}");
    let table = format!("orders_{run}");
    sql(
        &http,
        &format!(
            "CREATE TABLE {table} (id Int64, customer String, tags Array(String), \
             created_at DateTime64(3, 'UTC')) ENGINE = MergeTree ORDER BY id"
        ),
    )
    .await;
    produce(&topic);

    let name = format!("e2e-clickhouse-{run}");
    let res = http
        .put(format!("{WORKER}/connectors/{name}/config"))
        .json(&json!({
            "connector.class": "com.clickhouse.kafka.connect.ClickHouseSinkConnector",
            "topics": topic,
            "hostname": "clickhouse",
            "port": "8123",
            "ssl": "false",
            "database": "franzoxide",
            "username": "franzoxide",
            "password": "franzoxide",
            "topic2TableMap": format!("{topic}={table}"),
            "value.converter": "io.confluent.connect.avro.AvroConverter",
            "value.converter.schema.registry.url": "http://schema-registry:8081",
        }))
        .send()
        .await
        .unwrap();
    assert!(res.status().is_success(), "{}", res.text().await.unwrap());

    let query =
        format!("SELECT id, customer, tags, created_at FROM {table} ORDER BY id FORMAT CSV");
    let expected = "1,\"alice\",\"['t0']\",\"2023-11-14 22:13:20.000\"\n\
                    2,\"bob\",\"['t1']\",\"2023-11-14 22:13:20.001\"\n\
                    3,\"carol\",\"['t2']\",\"2023-11-14 22:13:20.002\"\n";
    let mut got = String::new();
    for _ in 0..120 {
        got = sql(&http, &query).await;
        if got == expected {
            eprintln!("ok clickhouse: {table}");
            return;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    let status = http
        .get(format!("{WORKER}/connectors/{name}/status"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    panic!("got {got:?}; status: {status}");
}
