//! End to end test against the docker compose stack of the repository:
//! Avro records produced with the Confluent console producer are streamed
//! by the BigQuery sink to the BigQuery emulator, then read back with
//! `tabledata.list`.
//!
//! `scripts/e2e.sh` starts the stack and runs it; against a running stack:
//! `FRANZOXIDE_E2E=1 cargo test -p franzoxide-bigquery-sink --test e2e`.

use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::time::Duration;

use serde_json::{Value, json};

const WORKER: &str = "http://localhost:8084";
const BIGQUERY: &str = "http://localhost:9050/bigquery/v2/projects/franzoxide/datasets/e2e";
const TOPIC: &str = "bq-orders";
const CUSTOMERS: [&str; 3] = ["alice", "bob", "carol"];
const CITIES: [&str; 3] = ["Paris", "Madrid", "Lyon"];

const AVRO_SCHEMA: &str = r#"{
  "type": "record", "name": "Order", "namespace": "io.franzoxide.e2e",
  "fields": [
    {"name": "id", "type": "long"},
    {"name": "customer", "type": "string"},
    {"name": "amount", "type": "double"},
    {"name": "note", "type": ["null", "string"], "default": null},
    {"name": "tags", "type": {"type": "array", "items": "string"}},
    {"name": "address", "type": {"type": "record", "name": "Address", "fields": [
      {"name": "city", "type": "string"}, {"name": "zip", "type": "string"}]}},
    {"name": "created_at", "type": {"type": "long", "logicalType": "timestamp-millis"}}
  ]
}"#;

fn record(i: usize) -> Value {
    json!({
        "id": i + 1,
        "customer": CUSTOMERS[i],
        "amount": 12.5 * (i + 1) as f64,
        "note": if i == 0 { json!(null) } else { json!({"string": "fragile"}) },
        "tags": ["a", format!("t{i}")],
        "address": {"city": CITIES[i], "zip": format!("7500{i}")},
        "created_at": 1_700_000_000_000_i64 + i as i64,
    })
}

fn compose(args: &[&str], stdin: Option<&str>) {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
    let mut cmd = Command::new("docker");
    cmd.arg("compose").args(args).current_dir(root);
    cmd.stdin(if stdin.is_some() {
        Stdio::piped()
    } else {
        Stdio::null()
    });
    let mut child = cmd.spawn().expect("docker compose");
    if let Some(input) = stdin {
        use std::io::Write as _;
        child
            .stdin
            .take()
            .unwrap()
            .write_all(input.as_bytes())
            .unwrap();
    }
    let status = child.wait().expect("docker compose");
    assert!(status.success(), "docker compose {args:?} failed");
}

fn produce() {
    let lines: String = (0..CUSTOMERS.len())
        .map(|i| format!("{}\n", record(i)))
        .collect();
    let schema = format!("value.schema={AVRO_SCHEMA}");
    compose(
        &[
            "exec",
            "-T",
            "schema-registry",
            "kafka-avro-console-producer",
            "--bootstrap-server",
            "kafka:9092",
            "--topic",
            TOPIC,
            "--property",
            "schema.registry.url=http://schema-registry:8081",
            "--property",
            &schema,
        ],
        Some(&lines),
    );
}

/// `tabledata.list` rows as arrays of cell values (`f[].v`).
fn cells(row: &Value) -> Vec<Value> {
    row["f"]
        .as_array()
        .map(|f| f.iter().map(|c| c["v"].clone()).collect())
        .unwrap_or_default()
}

#[tokio::test]
async fn avro_records_to_bigquery() {
    if std::env::var_os("FRANZOXIDE_E2E").is_none() {
        eprintln!("skipped: set FRANZOXIDE_E2E=1 with the compose stack running");
        return;
    }
    produce();
    let http = reqwest::Client::new();
    let res = http
        .post(format!("{WORKER}/connectors"))
        .json(&json!({"name": "orders-bigquery", "config": {
            "connector.class": "com.wepay.kafka.connect.bigquery.BigQuerySinkConnector",
            "topics": TOPIC,
            "tasks.max": "1",
            "project": "franzoxide",
            "defaultDataset": "e2e",
            "keySource": "NONE",
            "franzoxide.bigquery.url": "http://bigquery:9050/bigquery/v2",
            "sanitizeTopics": "true",
            "autoCreateTables": "true",
            "timePartitioningType": "NONE",
            // Not `kafkaDataFieldName`: the emulator rejects its nested
            // `partition` and `offset` columns (reserved words it does not
            // quote), which BigQuery accepts.
            "kafkaKeyFieldName": "kafka_key",
            "value.converter": "io.confluent.connect.avro.AvroConverter",
            "value.converter.schema.registry.url": "http://schema-registry:8081",
        }}))
        .send()
        .await
        .expect("POST /connectors");
    let status = res.status();
    assert!(
        status.is_success(),
        "creating the connector: {status} {}",
        res.text().await.unwrap_or_default()
    );

    let mut rows = Vec::new();
    for _ in 0..120 {
        if let Ok(res) = http
            .get(format!("{BIGQUERY}/tables/bq_orders/data"))
            .send()
            .await
            && res.status().is_success()
        {
            let body: Value = res.json().await.unwrap();
            rows = body["rows"].as_array().cloned().unwrap_or_default();
            if rows.len() >= CUSTOMERS.len() {
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    let status: Value = http
        .get(format!("{WORKER}/connectors/orders-bigquery/status"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(rows.len(), CUSTOMERS.len(), "connector status: {status}");

    let table: Value = http
        .get(format!("{BIGQUERY}/tables/bq_orders"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let names: Vec<&str> = table["schema"]["fields"]
        .as_array()
        .unwrap()
        .iter()
        .map(|f| f["name"].as_str().unwrap())
        .collect();
    let col = |name: &str| names.iter().position(|n| *n == name).unwrap();
    let mut got: Vec<(String, String, String)> = rows
        .iter()
        .map(|r| {
            let c = cells(r);
            let address = cells(&c[col("address")]);
            (
                c[col("id")].as_str().unwrap_or_default().to_owned(),
                c[col("customer")].as_str().unwrap_or_default().to_owned(),
                address[0].as_str().unwrap_or_default().to_owned(),
            )
        })
        .collect();
    got.sort();
    let expected: Vec<(String, String, String)> = (0..CUSTOMERS.len())
        .map(|i| ((i + 1).to_string(), CUSTOMERS[i].into(), CITIES[i].into()))
        .collect();
    assert_eq!(got, expected, "rows: {rows:?}");
    assert!(names.contains(&"kafka_key"), "columns: {names:?}");
}
