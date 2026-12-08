//! End to end test against the docker compose stack of the repository
//! (Kafka, Confluent Schema Registry, SeaweedFS and two franzoxide workers).
//!
//! Records are produced in Avro, JSON Schema and Protobuf with the Confluent
//! console producers, then sunk to S3 in JSON, Avro and Parquet by nine S3
//! sink connectors; every object is read back and checked.
//!
//! `scripts/e2e.sh` starts the stack and runs it; against a running stack:
//! `FRANZOXIDE_E2E=1 cargo test -p franzoxide-storage-sink --test e2e`.

use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::time::Duration;

use bytes::Bytes;
use object_store::aws::AmazonS3Builder;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt as _};
use serde_json::{Value, json};

const WORKERS: [&str; 2] = ["http://localhost:8083", "http://localhost:8084"];
const BUCKET: &str = "franzoxide";
const RECORDS: usize = 3;
const CUSTOMERS: [&str; RECORDS] = ["alice", "bob", "carol"];
const CITIES: [&str; RECORDS] = ["Paris", "Madrid", "Lyon"];

struct Payload {
    name: &'static str,
    producer: &'static str,
    converter: &'static str,
    schema: &'static str,
    record: fn(usize) -> Value,
}

const AVRO_SCHEMA: &str = r#"{
  "type": "record", "name": "Order", "namespace": "io.franzoxide.e2e",
  "fields": [
    {"name": "id", "type": "long"},
    {"name": "customer", "type": "string"},
    {"name": "amount", "type": "double"},
    {"name": "paid", "type": "boolean"},
    {"name": "note", "type": ["null", "string"], "default": null},
    {"name": "tags", "type": {"type": "array", "items": "string"}},
    {"name": "attributes", "type": {"type": "map", "values": "string"}},
    {"name": "address", "type": {"type": "record", "name": "Address", "fields": [
      {"name": "city", "type": "string"}, {"name": "zip", "type": "string"}]}},
    {"name": "status", "type": {"type": "enum", "name": "Status", "symbols": ["NEW", "SHIPPED"]}},
    {"name": "created_at", "type": {"type": "long", "logicalType": "timestamp-millis"}},
    {"name": "day", "type": {"type": "int", "logicalType": "date"}},
    {"name": "price", "type": {"type": "bytes", "logicalType": "decimal", "precision": 10, "scale": 2}}
  ]
}"#;

const JSON_SCHEMA: &str = r#"{
  "$schema": "http://json-schema.org/draft-07/schema#",
  "title": "Order", "type": "object",
  "properties": {
    "id": {"type": "integer"},
    "customer": {"type": "string"},
    "amount": {"type": "number"},
    "paid": {"type": "boolean"},
    "note": {"oneOf": [{"type": "null"}, {"type": "string"}]},
    "tags": {"type": "array", "items": {"type": "string"}},
    "address": {
      "type": "object",
      "properties": {"city": {"type": "string"}, "zip": {"type": "string"}},
      "required": ["city", "zip"]
    }
  },
  "required": ["id", "customer", "amount", "paid", "tags", "address"]
}"#;

const PROTOBUF_SCHEMA: &str = r#"syntax = "proto3";
package io.franzoxide.e2e;
import "google/protobuf/timestamp.proto";

message Order {
  int64 id = 1;
  string customer = 2;
  double amount = 3;
  bool paid = 4;
  repeated string tags = 5;
  map<string, string> attributes = 6;
  Address address = 7;
  Status status = 8;
  google.protobuf.Timestamp created_at = 9;
  oneof payment {
    string card = 10;
    string iban = 11;
  }
}

message Address {
  string city = 1;
  string zip = 2;
}

enum Status {
  NEW = 0;
  SHIPPED = 1;
}
"#;

fn avro_record(i: usize) -> Value {
    json!({
        "id": i + 1,
        "customer": CUSTOMERS[i],
        "amount": 12.5 * (i + 1) as f64,
        "paid": i.is_multiple_of(2),
        "note": if i == 0 { json!(null) } else { json!({"string": "fragile"}) },
        "tags": ["a", format!("t{i}")],
        "attributes": {"channel": "web"},
        "address": {"city": CITIES[i], "zip": format!("7500{i}")},
        "status": if i == 2 { "SHIPPED" } else { "NEW" },
        "created_at": 1_700_000_000_000_i64 + i as i64,
        "day": 19_675 + i,
        // Avro JSON encoding of bytes: 0x30 0x39 = 12345, i.e. 123.45.
        "price": "09",
    })
}

fn json_schema_record(i: usize) -> Value {
    json!({
        "id": i + 1,
        "customer": CUSTOMERS[i],
        "amount": 12.5 * (i + 1) as f64,
        "paid": i.is_multiple_of(2),
        "note": if i == 0 { json!(null) } else { json!("fragile") },
        "tags": ["a", format!("t{i}")],
        "address": {"city": CITIES[i], "zip": format!("7500{i}")},
    })
}

fn protobuf_record(i: usize) -> Value {
    let mut v = json!({
        "id": i + 1,
        "customer": CUSTOMERS[i],
        "amount": 12.5 * (i + 1) as f64,
        "paid": i.is_multiple_of(2),
        "tags": ["a", format!("t{i}")],
        "attributes": {"channel": "web"},
        "address": {"city": CITIES[i], "zip": format!("7500{i}")},
        "status": if i == 2 { "SHIPPED" } else { "NEW" },
        "created_at": format!("2024-01-0{}T10:00:00Z", i + 1),
    });
    let (k, val) = if i.is_multiple_of(2) {
        ("card", "4242")
    } else {
        ("iban", "FR76")
    };
    v[k] = json!(val);
    v
}

const PAYLOADS: [Payload; 3] = [
    Payload {
        name: "avro",
        producer: "kafka-avro-console-producer",
        converter: "io.confluent.connect.avro.AvroConverter",
        schema: AVRO_SCHEMA,
        record: avro_record,
    },
    Payload {
        name: "jsonschema",
        producer: "kafka-json-schema-console-producer",
        converter: "io.confluent.connect.json.JsonSchemaConverter",
        schema: JSON_SCHEMA,
        record: json_schema_record,
    },
    Payload {
        name: "protobuf",
        producer: "kafka-protobuf-console-producer",
        converter: "io.confluent.connect.protobuf.ProtobufConverter",
        schema: PROTOBUF_SCHEMA,
        record: protobuf_record,
    },
];

/// (name, format class, extension)
const FORMATS: [(&str, &str, &str); 3] = [
    (
        "json",
        "io.confluent.connect.s3.format.json.JsonFormat",
        ".json",
    ),
    (
        "avro",
        "io.confluent.connect.s3.format.avro.AvroFormat",
        ".avro",
    ),
    (
        "parquet",
        "io.confluent.connect.s3.format.parquet.ParquetFormat",
        // The codec is part of the extension, as with Confluent.
        ".snappy.parquet",
    ),
];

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

fn produce(payload: &Payload, topic: &str) {
    compose(
        &[
            "exec",
            "-T",
            "kafka",
            "/opt/kafka/bin/kafka-topics.sh",
            "--bootstrap-server",
            "kafka:9092",
            "--create",
            "--topic",
            topic,
            "--partitions",
            "1",
            "--replication-factor",
            "1",
        ],
        None,
    );
    let lines: String = (0..RECORDS)
        .map(|i| format!("{}\n", (payload.record)(i)))
        .collect();
    let schema = format!("value.schema={}", payload.schema);
    compose(
        &[
            "exec",
            "-T",
            "schema-registry",
            payload.producer,
            "--bootstrap-server",
            "kafka:9092",
            "--topic",
            topic,
            "--property",
            "schema.registry.url=http://schema-registry:8081",
            "--property",
            &schema,
        ],
        Some(&lines),
    );
}

fn s3() -> impl ObjectStore {
    AmazonS3Builder::new()
        .with_endpoint("http://localhost:8333")
        .with_allow_http(true)
        .with_bucket_name(BUCKET)
        .with_region("us-east-1")
        .with_access_key_id("franzoxide")
        .with_secret_access_key("franzoxide")
        .with_virtual_hosted_style_request(false)
        .build()
        .expect("s3 client")
}

async fn create_connector(http: &reqwest::Client, worker: &str, name: &str, config: Value) {
    let res = http
        .post(format!("{worker}/connectors"))
        .json(&json!({"name": name, "config": config}))
        .send()
        .await
        .expect("POST /connectors");
    let status = res.status();
    let body = res.text().await.unwrap_or_default();
    assert!(status.is_success(), "creating {name}: {status} {body}");
}

async fn wait_object(
    store: &impl ObjectStore,
    http: &reqwest::Client,
    connector: &str,
    key: &str,
) -> Bytes {
    for _ in 0..120 {
        if let Ok(got) = store.get(&Path::from(key)).await {
            return got.bytes().await.expect("object body");
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    let status = match http
        .get(format!("{}/connectors/{connector}/status", WORKERS[0]))
        .send()
        .await
    {
        Ok(r) => r.text().await.unwrap_or_default(),
        Err(e) => e.to_string(),
    };
    panic!("{key} was not written; {connector} status: {status}");
}

/// Rows as JSON, whatever the format.
fn decode(format: &str, bytes: Bytes) -> Vec<Value> {
    match format {
        "json" => std::str::from_utf8(&bytes)
            .unwrap()
            .lines()
            .map(|l| serde_json::from_str(l).expect("JSON line"))
            .collect(),
        "avro" => apache_avro::Reader::new(&bytes[..])
            .expect("Avro container")
            .map(|v| Value::try_from(v.expect("Avro record")).expect("Avro to JSON"))
            .collect(),
        "parquet" => parquet_rows(bytes),
        other => unreachable!("{other}"),
    }
}

/// The checked columns of a Parquet object.
fn parquet_rows(bytes: Bytes) -> Vec<Value> {
    use arrow_array::{Array, Int64Array, StringArray, StructArray};
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

    let reader = ParquetRecordBatchReaderBuilder::try_new(bytes)
        .expect("Parquet file")
        .build()
        .expect("Parquet reader");
    let mut rows = Vec::new();
    for batch in reader {
        let batch = batch.expect("record batch");
        let col = |name: &str| {
            batch
                .column_by_name(name)
                .unwrap_or_else(|| panic!("no column {name} in {:?}", batch.schema()))
                .clone()
        };
        let id = col("id");
        let id = id.as_any().downcast_ref::<Int64Array>().expect("id: int64");
        let customer = col("customer");
        let customer = customer
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("customer: utf8");
        let address = col("address");
        let address = address
            .as_any()
            .downcast_ref::<StructArray>()
            .expect("address: struct");
        let city = address
            .column_by_name("city")
            .expect("address.city")
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("city: utf8")
            .clone();
        for i in 0..batch.num_rows() {
            rows.push(json!({
                "id": id.value(i),
                "customer": customer.value(i),
                "address": {"city": city.value(i)},
            }));
        }
    }
    rows
}

fn check(label: &str, rows: &[Value]) {
    assert_eq!(rows.len(), RECORDS, "{label}: {rows:?}");
    for (i, row) in rows.iter().enumerate() {
        assert_eq!(row["id"], json!(i + 1), "{label}: {row}");
        assert_eq!(row["customer"], json!(CUSTOMERS[i]), "{label}: {row}");
        assert_eq!(row["address"]["city"], json!(CITIES[i]), "{label}: {row}");
    }
}

#[tokio::test]
async fn confluent_payloads_to_s3() {
    if std::env::var_os("FRANZOXIDE_E2E").is_none() {
        eprintln!("skipped: set FRANZOXIDE_E2E=1 with the compose stack up (scripts/e2e.sh)");
        return;
    }
    let run = chrono::Utc::now().timestamp_millis();
    let http = reqwest::Client::new();
    let store = s3();

    let mut expected = Vec::new();
    for (p, payload) in PAYLOADS.iter().enumerate() {
        let topic = format!("e2e-{}-{run}", payload.name);
        produce(payload, &topic);
        for (f, (format, class, ext)) in FORMATS.iter().enumerate() {
            let name = format!("e2e-{}-{format}-{run}", payload.name);
            let dir = format!("e2e-{run}/{format}");
            let config = json!({
                "connector.class": "io.confluent.connect.s3.S3SinkConnector",
                "tasks.max": "1",
                "topics": topic,
                "s3.bucket.name": BUCKET,
                "s3.region": "us-east-1",
                "store.url": "http://seaweedfs:8333",
                "topics.dir": dir,
                "flush.size": RECORDS.to_string(),
                "format.class": class,
                "value.converter": payload.converter,
                "value.converter.schema.registry.url": "http://schema-registry:8081",
            });
            // Alternate workers: followers forward to the leader.
            create_connector(&http, WORKERS[(p * FORMATS.len() + f) % 2], &name, config).await;
            let key = format!("{dir}/{topic}/partition=0/{topic}+0+0000000000{ext}");
            expected.push((name, *format, key));
        }
    }

    for (name, format, key) in expected {
        let bytes = wait_object(&store, &http, &name, &key).await;
        let rows = decode(format, bytes);
        check(&name, &rows);
        eprintln!("ok {name}: {key}");
    }
}

const AZURITE_KEY: &str =
    "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==";

/// A GCS object through the JSON API of fake-gcs-server.
async fn wait_gcs_object(http: &reqwest::Client, connector: &str, key: &str) -> Bytes {
    let name: String = url::form_urlencoded::byte_serialize(key.as_bytes()).collect();
    let url = format!("http://localhost:4443/storage/v1/b/{BUCKET}/o/{name}?alt=media");
    for _ in 0..120 {
        if let Ok(r) = http.get(&url).send().await
            && r.status().is_success()
        {
            return r.bytes().await.expect("object body");
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    panic!("gs://{BUCKET}/{key} was not written by {connector}");
}

/// The Avro payload sunk as JSON to GCS (docker-compose.cloud.yml).
#[tokio::test]
async fn avro_to_gcs_and_azure() {
    if std::env::var_os("FRANZOXIDE_E2E").is_none() {
        eprintln!("skipped: set FRANZOXIDE_E2E=1 with the compose stack up (scripts/e2e.sh)");
        return;
    }
    let run = chrono::Utc::now().timestamp_millis();
    let http = reqwest::Client::new();
    let payload = &PAYLOADS[0];
    let topic = format!("e2e-cloud-{run}");
    produce(payload, &topic);
    let dir = format!("e2e-cloud-{run}");
    let common = json!({
        "tasks.max": "1",
        "topics": topic,
        "topics.dir": dir,
        "flush.size": RECORDS.to_string(),
        "value.converter": payload.converter,
        "value.converter.schema.registry.url": "http://schema-registry:8081",
    });
    let with = |extra: Value| {
        let mut c = common.clone();
        c.as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        c
    };
    create_connector(
        &http,
        WORKERS[0],
        &format!("e2e-gcs-{run}"),
        with(json!({
            "connector.class": "io.confluent.connect.gcs.GcsSinkConnector",
            "gcs.bucket.name": BUCKET,
            "store.url": "http://gcs:4443",
            "format.class": "io.confluent.connect.gcs.format.json.JsonFormat",
        })),
    )
    .await;
    create_connector(
        &http,
        WORKERS[1],
        &format!("e2e-azure-{run}"),
        with(json!({
            "connector.class": "io.confluent.connect.azure.blob.AzureBlobStorageSinkConnector",
            "azblob.account.name": "devstoreaccount1",
            "azblob.account.key": AZURITE_KEY,
            "azblob.container.name": BUCKET,
            "store.url": "http://azurite:10000/devstoreaccount1",
            "format.class": "io.confluent.connect.azure.blob.format.json.JsonFormat",
        })),
    )
    .await;

    let key = format!("{dir}/{topic}/partition=0/{topic}+0+0000000000.json");
    let gcs = wait_gcs_object(&http, &format!("e2e-gcs-{run}"), &key).await;
    check("gcs", &decode("json", gcs));
    eprintln!("ok gcs: {key}");

    let azure = object_store::azure::MicrosoftAzureBuilder::new()
        .with_account("devstoreaccount1")
        .with_access_key(AZURITE_KEY)
        .with_container_name(BUCKET)
        .with_endpoint("http://localhost:10000/devstoreaccount1".into())
        .with_allow_http(true)
        .build()
        .expect("azure client");
    let bytes = wait_object(&azure, &http, &format!("e2e-azure-{run}"), &key).await;
    check("azure", &decode("json", bytes));
    eprintln!("ok azure: {key}");
}
