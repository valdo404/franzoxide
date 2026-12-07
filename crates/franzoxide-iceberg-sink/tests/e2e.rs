//! End to end test against the docker compose stack of the repository:
//! Avro records produced with the Confluent console producer are sunk by
//! the Iceberg sink into a table of the Iceberg REST catalog, stored in
//! SeaweedFS, then read back through the catalog.
//!
//! `scripts/e2e.sh` starts the stack and runs it; against a running stack:
//! `FRANZOXIDE_E2E=1 cargo test -p franzoxide-iceberg-sink --test e2e`.

use std::collections::HashMap;
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::time::Duration;

use arrow_array::{Array, Int64Array, RecordBatch, StringArray, StructArray};
use futures::TryStreamExt;
use iceberg::{Catalog, CatalogBuilder, TableIdent};
use iceberg_catalog_rest::RestCatalogBuilder;
use iceberg_storage_opendal::OpenDalResolvingStorageFactory;
use serde_json::{Value, json};

const WORKER: &str = "http://localhost:8083";
const TOPIC: &str = "iceberg-orders";
const TABLE: [&str; 2] = ["e2e", "orders"];
const CUSTOMERS: [&str; 3] = ["alice", "bob", "carol"];
const CITIES: [&str; 3] = ["Paris", "Madrid", "Lyon"];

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

fn record(i: usize) -> Value {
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
        "created_at": 1_700_000_000_000_i64 + i as i64 * 86_400_000,
        "day": 19_675 + i,
        "price": "09",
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

async fn catalog() -> impl Catalog {
    RestCatalogBuilder::default()
        .with_storage_factory(Arc::new(OpenDalResolvingStorageFactory::new()))
        .load(
            "e2e",
            HashMap::from(
                [
                    ("uri", "http://localhost:8181"),
                    ("s3.endpoint", "http://localhost:8333"),
                    ("s3.access-key-id", "franzoxide"),
                    ("s3.secret-access-key", "franzoxide"),
                    ("s3.region", "us-east-1"),
                    ("s3.path-style-access", "true"),
                ]
                .map(|(k, v)| (k.to_owned(), v.to_owned())),
            ),
        )
        .await
        .expect("REST catalog")
}

async fn rows(catalog: &impl Catalog) -> Vec<RecordBatch> {
    let ident = TableIdent::from_strs(TABLE).unwrap();
    let Ok(table) = catalog.load_table(&ident).await else {
        return Vec::new();
    };
    if table.metadata().current_snapshot().is_none() {
        return Vec::new();
    }
    table
        .scan()
        .build()
        .unwrap()
        .to_arrow()
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap()
}

#[tokio::test]
async fn avro_records_to_an_iceberg_rest_catalog() {
    if std::env::var_os("FRANZOXIDE_E2E").is_none() {
        eprintln!("skipped: set FRANZOXIDE_E2E=1 with the compose stack running");
        return;
    }
    produce();
    let http = reqwest::Client::new();
    let res = http
        .post(format!("{WORKER}/connectors"))
        .json(&json!({"name": "orders-iceberg", "config": {
            "connector.class": "org.apache.iceberg.connect.IcebergSinkConnector",
            "topics": TOPIC,
            "tasks.max": "1",
            "iceberg.tables": TABLE.join("."),
            "iceberg.tables.auto-create-enabled": "true",
            "iceberg.tables.evolve-schema-enabled": "true",
            "iceberg.tables.default-partition-by": "days(created_at)",
            "iceberg.control.commit.interval-ms": "1000",
            "iceberg.catalog.type": "rest",
            "iceberg.catalog.uri": "http://iceberg-rest:8181",
            "iceberg.catalog.s3.endpoint": "http://seaweedfs:8333",
            "iceberg.catalog.s3.access-key-id": "franzoxide",
            "iceberg.catalog.s3.secret-access-key": "franzoxide",
            "iceberg.catalog.s3.region": "us-east-1",
            "iceberg.catalog.s3.path-style-access": "true",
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

    let catalog = catalog().await;
    let mut batches = Vec::new();
    for _ in 0..120 {
        batches = rows(&catalog).await;
        if batches.iter().map(|b| b.num_rows()).sum::<usize>() >= CUSTOMERS.len() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    let status: Value = http
        .get(format!("{WORKER}/connectors/orders-iceberg/status"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let mut got: Vec<(i64, String, String)> = Vec::new();
    for b in &batches {
        let ids = b
            .column_by_name("id")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let customers = b
            .column_by_name("customer")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let address = b
            .column_by_name("address")
            .unwrap()
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        let cities = address
            .column_by_name("city")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        for i in 0..b.num_rows() {
            assert!(cities.is_valid(i));
            got.push((
                ids.value(i),
                customers.value(i).to_owned(),
                cities.value(i).to_owned(),
            ));
        }
    }
    got.sort();
    let expected: Vec<(i64, String, String)> = (0..CUSTOMERS.len())
        .map(|i| (i as i64 + 1, CUSTOMERS[i].into(), CITIES[i].into()))
        .collect();
    assert_eq!(got, expected, "connector status: {status}");

    let table = catalog
        .load_table(&TableIdent::from_strs(TABLE).unwrap())
        .await
        .unwrap();
    assert_eq!(
        table.metadata().default_partition_spec().fields()[0].name,
        "created_at_day"
    );
}
