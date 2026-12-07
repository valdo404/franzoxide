//! The sink task against the in-process memory catalog.

use std::collections::BTreeMap;

use arrow_array::Array;
use franzoxide_config::ConfigMap;
use franzoxide_connect_data::{
    ConnectRecord, Schema, SchemaBuilder, SchemaRef, Struct, TopicPartition, Value, logical,
};
use franzoxide_iceberg_sink::config::IcebergSinkConfig;
use franzoxide_iceberg_sink::{IcebergSinkTask, catalog, table};
use franzoxide_plugin_sdk::{SinkTask, SinkTaskContext};
use futures::TryStreamExt;
use iceberg::TableIdent;

fn config(warehouse: &str, extra: &[(&str, &str)]) -> ConfigMap {
    let mut m = ConfigMap::new();
    for (k, v) in [
        ("name", "orders-iceberg"),
        ("iceberg.catalog.type", "memory"),
        ("iceberg.catalog.warehouse", warehouse),
        ("iceberg.control.commit.interval-ms", "0"),
        ("iceberg.tables.auto-create-enabled", "true"),
    ]
    .into_iter()
    .chain(extra.iter().copied())
    {
        m.insert(k, v);
    }
    m
}

fn schema_v1() -> SchemaRef {
    SchemaBuilder::struct_()
        .name("Order")
        .field("id", Schema::int64())
        .field("customer", Schema::string())
        .field("ts", logical::timestamp_builder().build())
        .build()
}

fn schema_v2() -> SchemaRef {
    let address = SchemaBuilder::struct_()
        .name("Address")
        .field("city", Schema::string())
        .optional()
        .build();
    SchemaBuilder::struct_()
        .name("Order")
        .field("id", Schema::int64())
        .field("customer", Schema::string())
        .field("ts", logical::timestamp_builder().build())
        .field("address", address)
        .build()
}

fn order(schema: &SchemaRef, id: i64, offset: i64) -> ConnectRecord {
    let mut s = Struct::new(schema.clone());
    s.put("id", id).unwrap();
    s.put("customer", format!("c{id}")).unwrap();
    s.put("ts", Value::Int64(1_700_000_000_000 + id * 86_400_000))
        .unwrap();
    if schema.field("address").is_some() {
        let address_schema = schema.field("address").unwrap().schema.clone();
        let mut a = Struct::new(address_schema);
        a.put("city", "Paris").unwrap();
        s.put("address", Value::Struct(a)).unwrap();
    }
    let mut r = ConnectRecord::new("orders", Value::Struct(s));
    r.value_schema = Some(schema.clone());
    r.kafka_partition = Some(0);
    r.kafka_offset = offset;
    r
}

async fn rows(config: &ConfigMap, table: &str) -> Vec<arrow_array::RecordBatch> {
    let parsed = IcebergSinkConfig::parse(config).unwrap();
    let catalog = catalog::load(&parsed).await.unwrap();
    let ident = TableIdent::from_strs(table.split('.')).unwrap();
    let table = catalog.load_table(&ident).await.unwrap();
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

fn count(batches: &[arrow_array::RecordBatch]) -> usize {
    batches.iter().map(|b| b.num_rows()).sum()
}

async fn started(config: &ConfigMap) -> IcebergSinkTask {
    let mut task = IcebergSinkTask::default();
    task.start(SinkTaskContext::new(), config.clone())
        .await
        .unwrap();
    task.open(&[TopicPartition::new("orders", 0)])
        .await
        .unwrap();
    task
}

fn assigned() -> BTreeMap<TopicPartition, i64> {
    BTreeMap::from([(TopicPartition::new("orders", 0), 0)])
}

#[tokio::test]
async fn creates_writes_and_commits_with_offsets() {
    let config = config(
        "memory://wh-create",
        &[
            ("iceberg.tables", "db.orders"),
            (
                "iceberg.tables.default-partition-by",
                "days(ts), bucket(4, id)",
            ),
        ],
    );
    let schema = schema_v1();
    let mut task = started(&config).await;
    task.put((0..5).map(|i| order(&schema, i, i)).collect())
        .await
        .unwrap();
    let committed = task.pre_commit(assigned()).await.unwrap();
    assert_eq!(committed[&TopicPartition::new("orders", 0)], 5);
    task.stop().await.unwrap();

    let batches = rows(&config, "db.orders").await;
    assert_eq!(count(&batches), 5);

    let parsed = IcebergSinkConfig::parse(&config).unwrap();
    let catalog = catalog::load(&parsed).await.unwrap();
    let t = catalog
        .load_table(&TableIdent::from_strs(["db", "orders"]).unwrap())
        .await
        .unwrap();
    assert_eq!(t.metadata().default_partition_spec().fields().len(), 2);
    let offsets =
        table::committed_offsets(&t, "orders-iceberg", &[TopicPartition::new("orders", 0)]);
    assert_eq!(offsets[&TopicPartition::new("orders", 0)], 5);
}

#[tokio::test]
async fn records_consumed_again_are_not_written_twice() {
    let config = config("memory://wh-replay", &[("iceberg.tables", "db.orders")]);
    let schema = schema_v1();
    let mut task = started(&config).await;
    task.put((0..3).map(|i| order(&schema, i, i)).collect())
        .await
        .unwrap();
    task.pre_commit(assigned()).await.unwrap();
    // The Kafka commit is lost: a new task consumes from 0 again.
    task.stop().await.unwrap();

    let mut task = started(&config).await;
    task.put((0..6).map(|i| order(&schema, i, i)).collect())
        .await
        .unwrap();
    let committed = task.pre_commit(assigned()).await.unwrap();
    assert_eq!(committed[&TopicPartition::new("orders", 0)], 6);
    task.stop().await.unwrap();

    let batches = rows(&config, "db.orders").await;
    assert_eq!(count(&batches), 6);
}

#[tokio::test]
async fn uncommitted_records_are_dropped_on_stop() {
    let config = config(
        "memory://wh-uncommitted",
        &[
            ("iceberg.tables", "db.orders"),
            ("iceberg.control.commit.interval-ms", "3600000"),
        ],
    );
    let schema = schema_v1();
    let mut task = started(&config).await;
    task.put(vec![order(&schema, 1, 0)]).await.unwrap();
    assert!(task.pre_commit(assigned()).await.unwrap().is_empty());
    task.stop().await.unwrap();
    assert_eq!(count(&rows(&config, "db.orders").await), 0);
}

#[tokio::test]
async fn evolves_the_schema() {
    let config = config(
        "memory://wh-evolve",
        &[
            ("iceberg.tables", "db.orders"),
            ("iceberg.tables.evolve-schema-enabled", "true"),
        ],
    );
    let (v1, v2) = (schema_v1(), schema_v2());
    let mut task = started(&config).await;
    task.put(vec![order(&v1, 1, 0), order(&v2, 2, 1), order(&v1, 3, 2)])
        .await
        .unwrap();
    task.pre_commit(assigned()).await.unwrap();
    task.stop().await.unwrap();

    let batches = rows(&config, "db.orders").await;
    assert_eq!(count(&batches), 3);
    let schema = batches[0].schema();
    assert!(schema.field_with_name("address").is_ok());
    let cities: Vec<Option<String>> = batches
        .iter()
        .flat_map(|b| {
            let address = b
                .column_by_name("address")
                .unwrap()
                .as_any()
                .downcast_ref::<arrow_array::StructArray>()
                .unwrap()
                .clone();
            let city = address
                .column_by_name("city")
                .unwrap()
                .as_any()
                .downcast_ref::<arrow_array::StringArray>()
                .unwrap()
                .clone();
            (0..b.num_rows())
                .map(move |i| {
                    (address.is_valid(i) && city.is_valid(i)).then(|| city.value(i).to_owned())
                })
                .collect::<Vec<_>>()
        })
        .collect();
    assert_eq!(cities.iter().filter(|c| c.is_some()).count(), 1);
}

#[tokio::test]
async fn routes_dynamically() {
    let config = config(
        "memory://wh-dynamic",
        &[
            ("iceberg.tables.dynamic-enabled", "true"),
            ("iceberg.tables.route-field", "customer"),
        ],
    );
    let schema = schema_v1();
    let mut task = started(&config).await;
    let mut records: Vec<_> = (0..4).map(|i| order(&schema, i % 2, i)).collect();
    for r in &mut records {
        // Route to ns.c0 / ns.c1.
        if let Value::Struct(s) = &mut r.value {
            let c = s.get("customer").unwrap().as_str().unwrap().to_owned();
            s.put("customer", format!("NS.{c}")).unwrap();
        }
    }
    task.put(records).await.unwrap();
    task.pre_commit(assigned()).await.unwrap();
    task.stop().await.unwrap();
    assert_eq!(count(&rows(&config, "ns.c0").await), 2);
    assert_eq!(count(&rows(&config, "ns.c1").await), 2);
}

#[tokio::test]
async fn writes_schemaless_maps_to_an_existing_table() {
    let config = config("memory://wh-schemaless", &[("iceberg.tables", "db.orders")]);
    let schema = schema_v1();
    let mut task = started(&config).await;
    task.put(vec![order(&schema, 1, 0)]).await.unwrap();
    let mut r = ConnectRecord::new(
        "orders",
        Value::Map(vec![
            (Value::String("id".into()), Value::Int64(2)),
            (Value::String("customer".into()), Value::String("c2".into())),
            // Schemaless JSON timestamps are epoch milliseconds.
            (Value::String("ts".into()), Value::Int64(1_700_000_000_000)),
        ]),
    );
    r.kafka_partition = Some(0);
    r.kafka_offset = 1;
    task.put(vec![r]).await.unwrap();
    task.pre_commit(assigned()).await.unwrap();
    task.stop().await.unwrap();
    assert_eq!(count(&rows(&config, "db.orders").await), 2);
}
