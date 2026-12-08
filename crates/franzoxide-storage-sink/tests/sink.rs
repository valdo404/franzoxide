//! The sink task against the in-memory store: object layout, rotation,
//! formats, partitioners and retries.

use std::collections::BTreeMap;

use bytes::Bytes;
use franzoxide_config::ConfigMap;
use franzoxide_connect_data::{
    ConnectRecord, Schema as S, SchemaBuilder, SchemaRef, Struct, TopicPartition, Value,
};
use franzoxide_plugin_sdk::{SinkTask, SinkTaskContext};
use franzoxide_storage_sink::S3SinkTask;
use franzoxide_storage_sink::storage::memory_bucket;
use object_store::{ObjectStore, ObjectStoreExt as _};

fn config(bucket: &str, format: &str, flush: usize) -> ConfigMap {
    let mut c = ConfigMap::new();
    c.insert("franzoxide.s3.store", "memory");
    c.insert("s3.bucket.name", bucket);
    c.insert(
        "format.class",
        format!("io.confluent.connect.s3.format.{format}"),
    );
    c.insert("flush.size", flush.to_string());
    c
}

fn schema() -> SchemaRef {
    SchemaBuilder::struct_()
        .name("Event")
        .field("id", S::int64())
        .field("kind", S::string())
        .field("ts", S::int64())
        .build()
}

fn record(schema: &SchemaRef, partition: i32, offset: i64, kind: &str) -> ConnectRecord {
    let mut s = Struct::new(schema.clone());
    s.put("id", Value::Int64(offset)).unwrap();
    s.put("kind", Value::String(kind.into())).unwrap();
    s.put("ts", Value::Int64(1_700_000_000_000 + offset * 1000))
        .unwrap();
    let mut r = ConnectRecord::new("events", Value::Struct(s));
    r.value_schema = Some(schema.clone());
    r.kafka_partition = Some(partition);
    r.kafka_offset = offset;
    r.timestamp = Some(1_700_000_000_000 + offset * 1000);
    r
}

async fn task(config: ConfigMap, partitions: &[TopicPartition]) -> S3SinkTask {
    let mut t = S3SinkTask::default();
    t.start(SinkTaskContext::new(), config).await.unwrap();
    t.open(partitions).await.unwrap();
    t
}

async fn list_objects(bucket: &str) -> BTreeMap<String, Bytes> {
    use futures::TryStreamExt as _;
    let store = memory_bucket(bucket);
    let list: Vec<_> = store.list(None).try_collect().await.unwrap();
    let mut out = BTreeMap::new();
    for meta in list {
        let bytes = store
            .get(&meta.location)
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        out.insert(meta.location.to_string(), bytes);
    }
    out
}

fn tp(p: i32) -> TopicPartition {
    TopicPartition::new("events", p)
}

#[tokio::test]
async fn json_objects_and_commits() {
    let bucket = "json-objects";
    let mut t = task(config(bucket, "json.JsonFormat", 3), &[tp(0), tp(1)]).await;
    let s = schema();
    let records: Vec<_> = (0..7)
        .map(|o| record(&s, 0, o, "a"))
        .chain([record(&s, 1, 0, "b")])
        .collect();
    t.put(records).await.unwrap();

    let objects = list_objects(bucket).await;
    assert_eq!(
        objects.keys().cloned().collect::<Vec<_>>(),
        [
            "topics/events/partition=0/events+0+0000000000.json",
            "topics/events/partition=0/events+0+0000000003.json",
        ]
    );
    let first = String::from_utf8(objects.values().next().unwrap().to_vec()).unwrap();
    assert_eq!(first.lines().count(), 3);
    assert_eq!(
        first.lines().next().unwrap(),
        r#"{"id":0,"kind":"a","ts":1700000000000}"#
    );
    // Offset 6 is buffered, partition 1 has nothing stored yet.
    let committed = t.pre_commit(BTreeMap::new()).await.unwrap();
    assert_eq!(committed, BTreeMap::from([(tp(0), 6)]));

    // A retried batch is not written twice.
    t.put((5..9).map(|o| record(&s, 0, o, "a")).collect())
        .await
        .unwrap();
    assert_eq!(list_objects(bucket).await.len(), 3);
    let committed = t.pre_commit(BTreeMap::new()).await.unwrap();
    assert_eq!(committed[&tp(0)], 9);
}

#[tokio::test]
async fn avro_objects_rotate_on_schema_change() {
    let bucket = "avro-objects";
    let mut t = task(config(bucket, "avro.AvroFormat", 100), &[tp(0)]).await;
    let s1 = schema();
    let s2 = SchemaBuilder::struct_()
        .name("Event")
        .field("id", S::int64())
        .field("kind", S::string())
        .field("ts", S::int64())
        .field("extra", S::optional_string())
        .build();
    let mut records: Vec<_> = (0..2).map(|o| record(&s1, 0, o, "a")).collect();
    let mut r = record(&s1, 0, 2, "a");
    let mut v = Struct::new(s2.clone());
    for f in ["id", "kind", "ts"] {
        v.put(f, r.value.as_struct().unwrap().get(f).unwrap().clone())
            .unwrap();
    }
    v.put("extra", Value::String("x".into())).unwrap();
    r.value = Value::Struct(v);
    r.value_schema = Some(s2);
    records.push(r);
    t.put(records).await.unwrap();

    // The schema change closed the first object.
    let objects = list_objects(bucket).await;
    assert_eq!(
        objects.keys().cloned().collect::<Vec<_>>(),
        ["topics/events/partition=0/events+0+0000000000.avro"]
    );
    let reader = apache_avro::Reader::new(&objects.values().next().unwrap()[..]).unwrap();
    let rows: Vec<_> = reader.map(Result::unwrap).collect();
    assert_eq!(rows.len(), 2);
}

#[tokio::test]
async fn parquet_with_field_partitioner() {
    let bucket = "parquet-objects";
    let mut c = config(bucket, "parquet.ParquetFormat", 2);
    c.insert(
        "partitioner.class",
        "io.confluent.connect.storage.partitioner.FieldPartitioner",
    );
    c.insert("partition.field.name", "kind");
    let mut t = task(c, &[tp(0)]).await;
    let s = schema();
    t.put(vec![record(&s, 0, 0, "a"), record(&s, 0, 1, "b")])
        .await
        .unwrap();
    let objects = list_objects(bucket).await;
    assert_eq!(
        objects.keys().cloned().collect::<Vec<_>>(),
        [
            "topics/events/kind=a/events+0+0000000000.snappy.parquet",
            "topics/events/kind=b/events+0+0000000001.snappy.parquet",
        ]
    );
    use parquet::file::reader::{FileReader, SerializedFileReader};
    let reader = SerializedFileReader::new(objects.values().next().unwrap().clone()).unwrap();
    assert_eq!(reader.metadata().file_metadata().num_rows(), 1);
}

#[tokio::test]
async fn time_based_partitioner_and_record_time_rotation() {
    let bucket = "time-objects";
    let mut c = config(bucket, "json.JsonFormat", 1000);
    c.insert(
        "partitioner.class",
        "io.confluent.connect.storage.partitioner.TimeBasedPartitioner",
    );
    c.insert("path.format", "'dt'=YYYY-MM-dd/'hour'=HH");
    c.insert("partition.duration.ms", "3600000");
    c.insert("timezone", "UTC");
    c.insert("timestamp.extractor", "RecordField");
    c.insert("timestamp.field", "ts");
    c.insert("rotate.interval.ms", "5000");
    let mut t = task(c, &[tp(0)]).await;
    let s = schema();
    // Offsets 0..6 span 6 seconds of record time: rotation after 5s.
    t.put((0..7).map(|o| record(&s, 0, o, "a")).collect())
        .await
        .unwrap();
    let objects = list_objects(bucket).await;
    assert_eq!(
        objects.keys().cloned().collect::<Vec<_>>(),
        ["topics/events/dt=2023-11-14/hour=22/events+0+0000000000.json"]
    );
    let committed = t.pre_commit(BTreeMap::new()).await.unwrap();
    assert_eq!(committed[&tp(0)], 5);
}

#[tokio::test]
async fn tombstones() {
    let bucket = "tombstones";
    let s = schema();
    let mut tombstone = record(&s, 0, 0, "a");
    tombstone.value = Value::Null;
    let mut t = task(config(bucket, "json.JsonFormat", 10), &[tp(0)]).await;
    assert!(t.put(vec![tombstone.clone()]).await.is_err());

    let mut c = config(bucket, "json.JsonFormat", 10);
    c.insert("behavior.on.null.values", "ignore");
    let mut t = task(c, &[tp(0)]).await;
    t.put(vec![tombstone]).await.unwrap();
    assert_eq!(t.pre_commit(BTreeMap::new()).await.unwrap()[&tp(0)], 1);
}

#[tokio::test]
async fn gcs_and_azure_configurations() {
    use franzoxide_storage_sink::StorageSinkTask;
    use franzoxide_storage_sink::config::Backend;

    for (backend, bucket, keys) in [
        (
            Backend::Gcs,
            "gcs-objects",
            vec![
                ("gcs.bucket.name", "gcs-objects"),
                (
                    "format.class",
                    "io.confluent.connect.gcs.format.json.JsonFormat",
                ),
                ("gcs.compression.type", "gzip"),
            ],
        ),
        (
            Backend::Azure,
            "azure-objects",
            vec![
                ("azblob.account.name", "devstoreaccount1"),
                ("azblob.container.name", "azure-objects"),
                (
                    "format.class",
                    "io.confluent.connect.azure.blob.format.json.JsonFormat",
                ),
                ("azblob.compression.type", "gzip"),
            ],
        ),
    ] {
        let mut c = ConfigMap::new();
        c.insert("franzoxide.storage.store", "memory");
        c.insert("flush.size", "2");
        for (k, v) in keys {
            c.insert(k, v);
        }
        let mut t = StorageSinkTask::new(backend);
        t.start(SinkTaskContext::new(), c).await.unwrap();
        t.open(&[tp(0)]).await.unwrap();
        let s = schema();
        t.put((0..2).map(|o| record(&s, 0, o, "a")).collect())
            .await
            .unwrap();
        let objects = list_objects(bucket).await;
        assert_eq!(
            objects.keys().cloned().collect::<Vec<_>>(),
            ["topics/events/partition=0/events+0+0000000000.json.gz"],
            "{backend:?}"
        );
        // gzip magic
        assert_eq!(&objects.values().next().unwrap()[..2], &[0x1f, 0x8b]);
    }

    // The Azure sink needs an account.
    let mut c = ConfigMap::new();
    c.insert("azblob.container.name", "x");
    c.insert("flush.size", "1");
    c.insert("format.class", "JsonFormat");
    assert!(
        StorageSinkTask::new(Backend::Azure)
            .start(SinkTaskContext::new(), c)
            .await
            .is_err()
    );
}
