# franzoxide-storage-sink

Native S3 sink connector for Franzoxide. It accepts the configuration of the
Confluent S3 sink and registers under the same class,
`io.confluent.connect.s3.S3SinkConnector` (alias `FranzoxideS3Sink`), so
existing connector configurations run unchanged.

## Layout

```
<topics.dir>/<topic>/<encoded partition>/<topic>+<kafka partition>+<start offset>.<ext>
topics/orders/partition=0/orders+0+0000000000.json
```

Object names are deterministic and offsets are committed (`preCommit`) only
once their records are stored: after a restart, records are re-consumed from
the last committed offset and the same objects are rewritten. Retried batches
are deduplicated by offset.

## Configuration

| Key | Default | |
|---|---|---|
| `s3.bucket.name` | required | Bucket. |
| `s3.region` | `us-west-2` | Region. |
| `store.url` | | Endpoint of an S3 compatible store (MinIO, SeaweedFS...). Implies path style access. |
| `s3.path.style.access.enabled` | | Forces path style access on or off. |
| `aws.access.key.id`, `aws.secret.access.key` | | Credentials; otherwise `AWS_*` variables and the default chain. |
| `flush.size` | required | Records per object. |
| `rotate.interval.ms` | `-1` | Rotation on record time. |
| `rotate.schedule.interval.ms` | `-1` | Rotation on wall clock time. |
| `format.class` | required | `JsonFormat`, `AvroFormat`, `ParquetFormat`, `ByteArrayFormat` (`io.confluent.connect.s3.format.*`). |
| `partitioner.class` | `DefaultPartitioner` | `DefaultPartitioner`, `FieldPartitioner`, `TimeBasedPartitioner`, `HourlyPartitioner`, `DailyPartitioner`. |
| `partition.field.name` | | Fields of the `FieldPartitioner`. |
| `path.format`, `partition.duration.ms`, `timezone` | | Time based partitioners (Joda patterns, via `franzoxide-datefmt`). |
| `timestamp.extractor`, `timestamp.field` | `Wallclock` | `Wallclock`, `Record` or `RecordField`. |
| `avro.codec` | `null` | `null`, `deflate`, `snappy`, `zstandard`. |
| `parquet.codec` | `snappy` | `none`, `snappy`, `gzip`, `zstd`. |
| `s3.compression.type` | `none` | `gzip` for JSON and ByteArray. |
| `behavior.on.null.values` | `fail` | `fail` or `ignore`. |
| `topics.dir`, `directory.delim`, `file.delim`, `filename.offset.zero.pad.width` | `topics`, `/`, `+`, `10` | Naming. |

Avro and Parquet need records with a value schema (Avro, JSON Schema,
Protobuf or `JsonConverter` with schemas); a schema change starts a new
object.

## Example

```json
{
  "connector.class": "io.confluent.connect.s3.S3SinkConnector",
  "topics": "orders",
  "s3.bucket.name": "lake",
  "store.url": "http://seaweedfs:8333",
  "format.class": "io.confluent.connect.s3.format.parquet.ParquetFormat",
  "flush.size": "1000",
  "partitioner.class": "io.confluent.connect.storage.partitioner.TimeBasedPartitioner",
  "path.format": "'dt'=YYYY-MM-dd/'hour'=HH",
  "partition.duration.ms": "3600000",
  "timezone": "UTC",
  "timestamp.extractor": "Record"
}
```

## Out of process

The connector is built into the `franzoxide` binary. The
`franzoxide-storage-sink` binary serves the same connector as a gRPC plugin:

```properties
franzoxide.plugins.grpc=exec:/usr/local/bin/franzoxide-storage-sink
```
