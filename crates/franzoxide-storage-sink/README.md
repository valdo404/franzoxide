# franzoxide-storage-sink

Native object storage sinks for Franzoxide: Amazon S3, Google Cloud Storage
and Azure Blob Storage. They accept the configuration of the Confluent S3,
GCS and Azure Blob Storage sinks and register under the same classes, so
existing connector configurations run unchanged:

| Store | Class | Alias |
|---|---|---|
| S3 (and S3 compatible stores) | `io.confluent.connect.s3.S3SinkConnector` | `FranzoxideS3Sink` |
| Google Cloud Storage | `io.confluent.connect.gcs.GcsSinkConnector` | `FranzoxideGcsSink` |
| Azure Blob Storage | `io.confluent.connect.azure.blob.AzureBlobStorageSinkConnector` | `FranzoxideAzureBlobSink` |

The three share the formats, partitioners, rotation and naming below; only
the store settings differ.

## Layout

```
<topics.dir>/<topic>/<encoded partition>/<topic>+<kafka partition>+<start offset>.<ext>
topics/orders/partition=0/orders+0+0000000000.json
```

Object names are deterministic and offsets are committed (`preCommit`) only
once their records are stored: after a restart, records are re-consumed from
the last committed offset and the same objects are rewritten. Retried batches
are deduplicated by offset.

## Store settings

S3:

| Key | Default | |
|---|---|---|
| `s3.bucket.name` | required | Bucket. |
| `s3.region` | `us-west-2` | Region. |
| `store.url` | | Endpoint of an S3 compatible store (MinIO, SeaweedFS...). Implies path style access. |
| `s3.path.style.access.enabled` | | Forces path style access on or off. |
| `aws.access.key.id`, `aws.secret.access.key` | | Credentials; otherwise `AWS_*` variables and the default chain. |
| `s3.compression.type` | `none` | `gzip` for JSON and ByteArray. |

Google Cloud Storage:

| Key | Default | |
|---|---|---|
| `gcs.bucket.name` | required | Bucket. |
| `gcs.credentials.path` | | Service account key file. |
| `gcs.credentials.json` | | Service account key, as JSON. |
| | | Without either: `GOOGLE_*` variables and application default credentials. |
| `store.url` | | Endpoint of an emulator (fake-gcs-server); requests carry no token unless a key is given. |
| `gcs.compression.type` | `none` | `gzip` for JSON and ByteArray. |

Azure Blob Storage:

| Key | Default | |
|---|---|---|
| `azblob.account.name` | required | Storage account. |
| `azblob.container.name` | required | Container. |
| `azblob.account.key` | | Account key. |
| `azblob.sas.token` | | Shared access signature. |
| | | Without either: `AZURE_*` variables and the Azure credential chain. |
| `store.url` | | Blob endpoint, such as `http://azurite:10000/devstoreaccount1`. |
| `azblob.compression.type` | `none` | `gzip` for JSON and ByteArray. |

## Common settings

| Key | Default | |
|---|---|---|
| `flush.size` | required | Records per object. |
| `rotate.interval.ms` | `-1` | Rotation on record time. |
| `rotate.schedule.interval.ms` | `-1` | Rotation on wall clock time. |
| `format.class` | required | `JsonFormat`, `AvroFormat`, `ParquetFormat`, `ByteArrayFormat`, under any Confluent package (`io.confluent.connect.{s3,gcs,azure.blob}.format.*`). |
| `partitioner.class` | `DefaultPartitioner` | `DefaultPartitioner`, `FieldPartitioner`, `TimeBasedPartitioner`, `HourlyPartitioner`, `DailyPartitioner`. |
| `partition.field.name` | | Fields of the `FieldPartitioner`. |
| `path.format`, `partition.duration.ms`, `timezone` | | Time based partitioners (Joda patterns, via `franzoxide-datefmt`). |
| `timestamp.extractor`, `timestamp.field` | `Wallclock` | `Wallclock`, `Record` or `RecordField`. |
| `avro.codec` | `null` | `null`, `deflate`, `snappy`, `zstandard`. |
| `parquet.codec` | `snappy` | `none`, `snappy`, `gzip`, `zstd`. |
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

Azure Blob Storage, with an account key:

```json
{
  "connector.class": "io.confluent.connect.azure.blob.AzureBlobStorageSinkConnector",
  "topics": "orders",
  "azblob.account.name": "mylake",
  "azblob.account.key": "${file:/secrets/azure.properties:key}",
  "azblob.container.name": "raw",
  "format.class": "io.confluent.connect.azure.blob.format.avro.AvroFormat",
  "flush.size": "1000"
}
```

## Tests

`cargo test -p franzoxide-storage-sink` runs the sinks on an in-memory
store; `GCS_EMULATOR_URL=http://localhost:4443` (fake-gcs-server, bucket
`franzoxide`) and `AZURITE_URL=http://localhost:10000/devstoreaccount1`
(Azurite, container `franzoxide`) add the emulator tests. The fake-gcs-server
image must serve the XML API: the CI and the compose stack use the
`tustvold/fake-gcs-server` fork, as the `object_store` tests do.

## Out of process

The connectors are built into the `franzoxide` binary. The
`franzoxide-storage-sink` binary serves the same connectors as a gRPC plugin:

```properties
franzoxide.plugins.grpc=exec:/usr/local/bin/franzoxide-storage-sink
```
