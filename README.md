# Franzoxide

A Kafka Connect compatible runtime written in Rust. The name joins "Franz"
(Kafka) and "oxide" (rust is iron oxide).

- **Drop-in for Kafka Connect**: reads `connect-distributed.properties`, uses
  the same internal topics and record formats (configs, offsets, status), so a
  cluster can be migrated in place with its connectors and source offsets.
- **Same REST API** (subset) on `:8083`: `kcctl`, UIs and Terraform keep working.
- **Converters and SMTs in Rust**: JSON, String, ByteArray, numeric, and the
  Confluent Avro, JSON Schema and Protobuf converters with Schema Registry;
  the standard `org.apache.kafka.connect.transforms.*` and predicates.
- **Connectors as plugins**: built into the binary (native, no
  serialization), or out of process over gRPC (any language).
- **Built-in connectors**, configured like the connectors they replace:
  - **S3 sink** (Confluent S3 sink): JSON, Avro, Parquet, ByteArray; Default,
    Field and time based partitioners.
  - **Iceberg sink** (Apache Iceberg sink): REST, AWS Glue and BigLake
    catalogs, auto-creation, partitioning, schema evolution, exactly once.
  - **BigQuery sink** (WePay / Confluent BigQuery sink): streaming inserts,
    table creation and schema updates. BigQuery can also query the Iceberg
    tables written through the BigLake catalog.
  - **FileStream** source and sink.
- **NATS JetStream** source and sink, shipped as the `franzoxide-nats` gRPC
  plugin: deduplicated publications, exactly once from a stream to Kafka.
- **Distributed**: workers form a group through the Kafka group protocol;
  source tasks can run exactly once (transactions, KIP-618 style).

## Running with Docker

### The compose stack

[`docker-compose.yml`](docker-compose.yml) starts Kafka (KRaft), the
Confluent Schema Registry, SeaweedFS (S3), an Iceberg REST catalog, a
BigQuery emulator and two franzoxide workers forming one Connect cluster:

```bash
docker compose up -d --build --wait

curl -s localhost:8083/ | jq             # worker 1 (worker 2 is on :8084)
curl -s localhost:8083/connector-plugins | jq
```

| Service | From the host | In the compose network |
|---|---|---|
| Kafka | `localhost:9092` | `kafka:9092` |
| Schema Registry | `http://localhost:8081` | `http://schema-registry:8081` |
| SeaweedFS S3 (key/secret `franzoxide`) | `http://localhost:8333` | `http://seaweedfs:8333`, bucket `franzoxide` |
| Iceberg REST catalog | `http://localhost:8181` | `http://iceberg-rest:8181`, warehouse `s3://franzoxide/warehouse` |
| BigQuery emulator (project `franzoxide`, dataset `e2e`) | `http://localhost:9050` | `http://bigquery:9050/bigquery/v2` |
| NATS (JetStream, monitoring on `:8222`), with `docker-compose.nats.yml` | `nats://localhost:4222` | `nats://nats:4222` |
| franzoxide REST | `http://localhost:8083`, `:8084` | `http://franzoxide-1:8083`, `franzoxide-2:8083` |

### S3

Produce Avro records with the console producer of the Schema Registry image:

```bash
docker compose exec -T schema-registry kafka-avro-console-producer \
  --bootstrap-server kafka:9092 --topic orders \
  --property schema.registry.url=http://schema-registry:8081 \
  --property value.schema='{"type":"record","name":"Order","fields":[{"name":"id","type":"long"},{"name":"customer","type":"string"}]}' <<'EOF'
{"id": 1, "customer": "alice"}
{"id": 2, "customer": "bob"}
EOF
```

Sink them to S3 as Parquet, with the configuration you would give the
Confluent S3 sink:

```bash
curl -s -X PUT localhost:8083/connectors/orders-s3/config \
  -H 'Content-Type: application/json' -d '{
    "connector.class": "io.confluent.connect.s3.S3SinkConnector",
    "topics": "orders",
    "tasks.max": "1",
    "s3.bucket.name": "franzoxide",
    "s3.region": "us-east-1",
    "store.url": "http://seaweedfs:8333",
    "flush.size": "2",
    "format.class": "io.confluent.connect.s3.format.parquet.ParquetFormat",
    "value.converter": "io.confluent.connect.avro.AvroConverter",
    "value.converter.schema.registry.url": "http://schema-registry:8081"
  }'

curl -s localhost:8083/connectors/orders-s3/status | jq
```

The object lands at
`s3://franzoxide/topics/orders/partition=0/orders+0+0000000000.snappy.parquet`.
Credentials come from the `AWS_*` variables of the workers (or
`aws.access.key.id` / `aws.secret.access.key`). Use
`io.confluent.connect.json.JsonSchemaConverter` or
`io.confluent.connect.protobuf.ProtobufConverter` for the other Confluent
formats, and `JsonFormat` or `AvroFormat` for other object formats.

### Iceberg

The same topic into an Iceberg table of the REST catalog, created from the
Avro schema and partitioned by day, with the configuration of the Apache
Iceberg sink:

```bash
curl -s -X PUT localhost:8083/connectors/orders-iceberg/config \
  -H 'Content-Type: application/json' -d '{
    "connector.class": "org.apache.iceberg.connect.IcebergSinkConnector",
    "topics": "orders",
    "iceberg.tables": "sales.orders",
    "iceberg.tables.auto-create-enabled": "true",
    "iceberg.tables.evolve-schema-enabled": "true",
    "iceberg.control.commit.interval-ms": "10000",
    "iceberg.catalog.type": "rest",
    "iceberg.catalog.uri": "http://iceberg-rest:8181",
    "iceberg.catalog.s3.endpoint": "http://seaweedfs:8333",
    "iceberg.catalog.s3.access-key-id": "franzoxide",
    "iceberg.catalog.s3.secret-access-key": "franzoxide",
    "iceberg.catalog.s3.region": "us-east-1",
    "iceberg.catalog.s3.path-style-access": "true",
    "value.converter": "io.confluent.connect.avro.AvroConverter",
    "value.converter.schema.registry.url": "http://schema-registry:8081"
  }'

curl -s localhost:8181/v1/namespaces/sales/tables/orders | jq '.metadata."current-snapshot-id"'
```

Each commit appends a snapshot carrying the Kafka offsets, so records are
written once even after a restart. With AWS Glue use
`"iceberg.catalog.type": "glue"` and an `s3://` warehouse; with Google,
`"iceberg.catalog.type": "biglake"` and a `gs://` warehouse makes the
tables queryable from BigQuery. See the
[Iceberg sink](crates/franzoxide-iceberg-sink) for every setting.

### BigQuery

Rows streamed to the BigQuery emulator of the stack, with the configuration
of the WePay / Confluent BigQuery sink:

```bash
curl -s -X PUT localhost:8083/connectors/orders-bigquery/config \
  -H 'Content-Type: application/json' -d '{
    "connector.class": "com.wepay.kafka.connect.bigquery.BigQuerySinkConnector",
    "topics": "orders",
    "project": "franzoxide",
    "defaultDataset": "e2e",
    "keySource": "NONE",
    "franzoxide.bigquery.url": "http://bigquery:9050/bigquery/v2",
    "autoCreateTables": "true",
    "timePartitioningType": "NONE",
    "value.converter": "io.confluent.connect.avro.AvroConverter",
    "value.converter.schema.registry.url": "http://schema-registry:8081"
  }'

curl -s localhost:9050/bigquery/v2/projects/franzoxide/datasets/e2e/tables/orders/data | jq .rows
```

Against Google Cloud, drop `keySource` and `franzoxide.bigquery.url`, and
set `keyfile` to a service account key (or `"keySource":
"APPLICATION_DEFAULT"`). See the [BigQuery sink](crates/franzoxide-bigquery-sink).

### NATS JetStream

[`docker-compose.nats.yml`](docker-compose.nats.yml) adds a NATS server
with JetStream to the stack, and makes the workers start the
`franzoxide-nats` plugin
(`CONNECT_FRANZOXIDE_PLUGINS_GRPC=exec:/usr/local/bin/franzoxide-nats`),
whose connectors are listed next to the built-in ones:

```bash
docker compose -f docker-compose.yml -f docker-compose.nats.yml up -d --build --wait
# or: export COMPOSE_FILE=docker-compose.yml:docker-compose.nats.yml
```

A stream for the subjects
`orders.>` (with the [`nats` CLI](https://github.com/nats-io/natscli)), a
sink from the `orders` topic, and a source back to Kafka:

```bash
nats -s localhost:4222 stream add ORDERS --subjects 'orders.>' --defaults

curl -s -X PUT localhost:8083/connectors/orders-nats/config \
  -H 'Content-Type: application/json' -d '{
    "connector.class": "io.franzoxide.connect.nats.JetStreamSinkConnector",
    "topics": "orders",
    "nats.url": "nats://nats:4222",
    "nats.subject": "orders.${topic}",
    "value.converter": "org.apache.kafka.connect.storage.StringConverter"
  }'

curl -s -X PUT localhost:8083/connectors/orders-from-nats/config \
  -H 'Content-Type: application/json' -d '{
    "connector.class": "io.franzoxide.connect.nats.JetStreamSourceConnector",
    "nats.url": "nats://nats:4222",
    "nats.stream": "ORDERS",
    "kafka.topic": "orders-replica",
    "value.format": "bytes",
    "key.converter": "org.apache.kafka.connect.storage.StringConverter",
    "value.converter": "org.apache.kafka.connect.converters.ByteArrayConverter"
  }'
```

The sink sets `Nats-Msg-Id` to `<topic>-<partition>-<offset>`, so replayed
records are deduplicated by the stream; the source keeps the stream sequence
in the Connect offsets. See the [NATS connectors](crates/franzoxide-nats-connectors).

### Managing connectors

Other usual calls: `GET /connectors?expand=status`, `PUT
/connectors/<name>/pause|resume|stop`, `POST
/connectors/<name>/restart?includeTasks=true`, `DELETE /connectors/<name>`.

### The image alone

```bash
docker run -d --name franzoxide -p 8083:8083 \
  -e CONNECT_BOOTSTRAP_SERVERS=broker:9092 \
  -e CONNECT_GROUP_ID=my-connect \
  -e CONNECT_CONFIG_STORAGE_TOPIC=my-connect-configs \
  -e CONNECT_OFFSET_STORAGE_TOPIC=my-connect-offsets \
  -e CONNECT_STATUS_STORAGE_TOPIC=my-connect-status \
  -e CONNECT_REST_ADVERTISED_HOST_NAME=franzoxide \
  ghcr.io/lapoule-dev/franzoxide:latest
```

The image runs `franzoxide distributed /etc/franzoxide/worker.properties`
([defaults](docker/worker.properties)); `CONNECT_*` variables override it with
the rules of the Confluent images (`CONNECT_` dropped, lower case, `_` → `.`,
`__` → `_`, `___` → `-`). Mount your own file to replace it:

```bash
docker run -v $PWD/connect-distributed.properties:/etc/franzoxide/worker.properties ...
```

Standalone mode takes connector files after the worker file:

```bash
docker run -v $PWD/conf:/conf ghcr.io/lapoule-dev/franzoxide:latest \
  standalone /conf/worker.properties /conf/orders-s3.properties
```

`RUST_LOG` sets the log level (`info`, `franzoxide_runtime=debug`...) and
`FRANZOXIDE_LOG_FORMAT=json` switches to JSON logs.

## Building

```bash
cargo build --release -p franzoxide-runtime   # target/release/franzoxide
cargo build --release -p franzoxide-nats-connectors   # the franzoxide-nats plugin
docker build -t franzoxide .
```

Requires a stable Rust toolchain (edition 2024) and `cmake` (librdkafka is
built from source). Behind a TLS intercepting proxy, pass its CA to the image
build with `--secret id=ca,src=/path/to/ca.crt`.

## Tests

```bash
cargo test --workspace     # unit and integration tests
scripts/e2e.sh             # end to end, on the compose stack
```

The end to end tests produce Avro, JSON Schema and Protobuf records with the
Confluent console producers and check the JSON, Avro and Parquet objects
written to SeaweedFS by nine S3 sink connectors spread over both workers,
the Iceberg table written through the REST catalog, the rows streamed
to the BigQuery emulator, and a round trip Kafka → JetStream → Kafka through
the NATS gRPC plugin. `NATS_URL=nats://localhost:4222 cargo test` also runs
the NATS connectors on both plugin transports (native and gRPC).
`KEEP=1` leaves the stack running.

## Layout

| Crate | Role |
|---|---|
| [`franzoxide-runtime`](crates/franzoxide-runtime) | The `franzoxide` worker: herder, group membership, internal topics, task runners, REST and gRPC admin APIs |
| [`franzoxide-connect-data`](crates/franzoxide-connect-data) | Connect data model (Schema, Struct, records) |
| [`franzoxide-config`](crates/franzoxide-config) | Properties, worker and connector configurations, config providers |
| [`franzoxide-converters`](crates/franzoxide-converters) | Converters and Schema Registry client |
| [`franzoxide-transforms`](crates/franzoxide-transforms) | SMTs and predicates |
| [`franzoxide-datefmt`](crates/franzoxide-datefmt) | Java / Joda date patterns on chrono |
| [`franzoxide-arrow`](crates/franzoxide-arrow) | Connect data to Arrow record batches |
| [`franzoxide-plugin-sdk`](crates/franzoxide-plugin-sdk) | Connector API, native and gRPC hosting |
| [`franzoxide-proto`](crates/franzoxide-proto) | Plugin and admin protocols |
| [`franzoxide-file-connectors`](crates/franzoxide-file-connectors) | FileStream source and sink |
| [`franzoxide-storage-sink`](crates/franzoxide-storage-sink) | S3 sink |
| [`franzoxide-iceberg-sink`](crates/franzoxide-iceberg-sink) | Iceberg sink (REST, Glue, BigLake) |
| [`franzoxide-bigquery-sink`](crates/franzoxide-bigquery-sink) | BigQuery sink |
| [`franzoxide-nats-connectors`](crates/franzoxide-nats-connectors) | NATS JetStream source and sink (`franzoxide-nats` gRPC plugin) |

See [GAP.md](GAP.md) for the differences with Kafka Connect.

## License

MIT, see [LICENSE](LICENSE).
