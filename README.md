# Franzoxide

A connector runtime written in Rust: sources and sinks run on a message
system, with converters, transforms, offsets and a distributed group of
workers. The name joins "Franz" (Kafka) and "oxide" (rust is iron oxide).

Franzoxide looks like a Kafka Connect clone, and on Kafka it is one. The
resemblance is incidental, though: Kafka is only the first **backbone**.
The runtime goes through backbone traits (internal logs, group of workers,
consumers and producers), so NATS JetStream, Redis Streams, Pulsar and
RabbitMQ Streams can be handled exactly the same way, with the same
connectors, converters, transforms and REST API.

| Backbone | `franzoxide.backbone` | Status |
|---|---|---|
| Kafka | `kafka` (default) | available, wire-compatible with Kafka Connect |
| In memory | `memory` | available: one process, nothing kept (tests, development) |
| NATS JetStream | `nats` | planned |
| Redis Streams | `redis` | planned |
| Apache Pulsar | `pulsar` | planned |
| RabbitMQ Streams | `rabbitmq` | planned |

The state of the workers (connector configs, source offsets, statuses, the
group of workers) stays on the backbone by default, or lives in a **state
store** of its own (`franzoxide.state`):

| State store | `franzoxide.state` | Shared by the workers |
|---|---|---|
| The backbone | (unset) | yes (Kafka topics and group protocol) |
| PostgreSQL | `postgres` | yes |
| MySQL / MariaDB | `mysql` | yes |
| SQLite | `sqlite` | no: one host (standalone, single node) |

On Kafka:

- **Drop-in for Kafka Connect**: reads `connect-distributed.properties`, uses
  the same internal topics and record formats (configs, offsets, status), so a
  cluster can be migrated in place with its connectors and source offsets.
- **Same REST API** (subset) on `:8083`: `kcctl`, UIs and Terraform keep working.

Whatever the backbone:

- **Converters and SMTs in Rust**: JSON, String, ByteArray, numeric, and the
  Confluent Avro, JSON Schema and Protobuf converters with Schema Registry;
  the standard `org.apache.kafka.connect.transforms.*` and predicates.
- **Connectors as plugins**: built into the binary (native, no
  serialization), out of process over gRPC (any language), or existing
  Kafka Connect JARs run by `franzoxide-jvm`.
- **Built-in connectors**, configured like the connectors they replace:
  - **S3, GCS and Azure Blob sinks** (Confluent S3, GCS and Azure Blob
    Storage sinks): JSON, Avro, Parquet, ByteArray; Default, Field and time
    based partitioners.
  - **Iceberg sink** (Apache Iceberg sink): REST, AWS Glue and BigLake
    catalogs, auto-creation, partitioning, schema evolution, exactly once.
  - **BigQuery sink** (WePay / Confluent BigQuery sink): streaming inserts,
    table creation and schema updates. BigQuery can also query the Iceberg
    tables written through the BigLake catalog.
  - **JDBC** sink and source (Confluent JDBC connector) for PostgreSQL,
    MySQL / MariaDB and SQLite, without JVM or JDBC driver: insert, upsert,
    update and delete, table creation and evolution; bulk, incrementing and
    timestamp source modes.
  - **ClickHouse sink** (ClickHouse Kafka Connect sink): HTTP inserts
    deduplicated by offsets.
  - **FileStream** source and sink.
- **NATS JetStream** source and sink, shipped as the `franzoxide-nats` gRPC
  plugin: deduplicated publications, exactly once from a stream to Kafka
  (connectors to NATS, until NATS becomes a backbone of its own).
- **Kafka Connect connector JARs**: with `plugin.path` set, the worker
  starts `franzoxide-jvm`, a Rust gRPC plugin server that embeds a JVM
  through JNI and runs the connectors of the JARs, isolated in their own
  process and class loaders.
- **Distributed**: workers form a group through the backbone (the Kafka
  group protocol on Kafka); source tasks can run exactly once where the
  backbone has transactions (KIP-618 style on Kafka).

## Architecture

```mermaid
flowchart LR
    clients["kcctl, UIs, Terraform"] -->|"REST :8083"| rest
    admin["gRPC clients"] -->|"admin API"| grpc

    subgraph worker["franzoxide worker (Rust)"]
        rest["REST API"] --> herder
        grpc["gRPC admin API"] --> herder
        herder["Herder<br/>group membership, assignment"]
        herder --> tasks["Task runners<br/>sink: consumer group connect-&lt;name&gt;<br/>source: producer, transactions"]
        herder & tasks --> state["StateStore<br/>TopicLog, GroupClient"]
        tasks --> traits["Backbone<br/>StreamConsumer, StreamProducer"]
        tasks --> conv["Converters and SMTs<br/>JSON, Avro, Protobuf, JSON Schema"]
        conv --> host["Plugin host"]
        host --> native["Built-in connectors<br/>S3, GCS, Azure, Iceberg, BigQuery,<br/>JDBC, ClickHouse, FileStream"]
    end

    subgraph kafka["Backbone: Kafka (franzoxide-kafka)"]
        internal[("connect-configs<br/>connect-offsets<br/>connect-status")]
        topics[("data topics")]
    end
    state <-->|"Kafka Connect record formats"| internal
    state -.->|"franzoxide.state"| sql[("PostgreSQL, MySQL, SQLite<br/>(franzoxide-sql-state)")]
    traits <--> topics
    traits -.->|"planned"| others["NATS JetStream, Redis Streams,<br/>Pulsar, RabbitMQ Streams"]
    traits -.-> memory["in memory"]
    conv <-.-> sr["Schema Registry"]

    host -->|"gRPC over UDS"| nats["franzoxide-nats<br/>NATS JetStream connectors"]
    host -->|"gRPC over UDS"| jvm

    subgraph jvmproc["franzoxide-jvm process"]
        jvm["gRPC plugin server (Rust)"] -->|"JNI"| bridge["JVM: Bridge"]
        bridge --> jars["Connector JARs of plugin.path<br/>one class loader per plugin"]
    end
```

The herder and the task runners only see the traits of
[`franzoxide-backbone`](crates/franzoxide-backbone), in two roles: a
`StateStore` keeps the internal logs and the group of workers, a `Backbone`
carries the records. Kafka implements both
([`franzoxide-kafka`](crates/franzoxide-kafka)); the state can also live in
a database ([`franzoxide-sql-state`](crates/franzoxide-sql-state)). The
internal logs keep the Kafka Connect record formats in every store.

Exactly-once sources write their offsets in the producer transactions, so
they need the state on the backbone.

A worker runs every connector behind the same plugin protocol:

- **Built-in connectors** are called in process, without serialization.
- **gRPC plugins** are other processes that the worker spawns or reaches:
  `franzoxide-nats`, or plugins written in any language.
- **Kafka Connect JARs** run in `franzoxide-jvm`. This Rust plugin server
  embeds the JVM, so a JVM failure does not take the worker down.

The converters and SMTs always run in the worker, so plugins receive
structured Connect data (schema and value), not bytes.

## Configuration

Workers and connectors are described by a model of their own
([`franzoxide-config`](crates/franzoxide-config)): backbone, group of
workers, internal logs, REST, default converters, plugins; and for each
connector its class, tasks, input, converters, transforms, error policy and
properties. Kafka Connect is one source of that model, the Franzoxide TOML
file another:

| Source | Worker | Connectors |
|---|---|---|
| Franzoxide | `worker.toml` | `[[connectors]]` of a `.toml` file |
| Kafka Connect | `connect-distributed.properties`, `connect-standalone.properties`, `CONNECT_*` variables | REST JSON, `.properties` files |

```toml
[backbone]
kind = "kafka"
settings = { "bootstrap.servers" = "kafka:9092" }

# Optional: the state in PostgreSQL rather than in Kafka topics.
[state]
kind = "postgres"
settings = { url = "postgres://franzoxide:secret@db/franzoxide" }

[group]
id = "franzoxide"

[[connectors]]
name = "orders-to-s3"
class = "io.confluent.connect.s3.S3SinkConnector"
topics = ["orders"]
properties = { "s3.bucket.name" = "orders", "flush.size" = 1000 }
```

```bash
franzoxide distributed worker.toml
franzoxide standalone connect-standalone.properties orders-s3.properties
```

Connectors are stored in the configs log, and given to connector plugins, in
the flat Kafka Connect form (`connector.class`, `tasks.max`, `topics`...), so
a cluster can still move between Kafka Connect and Franzoxide.

## Running with Docker

### The compose stack

[`docker-compose.yml`](docker-compose.yml) starts Kafka (KRaft), the
Confluent Schema Registry, SeaweedFS (S3), an Iceberg REST catalog, a
BigQuery emulator and two franzoxide workers forming one Connect cluster.
Optional overlays add other services:

- `docker-compose.nats.yml`: NATS JetStream;
- `docker-compose.cloud.yml`: GCS and Azure emulators;
- `docker-compose.databases.yml`: PostgreSQL, MySQL and ClickHouse;
- `docker-compose.jvm.yml`: runs the workers on the image with connector
  JARs.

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
| GCS emulator (bucket `franzoxide`), with `docker-compose.cloud.yml` | `http://localhost:4443` | `http://gcs:4443` |
| Azurite (container `franzoxide`), with `docker-compose.cloud.yml` | `http://localhost:10000/devstoreaccount1` | `http://azurite:10000/devstoreaccount1` |
| PostgreSQL 17 (user, password, database `franzoxide`), with `docker-compose.databases.yml` | `localhost:5432` | `postgres:5432` |
| MySQL 8.4 (same credentials), with `docker-compose.databases.yml` | `localhost:3306` | `mysql:3306` |
| ClickHouse (same credentials), with `docker-compose.databases.yml` | `http://localhost:8123` | `http://clickhouse:8123` |
| Connector JARs of `$FRANZOXIDE_PLUGINS`, with `docker-compose.jvm.yml` | | `/usr/share/confluent-hub-components` in the workers |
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

### GCS and Azure Blob Storage

[`docker-compose.cloud.yml`](docker-compose.cloud.yml) adds a GCS emulator
and Azurite, each with a `franzoxide` bucket or container:

```bash
export COMPOSE_FILE=docker-compose.yml:docker-compose.cloud.yml
docker compose up -d --build --wait
```

The GCS and Azure sinks take the settings of the S3 sink, with the keys of
the Confluent GCS and Azure Blob Storage sinks for the store:

```bash
curl -s -X PUT localhost:8083/connectors/orders-gcs/config \
  -H 'Content-Type: application/json' -d '{
    "connector.class": "io.confluent.connect.gcs.GcsSinkConnector",
    "topics": "orders",
    "gcs.bucket.name": "franzoxide",
    "store.url": "http://gcs:4443",
    "format.class": "io.confluent.connect.gcs.format.json.JsonFormat",
    "flush.size": "2",
    "value.converter": "io.confluent.connect.avro.AvroConverter",
    "value.converter.schema.registry.url": "http://schema-registry:8081"
  }'

curl -s -X PUT localhost:8083/connectors/orders-azure/config \
  -H 'Content-Type: application/json' -d '{
    "connector.class": "io.confluent.connect.azure.blob.AzureBlobStorageSinkConnector",
    "topics": "orders",
    "azblob.account.name": "devstoreaccount1",
    "azblob.account.key": "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==",
    "azblob.container.name": "franzoxide",
    "store.url": "http://azurite:10000/devstoreaccount1",
    "format.class": "io.confluent.connect.azure.storage.format.avro.AvroFormat",
    "flush.size": "2",
    "value.converter": "io.confluent.connect.avro.AvroConverter",
    "value.converter.schema.registry.url": "http://schema-registry:8081"
  }'
```

Without `store.url`, they reach Google Cloud Storage (`gcs.credentials.path`,
`gcs.credentials.json` or the application default credentials) and
`https://<account>.blob.core.windows.net`. See the
[storage sinks](crates/franzoxide-storage-sink).

### JDBC

[`docker-compose.databases.yml`](docker-compose.databases.yml) adds
PostgreSQL, MySQL and ClickHouse:

```bash
export COMPOSE_FILE=docker-compose.yml:docker-compose.databases.yml
docker compose up -d --build --wait
```

Upsert the `orders` records into PostgreSQL, creating the table, then
stream it back to Kafka:

```bash
curl -s -X PUT localhost:8083/connectors/orders-pg/config \
  -H 'Content-Type: application/json' -d '{
    "connector.class": "io.confluent.connect.jdbc.JdbcSinkConnector",
    "topics": "orders",
    "connection.url": "jdbc:postgresql://postgres:5432/franzoxide",
    "connection.user": "franzoxide",
    "connection.password": "franzoxide",
    "insert.mode": "upsert",
    "pk.mode": "record_value",
    "pk.fields": "id",
    "auto.create": "true",
    "value.converter": "io.confluent.connect.avro.AvroConverter",
    "value.converter.schema.registry.url": "http://schema-registry:8081"
  }'

docker compose exec postgres psql -U franzoxide -c 'SELECT * FROM orders'

curl -s -X PUT localhost:8083/connectors/orders-from-pg/config \
  -H 'Content-Type: application/json' -d '{
    "connector.class": "io.confluent.connect.jdbc.JdbcSourceConnector",
    "connection.url": "jdbc:postgresql://postgres:5432/franzoxide",
    "connection.user": "franzoxide",
    "connection.password": "franzoxide",
    "mode": "incrementing",
    "incrementing.column.name": "id",
    "table.whitelist": "orders",
    "topic.prefix": "pg-"
  }'
```

MySQL works the same way with `jdbc:mysql://mysql:3306/franzoxide`. See the
[JDBC connectors](crates/franzoxide-jdbc-connectors).

### ClickHouse

With the same overlay, create a table and sink the `orders` records into it:

```bash
docker compose exec clickhouse clickhouse-client -u franzoxide --password franzoxide -q \
  'CREATE TABLE franzoxide.orders (id Int64, customer String) ENGINE = MergeTree ORDER BY id'

curl -s -X PUT localhost:8083/connectors/orders-clickhouse/config \
  -H 'Content-Type: application/json' -d '{
    "connector.class": "com.clickhouse.kafka.connect.ClickHouseSinkConnector",
    "topics": "orders",
    "hostname": "clickhouse",
    "port": "8123",
    "ssl": "false",
    "database": "franzoxide",
    "username": "franzoxide",
    "password": "franzoxide",
    "value.converter": "io.confluent.connect.avro.AvroConverter",
    "value.converter.schema.registry.url": "http://schema-registry:8081"
  }'
```

Each insert carries a deduplication token built from its offsets. See the
[ClickHouse sink](crates/franzoxide-clickhouse-sink).

### State in PostgreSQL

`docker-compose.state.yml` keeps the state of the workers (connector
configs, source offsets, statuses, group of workers) in PostgreSQL; Kafka
only carries the records:

```bash
docker compose -f docker-compose.yml -f docker-compose.state.yml up -d --build
```

The workers get `CONNECT_FRANZOXIDE_STATE=postgres` and
`CONNECT_FRANZOXIDE_STATE_URL=postgres://franzoxide:franzoxide@postgres/franzoxide`;
the tables are created at start (`franzoxide_logs`, `franzoxide_log_records`,
`franzoxide_groups`, `franzoxide_group_members`). See
[`franzoxide-sql-state`](crates/franzoxide-sql-state).

### Kafka Connect connector JARs

[`docker-compose.jvm.yml`](docker-compose.jvm.yml) runs the workers on the
`franzoxide-jvm` image and mounts `FRANZOXIDE_PLUGINS` as their
`plugin.path` (one directory per plugin, as for the Confluent images). By
default it mounts the Kafka `connect-file` plugin built by Maven:

```bash
mvn -f crates/franzoxide-jvm-host/java package
export COMPOSE_FILE=docker-compose.yml:docker-compose.jvm.yml
docker compose up -d --build --wait
curl -s localhost:8083/connector-plugins | jq '.[].class'   # org.apache.kafka.connect.file...

curl -s -X PUT localhost:8083/connectors/orders-file/config \
  -H 'Content-Type: application/json' -d '{
    "connector.class": "org.apache.kafka.connect.file.FileStreamSinkConnector",
    "topics": "orders",
    "file": "/var/lib/franzoxide/files/orders.txt",
    "value.converter": "org.apache.kafka.connect.storage.StringConverter"
  }'
```

Any other connector works the same way:
`FRANZOXIDE_PLUGINS=$PWD/connectors docker compose up -d`, with for instance
`connectors/debezium-postgres/*.jar`. Converters and transforms still come
from franzoxide (the Rust implementations of the usual classes). See
[franzoxide-jvm-host](crates/franzoxide-jvm-host).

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

`ghcr.io/lapoule-dev/franzoxide-jvm` is the same image on a JRE 21, with
`franzoxide-jvm` and `plugin.path=/usr/share/java,/usr/share/confluent-hub-components`.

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
cargo build --release -p franzoxide-storage-sink      # the franzoxide-storage-sink plugin
cargo build --release -p franzoxide-jvm-host          # franzoxide-jvm, for connector JARs
mvn -f crates/franzoxide-jvm-host/java package        # its Java bridge (JDK 17+)
docker build -t franzoxide .
docker build --target jvm -t franzoxide-jvm .
```

Requires a stable Rust toolchain (edition 2024) and `cmake` (librdkafka is
built from source). The Java bridge of `franzoxide-jvm` needs a JDK 17+ and
Maven. Behind a TLS intercepting proxy, pass its CA to the image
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
the NATS gRPC plugin, objects written to the GCS emulator and Azurite, rows
upserted into PostgreSQL and MySQL and read back by the JDBC source, and
rows inserted into ClickHouse, and the Kafka FileStream connectors run from
their JAR (Kafka → file → Kafka). `scripts/e2e.sh` builds the Java bridge,
starts the stack with all the overlays (the workers then run the
`franzoxide-jvm` image); `KEEP=1` leaves it running.

`cargo test` runs the connectors against live services when they are given:
`NATS_URL`, `GCS_EMULATOR_URL`, `AZURITE_URL`, `POSTGRES_URL`, `MYSQL_URL`,
`CLICKHOUSE_URL` (see the crates' READMEs), and the JAR connectors once the
bridge is built with Maven.

## Layout

| Crate | Role |
|---|---|
| [`franzoxide-runtime`](crates/franzoxide-runtime) | The `franzoxide` worker: herder, group membership, internal stores, task runners, REST and gRPC admin APIs |
| [`franzoxide-backbone`](crates/franzoxide-backbone) | Backbone traits (internal logs, group of workers, consumers, producers) and the in-memory backbone |
| [`franzoxide-kafka`](crates/franzoxide-kafka) | The Kafka backbone and state store (rdkafka, Kafka group protocol) |
| [`franzoxide-sql-state`](crates/franzoxide-sql-state) | State store in PostgreSQL, MySQL or SQLite (sqlx) |
| [`franzoxide-connect-data`](crates/franzoxide-connect-data) | Connect data model (Schema, Struct, records) |
| [`franzoxide-config`](crates/franzoxide-config) | Properties, worker and connector configurations, config providers |
| [`franzoxide-converters`](crates/franzoxide-converters) | Converters and Schema Registry client |
| [`franzoxide-transforms`](crates/franzoxide-transforms) | SMTs and predicates |
| [`franzoxide-datefmt`](crates/franzoxide-datefmt) | Java / Joda date patterns on chrono |
| [`franzoxide-arrow`](crates/franzoxide-arrow) | Connect data to Arrow record batches |
| [`franzoxide-plugin-sdk`](crates/franzoxide-plugin-sdk) | Connector API, native and gRPC hosting |
| [`franzoxide-proto`](crates/franzoxide-proto) | Plugin and admin protocols |
| [`franzoxide-file-connectors`](crates/franzoxide-file-connectors) | FileStream source and sink |
| [`franzoxide-storage-sink`](crates/franzoxide-storage-sink) | S3, GCS and Azure Blob Storage sinks |
| [`franzoxide-jdbc-connectors`](crates/franzoxide-jdbc-connectors) | JDBC sink and source (PostgreSQL, MySQL, SQLite) |
| [`franzoxide-clickhouse-sink`](crates/franzoxide-clickhouse-sink) | ClickHouse sink |
| [`franzoxide-jvm-host`](crates/franzoxide-jvm-host) | `franzoxide-jvm`: Kafka Connect connector JARs over JNI, served as a gRPC plugin |
| [`franzoxide-iceberg-sink`](crates/franzoxide-iceberg-sink) | Iceberg sink (REST, Glue, BigLake) |
| [`franzoxide-bigquery-sink`](crates/franzoxide-bigquery-sink) | BigQuery sink |
| [`franzoxide-nats-connectors`](crates/franzoxide-nats-connectors) | NATS JetStream source and sink (`franzoxide-nats` gRPC plugin) |

See [GAP.md](GAP.md) for the differences with Kafka Connect.

## License

MIT, see [LICENSE](LICENSE).
