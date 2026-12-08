# Gaps with Kafka Connect

What Franzoxide does not do (yet) compared with Apache Kafka Connect 3.9
on its Kafka backbone, and the roadmap. Kafka Connect is the reference for
Kafka only: other backbones (NATS JetStream, Redis Streams, Pulsar,
RabbitMQ Streams) are planned behind the same traits.

## Runtime

| Area | Kafka Connect | Franzoxide |
|---|---|---|
| Internal topics | configs, offsets, status | Same topics and record formats: in place migration |
| Rebalancing | Incremental cooperative (default) or eager | Eager only (`connect.protocol=eager`); every change restarts the tasks |
| Mixed clusters | — | A franzoxide worker cannot join a group of Java workers |
| Standalone offsets | `offset.storage.file.filename` | Kept in `offset.storage.topic` (default `connect-offsets`) |
| Exactly once source (KIP-618) | Yes | Yes (`exactly.once.source.support=enabled`); no transaction boundaries defined by the connector |
| Error handling | `errors.tolerance`, DLQ, `errors.log.*` | Same keys: tolerance, retries, logging, DLQ with context headers |
| Topic creation by source connectors (KIP-158) | Yes | No |
| Client settings | `producer.*`, `consumer.*`, `*.override.*` | Same keys, translated to librdkafka (JKS stores are not supported, use PEM) |
| Message system | Kafka | Backbones: Kafka (`franzoxide.backbone=kafka`) and in memory (`memory`); NATS, Redis, Pulsar and RabbitMQ planned |
| State (configs, offsets, statuses, group) | Kafka topics | On the backbone, or in a state store of its own (`franzoxide.state`): PostgreSQL, MySQL / MariaDB, SQLite |
| Connector plugins | JARs from `plugin.path` | Built-in native connectors, gRPC plugins, and JARs run by `franzoxide-jvm` |
| Security | TLS, SASL, REST auth extensions | TLS and SASL PLAIN/SCRAM (`sasl.jaas.config` is translated); no GSSAPI, no REST authentication or HTTPS listener |
| Metrics | JMX | Logs only |

## REST API

Implemented: `/`, `/connectors` (`expand=status|info`), connector config
(`GET`, `PUT`, `PATCH`), status, `pause`, `resume`, `stop`, `restart`
(`includeTasks`, `onlyFailed`), tasks, task status and restart,
`/connector-plugins`, plugin config and `config/validate`.

Missing: `/connectors/{name}/offsets` (KIP-875), `/connectors/{name}/topics`
(KIP-558), `/admin/loggers`, `/health`, `/connectors/{name}/tasks-config`.

## Converters and transforms

The Apache converters and the transforms listed in
[franzoxide-transforms](crates/franzoxide-transforms) are implemented, as
well as the Confluent Avro, JSON Schema and Protobuf converters. The AWS Glue
Schema Registry is not supported. Custom Java converters and transforms need
the JVM host (planned).

## S3, GCS and Azure Blob Storage sinks

Compatible with the Confluent S3 sink configuration for the JSON, Avro,
Parquet and ByteArray formats and the Default, Field, TimeBased, Hourly and
Daily partitioners. Not supported: the `Hive` integration, server side
encryption settings, `s3.part.size` (objects are written in one request), the
`ORC` format and keys or headers written next to the values. The GCS and Azure
sinks share this code and these limits; Azure supports account keys and SAS
tokens (not Azure AD), GCS service account keys and application default
credentials.

## JDBC connectors

PostgreSQL, MySQL / MariaDB and SQLite only, through sqlx: other databases
(Oracle, SQL Server, DB2...) need the JVM host. The source needs
`table.whitelist` or `query` (no table discovery) and has no
`numeric.mapping`. The sink's `auto.create` maps arrays, maps and structs to
JSON columns where the Confluent sink fails.

## ClickHouse sink

Inserts go over HTTP as `JSONEachRow`; the native protocol, `RowBinary`,
the KeeperMap exactly once state (`exactlyOnce=true`) and table creation are
not supported. Retried inserts are deduplicated by token; records consumed
again after a restart are not.

## Iceberg sink

Compatible with the configuration of the Apache Iceberg sink for routing
(static, regex, dynamic), auto-creation, partition specs and schema
evolution (new columns, nested included). Differences: there is no commit
coordinator and no control topic; each task commits its own data files with
the Kafka offsets in the snapshot summary (`franzoxide.kafka.offsets.<connector>`),
so a table gets one snapshot per task and commit interval. Not supported:
upserts and CDC (`iceberg.tables.upsert-mode-enabled`, `cdc-field`,
equality deletes), type promotion (`int` to `long`...), Hive, Nessie and
JDBC catalogs, `iceberg.tables.default-id-columns` and branches.
`iceberg.catalog.type=biglake` (franzoxide) targets the Google BigLake REST
catalog with Google credentials, so BigQuery reads the tables.

## BigQuery sink

Compatible with the configuration of the WePay / Confluent BigQuery sink for
streaming inserts (`insertAll`), table creation, partitioning, clustering,
schema updates and the Kafka key and metadata columns. Not supported:
upserts and deletes, GCS batch loading, the Storage Write API, schema
retrievers other than the record schema, and `allowSchemaUnionization`.

## NATS JetStream connectors

Not a Kafka Connect replacement: no common configuration exists (the
Synadia and community connectors differ), so the keys are franzoxide's own
(`nats.*`). The source runs one task per connector and does not use durable
consumers; the sink does not wait for a reply on request subjects.

## Kafka Connect connector JARs

Connectors from JARs run in `franzoxide-jvm`, one process per worker. Not
supported yet: `Connector.validate()` (validation uses the config
definition), `errantRecordReporter()`, `exactlyOnceSupport()` and
`alterOffsets()`, converters, transforms, predicates and config providers
from JARs (the Rust ones are used), and `raiseError()` (logged). A class
that is also a built-in connector resolves to the built-in one. Records
cross JNI as JSON (`JsonConverter` envelopes), which costs more than the
native connectors.

## Roadmap

| Version | Content |
|---|---|
| 0.3.0 | Distributed runtime, REST and gRPC admin APIs, Confluent converters, SMTs, S3 sink, Docker images |
| 0.4.0 | BigQuery sink (native, and over Iceberg through a REST catalog); Iceberg sink with the AWS Glue catalog |
| 0.5.0 | NATS JetStream connectors over the gRPC plugin protocol |
| 0.6.0 | GCS and Azure Blob Storage sinks, JDBC sink and source, ClickHouse sink |
| 0.7.0 | Kafka Connect connector JARs through `franzoxide-jvm` (Rust gRPC plugin server, JVM over JNI) |
| 0.8.0 | Backbone traits: the runtime no longer depends on Kafka (Kafka backbone in `franzoxide-kafka`, in-memory backbone); configuration model independent of Kafka Connect |
| 0.9.0 | State stores apart from the backbone: `StateStore` and `Backbone` traits, SQL state store (PostgreSQL, MySQL, SQLite) |
| 0.10.0 | NATS JetStream backbone (records), its state in a SQL store or NATS KV |
| later | RocksDB state store; Redis Streams, Pulsar and RabbitMQ Streams backbones; converters and transforms from JARs, cooperative rebalancing |
