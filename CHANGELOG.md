# Changelog

## 0.3.0

First release of the Rust rewrite: a Kafka Connect compatible worker.

### Runtime
- Distributed and standalone modes; workers form a group through the Kafka group protocol (eager assignment), followers forward REST writes to the leader.
- Internal topics (configs, offsets, status) use the Kafka Connect record formats: in place migration with connectors and source offsets.
- Sink tasks: consumer group `connect-<name>`, converters, SMTs, retries, dead letter queue, commits driven by `preCommit`.
- Source tasks: idempotent producer, exactly once with transactions (`exactly.once.source.support=enabled`).
- REST API subset compatible with Kafka Connect, gRPC admin API.
- Plugins: built-in native connectors and out of process gRPC plugins (`franzoxide.plugins.grpc`).

### Data
- Converters: JSON, String, ByteArray, numeric, Confluent Avro, JSON Schema and Protobuf with Schema Registry.
- SMTs and predicates of `org.apache.kafka.connect.transforms`.

### Connectors
- FileStream source and sink.
- S3 sink compatible with the Confluent S3 sink configuration: JSON, Avro, Parquet, ByteArray; Default, Field, TimeBased, Hourly and Daily partitioners; exactly once object naming.

### Distribution
- Docker image `ghcr.io/valdo404/franzoxide` (linux/amd64, linux/arm64).
- Compose stack with Kafka, Confluent Schema Registry, SeaweedFS and two workers; end to end test of Avro, JSON Schema and Protobuf payloads to JSON, Avro and Parquet objects.

See GAP.md for the differences with Kafka Connect and the roadmap (0.4.0: BigQuery and Iceberg/Glue sinks; 0.5.0: NATS JetStream).
