# franzoxide-nats-connectors

NATS JetStream source and sink connectors, built as the `franzoxide-nats`
gRPC plugin: the workers start it and talk to it over the plugin protocol,
like any connector written outside the worker (in Rust or another
language).

```properties
# worker.properties (the Docker image ships the binary)
franzoxide.plugins.grpc=exec:/usr/local/bin/franzoxide-nats
```

## Sink: Kafka → NATS

`io.franzoxide.connect.nats.JetStreamSinkConnector` (alias `JetStreamSink`).

```json
{
  "connector.class": "io.franzoxide.connect.nats.JetStreamSinkConnector",
  "topics": "orders",
  "nats.url": "nats://nats:4222",
  "nats.subject": "orders.${topic}.${key}",
  "value.converter": "org.apache.kafka.connect.storage.StringConverter"
}
```

Payloads: bytes as is, strings in UTF-8, other values (structs, maps...)
in JSON. Connect headers become NATS headers. Tombstones are skipped.

With JetStream (`nats.jetstream.enabled=true`, the default) each message
carries `Nats-Msg-Id: <topic>-<partition>-<offset>`, so records consumed
again after a failure are dropped by the stream's duplicate window, and
`put` returns once the stream acknowledged every message: the committed
offsets are those of stored messages. `false` publishes on core NATS.

## Source: NATS → Kafka

`io.franzoxide.connect.nats.JetStreamSourceConnector` (alias
`JetStreamSource`).

```json
{
  "connector.class": "io.franzoxide.connect.nats.JetStreamSourceConnector",
  "nats.url": "nats://nats:4222",
  "nats.stream": "ORDERS",
  "nats.subjects": "orders.eu.>",
  "kafka.topic": "nats.${subject}",
  "value.format": "bytes",
  "value.converter": "org.apache.kafka.connect.converters.ByteArrayConverter",
  "key.converter": "org.apache.kafka.connect.storage.StringConverter"
}
```

Records: the subject as key, the payload as value (`bytes` or `string`),
the NATS headers as headers, the publication time as timestamp. The task
reads the stream with an ordered consumer and keeps its position in the
Connect source offsets (`{"stream": "ORDERS"}` → `{"sequence": 42}`), not
in a durable consumer: it resumes after the last sequence written to Kafka,
and with `exactly.once.source.support=enabled` the offsets are committed in
the records' transaction (exactly once). One task per connector.

## Settings

| Key | Default | |
|---|---|---|
| `nats.url` | `nats://localhost:4222` | Servers (comma separated) |
| `nats.credentials.file`, `nats.token`, `nats.username` / `nats.password` | | Authentication |
| `nats.connection.timeout.ms` | `10000` | |
| `nats.subject` (sink) | `${topic}` | `${topic}`, `${partition}` and `${key}` are replaced |
| `nats.jetstream.enabled` (sink) | `true` | JetStream or core NATS |
| `nats.stream` (source) | | Stream to read |
| `nats.subjects` (source) | all | Subject filters |
| `kafka.topic` (source) | | `${subject}` and `${stream}` are replaced |
| `nats.deliver.policy` (source) | `all` | Without offsets: `all`, `new`, `last`, `last_per_subject` |
| `value.format` (source) | `bytes` | `bytes` or `string` |
| `nats.batch.size`, `nats.poll.timeout.ms` (source) | `500`, `1000` | |

## Tests

`NATS_URL=nats://localhost:4222 cargo test -p franzoxide-nats-connectors`
runs both connectors against a NATS server, in process and through the
spawned plugin binary (`docker run -p 4222:4222 nats:2.12 -js`).
