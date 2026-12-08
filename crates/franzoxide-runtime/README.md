# franzoxide-runtime

The `franzoxide` worker: a connector runtime on a backbone (Kafka, or in
memory; NATS JetStream, Redis Streams, Pulsar and RabbitMQ Streams are
planned), Kafka Connect compatible on Kafka.

```
franzoxide distributed <worker.toml|worker.properties>
franzoxide standalone  <worker.toml|worker.properties> <connectors.toml|connector.properties|json>...
franzoxide plugins     [worker.toml|worker.properties]
```

The worker reads a Franzoxide TOML file or Kafka Connect properties (see
[`franzoxide-config`](../franzoxide-config)); it only sees the backbone
traits of [`franzoxide-backbone`](../franzoxide-backbone).

- **Internal logs** (`config.storage.topic`, `offset.storage.topic`,
  `status.storage.topic`) use the record formats of Kafka Connect, so a
  cluster can be migrated in place with its connectors and source offsets.
- **Group membership** through the backbone (on Kafka, the Kafka group
  protocol with protocol type `connect` and eager assignment): the leader
  assigns connectors and tasks, followers forward REST writes to it.
- **Sink tasks** consume as `connect-<name>`, convert, transform, `put`,
  route failures to a dead letter queue (`errors.*`) and commit what
  `pre_commit` returns.
- **Source tasks** produce idempotently, with transactions when
  `exactly.once.source.support=enabled` (offsets written in the same
  transaction).
- **REST API** (`listeners`, default `:8083`): `/`, `/connectors`
  (`?expand=status|info`), config, status, tasks, `pause`, `resume`, `stop`,
  `restart` (`includeTasks`, `onlyFailed`), `/connector-plugins` and
  `config/validate`, with Kafka Connect error bodies.
- **gRPC admin API** on `franzoxide.admin.grpc.listener`.
- **Plugins**: built-in native connectors (FileStream, S3 sink) and external
  gRPC plugins (`franzoxide.plugins.grpc`).

`CONNECT_*` environment variables override the worker file like in the
Confluent images. `RUST_LOG` sets the log level and
`FRANZOXIDE_LOG_FORMAT=json` switches to JSON logs.

See the [repository README](../../README.md) for Docker usage.
