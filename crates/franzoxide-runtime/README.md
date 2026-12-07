# franzoxide-runtime

The `franzoxide` worker: a Kafka Connect compatible runtime.

```
franzoxide distributed <worker.properties>
franzoxide standalone  <worker.properties> <connector.properties|json>...
franzoxide plugins     [worker.properties]
```

- **Internal topics** (`config.storage.topic`, `offset.storage.topic`,
  `status.storage.topic`) use the record formats of Kafka Connect, so a
  cluster can be migrated in place with its connectors and source offsets.
- **Group membership** through the Kafka group protocol (protocol type
  `connect`, eager assignment): the broker coordinates the workers, the
  leader assigns connectors and tasks, followers forward REST writes to it.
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
