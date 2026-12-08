# franzoxide-config

Kafka Connect compatible configuration:

- `properties`: a `java.util.Properties` parser (escapes, line continuations,
  `:` and `=` separators);
- `ConfigMap`: typed accessors following the parsing rules of Kafka's
  `ConfigDef` (booleans, lists, durations, sizes...);
- `WorkerConfig`: `connect-distributed.properties` and
  `connect-standalone.properties`, including `producer.*`, `consumer.*` and
  `admin.*` client settings and the `CONNECT_*` environment overrides of the
  Confluent images (`CONNECT_BOOTSTRAP_SERVERS` → `bootstrap.servers`);
- `ConnectorConfig`: connector definitions in REST JSON or `.properties` form;
- `providers`: the `${file:...}`, `${env:...}` and `${directory:...}` config
  providers.

Franzoxide specific worker keys:

| Key | Meaning |
|---|---|
| `franzoxide.plugins.grpc` | External gRPC plugins: `unix:/path`, `http://host:port` or `exec:/path/to/binary` |
| `franzoxide.admin.grpc.listener` | Address of the gRPC admin API |
| `franzoxide.jvm.enabled` | Run the connectors of the `plugin.path` JARs in a `franzoxide-jvm` process (`true`) |
| `franzoxide.jvm.command`, `franzoxide.jvm.home`, `franzoxide.jvm.options` | The `franzoxide-jvm` binary, its bridge directory and JVM options |
