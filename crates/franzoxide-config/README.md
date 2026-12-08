# franzoxide-config

The configuration of Franzoxide: a model of workers and connectors that does
not depend on where it comes from, and the sources that fill it.

- `model`: `WorkerConfig` (backbone and its clients, group of workers,
  internal logs, REST, default converters, plugins) and `ConnectorConfig`
  (class, tasks, input, converters, transforms, error policy, client
  overrides, plugin properties);
- `native`: the Franzoxide TOML file, a worker and its connectors;
- `connect`: Kafka Connect as a source:
  - `connect-distributed.properties` and `connect-standalone.properties`,
    with `producer.*`, `consumer.*` and `admin.*` client settings and the
    `CONNECT_*` environment overrides of the Confluent images
    (`CONNECT_BOOTSTRAP_SERVERS` → `bootstrap.servers`);
  - connector definitions in REST JSON or `.properties` form;
  - the flat connector form, which the worker stores in its configs log and
    connector plugins receive;
- `properties`: a `java.util.Properties` parser (escapes, line continuations,
  `:` and `=` separators);
- `ConfigMap`: flat settings with the parsing rules of Kafka's `ConfigDef`;
- `providers`: the `${file:...}`, `${env:...}` and `${directory:...}` config
  providers.

`WorkerConfig::load` reads a `.toml` file as a Franzoxide file and anything
else as Kafka Connect properties.

## The TOML file

```toml
exactly_once_source = "enabled"     # disabled, preparing, enabled
offset_flush_interval = "10s"

[backbone]
kind = "kafka"                      # kafka, memory
settings = { "bootstrap.servers" = "kafka:9092" }
producer = { "linger.ms" = 5 }      # also admin, consumer

[group]
id = "franzoxide"
session_timeout = "10s"

[storage]                           # default names franzoxide-configs...
offsets = { name = "franzoxide-offsets", partitions = 25, replication = 3 }

[rest]
listeners = ["http://:8083"]

[converters]
value = { class = "io.confluent.connect.avro.AvroConverter", config = { "schema.registry.url" = "http://sr:8081" } }

[plugins]
path = ["/usr/share/java"]
grpc = ["exec:/usr/local/bin/franzoxide-nats"]

[[connectors]]
name = "orders-to-s3"
class = "io.confluent.connect.s3.S3SinkConnector"
tasks_max = 2
topics = ["orders"]                 # or topics_pattern = "orders-.*"
properties = { "s3.bucket.name" = "orders", "flush.size" = 1000 }
client_overrides.consumer = { "max.poll.records" = 500 }
errors = { tolerance = "all", dead_letter = { topic = "orders-dlq", context_headers = true } }

[[connectors.transforms]]
alias = "route"
class = "org.apache.kafka.connect.transforms.RegexRouter"
config = { regex = "(.*)", replacement = "$1-copy" }
```

## Franzoxide keys in Kafka Connect properties

| Key | Meaning |
|---|---|
| `franzoxide.backbone` | The message system: `kafka` (default) or `memory` |
| `franzoxide.plugins.grpc` | External gRPC plugins: `unix:/path`, `http://host:port` or `exec:/path/to/binary` |
| `franzoxide.admin.grpc.listener` | Address of the gRPC admin API |
| `franzoxide.worker.id` | Overrides the worker id |
| `franzoxide.jvm.enabled` | Run the connectors of the `plugin.path` JARs in a `franzoxide-jvm` process (`true`) |
| `franzoxide.jvm.command`, `franzoxide.jvm.home`, `franzoxide.jvm.options` | The `franzoxide-jvm` binary, its bridge directory and JVM options |
