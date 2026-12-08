# franzoxide-jvm-host

Runs Kafka Connect connector JARs for Franzoxide workers. `franzoxide-jvm`
is a gRPC plugin server written in Rust. It starts a JVM in its own process
through JNI ([jni](https://github.com/jni-rs/jni-rs)), finds the connectors
of `plugin.path`, and serves them over the plugin protocol like any other
gRPC plugin. A crash or an `OutOfMemoryError` of the JVM does not take the
worker down: the worker only loses the connectors of that process.

```mermaid
sequenceDiagram
    participant W as franzoxide worker
    participant H as franzoxide-jvm (Rust)
    participant B as JVM: Bridge
    participant C as Connector JAR
    W->>H: spawn with plugin.path
    H->>B: JNI: call("init", plugin.path)
    B->>C: one class loader per plugin, scan
    B-->>H: connector descriptors
    H-->>W: handshake, Describe (gRPC over UDS)
    W->>H: SinkTask.put(records)
    H->>B: call("sink.put", JsonConverter envelopes)
    B->>C: SinkTask.put(SinkRecords)
    B-->>H: ok, context actions
    H-->>W: response
    C--)B: requestTaskReconfiguration()
    B--)H: native callback
    H--)W: reconfiguration event
```

The Java side is one bridge class, `io.franzoxide.jvm.Bridge`, with a single
entry point, `String call(String op, long handle, String request)`, and a
native callback, `requestReconfiguration(long)`, which the Rust side
implements. Connect data crosses JNI in the envelope of the `JsonConverter`
(`{"schema": ..., "payload": ...}`), which Kafka's converter and the Rust
converter both read and write. Source partitions and offsets travel as
plain JSON; integers come back as `Long`, the type the Kafka worker gives
back after reading its offsets topic.

## Running it

A worker whose `plugin.path` is set starts `franzoxide-jvm` with it:

```properties
plugin.path=/usr/share/java,/usr/share/confluent-hub-components
# Optional:
franzoxide.jvm.options=-Xmx1g
franzoxide.jvm.command=/usr/local/bin/franzoxide-jvm
franzoxide.jvm.home=/usr/local/share/franzoxide/jvm
franzoxide.jvm.enabled=true
```

The `ghcr.io/lapoule-dev/franzoxide-jvm` image (the `jvm` target of the
Dockerfile) has a JRE 21, the bridge and
`CONNECT_PLUGIN_PATH=/usr/share/java,/usr/share/confluent-hub-components`.
Mount or copy connector directories there, one directory per plugin, as for
the Confluent images:

```bash
docker run -v $PWD/connectors:/usr/share/confluent-hub-components:ro \
  -e CONNECT_BOOTSTRAP_SERVERS=broker:9092 ... ghcr.io/lapoule-dev/franzoxide-jvm:latest
```

The binary can also run on its own, for `franzoxide.plugins.grpc` or by
hand: `franzoxide-jvm /usr/share/java,/opt/connectors`. It reads
`FRANZOXIDE_PLUGIN_PATH` without arguments, `FRANZOXIDE_JVM_HOME` (the
directory of `franzoxide-jvm-bridge.jar` and `lib/`, default
`../share/franzoxide/jvm` next to the binary) and `FRANZOXIDE_JVM_OPTIONS`.
The JVM is found through `JAVA_HOME` or the `java` of the `PATH`.

## Plugins

As in the Kafka Connect worker, each directory or jar at the top of a
`plugin.path` entry is a plugin with its own class loader. The loader is
child first: a plugin's classes win over the host's, except for the Java
platform, the Kafka Connect API and clients (`org.apache.kafka.*`), and
SLF4J, which are shared. Connectors are found through their
`ServiceLoader` manifests (KIP-898) and by scanning the classes of the
jars. Calls run with the thread context class loader set to the plugin's
loader.

Connectors whose class is also a built-in connector of franzoxide
(`io.confluent.connect.s3.S3SinkConnector`,
`io.confluent.connect.jdbc.JdbcSinkConnector`...) resolve to the built-in
one. Other class names and aliases resolve to the JARs.

## What is supported

- `Connector`: `start`, `taskConfigs`, `stop`, `requestTaskReconfiguration()`.
  The config definition (`config()`) and `version()` are reported in
  `/connector-plugins`.
- `SinkTask`: `start`, `open`, `put`, `preCommit` (and so `flush`), `close`,
  `stop`. The context supports `offset`, `pause`, `resume`, `requestCommit`,
  `timeout` and `assignment`.
- `SourceTask`: `start` with the committed offsets (`OffsetStorageReader`),
  `poll`, `commit`, `commitRecord(record, metadata)`, `stop`.
- Keys, values and headers with or without schemas, including logical
  types. `RetriableException` stays retriable.

Not supported yet:

- `Connector.validate()`: validation uses the config definition;
- `errantRecordReporter()` (it returns `null`, as on older workers);
- converters, transforms, predicates and config providers from JARs (the
  Rust ones are used);
- `SourceConnector.exactlyOnceSupport()` and `alterOffsets()`;
- connector `raiseError()`, which is only logged.

## Building and tests

```bash
mvn -f crates/franzoxide-jvm-host/java package   # target/jvm-home, target/test-plugins
cargo test -p franzoxide-jvm-host
```

`mvn package` lays out `java/target/jvm-home` (the bridge jar and `lib/`:
Kafka `connect-api` and `connect-json` 3.9.1, their dependencies,
`slf4j-simple`) and `java/target/test-plugins/connect-file`. The
integration test runs the Kafka `FileStreamSinkConnector` and
`FileStreamSourceConnector` through the spawned `franzoxide-jvm`; it is
skipped when the bridge is not built.
