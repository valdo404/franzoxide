# franzoxide-plugin-sdk

SDK to write Franzoxide connectors, and to host them.

- `api`: the traits implemented by connector authors, close to the Kafka
  Connect Java API: `Connector` (`start`, `task_configs`, `stop`), `SinkTask`
  (`open`, `put`, `flush`, `pre_commit`, `close`) and `SourceTask` (`poll`,
  `commit`, `commit_record`), with their contexts (offsets, pause/resume,
  commit requests, task reconfiguration);
- `PluginBundle`: the connectors a plugin provides;
- `serve`: runs a bundle as an out-of-process gRPC plugin;
- `host`: what the runtime uses to drive connectors whatever the transport:
  `NativePlugin` (in-process, no serialization) or gRPC.

Connectors receive structured Connect data: converters and transforms run in
the worker.

```rust
use franzoxide_plugin_sdk::{ConnectorDescriptor, ConnectorType, PluginBundle};

pub fn bundle() -> PluginBundle {
    let descriptor = ConnectorDescriptor {
        class_name: "com.example.MySinkConnector".into(),
        aliases: vec![],
        connector_type: ConnectorType::Sink,
        version: "1.0.0".into(),
        config_keys: vec![],
    };
    PluginBundle::new().sink(descriptor, MyConnector::default, MyTask::default)
}

// Out of process: the worker starts the binary (`exec:/path`) or connects
// to it (`unix:/path`, `http://host:port`) through `franzoxide.plugins.grpc`.
#[tokio::main]
async fn main() {
    franzoxide_plugin_sdk::serve(bundle()).await.unwrap();
}
```

`serve` listens on `--listen <addr>` or `FRANZOXIDE_PLUGIN_LISTEN` (default
`tcp:127.0.0.1:0`) and prints the handshake line `FRANZOXIDE|1|tcp|<addr>`
(or `FRANZOXIDE|1|unix|<path>`) on stdout.
