//! `franzoxide-jvm [plugin.path...]`: serves the connectors of Kafka Connect
//! JARs as a gRPC plugin (`franzoxide.plugins.grpc=exec:franzoxide-jvm ...`,
//! or started by the worker when `plugin.path` is set).
//!
//! * `FRANZOXIDE_PLUGIN_PATH`: comma separated `plugin.path`, when no
//!   argument is given;
//! * `FRANZOXIDE_JVM_HOME`: directory of `franzoxide-jvm-bridge.jar` and
//!   `lib/` (default `../share/franzoxide/jvm` next to the binary);
//! * `FRANZOXIDE_JVM_OPTIONS`: JVM options, space separated (`-Xmx1g`).
//!
//! The JVM is found through `JAVA_HOME`, or the `java` on the `PATH`.

use franzoxide_jvm_host::{JvmOptions, bundle, default_home};

fn split(s: &str) -> impl Iterator<Item = String> + '_ {
    s.split(',')
        .map(str::trim)
        .filter(|p| !p.is_empty())
        .map(str::to_owned)
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Logs go to stderr: stdout carries the handshake.
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .init();
    let mut plugin_path: Vec<String> = std::env::args()
        .skip(1)
        .flat_map(|a| split(&a).collect::<Vec<_>>())
        .collect();
    if plugin_path.is_empty() {
        plugin_path = split(&std::env::var("FRANZOXIDE_PLUGIN_PATH").unwrap_or_default()).collect();
    }
    if plugin_path.is_empty() {
        return Err("no plugin.path given (arguments or FRANZOXIDE_PLUGIN_PATH)".into());
    }
    let options = JvmOptions {
        home: default_home(),
        options: std::env::var("FRANZOXIDE_JVM_OPTIONS")
            .unwrap_or_default()
            .split_whitespace()
            .map(str::to_owned)
            .collect(),
    };
    let bundle = tokio::task::spawn_blocking(move || bundle(&options, &plugin_path)).await??;
    franzoxide_plugin_sdk::serve(bundle).await?;
    Ok(())
}
