//! The NATS JetStream connectors as an out of process gRPC plugin
//! (`franzoxide.plugins.grpc=exec:/path/to/franzoxide-nats`).

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Logs go to stderr: stdout carries the handshake.
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info,async_nats=warn".into()),
        )
        .init();
    franzoxide_plugin_sdk::serve(franzoxide_nats_connectors::bundle()).await?;
    Ok(())
}
