//! The S3 sink as an out-of-process gRPC plugin
//! (`franzoxide.plugins.grpc=exec:/path/to/franzoxide-storage-sink`).

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    franzoxide_plugin_sdk::serve(franzoxide_storage_sink::bundle()).await?;
    Ok(())
}
