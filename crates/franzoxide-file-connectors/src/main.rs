//! Runs the FileStream connectors as an out-of-process gRPC plugin.

#[tokio::main]
async fn main() {
    if let Err(e) = franzoxide_plugin_sdk::serve(franzoxide_file_connectors::bundle()).await {
        eprintln!("franzoxide-file-connectors: {}", e.message);
        std::process::exit(1);
    }
}
