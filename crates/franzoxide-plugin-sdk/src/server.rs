//! Plugin side: serve a [`PluginBundle`] over gRPC.

use std::path::PathBuf;
use std::pin::Pin;

use franzoxide_proto::plugin::v1 as pb;
use franzoxide_proto::plugin::v1::connector_plugin_server::{
    ConnectorPlugin, ConnectorPluginServer,
};
use futures::Stream;
use tokio::io::AsyncReadExt;
use tokio::net::{TcpListener, UnixListener};
use tokio::sync::mpsc;
use tokio_stream::StreamExt;
use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream, UnixListenerStream};
use tonic::{Request, Response, Status, Streaming};

use crate::ConnectError;
use crate::api::validate_against;
use crate::bundle::PluginBundle;
use crate::convert::*;
use crate::host::ConnectorHandle;
use crate::host::{
    NativePlugin, handle_connector_request, handle_sink_request, handle_source_request,
};

/// First fields of the handshake line printed on stdout once listening:
/// `FRANZOXIDE|1|unix|/path.sock` or `FRANZOXIDE|1|tcp|127.0.0.1:port`.
pub const HANDSHAKE_PREFIX: &str = "FRANZOXIDE|1";
/// Listen address chosen by the runtime (`unix:/path` or `tcp:host:port`).
pub const LISTEN_ENV: &str = "FRANZOXIDE_PLUGIN_LISTEN";
/// When set to `1`, the plugin exits when its stdin closes (runtime gone).
pub const EXIT_ON_STDIN_EOF_ENV: &str = "FRANZOXIDE_PLUGIN_EXIT_ON_STDIN_EOF";

type BoxStream<T> = Pin<Box<dyn Stream<Item = Result<T, Status>> + Send>>;

struct Service {
    plugin: NativePlugin,
}

fn spawn_session<Req, Resp, H, F>(
    mut inbound: Streaming<Req>,
    mut handle: H,
    dispatch: F,
) -> ReceiverStream<Result<Resp, Status>>
where
    Req: Send + 'static,
    Resp: Send + 'static,
    H: Send + 'static,
    F: for<'a> Fn(&'a mut H, Req) -> Pin<Box<dyn Future<Output = Resp> + Send + 'a>>
        + Send
        + 'static,
{
    let (tx, rx) = mpsc::channel(16);
    tokio::spawn(async move {
        while let Some(msg) = inbound.next().await {
            match msg {
                Ok(req) => {
                    let resp = dispatch(&mut handle, req).await;
                    if tx.send(Ok(resp)).await.is_err() {
                        break;
                    }
                }
                Err(status) => {
                    tracing::debug!("plugin session closed: {status}");
                    break;
                }
            }
        }
    });
    ReceiverStream::new(rx)
}

#[tonic::async_trait]
impl ConnectorPlugin for Service {
    async fn describe(
        &self,
        _request: Request<pb::DescribeRequest>,
    ) -> Result<Response<pb::DescribeResponse>, Status> {
        Ok(Response::new(pb::DescribeResponse {
            protocol_version: franzoxide_proto::PLUGIN_PROTOCOL_VERSION,
            connectors: self
                .plugin
                .bundle()
                .descriptors()
                .iter()
                .map(descriptor_to_proto)
                .collect(),
        }))
    }

    async fn validate(
        &self,
        request: Request<pb::ValidateRequest>,
    ) -> Result<Response<pb::ValidateResponse>, Status> {
        let req = request.into_inner();
        let reg = self.plugin.bundle().find(&req.class_name).ok_or_else(|| {
            Status::not_found(format!("unknown connector class {}", req.class_name))
        })?;
        let values = validate_against(&reg.descriptor.config_keys, &config_from_proto(&req.config));
        Ok(Response::new(pb::ValidateResponse {
            values: values.iter().map(config_value_to_proto).collect(),
        }))
    }

    type ConnectorStream = BoxStream<pb::ConnectorResponse>;

    async fn connector(
        &self,
        request: Request<Streaming<pb::ConnectorRequest>>,
    ) -> Result<Response<Self::ConnectorStream>, Status> {
        let mut inbound = request.into_inner();
        let mut handle = self.plugin.native_connector();
        let mut events = handle
            .take_reconfiguration_events()
            .expect("fresh connector handle");
        let (tx, rx) = mpsc::channel(16);
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    msg = inbound.next() => match msg {
                        Some(Ok(req)) => {
                            let resp = handle_connector_request(&mut handle, req).await;
                            if tx.send(Ok(resp)).await.is_err() {
                                break;
                            }
                        }
                        _ => break,
                    },
                    Some(()) = events.recv() => {
                        let event = pb::ConnectorResponse {
                            request_id: 0,
                            kind: Some(pb::connector_response::Kind::ReconfigurationRequested(
                                pb::ReconfigurationRequested {},
                            )),
                        };
                        if tx.send(Ok(event)).await.is_err() {
                            break;
                        }
                    }
                }
            }
            let _ = handle.stop().await;
        });
        Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
    }

    type SinkTaskStream = BoxStream<pb::SinkTaskResponse>;

    async fn sink_task(
        &self,
        request: Request<Streaming<pb::SinkTaskRequest>>,
    ) -> Result<Response<Self::SinkTaskStream>, Status> {
        let stream = spawn_session(
            request.into_inner(),
            self.plugin.native_sink_task(),
            |h, req| Box::pin(handle_sink_request(h, req)),
        );
        Ok(Response::new(Box::pin(stream)))
    }

    type SourceTaskStream = BoxStream<pb::SourceTaskResponse>;

    async fn source_task(
        &self,
        request: Request<Streaming<pb::SourceTaskRequest>>,
    ) -> Result<Response<Self::SourceTaskStream>, Status> {
        let stream = spawn_session(
            request.into_inner(),
            self.plugin.native_source_task(),
            |h, req| Box::pin(handle_source_request(h, req)),
        );
        Ok(Response::new(Box::pin(stream)))
    }
}

/// Serves `bundle` as an out-of-process plugin. The listen address comes from
/// `--listen <addr>` or `FRANZOXIDE_PLUGIN_LISTEN` (default `tcp:127.0.0.1:0`).
/// The handshake line is printed on stdout once listening.
pub async fn serve(bundle: PluginBundle) -> Result<(), ConnectError> {
    let mut args = std::env::args().skip(1);
    let mut listen = std::env::var(LISTEN_ENV).ok();
    while let Some(a) = args.next() {
        if a == "--listen" {
            listen = args.next();
        } else if let Some(v) = a.strip_prefix("--listen=") {
            listen = Some(v.to_string());
        }
    }
    let listen = listen.unwrap_or_else(|| "tcp:127.0.0.1:0".to_string());
    let exit_on_eof = std::env::var(EXIT_ON_STDIN_EOF_ENV).is_ok_and(|v| v == "1");
    let shutdown = async move {
        if exit_on_eof {
            let mut stdin = tokio::io::stdin();
            let mut buf = [0u8; 256];
            while matches!(stdin.read(&mut buf).await, Ok(n) if n > 0) {}
        } else {
            let _ = tokio::signal::ctrl_c().await;
        }
    };
    serve_on(bundle, listen, shutdown).await
}

/// Serves `bundle` on `listen` (`unix:/path` or `tcp:host:port`) until
/// `shutdown` completes, printing the handshake line on stdout.
pub async fn serve_on(
    bundle: PluginBundle,
    listen: impl Into<String>,
    shutdown: impl Future<Output = ()> + Send,
) -> Result<(), ConnectError> {
    let listen: String = listen.into();
    let listen = listen.as_str();
    let service = ConnectorPluginServer::new(Service {
        plugin: NativePlugin::new("grpc", bundle),
    })
    .max_decoding_message_size(256 * 1024 * 1024)
    .max_encoding_message_size(256 * 1024 * 1024);
    let router = tonic::transport::Server::builder().add_service(service);

    if let Some(path) = listen.strip_prefix("unix:") {
        let path = PathBuf::from(path);
        let _ = std::fs::remove_file(&path);
        let listener = UnixListener::bind(&path)?;
        println!("{HANDSHAKE_PREFIX}|unix|{}", path.display());
        router
            .serve_with_incoming_shutdown(UnixListenerStream::new(listener), shutdown)
            .await
            .map_err(|e| ConnectError::new(format!("plugin server failed: {e}")))?;
        let _ = std::fs::remove_file(&path);
    } else {
        let addr = listen.strip_prefix("tcp:").unwrap_or(listen);
        let listener = TcpListener::bind(addr).await?;
        println!("{HANDSHAKE_PREFIX}|tcp|{}", listener.local_addr()?);
        router
            .serve_with_incoming_shutdown(TcpListenerStream::new(listener), shutdown)
            .await
            .map_err(|e| ConnectError::new(format!("plugin server failed: {e}")))?;
    }
    Ok(())
}
