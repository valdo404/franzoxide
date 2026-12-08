//! Out-of-process transport: a plugin reached over gRPC (UDS or TCP),
//! optionally spawned by the runtime.

use std::path::PathBuf;
use std::process::Stdio;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use franzoxide_config::ConfigMap;
use franzoxide_proto::plugin::v1 as pb;
use franzoxide_proto::plugin::v1::connector_plugin_client::ConnectorPluginClient;
use hyper_util::rt::TokioIo;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::net::UnixStream;
use tokio::process::{Child, ChildStdin, Command};
use tokio::sync::{Mutex, mpsc};
use tokio_stream::StreamExt;
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::{Channel, Endpoint, Uri};

use super::proto::{Exchange, ProtoConnectorHandle, ProtoSinkHandle, ProtoSourceHandle};
use super::{ConnectorHandle, Plugin, SinkTaskHandle, SourceTaskHandle};
use crate::api::*;
use crate::convert::*;
use crate::server::{EXIT_ON_STDIN_EOF_ENV, HANDSHAKE_PREFIX, LISTEN_ENV};

const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(30);

/// Where a gRPC plugin lives.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PluginAddress {
    /// `unix:/path/to.sock`
    Unix(PathBuf),
    /// `tcp:host:port` or `http://host:port`
    Tcp(String),
    /// `exec:/path/to/binary [args...]`: spawned by the runtime.
    Exec(PathBuf, Vec<String>),
}

impl PluginAddress {
    pub fn parse(s: &str) -> ConnectResult<Self> {
        let s = s.trim();
        if let Some(p) = s.strip_prefix("unix:") {
            Ok(PluginAddress::Unix(PathBuf::from(p)))
        } else if let Some(a) = s.strip_prefix("tcp:") {
            Ok(PluginAddress::Tcp(a.to_string()))
        } else if let Some(a) = s.strip_prefix("http://") {
            Ok(PluginAddress::Tcp(a.trim_end_matches('/').to_string()))
        } else if let Some(cmd) = s.strip_prefix("exec:") {
            let mut parts = cmd.split_whitespace().map(String::from);
            let bin = parts
                .next()
                .ok_or_else(|| ConnectError::new("empty exec: plugin address"))?;
            Ok(PluginAddress::Exec(PathBuf::from(bin), parts.collect()))
        } else {
            Err(ConnectError::new(format!(
                "invalid plugin address '{s}' (expected unix:, tcp:, http:// or exec:)"
            )))
        }
    }

    fn parse_handshake(line: &str) -> Option<Self> {
        let rest = line
            .trim()
            .strip_prefix(HANDSHAKE_PREFIX)?
            .strip_prefix('|')?;
        let (kind, addr) = rest.split_once('|')?;
        match kind {
            "unix" => Some(PluginAddress::Unix(PathBuf::from(addr))),
            "tcp" => Some(PluginAddress::Tcp(addr.to_string())),
            _ => None,
        }
    }
}

impl std::fmt::Display for PluginAddress {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            PluginAddress::Unix(p) => write!(f, "unix:{}", p.display()),
            PluginAddress::Tcp(a) => write!(f, "tcp:{a}"),
            PluginAddress::Exec(p, args) => {
                write!(f, "exec:{}", p.display())?;
                for a in args {
                    write!(f, " {a}")?;
                }
                Ok(())
            }
        }
    }
}

fn status_error(s: tonic::Status) -> ConnectError {
    ConnectError::new(format!("plugin call failed: {}: {}", s.code(), s.message()))
}

fn transport_error(e: tonic::transport::Error) -> ConnectError {
    ConnectError::retriable(format!("cannot connect to plugin: {e}"))
}

/// Keeps a spawned plugin process alive; killed on drop.
struct ChildGuard {
    _child: Child,
    _stdin: Option<ChildStdin>,
    socket_dir: Option<PathBuf>,
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        if let Some(dir) = &self.socket_dir {
            let _ = std::fs::remove_dir_all(dir);
        }
    }
}

/// A plugin reached over gRPC.
#[derive(Clone)]
pub struct GrpcPlugin {
    client: ConnectorPluginClient<Channel>,
    descriptors: Vec<ConnectorDescriptor>,
    location: String,
    _child: Option<Arc<Mutex<ChildGuard>>>,
}

static SOCKET_COUNTER: AtomicU64 = AtomicU64::new(0);

impl GrpcPlugin {
    /// Connects to (or spawns) the plugin and caches its description.
    pub async fn connect(address: &PluginAddress) -> ConnectResult<Self> {
        match address {
            PluginAddress::Exec(bin, args) => Self::spawn(bin, args).await,
            other => {
                let channel = connect_channel(other).await?;
                Self::from_channel(channel, other.to_string(), None).await
            }
        }
    }

    /// Spawns a plugin binary, waits for its handshake line and connects.
    pub async fn spawn(bin: &std::path::Path, args: &[String]) -> ConnectResult<Self> {
        Self::spawn_with_env(bin, args, &[]).await
    }

    /// [`GrpcPlugin::spawn`], with extra environment variables.
    pub async fn spawn_with_env(
        bin: &std::path::Path,
        args: &[String],
        env: &[(String, String)],
    ) -> ConnectResult<Self> {
        let dir = std::env::temp_dir().join(format!(
            "franzoxide-plugin-{}-{}",
            std::process::id(),
            SOCKET_COUNTER.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&dir)?;
        let socket = dir.join("plugin.sock");
        let mut child = Command::new(bin)
            .args(args)
            .envs(env.iter().map(|(k, v)| (k.as_str(), v.as_str())))
            .env(LISTEN_ENV, format!("unix:{}", socket.display()))
            .env(EXIT_ON_STDIN_EOF_ENV, "1")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .kill_on_drop(true)
            .spawn()
            .map_err(|e| {
                ConnectError::new(format!("cannot spawn plugin {}: {e}", bin.display()))
            })?;
        let stdin = child.stdin.take();
        let stdout = child.stdout.take().expect("piped stdout");
        let mut lines = BufReader::new(stdout).lines();
        let name = bin.display().to_string();

        let address = tokio::time::timeout(HANDSHAKE_TIMEOUT, async {
            while let Some(line) = lines.next_line().await? {
                if let Some(addr) = PluginAddress::parse_handshake(&line) {
                    return Ok(addr);
                }
                tracing::info!(plugin = %name, "{line}");
            }
            Err(ConnectError::new(format!(
                "plugin {name} exited before its handshake"
            )))
        })
        .await
        .map_err(|_| ConnectError::new(format!("plugin {name} did not handshake in time")))??;

        // Forward the rest of the plugin's stdout to our logs.
        let log_name = name.clone();
        tokio::spawn(async move {
            while let Ok(Some(line)) = lines.next_line().await {
                tracing::info!(plugin = %log_name, "{line}");
            }
        });

        let channel = connect_channel(&address).await?;
        let guard = ChildGuard {
            _child: child,
            _stdin: stdin,
            socket_dir: Some(dir),
        };
        Self::from_channel(
            channel,
            format!("exec:{name}"),
            Some(Arc::new(Mutex::new(guard))),
        )
        .await
    }

    async fn from_channel(
        channel: Channel,
        location: String,
        child: Option<Arc<Mutex<ChildGuard>>>,
    ) -> ConnectResult<Self> {
        let mut client = ConnectorPluginClient::new(channel)
            .max_decoding_message_size(256 * 1024 * 1024)
            .max_encoding_message_size(256 * 1024 * 1024);
        let desc = client
            .describe(pb::DescribeRequest {})
            .await
            .map_err(status_error)?
            .into_inner();
        if desc.protocol_version != franzoxide_proto::PLUGIN_PROTOCOL_VERSION {
            return Err(ConnectError::new(format!(
                "plugin {location} speaks protocol v{}, runtime expects v{}",
                desc.protocol_version,
                franzoxide_proto::PLUGIN_PROTOCOL_VERSION
            )));
        }
        Ok(GrpcPlugin {
            client,
            descriptors: desc
                .connectors
                .iter()
                .filter_map(descriptor_from_proto)
                .collect(),
            location,
            _child: child,
        })
    }
}

async fn connect_channel(address: &PluginAddress) -> ConnectResult<Channel> {
    match address {
        PluginAddress::Unix(path) => {
            let path = path.clone();
            Endpoint::try_from("http://[::]:50051")
                .map_err(transport_error)?
                .connect_with_connector(tower::service_fn(move |_: Uri| {
                    let path = path.clone();
                    async move {
                        Ok::<_, std::io::Error>(TokioIo::new(UnixStream::connect(path).await?))
                    }
                }))
                .await
                .map_err(transport_error)
        }
        PluginAddress::Tcp(addr) => Endpoint::from_shared(format!("http://{addr}"))
            .map_err(transport_error)?
            .connect()
            .await
            .map_err(transport_error),
        PluginAddress::Exec(..) => Err(ConnectError::new("exec: address must be spawned")),
    }
}

/// One bidirectional stream used as a sequential request/response session.
pub struct GrpcExchange<Req, Resp> {
    tx: mpsc::Sender<Req>,
    rx: mpsc::Receiver<Result<Resp, tonic::Status>>,
    next_id: u64,
}

impl<Req, Resp> GrpcExchange<Req, Resp>
where
    Req: Send + 'static,
    Resp: Tagged + Send + 'static,
{
    /// Opens the stream with `open` and dispatches responses. Messages with
    /// `request_id == 0` are unsolicited events handed to `on_event`.
    async fn open<F, Fut>(open: F, on_event: impl Fn(Resp) + Send + 'static) -> ConnectResult<Self>
    where
        F: FnOnce(ReceiverStream<Req>) -> Fut,
        Fut: Future<Output = Result<tonic::Response<tonic::Streaming<Resp>>, tonic::Status>>,
    {
        let (tx, req_rx) = mpsc::channel(16);
        let mut inbound = open(ReceiverStream::new(req_rx))
            .await
            .map_err(status_error)?
            .into_inner();
        let (resp_tx, rx) = mpsc::channel(16);
        tokio::spawn(async move {
            while let Some(msg) = inbound.next().await {
                match msg {
                    Ok(m) if m.request_id() == 0 => on_event(m),
                    other => {
                        let stop = other.is_err();
                        if resp_tx.send(other).await.is_err() || stop {
                            break;
                        }
                    }
                }
            }
        });
        Ok(GrpcExchange { tx, rx, next_id: 1 })
    }
}

#[async_trait]
impl<Req, Resp> Exchange<Req, Resp> for GrpcExchange<Req, Resp>
where
    Req: Tagged + Send + 'static,
    Resp: Tagged + Send + 'static,
{
    async fn exchange(&mut self, mut request: Req) -> ConnectResult<Resp> {
        let id = self.next_id;
        self.next_id += 1;
        request.set_request_id(id);
        self.tx
            .send(request)
            .await
            .map_err(|_| ConnectError::retriable("plugin stream closed"))?;
        loop {
            match self.rx.recv().await {
                Some(Ok(resp)) if resp.request_id() == id => return Ok(resp),
                Some(Ok(resp)) => {
                    tracing::warn!(
                        expected = id,
                        got = resp.request_id(),
                        "dropping out-of-order plugin response"
                    );
                }
                Some(Err(status)) => return Err(status_error(status)),
                None => return Err(ConnectError::retriable("plugin stream closed")),
            }
        }
    }
}

#[async_trait]
impl Plugin for GrpcPlugin {
    fn transport(&self) -> &'static str {
        "grpc"
    }

    fn location(&self) -> String {
        self.location.clone()
    }

    fn descriptors(&self) -> Vec<ConnectorDescriptor> {
        self.descriptors.clone()
    }

    async fn validate(&self, class: &str, config: &ConfigMap) -> ConnectResult<Vec<ConfigValue>> {
        let resp = self
            .client
            .clone()
            .validate(pb::ValidateRequest {
                class_name: class.into(),
                config: config_to_proto(config),
            })
            .await
            .map_err(status_error)?
            .into_inner();
        Ok(resp.values.iter().map(config_value_from_proto).collect())
    }

    async fn connector(&self) -> ConnectResult<Box<dyn ConnectorHandle>> {
        let (events_tx, events_rx) = mpsc::unbounded_channel();
        let mut client = self.client.clone();
        let exchange = GrpcExchange::open(
            |s| async move { client.connector(s).await },
            move |resp: pb::ConnectorResponse| {
                if matches!(
                    resp.kind,
                    Some(pb::connector_response::Kind::ReconfigurationRequested(_))
                ) {
                    let _ = events_tx.send(());
                }
            },
        )
        .await?;
        Ok(Box::new(ProtoConnectorHandle::new(
            exchange,
            Some(events_rx),
        )))
    }

    async fn sink_task(&self) -> ConnectResult<Box<dyn SinkTaskHandle>> {
        let mut client = self.client.clone();
        let exchange =
            GrpcExchange::open(|s| async move { client.sink_task(s).await }, |_| {}).await?;
        Ok(Box::new(ProtoSinkHandle::new(exchange)))
    }

    async fn source_task(&self) -> ConnectResult<Box<dyn SourceTaskHandle>> {
        let mut client = self.client.clone();
        let exchange =
            GrpcExchange::open(|s| async move { client.source_task(s).await }, |_| {}).await?;
        Ok(Box::new(ProtoSourceHandle::new(exchange)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_addresses() {
        assert_eq!(
            PluginAddress::parse("unix:/tmp/x.sock").unwrap(),
            PluginAddress::Unix("/tmp/x.sock".into())
        );
        assert_eq!(
            PluginAddress::parse("http://localhost:9000/").unwrap(),
            PluginAddress::Tcp("localhost:9000".into())
        );
        assert_eq!(
            PluginAddress::parse("exec:/bin/p --x").unwrap(),
            PluginAddress::Exec("/bin/p".into(), vec!["--x".into()])
        );
        assert_eq!(
            PluginAddress::parse_handshake("FRANZOXIDE|1|tcp|127.0.0.1:4000"),
            Some(PluginAddress::Tcp("127.0.0.1:4000".into()))
        );
        assert!(PluginAddress::parse("ftp://x").is_err());
    }
}
