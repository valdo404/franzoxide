//! `franzoxide`: a Kafka Connect compatible worker.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use clap::{Parser, Subcommand};
use franzoxide_config::{ConnectorDefinition, WorkerConfig, WorkerMode};
use franzoxide_plugin_sdk::host::{GrpcPlugin, Plugin, PluginAddress};
use franzoxide_runtime::admin::AdminService;
use franzoxide_runtime::group::{
    GroupClient, KafkaGroupClient, KafkaGroupConfig, MemoryCoordinator,
};
use franzoxide_runtime::herder::{HerderConfig, HerderHandle, HerderParts};
use franzoxide_runtime::kafka::{KafkaLog, client_config, ensure_topic};
use franzoxide_runtime::plugins::PluginRegistry;
use franzoxide_runtime::rest::router;
use franzoxide_runtime::store::{ConfigStore, MemoryLog, StatusStore, TopicLog};
use franzoxide_runtime::tasks::KafkaTaskSpawner;
use rdkafka::consumer::{BaseConsumer, Consumer};
use tokio::sync::watch;

#[derive(Parser)]
#[command(
    name = "franzoxide",
    version,
    about = "Kafka Connect compatible worker"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Joins a Connect cluster (`connect-distributed.properties`).
    Distributed {
        /// Worker properties file.
        worker: PathBuf,
    },
    /// Runs connectors from properties or JSON files on a single worker.
    Standalone {
        /// Worker properties file.
        worker: PathBuf,
        /// Connector configuration files.
        connectors: Vec<PathBuf>,
    },
    /// Lists the connector plugins this worker can load.
    Plugins {
        /// Worker properties file (for `franzoxide.plugins.grpc`).
        worker: Option<PathBuf>,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    init_tracing();
    match Cli::parse().command {
        Command::Distributed { worker } => {
            let worker = WorkerConfig::load(&worker, WorkerMode::Distributed)
                .with_context(|| format!("cannot load {}", worker.display()))?;
            run(worker, Vec::new()).await
        }
        Command::Standalone { worker, connectors } => {
            let worker = WorkerConfig::load(&worker, WorkerMode::Standalone)
                .with_context(|| format!("cannot load {}", worker.display()))?;
            let defs = connectors
                .iter()
                .map(|p| {
                    ConnectorDefinition::load(p)
                        .with_context(|| format!("cannot load {}", p.display()))
                })
                .collect::<Result<Vec<_>>>()?;
            run(worker, defs).await
        }
        Command::Plugins { worker } => {
            let worker = worker
                .map(|w| WorkerConfig::load(&w, WorkerMode::Distributed))
                .transpose()?;
            let registry = registry(worker.as_ref()).await?;
            println!("{}", serde_json::to_string_pretty(&registry.list())?);
            Ok(())
        }
    }
}

fn init_tracing() {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info,rdkafka=warn"));
    let builder = tracing_subscriber::fmt().with_env_filter(filter);
    if std::env::var("FRANZOXIDE_LOG_FORMAT").as_deref() == Ok("json") {
        builder.json().init();
    } else {
        builder.init();
    }
}

/// The `franzoxide-jvm` binary: `franzoxide.jvm.command`, else next to this
/// binary, else on the `PATH`.
fn jvm_command(worker: &WorkerConfig) -> PathBuf {
    if let Some(c) = &worker.jvm_command {
        return PathBuf::from(c);
    }
    std::env::current_exe()
        .ok()
        .and_then(|exe| exe.parent().map(|d| d.join("franzoxide-jvm")))
        .filter(|p| p.is_file())
        .unwrap_or_else(|| PathBuf::from("franzoxide-jvm"))
}

/// The connectors of the `plugin.path` JARs, served by a `franzoxide-jvm`
/// process. A failure is logged, as the Kafka Connect worker logs plugins it
/// cannot load.
async fn jvm_plugin(worker: &WorkerConfig) -> Option<GrpcPlugin> {
    if worker.plugin_path.is_empty() || !worker.jvm_enabled {
        return None;
    }
    let command = jvm_command(worker);
    let mut env = Vec::new();
    if let Some(home) = &worker.jvm_home {
        env.push(("FRANZOXIDE_JVM_HOME".to_owned(), home.clone()));
    }
    if !worker.jvm_options.is_empty() {
        env.push((
            "FRANZOXIDE_JVM_OPTIONS".to_owned(),
            worker.jvm_options.join(" "),
        ));
    }
    match GrpcPlugin::spawn_with_env(&command, &worker.plugin_path, &env).await {
        Ok(plugin) => {
            tracing::info!(
                plugin_path = %worker.plugin_path.join(","),
                connectors = plugin.descriptors().len(),
                "loaded the connectors of plugin.path"
            );
            Some(plugin)
        }
        Err(e) => {
            tracing::error!(
                command = %command.display(),
                plugin_path = %worker.plugin_path.join(","),
                "cannot load the connectors of plugin.path: {}",
                e.message
            );
            None
        }
    }
}

/// Built-in plugins, the connectors of `plugin.path` and the gRPC plugins
/// of `franzoxide.plugins.grpc`.
async fn registry(worker: Option<&WorkerConfig>) -> Result<PluginRegistry> {
    let mut registry = PluginRegistry::with_builtins();
    if let Some(plugin) = match worker {
        Some(w) => jvm_plugin(w).await,
        None => None,
    } {
        registry.add(Arc::new(plugin));
    }
    for address in worker
        .map(|w| w.grpc_plugins.as_slice())
        .unwrap_or_default()
    {
        let parsed = PluginAddress::parse(address).map_err(|e| anyhow::anyhow!(e.message))?;
        let plugin = GrpcPlugin::connect(&parsed)
            .await
            .map_err(|e| anyhow::anyhow!("cannot load gRPC plugin {address}: {}", e.message))?;
        tracing::info!(%address, "loaded gRPC plugin");
        registry.add(Arc::new(plugin));
    }
    Ok(registry)
}

async fn cluster_id(worker: &WorkerConfig) -> Result<String> {
    let consumer: BaseConsumer = client_config(&worker.client_config("admin")).create()?;
    tokio::task::spawn_blocking(move || {
        consumer
            .client()
            .fetch_cluster_id(Duration::from_secs(30))
            .context("cannot reach the Kafka cluster")
    })
    .await?
}

async fn open_log(
    worker: &WorkerConfig,
    topic: &str,
    partitions: i32,
    replication: i16,
) -> Result<Arc<dyn TopicLog>> {
    ensure_topic(
        &worker.client_config("admin"),
        topic,
        partitions,
        replication,
    )
    .await
    .with_context(|| format!("cannot create topic {topic}"))?;
    let log = KafkaLog::open(
        &worker.client_config("producer"),
        &worker.client_config("consumer"),
        topic,
    )
    .await
    .with_context(|| format!("cannot open topic {topic}"))?;
    Ok(Arc::new(log))
}

async fn run(worker: WorkerConfig, connectors: Vec<ConnectorDefinition>) -> Result<()> {
    let worker = Arc::new(worker);
    let cluster = cluster_id(&worker).await?;
    let url = worker.advertised_url();
    let worker_id = worker.worker_id_override.clone().unwrap_or_else(|| {
        url.trim_end_matches('/')
            .split_once("://")
            .map_or(url.clone(), |(_, h)| h.to_string())
    });
    tracing::info!(%cluster, %worker_id, "starting franzoxide {}", env!("CARGO_PKG_VERSION"));

    let registry = Arc::new(registry(Some(&worker)).await?);
    // Source offsets always live in the offsets topic.
    ensure_topic(
        &worker.client_config("admin"),
        &worker.offset_storage_topic,
        worker.offset_storage_partitions,
        worker.offset_storage_replication_factor,
    )
    .await?;

    let (group, configs, statuses): (Box<dyn GroupClient>, _, _) = match worker.mode {
        WorkerMode::Distributed => {
            let group = KafkaGroupClient::new(KafkaGroupConfig {
                bootstrap_servers: worker
                    .bootstrap_servers
                    .split(',')
                    .map(|s| s.trim().to_string())
                    .collect(),
                group_id: worker.group_id.clone(),
                client_id: worker
                    .client_id
                    .clone()
                    .unwrap_or_else(|| format!("franzoxide-{worker_id}")),
                session_timeout: worker.session_timeout,
                rebalance_timeout: worker.rebalance_timeout,
                request_timeout: Duration::from_secs(40),
            });
            let configs = open_log(
                &worker,
                &worker.config_storage_topic,
                1,
                worker.config_storage_replication_factor,
            )
            .await?;
            let statuses = open_log(
                &worker,
                &worker.status_storage_topic,
                worker.status_storage_partitions,
                worker.status_storage_replication_factor,
            )
            .await?;
            (Box::new(group) as Box<dyn GroupClient>, configs, statuses)
        }
        WorkerMode::Standalone => {
            let coordinator =
                MemoryCoordinator::new(worker.session_timeout, worker.rebalance_timeout);
            (
                Box::new(coordinator.client()) as Box<dyn GroupClient>,
                Arc::new(MemoryLog::new("connect-configs", 1)) as Arc<dyn TopicLog>,
                Arc::new(MemoryLog::new("connect-status", 1)) as Arc<dyn TopicLog>,
            )
        }
    };

    let (herder, handle) = HerderParts {
        config: HerderConfig {
            worker_id,
            url,
            cluster_id: cluster,
            heartbeat_interval: worker.heartbeat_interval,
            refresh_interval: Duration::from_millis(500),
        },
        group,
        configs: ConfigStore::new(configs),
        statuses: StatusStore::new(statuses),
        registry,
        spawner: Arc::new(KafkaTaskSpawner::new(worker.clone())),
    }
    .build();

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let herder_task = tokio::spawn(herder.run(shutdown_rx.clone()));

    let bind = worker.rest_bind_address();
    let listener = tokio::net::TcpListener::bind(&bind)
        .await
        .with_context(|| format!("cannot bind the REST API to {bind}"))?;
    tracing::info!(%bind, "REST API listening");
    let mut rest_shutdown = shutdown_rx.clone();
    let rest = tokio::spawn(
        axum::serve(listener, router(handle.clone()))
            .with_graceful_shutdown(async move {
                let _ = rest_shutdown.wait_for(|s| *s).await;
            })
            .into_future(),
    );

    let admin = match &worker.admin_grpc_listener {
        Some(addr) => {
            let addr = addr
                .trim_start_matches("http://")
                .parse()
                .with_context(|| format!("invalid franzoxide.admin.grpc.listener {addr}"))?;
            tracing::info!(%addr, "admin gRPC API listening");
            let mut admin_shutdown = shutdown_rx.clone();
            Some(tokio::spawn(
                tonic::transport::Server::builder()
                    .add_service(AdminService::server(handle.clone()))
                    .serve_with_shutdown(addr, async move {
                        let _ = admin_shutdown.wait_for(|s| *s).await;
                    }),
            ))
        }
        None => None,
    };

    if !connectors.is_empty() {
        tokio::spawn(submit(handle.clone(), connectors));
    }

    shutdown_signal().await;
    tracing::info!("shutting down");
    let _ = shutdown_tx.send(true);
    let _ = herder_task.await;
    let _ = rest.await;
    if let Some(admin) = admin {
        let _ = admin.await;
    }
    Ok(())
}

/// Standalone mode: creates or updates the connectors given on the command line.
async fn submit(handle: HerderHandle, connectors: Vec<ConnectorDefinition>) {
    for def in connectors {
        let mut attempt = 0;
        loop {
            match handle
                .put_connector_config(&def.name, def.config.clone(), true, None)
                .await
            {
                Ok((created, _)) => {
                    tracing::info!(connector = %def.name, created, "connector submitted");
                    break;
                }
                Err(e) if attempt < 30 => {
                    attempt += 1;
                    tracing::debug!(connector = %def.name, "connector not submitted yet: {e:?}");
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
                Err(e) => {
                    tracing::error!(connector = %def.name, "cannot submit connector: {e:?}");
                    break;
                }
            }
        }
    }
}

async fn shutdown_signal() {
    let ctrl_c = tokio::signal::ctrl_c();
    #[cfg(unix)]
    {
        let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("signal handler");
        tokio::select! {
            _ = ctrl_c => {}
            _ = term.recv() => {}
        }
    }
    #[cfg(not(unix))]
    let _ = ctrl_c.await;
}
