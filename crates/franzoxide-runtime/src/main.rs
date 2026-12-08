//! `franzoxide`: a connector worker on a message system backbone (Kafka
//! Connect compatible on Kafka).

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use clap::{Parser, Subcommand};
use franzoxide_backbone::{Backbone, GroupSpec, LogSpec, MemoryBackbone, StateStore};
use franzoxide_config::{ConnectorDefinition, ExactlyOnceSourceSupport, WorkerConfig, WorkerMode};
use franzoxide_kafka::KafkaBackbone;
use franzoxide_plugin_sdk::host::{GrpcPlugin, Plugin, PluginAddress};
use franzoxide_runtime::admin::AdminService;
use franzoxide_runtime::group::protocol::{EAGER_PROTOCOL, PROTOCOL_TYPE};
use franzoxide_runtime::group::{GroupClient, MemoryCoordinator};
use franzoxide_runtime::herder::{HerderConfig, HerderHandle, HerderParts};
use franzoxide_runtime::plugins::PluginRegistry;
use franzoxide_runtime::rest::router;
use franzoxide_runtime::store::{ConfigStore, MemoryLog, StatusStore, TopicLog};
use franzoxide_runtime::tasks::BackboneTaskSpawner;
use franzoxide_sql_state::SqlStateStore;
use tokio::sync::watch;

#[derive(Parser)]
#[command(
    name = "franzoxide",
    version,
    about = "Connector worker for Kafka, and other message systems to come"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Joins a group of workers.
    Distributed {
        /// Worker configuration: a Franzoxide `.toml` file, or a Kafka
        /// Connect `connect-distributed.properties` file.
        worker: PathBuf,
    },
    /// Runs connectors on a single worker.
    Standalone {
        /// Worker configuration: a Franzoxide `.toml` file, or a Kafka
        /// Connect `connect-standalone.properties` file.
        worker: PathBuf,
        /// Connector files: Franzoxide `.toml`, or Kafka Connect `.json` or
        /// `.properties`.
        connectors: Vec<PathBuf>,
    },
    /// Lists the connector plugins this worker can load.
    Plugins {
        /// Worker configuration (for the plugin path and gRPC plugins).
        worker: Option<PathBuf>,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    init_tracing();
    match Cli::parse().command {
        Command::Distributed { worker } => {
            let (worker, defs) = WorkerConfig::load(&worker, WorkerMode::Distributed)
                .with_context(|| format!("cannot load {}", worker.display()))?;
            run(worker, defs).await
        }
        Command::Standalone { worker, connectors } => {
            let (worker, mut defs) = WorkerConfig::load(&worker, WorkerMode::Standalone)
                .with_context(|| format!("cannot load {}", worker.display()))?;
            for p in &connectors {
                defs.extend(
                    ConnectorDefinition::load_all(p)
                        .with_context(|| format!("cannot load {}", p.display()))?,
                );
            }
            run(worker, defs).await
        }
        Command::Plugins { worker } => {
            let worker = worker
                .map(|w| WorkerConfig::load(&w, WorkerMode::Distributed).map(|(w, _)| w))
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
    if let Some(c) = &worker.plugins.jvm.command {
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
    if worker.plugins.path.is_empty() || !worker.plugins.jvm.enabled {
        return None;
    }
    let command = jvm_command(worker);
    let mut env = Vec::new();
    if let Some(home) = &worker.plugins.jvm.home {
        env.push(("FRANZOXIDE_JVM_HOME".to_owned(), home.clone()));
    }
    if !worker.plugins.jvm.options.is_empty() {
        env.push((
            "FRANZOXIDE_JVM_OPTIONS".to_owned(),
            worker.plugins.jvm.options.join(" "),
        ));
    }
    match GrpcPlugin::spawn_with_env(&command, &worker.plugins.path, &env).await {
        Ok(plugin) => {
            tracing::info!(
                plugin_path = %worker.plugins.path.join(","),
                connectors = plugin.descriptors().len(),
                "loaded the connectors of plugin.path"
            );
            Some(plugin)
        }
        Err(e) => {
            tracing::error!(
                command = %command.display(),
                plugin_path = %worker.plugins.path.join(","),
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
        .map(|w| w.plugins.grpc.as_slice())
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

fn kafka(worker: &WorkerConfig) -> Arc<KafkaBackbone> {
    Arc::new(KafkaBackbone::new(
        worker.client_config("admin"),
        worker.client_config("producer"),
        worker.client_config("consumer"),
    ))
}

/// The message system of `franzoxide.backbone`, and where the worker keeps
/// its state: on the backbone unless `franzoxide.state` names a store.
async fn systems(worker: &WorkerConfig) -> Result<(Arc<dyn Backbone>, Arc<dyn StateStore>)> {
    let (backbone, own_state): (Arc<dyn Backbone>, Arc<dyn StateStore>) = match worker
        .backbone
        .kind
        .as_str()
    {
        "kafka" => {
            let k = kafka(worker);
            (k.clone(), k)
        }
        "memory" => {
            let m = Arc::new(MemoryBackbone::new());
            (m.clone(), m)
        }
        other => anyhow::bail!(
            "unknown franzoxide.backbone {other}: kafka or memory (nats, redis, pulsar and rabbitmq are planned)"
        ),
    };
    if worker.state_on_backbone() {
        return Ok((backbone, own_state));
    }
    if worker.exactly_once_source == ExactlyOnceSourceSupport::Enabled {
        anyhow::bail!(
            "exactly.once.source.support=enabled writes source offsets in the transactions of the backbone: keep the state on the backbone (no franzoxide.state)"
        );
    }
    let state: Arc<dyn StateStore> = match worker.state_kind() {
        "postgres" | "postgresql" | "mysql" | "mariadb" | "sqlite" | "sql" => Arc::new(
            SqlStateStore::from_config(&worker.state.settings)
                .await
                .context("cannot open the SQL state store")?,
        ),
        "kafka" => kafka(worker),
        "memory" => Arc::new(MemoryBackbone::new()),
        other => anyhow::bail!(
            "unknown franzoxide.state {other}: postgres, mysql, sqlite, kafka or memory"
        ),
    };
    Ok((backbone, state))
}

async fn open_log(
    state: &dyn StateStore,
    topic: &str,
    partitions: i32,
    replication: i16,
) -> Result<Arc<dyn TopicLog>> {
    state
        .open_log(&LogSpec {
            topic: topic.to_owned(),
            partitions,
            replication,
        })
        .await
        .with_context(|| format!("cannot open the internal log {topic}"))
}

async fn run(worker: WorkerConfig, connectors: Vec<ConnectorDefinition>) -> Result<()> {
    let worker = Arc::new(worker);
    let (backbone, state) = systems(&worker).await?;
    let cluster = backbone
        .cluster_id()
        .await
        .with_context(|| format!("cannot reach the {} backbone", backbone.name()))?;
    let url = worker.advertised_url();
    let worker_id = worker.worker_id.clone().unwrap_or_else(|| {
        url.trim_end_matches('/')
            .split_once("://")
            .map_or(url.clone(), |(_, h)| h.to_string())
    });
    tracing::info!(backbone = backbone.name(), state = state.name(), %cluster, %worker_id, "starting franzoxide {}", env!("CARGO_PKG_VERSION"));

    let registry = Arc::new(registry(Some(&worker)).await?);
    // Source offsets always live in the offsets log, created up front like
    // the Java worker does, before any task reads it.
    let offsets = &worker.storage.offsets;
    state
        .create_log(&LogSpec {
            topic: offsets.name.clone(),
            partitions: offsets.partitions,
            replication: offsets.replication,
        })
        .await
        .with_context(|| format!("cannot create the internal log {}", offsets.name))?;

    let (group, configs, statuses): (Box<dyn GroupClient>, _, _) = match worker.mode {
        WorkerMode::Distributed => {
            let group = state.group_member(&GroupSpec {
                group_id: worker.group.id.clone(),
                client_id: worker
                    .group
                    .client_id
                    .clone()
                    .unwrap_or_else(|| format!("franzoxide-{worker_id}")),
                session_timeout: worker.group.session_timeout,
                rebalance_timeout: worker.group.rebalance_timeout,
                protocol_type: PROTOCOL_TYPE.to_owned(),
                protocol: EAGER_PROTOCOL.to_owned(),
            })?;
            let configs = open_log(
                state.as_ref(),
                &worker.storage.configs.name,
                worker.storage.configs.partitions,
                worker.storage.configs.replication,
            )
            .await?;
            let statuses = open_log(
                state.as_ref(),
                &worker.storage.status.name,
                worker.storage.status.partitions,
                worker.storage.status.replication,
            )
            .await?;
            (group, configs, statuses)
        }
        WorkerMode::Standalone => {
            let coordinator = MemoryCoordinator::new(
                worker.group.session_timeout,
                worker.group.rebalance_timeout,
            );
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
            heartbeat_interval: worker.group.heartbeat_interval,
            refresh_interval: Duration::from_millis(500),
        },
        group,
        configs: ConfigStore::new(configs),
        statuses: StatusStore::new(statuses),
        registry,
        spawner: Arc::new(BackboneTaskSpawner::new(
            worker.clone(),
            backbone.clone(),
            state.clone(),
        )),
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

/// Creates or updates the connectors of the command line and of the worker
/// configuration file.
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
