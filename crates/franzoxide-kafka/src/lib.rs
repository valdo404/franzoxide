//! The Kafka backbone: Franzoxide on a Kafka cluster, wire-compatible with
//! Kafka Connect (same internal topics, same group protocol, same consumer
//! groups), so a cluster can move between Kafka Connect and Franzoxide.
//!
//! - internal logs: compacted topics ([`KafkaLog`], like `KafkaBasedLog`);
//! - group of workers: the Kafka group coordinator ([`KafkaGroupClient`],
//!   with the `kafka-protocol` crate);
//! - sink and source tasks: librdkafka consumers and producers (`rdkafka`),
//!   transactional for exactly-once sources (KIP-618).

mod config;
mod consumer;
mod group;
mod log;
mod producer;

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use franzoxide_backbone::{
    Backbone, BackboneError, BackboneResult, ConsumerSpec, GroupClient, GroupSpec, LogSpec,
    ProducerSpec, StateStore, StreamConsumer, StreamProducer, TopicLog,
};
use franzoxide_config::ConfigMap;
use rdkafka::consumer::{BaseConsumer, Consumer};

pub use config::{LIBRDKAFKA_PREFIX, client_config};
pub use consumer::KafkaConsumer;
pub use group::{KafkaGroupClient, KafkaGroupConfig};
pub use log::{KafkaLog, ensure_topic};
pub use producer::KafkaProducer;

/// Kafka, with the Java client settings of the worker (`bootstrap.servers`,
/// `security.protocol`, `sasl.*`... and the `admin.`, `producer.` and
/// `consumer.` overrides).
pub struct KafkaBackbone {
    admin: ConfigMap,
    producer: ConfigMap,
    consumer: ConfigMap,
}

impl KafkaBackbone {
    pub fn new(admin: ConfigMap, producer: ConfigMap, consumer: ConfigMap) -> Self {
        KafkaBackbone {
            admin,
            producer,
            consumer,
        }
    }

    fn bootstrap_servers(&self) -> Vec<String> {
        self.admin
            .get("bootstrap.servers")
            .unwrap_or("localhost:9092")
            .split(',')
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty())
            .collect()
    }
}

#[async_trait]
impl StateStore for KafkaBackbone {
    fn name(&self) -> &'static str {
        "kafka"
    }

    async fn create_log(&self, spec: &LogSpec) -> BackboneResult<()> {
        ensure_topic(&self.admin, &spec.topic, spec.partitions, spec.replication).await
    }

    async fn open_log(&self, spec: &LogSpec) -> BackboneResult<Arc<dyn TopicLog>> {
        self.create_log(spec).await?;
        Ok(Arc::new(
            KafkaLog::open(&self.producer, &self.consumer, &spec.topic).await?,
        ))
    }

    fn group_member(&self, spec: &GroupSpec) -> BackboneResult<Box<dyn GroupClient>> {
        Ok(Box::new(KafkaGroupClient::new(KafkaGroupConfig {
            bootstrap_servers: self.bootstrap_servers(),
            group_id: spec.group_id.clone(),
            client_id: spec.client_id.clone(),
            session_timeout: spec.session_timeout,
            rebalance_timeout: spec.rebalance_timeout,
            request_timeout: Duration::from_secs(40),
            protocol_type: spec.protocol_type.clone(),
            protocol: spec.protocol.clone(),
        })))
    }
}

#[async_trait]
impl Backbone for KafkaBackbone {
    fn name(&self) -> &'static str {
        "kafka"
    }

    async fn cluster_id(&self) -> BackboneResult<String> {
        let consumer: BaseConsumer = client_config(&self.admin)
            .create()
            .map_err(BackboneError::other)?;
        tokio::task::spawn_blocking(move || {
            consumer
                .client()
                .fetch_cluster_id(Duration::from_secs(30))
                .ok_or_else(|| BackboneError::other("cannot reach the Kafka cluster"))
        })
        .await
        .map_err(BackboneError::other)?
    }

    async fn consumer(&self, spec: &ConsumerSpec) -> BackboneResult<Box<dyn StreamConsumer>> {
        Ok(Box::new(KafkaConsumer::new(spec)?))
    }

    async fn producer(&self, spec: &ProducerSpec) -> BackboneResult<Arc<dyn StreamProducer>> {
        Ok(Arc::new(KafkaProducer::new(spec).await?))
    }
}
