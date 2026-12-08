//! The producer of a source task: idempotent, with Java's partitioner, and
//! transactional for exactly-once delivery.

use std::time::Duration;

use async_trait::async_trait;
use franzoxide_backbone::{
    BackboneError, BackboneResult, Delivered, OutgoingRecord, ProducerSpec, StreamProducer,
};
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::message::{Header, OwnedHeaders};
use rdkafka::producer::{DeliveryFuture, FutureProducer, FutureRecord, Producer};

use crate::client_config;

const TRANSACTION_TIMEOUT: Duration = Duration::from_secs(60);

fn err(e: impl std::fmt::Display) -> BackboneError {
    BackboneError::Other(e.to_string())
}

async fn blocking(
    f: impl FnOnce() -> Result<(), KafkaError> + Send + 'static,
) -> BackboneResult<()> {
    tokio::task::spawn_blocking(f)
        .await
        .map_err(err)?
        .map_err(err)
}

fn future_record(r: &OutgoingRecord) -> FutureRecord<'_, [u8], [u8]> {
    let mut headers = OwnedHeaders::new();
    for (k, v) in &r.headers {
        headers = headers.insert(Header {
            key: k,
            value: v.as_deref(),
        });
    }
    let mut out = FutureRecord::to(&r.topic).headers(headers);
    if let Some(p) = r.partition {
        out = out.partition(p);
    }
    if let Some(k) = &r.key {
        out = out.key(k.as_slice());
    }
    if let Some(v) = &r.value {
        out = out.payload(v.as_slice());
    }
    if let Some(t) = r.timestamp {
        out = out.timestamp(t);
    }
    out
}

/// A Kafka producer for a source task.
pub struct KafkaProducer {
    producer: FutureProducer,
}

impl KafkaProducer {
    pub async fn new(spec: &ProducerSpec) -> BackboneResult<Self> {
        let mut cfg = client_config(&spec.settings);
        cfg.set("client.id", &spec.client_id)
            // Java's default partitioner, so keys land where Java puts them.
            .set("partitioner", "murmur2_random")
            .set("acks", "all")
            .set("enable.idempotence", "true");
        if let Some(id) = &spec.transactional_id {
            cfg.set("transactional.id", id);
        }
        let producer: FutureProducer = cfg
            .create()
            .map_err(|e| BackboneError::Other(format!("cannot create producer: {e}")))?;
        if spec.transactional_id.is_some() {
            let p = producer.clone();
            blocking(move || p.init_transactions(TRANSACTION_TIMEOUT))
                .await
                .map_err(|e| {
                    BackboneError::Other(format!("cannot initialize transactions: {e}"))
                })?;
        }
        Ok(KafkaProducer { producer })
    }

    /// Enqueues a record, waiting while the producer queue is full.
    async fn enqueue(&self, record: &OutgoingRecord) -> BackboneResult<DeliveryFuture> {
        loop {
            match self.producer.send_result(future_record(record)) {
                Ok(f) => return Ok(f),
                Err((KafkaError::MessageProduction(RDKafkaErrorCode::QueueFull), _)) => {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                Err((e, _)) => {
                    return Err(BackboneError::Other(format!(
                        "failed to send record to {}: {e}",
                        record.topic
                    )));
                }
            }
        }
    }
}

#[async_trait]
impl StreamProducer for KafkaProducer {
    async fn send(&self, records: &[OutgoingRecord]) -> BackboneResult<Vec<Delivered>> {
        let mut futures = Vec::with_capacity(records.len());
        for r in records {
            futures.push(self.enqueue(r).await?);
        }
        let mut out = Vec::with_capacity(records.len());
        for (r, f) in records.iter().zip(futures) {
            let what = || format!("failed to send record to {}", r.topic);
            let d = f
                .await
                .map_err(|_| BackboneError::Other(format!("{}: delivery cancelled", what())))?
                .map_err(|(e, _)| BackboneError::Other(format!("{}: {e}", what())))?;
            out.push(Delivered {
                partition: d.partition,
                offset: d.offset,
            });
        }
        Ok(out)
    }

    async fn begin_transaction(&self) -> BackboneResult<()> {
        let p = self.producer.clone();
        blocking(move || p.begin_transaction()).await
    }

    async fn commit_transaction(&self) -> BackboneResult<()> {
        let p = self.producer.clone();
        blocking(move || p.commit_transaction(TRANSACTION_TIMEOUT)).await
    }

    async fn abort_transaction(&self) -> BackboneResult<()> {
        let p = self.producer.clone();
        blocking(move || p.abort_transaction(TRANSACTION_TIMEOUT)).await
    }

    async fn flush(&self, timeout: Duration) -> BackboneResult<()> {
        let p = self.producer.clone();
        blocking(move || p.flush(timeout)).await
    }
}
