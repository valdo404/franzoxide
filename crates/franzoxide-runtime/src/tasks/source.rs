//! `WorkerSourceTask` / `ExactlyOnceWorkerSourceTask`: poll, transforms,
//! conversion, produce; source offsets go to the offsets topic in the Kafka
//! Connect format (in the producer transaction with exactly-once support).

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use franzoxide_config::ExactlyOnceSourceSupport;
use franzoxide_connect_data::{ConnectRecord, Value};
use franzoxide_plugin_sdk::RecordMetadata;
use franzoxide_plugin_sdk::host::SourceTaskHandle;
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::message::{Header, OwnedHeaders};
use rdkafka::producer::future_producer::Delivery;
use rdkafka::producer::{DeliveryFuture, FutureProducer, FutureRecord, Producer};
use tokio::sync::watch;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use super::{RawHeaders, StartError, TaskContext, serialize, wait_started};
use crate::kafka::{KafkaLog, client_config};
use crate::store::{OffsetStore, TargetState, offset_key, offset_value};

const MAX_POLL: u32 = 2000;
const IDLE_BACKOFF: Duration = Duration::from_millis(50);
const SEND_TIMEOUT: Duration = Duration::from_secs(60);

/// A serialized record, ready to produce.
struct Outgoing {
    topic: String,
    partition: Option<i32>,
    key: Option<Vec<u8>>,
    value: Option<Vec<u8>>,
    timestamp: Option<i64>,
    headers: RawHeaders,
}

impl Outgoing {
    fn record(&self) -> FutureRecord<'_, [u8], [u8]> {
        let mut headers = OwnedHeaders::new();
        for (k, v) in &self.headers {
            headers = headers.insert(Header {
                key: k,
                value: v.as_deref(),
            });
        }
        let mut r = FutureRecord::to(&self.topic).headers(headers);
        if let Some(p) = self.partition {
            r = r.partition(p);
        }
        if let Some(k) = &self.key {
            r = r.key(k.as_slice());
        }
        if let Some(v) = &self.value {
            r = r.payload(v.as_slice());
        }
        if let Some(t) = self.timestamp {
            r = r.timestamp(t);
        }
        r
    }
}

struct Runner {
    ctx: TaskContext,
    task: Box<dyn SourceTaskHandle>,
    producer: FutureProducer,
    offsets: OffsetStore,
    offsets_topic: String,
    transactional: bool,
    /// Latest offset per source partition, not yet flushed.
    pending: BTreeMap<String, (Value, Value)>,
    last_flush: Instant,
}

pub(crate) async fn run(
    ctx: TaskContext,
    mut state: watch::Receiver<TargetState>,
    cancel: CancellationToken,
) {
    let mut runner = match Runner::start(ctx).await {
        Ok(r) => r,
        Err(failure) => {
            let (ctx, e) = *failure;
            ctx.failed(e);
            return;
        }
    };
    let result = runner.run(&mut state, &cancel).await;
    if let Err(e) = &result {
        runner.ctx.failed(e.clone());
    }
    runner.shutdown(result.is_ok()).await;
}

async fn blocking<T: Send + 'static>(
    f: impl FnOnce() -> Result<T, rdkafka::error::KafkaError> + Send + 'static,
) -> Result<T, String> {
    tokio::task::spawn_blocking(f)
        .await
        .map_err(|e| e.to_string())?
        .map_err(|e| e.to_string())
}

/// Enqueues a record, waiting while the producer queue is full.
async fn enqueue(
    producer: &FutureProducer,
    record: FutureRecord<'_, [u8], [u8]>,
) -> Result<DeliveryFuture, String> {
    let mut record = record;
    loop {
        match producer.send_result(record) {
            Ok(f) => return Ok(f),
            Err((KafkaError::MessageProduction(RDKafkaErrorCode::QueueFull), r)) => {
                record = r;
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            Err((e, _)) => return Err(e.to_string()),
        }
    }
}

async fn delivered(f: DeliveryFuture, what: &str) -> Result<Delivery, String> {
    f.await
        .map_err(|_| format!("{what}: delivery cancelled"))?
        .map_err(|(e, _)| format!("{what}: {e}"))
}

/// Transforms and serializes a record; `None` when filtered out.
async fn prepare(ctx: &TaskContext, record: ConnectRecord) -> Result<Option<Outgoing>, String> {
    let Some(record) = ctx.transforms.apply(record).map_err(|e| e.to_string())? else {
        return Ok(None);
    };
    let c = &ctx.converters;
    let key = serialize(
        c.key.as_ref(),
        &record.topic,
        &record.headers,
        record.key_schema.as_ref(),
        &record.key,
    )
    .await?;
    let value = serialize(
        c.value.as_ref(),
        &record.topic,
        &record.headers,
        record.value_schema.as_ref(),
        &record.value,
    )
    .await?;
    let headers = ctx.headers_to_kafka(&record)?;
    Ok(Some(Outgoing {
        topic: record.topic,
        partition: record.kafka_partition,
        key,
        value,
        timestamp: record.timestamp,
        headers,
    }))
}

type Batch = Vec<(Option<Outgoing>, Option<(Value, Value)>)>;

impl Runner {
    async fn start(ctx: TaskContext) -> Result<Self, StartError> {
        macro_rules! tri {
            ($e:expr, $msg:literal) => {
                match $e {
                    Ok(v) => v,
                    Err(e) => return Err(Box::new((ctx, format!(concat!($msg, ": {}"), e)))),
                }
            };
        }
        let worker = ctx.worker.clone();
        let offsets_topic = worker.offset_storage_topic.clone();
        let log = tri!(
            KafkaLog::open(
                &worker.client_config("producer"),
                &worker.client_config("consumer"),
                &offsets_topic,
            )
            .await,
            "cannot open the offsets topic"
        );
        tracing::debug!(task = %ctx.spec.id, "offsets topic opened");
        let mut offsets = OffsetStore::new(Arc::new(log));
        tri!(offsets.refresh().await, "cannot read source offsets");

        tracing::debug!(task = %ctx.spec.id, "source offsets read");
        let transactional = worker.exactly_once_source_support == ExactlyOnceSourceSupport::Enabled;
        let mut cfg = client_config(&ctx.client("producer"));
        cfg.set("client.id", format!("connector-producer-{}", ctx.spec.id))
            .set("partitioner", "murmur2_random")
            .set("acks", "all")
            .set("enable.idempotence", "true");
        if transactional {
            // KIP-618: one transactional id per task, fencing zombies.
            cfg.set(
                "transactional.id",
                format!(
                    "{}-{}-{}",
                    worker.group_id,
                    ctx.connector(),
                    ctx.spec.id.task
                ),
            );
        }
        let producer: FutureProducer = tri!(cfg.create(), "cannot create producer");
        if transactional {
            let p = producer.clone();
            tri!(
                blocking(move || p.init_transactions(SEND_TIMEOUT)).await,
                "cannot initialize transactions"
            );
        }

        let mut task = tri!(
            ctx.spec.connector.plugin.source_task().await,
            "cannot create task"
        );
        let committed = offsets.offsets(ctx.connector());
        tri!(
            task.start(
                ctx.spec.connector.class(),
                ctx.connector(),
                ctx.spec.id.task as i32,
                &ctx.spec.task_config,
                committed,
            )
            .await,
            "task start failed"
        );
        ctx.running();
        Ok(Runner {
            ctx,
            task,
            producer,
            offsets,
            offsets_topic,
            transactional,
            pending: BTreeMap::new(),
            last_flush: Instant::now(),
        })
    }

    async fn run(
        &mut self,
        state: &mut watch::Receiver<TargetState>,
        cancel: &CancellationToken,
    ) -> Result<(), String> {
        let flush_interval = self.ctx.worker.offset_flush_interval;
        loop {
            if *state.borrow() != TargetState::Started {
                self.flush_offsets().await?;
                self.ctx.paused();
                if !wait_started(state, cancel).await {
                    return Ok(());
                }
                self.ctx.running();
            }
            if cancel.is_cancelled() {
                return Ok(());
            }
            let polled = tokio::select! {
                _ = cancel.cancelled() => return Ok(()),
                r = self.task.poll(MAX_POLL) => r.map_err(|e| e.message)?,
            };
            if polled.is_empty() {
                tokio::select! {
                    _ = cancel.cancelled() => return Ok(()),
                    _ = tokio::time::sleep(IDLE_BACKOFF) => {}
                }
            } else {
                let mut batch = Vec::with_capacity(polled.len());
                for record in polled {
                    let source = record
                        .source_partition
                        .clone()
                        .zip(record.source_offset.clone());
                    match prepare(&self.ctx, record).await {
                        Ok(out) => batch.push((out, source)),
                        Err(e) => {
                            if !self.ctx.tolerate("conversion", &e) {
                                return Err(format!("Tolerance exceeded in error handler: {e}"));
                            }
                            // A skipped record still advances its offset.
                            batch.push((None, source));
                        }
                    }
                }
                if self.transactional {
                    self.send_transaction(batch).await?;
                } else {
                    self.send(batch).await?;
                }
            }
            if !self.transactional && self.last_flush.elapsed() >= flush_interval {
                self.flush_offsets().await?;
            }
        }
    }

    fn track(&mut self, source: Option<(Value, Value)>) {
        if let Some((partition, offset)) = source {
            let key =
                String::from_utf8_lossy(&offset_key(self.ctx.connector(), &partition)).into_owned();
            self.pending.insert(key, (partition, offset));
        }
    }

    /// At-least-once: produce, wait for acks, commit records, track offsets.
    async fn send(&mut self, batch: Batch) -> Result<(), String> {
        let mut deliveries = Vec::with_capacity(batch.len());
        for (out, _) in &batch {
            deliveries.push(match out {
                Some(out) => Some(enqueue(&self.producer, out.record()).await?),
                None => None,
            });
        }
        let mut metadata = Vec::new();
        for ((out, source), delivery) in batch.into_iter().zip(deliveries) {
            if let (Some(out), Some(delivery)) = (out, delivery) {
                let d =
                    delivered(delivery, &format!("failed to send record to {}", out.topic)).await?;
                metadata.push(RecordMetadata {
                    topic: out.topic,
                    partition: d.partition,
                    offset: d.offset,
                    timestamp: out.timestamp,
                });
            }
            self.track(source);
        }
        if !metadata.is_empty() {
            self.task.commit(metadata).await.map_err(|e| e.message)?;
        }
        Ok(())
    }

    /// Exactly-once: one transaction per poll batch, offsets included.
    async fn send_transaction(&mut self, batch: Batch) -> Result<(), String> {
        let p = self.producer.clone();
        blocking(move || p.begin_transaction()).await?;
        let mut records = Vec::new();
        for (out, source) in batch {
            records.extend(out);
            self.track(source);
        }
        let offsets: Vec<_> = std::mem::take(&mut self.pending).into_values().collect();
        let producer = self.producer.clone();
        let connector = self.ctx.connector().to_string();
        let offsets_topic = self.offsets_topic.clone();
        let produce = async {
            let mut deliveries = Vec::with_capacity(records.len());
            for out in &records {
                deliveries.push(enqueue(&producer, out.record()).await?);
            }
            let mut offset_deliveries = Vec::with_capacity(offsets.len());
            for (partition, offset) in &offsets {
                let key = offset_key(&connector, partition);
                let value = offset_value(offset);
                let mut r: FutureRecord<'_, [u8], [u8]> =
                    FutureRecord::to(&offsets_topic).key(&key);
                if let Some(v) = &value {
                    r = r.payload(v);
                }
                offset_deliveries.push(enqueue(&producer, r).await?);
            }
            let mut metadata = Vec::with_capacity(records.len());
            for (out, d) in records.iter().zip(deliveries) {
                let d = delivered(d, &format!("failed to send record to {}", out.topic)).await?;
                metadata.push(RecordMetadata {
                    topic: out.topic.clone(),
                    partition: d.partition,
                    offset: d.offset,
                    timestamp: out.timestamp,
                });
            }
            for d in offset_deliveries {
                delivered(d, "failed to write offsets").await?;
            }
            let p = producer.clone();
            blocking(move || p.commit_transaction(SEND_TIMEOUT)).await?;
            Ok::<_, String>(metadata)
        };
        match produce.await {
            Ok(metadata) => {
                if !metadata.is_empty() {
                    self.task.commit(metadata).await.map_err(|e| e.message)?;
                }
                Ok(())
            }
            Err(e) => {
                let p = self.producer.clone();
                let _ = blocking(move || p.abort_transaction(SEND_TIMEOUT)).await;
                Err(format!("transaction aborted: {e}"))
            }
        }
    }

    async fn flush_offsets(&mut self) -> Result<(), String> {
        self.last_flush = Instant::now();
        if self.pending.is_empty() || self.transactional {
            return Ok(());
        }
        let offsets: Vec<_> = std::mem::take(&mut self.pending).into_values().collect();
        let timeout = self
            .ctx
            .worker
            .offset_flush_timeout
            .max(Duration::from_secs(5));
        tokio::time::timeout(timeout, self.offsets.write(self.ctx.connector(), &offsets))
            .await
            .map_err(|_| "timed out flushing offsets".to_string())?
            .map_err(|e| format!("cannot flush offsets: {e}"))
    }

    async fn shutdown(&mut self, clean: bool) {
        if clean && let Err(e) = self.flush_offsets().await {
            tracing::warn!(task = %self.ctx.spec.id, "final offset flush failed: {e}");
        }
        if let Err(e) = self.task.stop().await {
            tracing::warn!(task = %self.ctx.spec.id, "error stopping task: {}", e.message);
        }
        let p = self.producer.clone();
        let _ = blocking(move || p.flush(Duration::from_secs(10))).await;
    }
}
