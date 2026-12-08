//! `WorkerSourceTask` / `ExactlyOnceWorkerSourceTask`: poll, transforms,
//! conversion, produce through the backbone; source offsets go to the
//! offsets log in the Kafka Connect format (in the producer transaction
//! with exactly-once support, which needs the state on the backbone).

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use franzoxide_backbone::{LogSpec, OutgoingRecord, ProducerSpec, StreamProducer};
use franzoxide_config::ExactlyOnceSourceSupport;
use franzoxide_connect_data::{ConnectRecord, Value};
use franzoxide_plugin_sdk::RecordMetadata;
use franzoxide_plugin_sdk::host::SourceTaskHandle;
use tokio::sync::watch;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use super::{StartError, TaskContext, serialize, wait_started};
use crate::store::{OffsetStore, TargetState, offset_key, offset_value};

const MAX_POLL: u32 = 2000;
const IDLE_BACKOFF: Duration = Duration::from_millis(50);

struct Runner {
    ctx: TaskContext,
    task: Box<dyn SourceTaskHandle>,
    producer: Arc<dyn StreamProducer>,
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

/// Transforms and serializes a record; `None` when filtered out.
async fn prepare(
    ctx: &TaskContext,
    record: ConnectRecord,
) -> Result<Option<OutgoingRecord>, String> {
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
    let headers = ctx.headers_to_raw(&record)?;
    Ok(Some(OutgoingRecord {
        topic: record.topic,
        partition: record.partition,
        key,
        value,
        timestamp: record.timestamp,
        headers,
    }))
}

type Batch = Vec<(Option<OutgoingRecord>, Option<(Value, Value)>)>;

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
        let offsets_topic = worker.storage.offsets.name.clone();
        let log = tri!(
            ctx.state
                .open_log(&LogSpec {
                    topic: offsets_topic.clone(),
                    partitions: worker.storage.offsets.partitions,
                    replication: worker.storage.offsets.replication,
                })
                .await,
            "cannot open the offsets log"
        );
        tracing::debug!(task = %ctx.spec.id, "offsets log opened");
        let mut offsets = OffsetStore::new(log);
        tri!(offsets.refresh().await, "cannot read source offsets");

        tracing::debug!(task = %ctx.spec.id, "source offsets read");
        let transactional = worker.exactly_once_source == ExactlyOnceSourceSupport::Enabled;
        let spec = ProducerSpec {
            client_id: format!("connector-producer-{}", ctx.spec.id),
            settings: ctx.client("producer"),
            // KIP-618: one transactional id per task, fencing zombies.
            transactional_id: transactional.then(|| {
                format!(
                    "{}-{}-{}",
                    worker.group.id,
                    ctx.connector(),
                    ctx.spec.id.task
                )
            }),
        };
        let producer = tri!(ctx.backbone.producer(&spec).await, "cannot create producer");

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
        let records: Vec<OutgoingRecord> = batch.iter().filter_map(|(o, _)| o.clone()).collect();
        let deliveries = self
            .producer
            .send(&records)
            .await
            .map_err(|e| e.to_string())?;
        let metadata = metadata(&records, &deliveries);
        for (_, source) in batch {
            self.track(source);
        }
        if !metadata.is_empty() {
            self.task.commit(metadata).await.map_err(|e| e.message)?;
        }
        Ok(())
    }

    /// Exactly-once: one transaction per poll batch, offsets included.
    async fn send_transaction(&mut self, batch: Batch) -> Result<(), String> {
        let mut records = Vec::new();
        for (out, source) in batch {
            records.extend(out);
            self.track(source);
        }
        let connector = self.ctx.connector().to_string();
        let offsets = std::mem::take(&mut self.pending)
            .into_values()
            .map(|(partition, offset)| OutgoingRecord {
                topic: self.offsets_topic.clone(),
                key: Some(offset_key(&connector, &partition)),
                value: offset_value(&offset),
                ..Default::default()
            });
        let count = records.len();
        records.extend(offsets);
        self.producer
            .begin_transaction()
            .await
            .map_err(|e| e.to_string())?;
        let produced = async {
            let deliveries = self.producer.send(&records).await?;
            self.producer.commit_transaction().await?;
            Ok::<_, franzoxide_backbone::BackboneError>(deliveries)
        };
        match produced.await {
            Ok(deliveries) => {
                let metadata = metadata(&records[..count], &deliveries[..count]);
                if !metadata.is_empty() {
                    self.task.commit(metadata).await.map_err(|e| e.message)?;
                }
                Ok(())
            }
            Err(e) => {
                let _ = self.producer.abort_transaction().await;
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
        let _ = self.producer.flush(Duration::from_secs(10)).await;
    }
}

/// What the task learns of its written records (`commitRecord`).
fn metadata(
    records: &[OutgoingRecord],
    deliveries: &[franzoxide_backbone::Delivered],
) -> Vec<RecordMetadata> {
    records
        .iter()
        .zip(deliveries)
        .map(|(r, d)| RecordMetadata {
            topic: r.topic.clone(),
            partition: d.partition,
            offset: d.offset,
            timestamp: r.timestamp,
        })
        .collect()
}
