//! `WorkerSinkTask`: consumer group `connect-<connector>`, conversion and
//! transforms, `put`, then `preCommit` and offset commits.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use franzoxide_connect_data::{ConnectRecord, TimestampType, TopicPartition};
use franzoxide_plugin_sdk::SinkContextActions;
use franzoxide_plugin_sdk::host::SinkTaskHandle;
use rdkafka::consumer::{
    BaseConsumer, CommitMode, Consumer, ConsumerContext, Rebalance, StreamConsumer,
};
use rdkafka::message::{BorrowedMessage, Headers as _};
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::{ClientContext, Message, Offset, Timestamp, TopicPartitionList};
use tokio::sync::{mpsc, watch};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use super::{StartError, TaskContext};
use crate::kafka::client_config;
use crate::store::TargetState;

const MAX_BATCH: usize = 500;
const POLL_TIMEOUT: Duration = Duration::from_millis(200);

enum RebalanceEvent {
    Assigned(Vec<TopicPartition>),
    Revoked(Vec<TopicPartition>),
}

/// Forwards rebalances to the runner; commits what is committable before
/// partitions are revoked.
struct SinkConsumerContext {
    events: mpsc::UnboundedSender<RebalanceEvent>,
    committable: Arc<Mutex<BTreeMap<TopicPartition, i64>>>,
}

fn tps(list: &TopicPartitionList) -> Vec<TopicPartition> {
    list.elements()
        .iter()
        .map(|e| TopicPartition::new(e.topic(), e.partition()))
        .collect()
}

fn tpl(offsets: &BTreeMap<TopicPartition, i64>) -> TopicPartitionList {
    let mut l = TopicPartitionList::new();
    for (tp, o) in offsets {
        let _ = l.add_partition_offset(&tp.topic, tp.partition, Offset::Offset(*o));
    }
    l
}

impl ClientContext for SinkConsumerContext {}

impl ConsumerContext for SinkConsumerContext {
    fn pre_rebalance(&self, consumer: &BaseConsumer<Self>, rebalance: &Rebalance<'_>) {
        if let Rebalance::Revoke(list) = rebalance {
            let revoked = tps(list);
            let offsets: BTreeMap<_, _> = self
                .committable
                .lock()
                .unwrap()
                .iter()
                .filter(|(tp, _)| revoked.contains(tp))
                .map(|(tp, o)| (tp.clone(), *o))
                .collect();
            if !offsets.is_empty()
                && let Err(e) = consumer.commit(&tpl(&offsets), CommitMode::Sync)
            {
                tracing::warn!("commit before revocation failed: {e}");
            }
            let _ = self.events.send(RebalanceEvent::Revoked(revoked));
        }
    }

    fn post_rebalance(&self, _consumer: &BaseConsumer<Self>, rebalance: &Rebalance<'_>) {
        if let Rebalance::Assign(list) = rebalance {
            let _ = self.events.send(RebalanceEvent::Assigned(tps(list)));
        }
    }
}

struct Runner {
    ctx: TaskContext,
    task: Box<dyn SinkTaskHandle>,
    consumer: StreamConsumer<SinkConsumerContext>,
    events: mpsc::UnboundedReceiver<RebalanceEvent>,
    committable: Arc<Mutex<BTreeMap<TopicPartition, i64>>>,
    dlq: Option<FutureProducer>,
    assignment: BTreeSet<TopicPartition>,
    /// Partitions paused by the task itself.
    task_paused: BTreeSet<TopicPartition>,
    /// Next offset to commit, per partition (consumed and delivered).
    current: BTreeMap<TopicPartition, i64>,
    paused: bool,
    commit_requested: bool,
    last_commit: Instant,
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

impl Runner {
    async fn start(ctx: TaskContext) -> Result<Self, StartError> {
        let group = format!("connect-{}", ctx.connector());
        let mut cfg = client_config(&ctx.client("consumer"));
        cfg.set("group.id", &group)
            .set("enable.auto.commit", "false")
            .set("enable.auto.offset.store", "false")
            .set("client.id", format!("connector-consumer-{}", ctx.spec.id));
        if cfg.get("auto.offset.reset").is_none() {
            cfg.set("auto.offset.reset", "earliest");
        }
        let (tx, events) = mpsc::unbounded_channel();
        let committable = Arc::new(Mutex::new(BTreeMap::new()));
        let consumer: StreamConsumer<SinkConsumerContext> =
            match cfg.create_with_context(SinkConsumerContext {
                events: tx,
                committable: committable.clone(),
            }) {
                Ok(c) => c,
                Err(e) => return Err(Box::new((ctx, format!("cannot create consumer: {e}")))),
            };
        let subscribed = match (&ctx.config.topics_regex, ctx.config.topics.as_slice()) {
            // librdkafka treats topics starting with `^` as regexes.
            (Some(re), _) => consumer.subscribe(&[&format!("^{}", re.trim_start_matches('^'))]),
            (None, topics) => {
                consumer.subscribe(&topics.iter().map(String::as_str).collect::<Vec<_>>())
            }
        };
        if let Err(e) = subscribed {
            return Err(Box::new((ctx, format!("cannot subscribe: {e}"))));
        }
        let dlq = match &ctx.config.dlq_topic {
            Some(_) => match client_config(&ctx.client("producer")).create::<FutureProducer>() {
                Ok(p) => Some(p),
                Err(e) => return Err(Box::new((ctx, format!("cannot create DLQ producer: {e}")))),
            },
            None => None,
        };

        let mut task = match ctx.spec.connector.plugin.sink_task().await {
            Ok(t) => t,
            Err(e) => return Err(Box::new((ctx, e.message))),
        };
        let actions = match task
            .start(
                ctx.spec.connector.class(),
                ctx.connector(),
                ctx.spec.id.task as i32,
                &ctx.spec.task_config,
            )
            .await
        {
            Ok(a) => a,
            Err(e) => return Err(Box::new((ctx, e.message))),
        };
        ctx.running();
        let mut runner = Runner {
            ctx,
            task,
            consumer,
            events,
            committable,
            dlq,
            assignment: BTreeSet::new(),
            task_paused: BTreeSet::new(),
            current: BTreeMap::new(),
            paused: false,
            commit_requested: false,
            last_commit: Instant::now(),
        };
        if let Err(e) = runner.apply(actions) {
            return Err(Box::new((runner.ctx, e)));
        }
        Ok(runner)
    }

    fn pause_all(&self, pause: bool) {
        let list: BTreeMap<_, _> = self.assignment.iter().map(|tp| (tp.clone(), 0)).collect();
        let list = tpl(&list);
        let r = if pause {
            self.consumer.pause(&list)
        } else {
            // Partitions paused by the task stay paused.
            let mut l = TopicPartitionList::new();
            for tp in self.assignment.difference(&self.task_paused) {
                let _ = l.add_partition(&tp.topic, tp.partition);
            }
            self.consumer.resume(&l)
        };
        if let Err(e) = r {
            tracing::warn!("cannot pause/resume partitions: {e}");
        }
    }

    async fn handle_events(&mut self) -> Result<(), String> {
        while let Ok(ev) = self.events.try_recv() {
            match ev {
                RebalanceEvent::Assigned(list) => {
                    self.assignment.extend(list.iter().cloned());
                    let actions = self.task.open(&list).await.map_err(|e| e.message)?;
                    if self.paused {
                        self.pause_all(true);
                    }
                    self.apply(actions)?;
                }
                RebalanceEvent::Revoked(list) => {
                    let actions = self.task.close(&list).await.map_err(|e| e.message)?;
                    for tp in &list {
                        self.assignment.remove(tp);
                        self.task_paused.remove(tp);
                        self.current.remove(tp);
                        self.committable.lock().unwrap().remove(tp);
                    }
                    self.apply(actions)?;
                }
            }
        }
        Ok(())
    }

    fn apply(&mut self, actions: SinkContextActions) -> Result<(), String> {
        for (tp, offset) in &actions.seek {
            self.consumer
                .seek(
                    &tp.topic,
                    tp.partition,
                    Offset::Offset(*offset),
                    Duration::from_secs(10),
                )
                .map_err(|e| format!("seek {tp} to {offset} failed: {e}"))?;
            self.current.insert(tp.clone(), *offset);
        }
        if !actions.pause.is_empty() {
            let mut l = TopicPartitionList::new();
            for tp in &actions.pause {
                let _ = l.add_partition(&tp.topic, tp.partition);
                self.task_paused.insert(tp.clone());
            }
            let _ = self.consumer.pause(&l);
        }
        if !actions.resume.is_empty() {
            let mut l = TopicPartitionList::new();
            for tp in &actions.resume {
                self.task_paused.remove(tp);
                if !self.paused {
                    let _ = l.add_partition(&tp.topic, tp.partition);
                }
            }
            let _ = self.consumer.resume(&l);
        }
        self.commit_requested |= actions.request_commit;
        Ok(())
    }

    async fn run(
        &mut self,
        state: &mut watch::Receiver<TargetState>,
        cancel: &CancellationToken,
    ) -> Result<(), String> {
        let flush_interval = self.ctx.worker.offset_flush_interval;
        loop {
            if cancel.is_cancelled() {
                return Ok(());
            }
            let target = *state.borrow_and_update();
            let want_paused = target != TargetState::Started;
            if want_paused != self.paused {
                self.paused = want_paused;
                self.pause_all(want_paused);
                if want_paused {
                    self.ctx.paused();
                } else {
                    self.ctx.running();
                }
            }

            // Collect a batch; recv() also drives rebalances and heartbeats.
            let mut batch: Vec<BorrowedMessage<'_>> = Vec::new();
            let first = tokio::select! {
                _ = cancel.cancelled() => return Ok(()),
                _ = state.changed() => continue,
                m = tokio::time::timeout(POLL_TIMEOUT, self.consumer.recv()) => m,
            };
            match first {
                Ok(Ok(m)) => batch.push(m),
                Ok(Err(e)) => tracing::warn!(task = %self.ctx.spec.id, "consumer error: {e}"),
                Err(_) => {}
            }
            while !batch.is_empty() && batch.len() < MAX_BATCH {
                match tokio::time::timeout(Duration::from_millis(1), self.consumer.recv()).await {
                    Ok(Ok(m)) => batch.push(m),
                    _ => break,
                }
            }
            let owned: Vec<_> = batch.iter().map(|m| m.detach()).collect();
            drop(batch);
            self.handle_events().await?;

            if !owned.is_empty() {
                let mut records = Vec::with_capacity(owned.len());
                for m in &owned {
                    let tp = TopicPartition::new(m.topic(), m.partition());
                    if !self.assignment.contains(&tp) {
                        continue; // revoked meanwhile
                    }
                    match convert(&self.ctx, m).await {
                        Ok(Some(r)) => records.push(r),
                        Ok(None) => {}
                        Err(e) => {
                            if !self.ctx.tolerate("conversion", &e) {
                                return Err(format!("Tolerance exceeded in error handler: {e}"));
                            }
                            dead_letter(&self.ctx, self.dlq.as_ref(), m, &e).await;
                        }
                    }
                }
                self.deliver(records, cancel).await?;
                for m in &owned {
                    let tp = TopicPartition::new(m.topic(), m.partition());
                    if self.assignment.contains(&tp) {
                        self.current.insert(tp, m.offset() + 1);
                    }
                }
            }

            if self.commit_requested || self.last_commit.elapsed() >= flush_interval {
                self.commit(false).await?;
            }
        }
    }

    /// `put` with retries for retriable errors (`RetriableException`).
    async fn deliver(
        &mut self,
        records: Vec<ConnectRecord>,
        cancel: &CancellationToken,
    ) -> Result<(), String> {
        if records.is_empty() {
            return Ok(());
        }
        loop {
            match self.task.put(records.clone()).await {
                Ok(actions) => return self.apply(actions),
                Err(e) if e.retriable => {
                    let wait =
                        Duration::from_millis(e.retry_after_ms.unwrap_or(1000).max(0) as u64);
                    tracing::info!(task = %self.ctx.spec.id, "retriable put error, retrying in {wait:?}: {}", e.message);
                    tokio::select! {
                        _ = cancel.cancelled() => return Ok(()),
                        _ = tokio::time::sleep(wait) => {}
                    }
                }
                Err(e) => return Err(e.message),
            }
        }
    }

    async fn commit(&mut self, closing: bool) -> Result<(), String> {
        self.commit_requested = false;
        self.last_commit = Instant::now();
        if self.current.is_empty() {
            return Ok(());
        }
        let (committable, actions) = self
            .task
            .pre_commit(self.current.clone())
            .await
            .map_err(|e| e.message)?;
        if !closing {
            self.apply(actions)?;
        }
        let committable: BTreeMap<_, _> = committable
            .into_iter()
            .filter(|(tp, _)| self.assignment.contains(tp))
            .collect();
        if committable.is_empty() {
            return Ok(());
        }
        self.committable.lock().unwrap().extend(committable.clone());
        let mode = if closing {
            CommitMode::Sync
        } else {
            CommitMode::Async
        };
        self.consumer
            .commit(&tpl(&committable), mode)
            .map_err(|e| format!("offset commit failed: {e}"))
    }
}

async fn convert(
    ctx: &TaskContext,
    m: &rdkafka::message::OwnedMessage,
) -> Result<Option<ConnectRecord>, String> {
    let raw_headers: Vec<(String, Option<Vec<u8>>)> = m
        .headers()
        .map(|h| {
            h.iter()
                .map(|h| (h.key.to_string(), h.value.map(<[u8]>::to_vec)))
                .collect()
        })
        .unwrap_or_default();
    let headers = ctx.headers_from_kafka(m.topic(), &raw_headers)?;
    let key = ctx
        .converters
        .key
        .to_connect_data(m.topic(), &headers, m.key())
        .await
        .map_err(|e| e.to_string())?;
    let value = ctx
        .converters
        .value
        .to_connect_data(m.topic(), &headers, m.payload())
        .await
        .map_err(|e| e.to_string())?;
    let (timestamp, timestamp_type) = match m.timestamp() {
        Timestamp::CreateTime(t) => (Some(t), TimestampType::CreateTime),
        Timestamp::LogAppendTime(t) => (Some(t), TimestampType::LogAppendTime),
        Timestamp::NotAvailable => (None, TimestampType::NoTimestampType),
    };
    let record = ConnectRecord {
        topic: m.topic().to_string(),
        kafka_partition: Some(m.partition()),
        key_schema: key.schema,
        key: key.value,
        value_schema: value.schema,
        value: value.value,
        timestamp,
        headers,
        kafka_offset: m.offset(),
        timestamp_type,
        source_partition: None,
        source_offset: None,
    };
    ctx.transforms.apply(record).map_err(|e| e.to_string())
}

/// Sends the original record to the dead letter queue, if configured.
async fn dead_letter(
    ctx: &TaskContext,
    dlq: Option<&FutureProducer>,
    m: &rdkafka::message::OwnedMessage,
    error: &str,
) {
    let (Some(producer), Some(topic)) = (dlq, &ctx.config.dlq_topic) else {
        return;
    };
    let mut headers = rdkafka::message::OwnedHeaders::new();
    if let Some(h) = m.headers() {
        for h in h.iter() {
            headers = headers.insert(rdkafka::message::Header {
                key: h.key,
                value: h.value,
            });
        }
    }
    if ctx.config.dlq_context_headers_enable {
        let ctx_headers = [
            ("__connect.errors.topic", m.topic().to_string()),
            ("__connect.errors.partition", m.partition().to_string()),
            ("__connect.errors.offset", m.offset().to_string()),
            (
                "__connect.errors.connector.name",
                ctx.connector().to_string(),
            ),
            ("__connect.errors.task.id", ctx.spec.id.task.to_string()),
            ("__connect.errors.stage", "VALUE_CONVERTER".to_string()),
            ("__connect.errors.exception.message", error.to_string()),
        ];
        for (k, v) in &ctx_headers {
            headers = headers.insert(rdkafka::message::Header {
                key: k,
                value: Some(v.as_bytes()),
            });
        }
    }
    let mut record: FutureRecord<'_, [u8], [u8]> = FutureRecord::to(topic).headers(headers);
    if let Some(k) = m.key() {
        record = record.key(k);
    }
    if let Some(v) = m.payload() {
        record = record.payload(v);
    }
    if let Err((e, _)) = producer.send(record, Duration::from_secs(30)).await {
        tracing::error!("cannot write to dead letter queue {topic}: {e}");
    }
}

impl Runner {
    async fn shutdown(&mut self, clean: bool) {
        if clean && let Err(e) = self.commit(true).await {
            tracing::warn!(task = %self.ctx.spec.id, "final commit failed: {e}");
        }
        let assigned: Vec<_> = self.assignment.iter().cloned().collect();
        if !assigned.is_empty() {
            let _ = self.task.close(&assigned).await;
        }
        if let Err(e) = self.task.stop().await {
            tracing::warn!(task = %self.ctx.spec.id, "error stopping task: {}", e.message);
        }
        self.consumer.unsubscribe();
    }
}
