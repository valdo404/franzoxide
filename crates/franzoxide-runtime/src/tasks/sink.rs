//! `WorkerSinkTask`: the consumer group `connect-<connector>` of the
//! backbone, conversion and transforms, `put`, then `preCommit` and offset
//! commits.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use franzoxide_backbone::{
    ConsumerSpec, OutgoingRecord, ProducerSpec, Rebalance, Record, StreamConsumer, StreamProducer,
    Subscription,
};
use franzoxide_config::Input;
use franzoxide_connect_data::{ConnectRecord, TopicPartition};
use franzoxide_plugin_sdk::SinkContextActions;
use franzoxide_plugin_sdk::host::SinkTaskHandle;
use tokio::sync::watch;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use super::{StartError, TaskContext};
use crate::store::TargetState;

const MAX_BATCH: usize = 500;
const POLL_TIMEOUT: Duration = Duration::from_millis(200);

struct Runner {
    ctx: TaskContext,
    task: Box<dyn SinkTaskHandle>,
    consumer: Box<dyn StreamConsumer>,
    dlq: Option<Arc<dyn StreamProducer>>,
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
        let subscription = match &ctx.config.input {
            Some(Input::Pattern(re)) => Subscription::Pattern(re.clone()),
            Some(Input::Topics(topics)) => Subscription::Topics(topics.clone()),
            None => {
                return Err(Box::new((ctx, "a sink connector needs topics".to_owned())));
            }
        };
        let spec = ConsumerSpec {
            group: format!("connect-{}", ctx.connector()),
            client_id: format!("connector-consumer-{}", ctx.spec.id),
            settings: ctx.client("consumer"),
            subscription,
        };
        let consumer = match ctx.backbone.consumer(&spec).await {
            Ok(c) => c,
            Err(e) => return Err(Box::new((ctx, format!("cannot create consumer: {e}")))),
        };
        let dlq = match &ctx.config.errors.dead_letter {
            Some(_) => {
                let spec = ProducerSpec {
                    client_id: format!("connector-dlq-producer-{}", ctx.spec.id),
                    settings: ctx.client("producer"),
                    transactional_id: None,
                };
                match ctx.backbone.producer(&spec).await {
                    Ok(p) => Some(p),
                    Err(e) => {
                        return Err(Box::new((ctx, format!("cannot create DLQ producer: {e}"))));
                    }
                }
            }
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

    fn pause_all(&mut self, pause: bool) {
        let r = if pause {
            let all: Vec<_> = self.assignment.iter().cloned().collect();
            self.consumer.pause(&all)
        } else {
            // Partitions paused by the task stay paused.
            let active: Vec<_> = self
                .assignment
                .difference(&self.task_paused)
                .cloned()
                .collect();
            self.consumer.resume(&active)
        };
        if let Err(e) = r {
            tracing::warn!("cannot pause/resume partitions: {e}");
        }
    }

    async fn rebalanced(&mut self, events: Vec<Rebalance>) -> Result<(), String> {
        for ev in events {
            match ev {
                Rebalance::Assigned(list) => {
                    self.assignment.extend(list.iter().cloned());
                    let actions = self.task.open(&list).await.map_err(|e| e.message)?;
                    if self.paused {
                        self.pause_all(true);
                    }
                    self.apply(actions)?;
                }
                Rebalance::Revoked(list) => {
                    let actions = self.task.close(&list).await.map_err(|e| e.message)?;
                    for tp in &list {
                        self.assignment.remove(tp);
                        self.task_paused.remove(tp);
                        self.current.remove(tp);
                    }
                    self.apply(actions)?;
                }
            }
        }
        Ok(())
    }

    fn apply(&mut self, actions: SinkContextActions) -> Result<(), String> {
        for (tp, offset) in &actions.seek {
            self.consumer.seek(tp, *offset).map_err(|e| e.to_string())?;
            self.current.insert(tp.clone(), *offset);
        }
        if !actions.pause.is_empty() {
            self.task_paused.extend(actions.pause.iter().cloned());
            let _ = self.consumer.pause(&actions.pause);
        }
        if !actions.resume.is_empty() {
            for tp in &actions.resume {
                self.task_paused.remove(tp);
            }
            if !self.paused {
                let _ = self.consumer.resume(&actions.resume);
            }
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

            let polled = tokio::select! {
                _ = cancel.cancelled() => return Ok(()),
                _ = state.changed() => continue,
                p = self.consumer.poll(MAX_BATCH, POLL_TIMEOUT) => p,
            };
            let polled = match polled {
                Ok(p) => p,
                Err(e) => {
                    tracing::warn!(task = %self.ctx.spec.id, "consumer error: {e}");
                    continue;
                }
            };
            self.rebalanced(polled.rebalances).await?;

            if !polled.records.is_empty() {
                let mut records = Vec::with_capacity(polled.records.len());
                for m in &polled.records {
                    if !self.assignment.contains(&m.topic_partition()) {
                        continue; // revoked meanwhile
                    }
                    match convert(&self.ctx, m).await {
                        Ok(Some(r)) => records.push(r),
                        Ok(None) => {}
                        Err(e) => {
                            if !self.ctx.tolerate("conversion", &e) {
                                return Err(format!("Tolerance exceeded in error handler: {e}"));
                            }
                            dead_letter(&self.ctx, self.dlq.as_deref(), m, &e).await;
                        }
                    }
                }
                self.deliver(records, cancel).await?;
                for m in &polled.records {
                    let tp = m.topic_partition();
                    if self.assignment.contains(&tp) {
                        self.current.insert(tp, m.offset + 1);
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
        self.consumer
            .commit(&committable, closing)
            .await
            .map_err(|e| e.to_string())
    }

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
        self.consumer.close().await;
    }
}

async fn convert(ctx: &TaskContext, m: &Record) -> Result<Option<ConnectRecord>, String> {
    let headers = ctx.headers_from_raw(&m.topic, &m.headers)?;
    let key = ctx
        .converters
        .key
        .to_connect_data(&m.topic, &headers, m.key.as_deref())
        .await
        .map_err(|e| e.to_string())?;
    let value = ctx
        .converters
        .value
        .to_connect_data(&m.topic, &headers, m.value.as_deref())
        .await
        .map_err(|e| e.to_string())?;
    let record = ConnectRecord {
        topic: m.topic.clone(),
        partition: Some(m.partition),
        key_schema: key.schema,
        key: key.value,
        value_schema: value.schema,
        value: value.value,
        timestamp: m.timestamp,
        headers,
        offset: m.offset,
        timestamp_type: m.timestamp_type,
        source_partition: None,
        source_offset: None,
    };
    ctx.transforms.apply(record).map_err(|e| e.to_string())
}

/// Sends the original record to the dead letter queue, if configured.
async fn dead_letter(ctx: &TaskContext, dlq: Option<&dyn StreamProducer>, m: &Record, error: &str) {
    let (Some(producer), Some(queue)) = (dlq, &ctx.config.errors.dead_letter) else {
        return;
    };
    let topic = &queue.topic;
    let mut headers = m.headers.clone();
    if queue.context_headers {
        let ctx_headers = [
            ("__connect.errors.topic", m.topic.clone()),
            ("__connect.errors.partition", m.partition.to_string()),
            ("__connect.errors.offset", m.offset.to_string()),
            (
                "__connect.errors.connector.name",
                ctx.connector().to_string(),
            ),
            ("__connect.errors.task.id", ctx.spec.id.task.to_string()),
            ("__connect.errors.stage", "VALUE_CONVERTER".to_string()),
            ("__connect.errors.exception.message", error.to_string()),
        ];
        headers.extend(
            ctx_headers
                .into_iter()
                .map(|(k, v)| (k.to_owned(), Some(v.into_bytes()))),
        );
    }
    let record = OutgoingRecord {
        topic: topic.clone(),
        partition: None,
        key: m.key.clone(),
        value: m.value.clone(),
        timestamp: None,
        headers,
    };
    if let Err(e) = producer.send(std::slice::from_ref(&record)).await {
        tracing::error!("cannot write to dead letter queue {topic}: {e}");
    }
}
