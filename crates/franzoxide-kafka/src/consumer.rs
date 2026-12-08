//! The consumer of a sink task: a librdkafka consumer in the group
//! `connect-<connector>`, with manual offset commits.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use franzoxide_backbone::{
    BackboneError, BackboneResult, ConsumerSpec, Polled, Rebalance, Record, StreamConsumer,
    Subscription,
};
use franzoxide_connect_data::{TimestampType, TopicPartition};
use rdkafka::consumer::{
    BaseConsumer, CommitMode, Consumer, ConsumerContext, Rebalance as KafkaRebalance,
    StreamConsumer as RdStreamConsumer,
};
use rdkafka::message::{Headers as _, OwnedMessage};
use rdkafka::{ClientContext, Message, Offset, Timestamp, TopicPartitionList};
use tokio::sync::mpsc;

use crate::client_config;

fn err(e: impl std::fmt::Display) -> BackboneError {
    BackboneError::Other(format!("Kafka consumer: {e}"))
}

fn tps(list: &TopicPartitionList) -> Vec<TopicPartition> {
    list.elements()
        .iter()
        .map(|e| TopicPartition::new(e.topic(), e.partition()))
        .collect()
}

fn tpl(partitions: &[TopicPartition]) -> TopicPartitionList {
    let mut l = TopicPartitionList::new();
    for tp in partitions {
        let _ = l.add_partition(&tp.topic, tp.partition);
    }
    l
}

fn tpl_offsets(offsets: &BTreeMap<TopicPartition, i64>) -> TopicPartitionList {
    let mut l = TopicPartitionList::new();
    for (tp, o) in offsets {
        let _ = l.add_partition_offset(&tp.topic, tp.partition, Offset::Offset(*o));
    }
    l
}

/// Forwards rebalances; commits the last committed offsets of revoked
/// partitions before they go.
struct Context {
    events: mpsc::UnboundedSender<Rebalance>,
    committed: Arc<Mutex<BTreeMap<TopicPartition, i64>>>,
}

impl ClientContext for Context {}

impl ConsumerContext for Context {
    fn pre_rebalance(&self, consumer: &BaseConsumer<Self>, rebalance: &KafkaRebalance<'_>) {
        if let KafkaRebalance::Revoke(list) = rebalance {
            let revoked = tps(list);
            let offsets: BTreeMap<_, _> = {
                let mut committed = self.committed.lock().unwrap();
                revoked
                    .iter()
                    .filter_map(|tp| committed.remove(tp).map(|o| (tp.clone(), o)))
                    .collect()
            };
            if !offsets.is_empty()
                && let Err(e) = consumer.commit(&tpl_offsets(&offsets), CommitMode::Sync)
            {
                tracing::warn!("commit before revocation failed: {e}");
            }
            let _ = self.events.send(Rebalance::Revoked(revoked));
        }
    }

    fn post_rebalance(&self, _consumer: &BaseConsumer<Self>, rebalance: &KafkaRebalance<'_>) {
        if let KafkaRebalance::Assign(list) = rebalance {
            let _ = self.events.send(Rebalance::Assigned(tps(list)));
        }
    }
}

/// A Kafka consumer for a sink task.
pub struct KafkaConsumer {
    consumer: RdStreamConsumer<Context>,
    events: mpsc::UnboundedReceiver<Rebalance>,
    committed: Arc<Mutex<BTreeMap<TopicPartition, i64>>>,
}

impl KafkaConsumer {
    pub fn new(spec: &ConsumerSpec) -> BackboneResult<Self> {
        let mut cfg = client_config(&spec.settings);
        cfg.set("group.id", &spec.group)
            .set("enable.auto.commit", "false")
            .set("enable.auto.offset.store", "false")
            .set("client.id", &spec.client_id);
        if cfg.get("auto.offset.reset").is_none() {
            cfg.set("auto.offset.reset", "earliest");
        }
        let (tx, events) = mpsc::unbounded_channel();
        let committed = Arc::new(Mutex::new(BTreeMap::new()));
        let consumer: RdStreamConsumer<Context> = cfg
            .create_with_context(Context {
                events: tx,
                committed: committed.clone(),
            })
            .map_err(err)?;
        match &spec.subscription {
            // librdkafka treats topics starting with `^` as regexes.
            Subscription::Pattern(re) => {
                consumer.subscribe(&[&format!("^{}", re.trim_start_matches('^'))])
            }
            Subscription::Topics(topics) => {
                consumer.subscribe(&topics.iter().map(String::as_str).collect::<Vec<_>>())
            }
        }
        .map_err(|e| BackboneError::Other(format!("cannot subscribe: {e}")))?;
        Ok(KafkaConsumer {
            consumer,
            events,
            committed,
        })
    }
}

fn record(m: &OwnedMessage) -> Record {
    let (timestamp, timestamp_type) = match m.timestamp() {
        Timestamp::CreateTime(t) => (Some(t), TimestampType::CreateTime),
        Timestamp::LogAppendTime(t) => (Some(t), TimestampType::LogAppendTime),
        Timestamp::NotAvailable => (None, TimestampType::NoTimestampType),
    };
    Record {
        topic: m.topic().to_owned(),
        partition: m.partition(),
        offset: m.offset(),
        timestamp,
        timestamp_type,
        key: m.key().map(<[u8]>::to_vec),
        value: m.payload().map(<[u8]>::to_vec),
        headers: m
            .headers()
            .map(|h| {
                h.iter()
                    .map(|h| (h.key.to_owned(), h.value.map(<[u8]>::to_vec)))
                    .collect()
            })
            .unwrap_or_default(),
    }
}

#[async_trait]
impl StreamConsumer for KafkaConsumer {
    async fn poll(&mut self, max: usize, timeout: Duration) -> BackboneResult<Polled> {
        // recv() also drives rebalances and heartbeats.
        let mut records = Vec::new();
        match tokio::time::timeout(timeout, self.consumer.recv()).await {
            Ok(Ok(m)) => records.push(record(&m.detach())),
            Ok(Err(e)) => tracing::warn!("consumer error: {e}"),
            Err(_) => {}
        }
        while !records.is_empty() && records.len() < max {
            match tokio::time::timeout(Duration::from_millis(1), self.consumer.recv()).await {
                Ok(Ok(m)) => records.push(record(&m.detach())),
                _ => break,
            }
        }
        let mut rebalances = Vec::new();
        while let Ok(ev) = self.events.try_recv() {
            rebalances.push(ev);
        }
        Ok(Polled {
            rebalances,
            records,
        })
    }

    fn pause(&mut self, partitions: &[TopicPartition]) -> BackboneResult<()> {
        if partitions.is_empty() {
            return Ok(());
        }
        self.consumer.pause(&tpl(partitions)).map_err(err)
    }

    fn resume(&mut self, partitions: &[TopicPartition]) -> BackboneResult<()> {
        if partitions.is_empty() {
            return Ok(());
        }
        self.consumer.resume(&tpl(partitions)).map_err(err)
    }

    fn seek(&mut self, tp: &TopicPartition, offset: i64) -> BackboneResult<()> {
        self.consumer
            .seek(
                &tp.topic,
                tp.partition,
                Offset::Offset(offset),
                Duration::from_secs(10),
            )
            .map_err(|e| BackboneError::Other(format!("seek {tp} to {offset} failed: {e}")))
    }

    async fn commit(
        &mut self,
        offsets: &BTreeMap<TopicPartition, i64>,
        sync: bool,
    ) -> BackboneResult<()> {
        if offsets.is_empty() {
            return Ok(());
        }
        self.committed
            .lock()
            .unwrap()
            .extend(offsets.iter().map(|(tp, o)| (tp.clone(), *o)));
        let mode = if sync {
            CommitMode::Sync
        } else {
            CommitMode::Async
        };
        self.consumer
            .commit(&tpl_offsets(offsets), mode)
            .map_err(|e| BackboneError::Other(format!("offset commit failed: {e}")))
    }

    async fn close(&mut self) {
        self.consumer.unsubscribe();
    }
}
