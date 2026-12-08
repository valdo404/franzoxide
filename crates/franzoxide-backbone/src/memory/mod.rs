//! The in-memory backbone: topics, consumer groups and the group of workers
//! of one process. For tests, and for a worker without a message system
//! (`franzoxide.backbone=memory`): nothing survives a restart.
//!
//! Every consumer of a group reads every partition it subscribes to (there
//! is no partition balancing between members), and transactions are
//! atomic for writers only: readers see records before the commit.

mod coordinator;

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use franzoxide_connect_data::{TimestampType, TopicPartition};
use regex::Regex;

pub use coordinator::{MemoryCoordinator, MemoryGroupClient};

use crate::log::partition_for;
use crate::{
    Backbone, BackboneError, BackboneResult, ConsumerSpec, Delivered, GroupClient, GroupSpec,
    LogPosition, LogRecord, LogSpec, OutgoingRecord, Polled, ProducerSpec, Rebalance, Record,
    StateStore, StreamConsumer, StreamProducer, Subscription, TopicLog,
};

const NAME: &str = "memory";
const POLL_INTERVAL: Duration = Duration::from_millis(5);

/// A topic: its partitions, each a vector of records indexed by offset.
struct Topic {
    name: String,
    partitions: Mutex<Vec<Vec<Record>>>,
}

impl Topic {
    fn new(name: &str, partitions: i32) -> Arc<Self> {
        Arc::new(Topic {
            name: name.to_owned(),
            partitions: Mutex::new(vec![Vec::new(); partitions.max(1) as usize]),
        })
    }

    fn partition_count(&self) -> i32 {
        self.partitions.lock().unwrap().len() as i32
    }

    fn append(&self, r: &OutgoingRecord) -> BackboneResult<Delivered> {
        let mut all = self.partitions.lock().unwrap();
        let count = all.len() as i32;
        let partition = match (r.partition, &r.key) {
            (Some(p), _) => p,
            (None, Some(k)) => partition_for(k, count),
            (None, None) => 0,
        };
        let log = all.get_mut(partition as usize).ok_or_else(|| {
            BackboneError::topic(NAME, &self.name, format!("no partition {partition}"))
        })?;
        let offset = log.len() as i64;
        log.push(Record {
            topic: self.name.clone(),
            partition,
            offset,
            timestamp: r.timestamp,
            timestamp_type: if r.timestamp.is_some() {
                TimestampType::CreateTime
            } else {
                TimestampType::NoTimestampType
            },
            key: r.key.clone(),
            value: r.value.clone(),
            headers: r.headers.clone(),
        });
        Ok(Delivered { partition, offset })
    }

    fn truncate(&self, partition: i32, len: i64) {
        if let Some(log) = self.partitions.lock().unwrap().get_mut(partition as usize) {
            log.truncate(len as usize);
        }
    }

    fn end(&self, partition: i32) -> i64 {
        self.partitions
            .lock()
            .unwrap()
            .get(partition as usize)
            .map_or(0, |l| l.len() as i64)
    }

    fn read(&self, partition: i32, from: i64, max: usize) -> Vec<Record> {
        self.partitions
            .lock()
            .unwrap()
            .get(partition as usize)
            .map(|l| l.iter().skip(from as usize).take(max).cloned().collect())
            .unwrap_or_default()
    }
}

/// An internal log in memory, shared by clones.
#[derive(Clone)]
pub struct MemoryLog {
    topic: Arc<Topic>,
}

impl MemoryLog {
    /// A log of its own, outside any [`MemoryBackbone`].
    pub fn new(topic: impl Into<String>, partitions: i32) -> Self {
        MemoryLog {
            topic: Topic::new(&topic.into(), partitions),
        }
    }

    /// Every record, in partition then offset order.
    pub fn records(&self) -> Vec<LogRecord> {
        self.topic
            .partitions
            .lock()
            .unwrap()
            .iter()
            .flatten()
            .map(log_record)
            .collect()
    }
}

fn log_record(r: &Record) -> LogRecord {
    LogRecord {
        partition: r.partition,
        offset: r.offset,
        key: r.key.clone(),
        value: r.value.clone(),
    }
}

#[async_trait]
impl TopicLog for MemoryLog {
    fn topic(&self) -> &str {
        &self.topic.name
    }

    async fn send(&self, key: Vec<u8>, value: Option<Vec<u8>>) -> BackboneResult<()> {
        self.topic.append(&OutgoingRecord {
            topic: self.topic.name.clone(),
            key: Some(key),
            value,
            ..Default::default()
        })?;
        Ok(())
    }

    async fn read_to_end(&self, position: &mut LogPosition) -> BackboneResult<Vec<LogRecord>> {
        let all = self.topic.partitions.lock().unwrap();
        let mut out = Vec::new();
        for (p, log) in all.iter().enumerate() {
            let next = position.entry(p as i32).or_insert(0);
            out.extend(log.iter().skip(*next as usize).map(log_record));
            *next = log.len() as i64;
        }
        Ok(out)
    }
}

#[derive(Default)]
struct Inner {
    topics: Mutex<BTreeMap<String, Arc<Topic>>>,
    /// Committed offsets, by consumer group.
    committed: Mutex<HashMap<String, BTreeMap<TopicPartition, i64>>>,
    groups: Mutex<HashMap<String, MemoryCoordinator>>,
}

/// Topics, consumer groups and worker groups of one process.
#[derive(Clone, Default)]
pub struct MemoryBackbone {
    inner: Arc<Inner>,
}

impl MemoryBackbone {
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates a topic (topics written without being created get one
    /// partition).
    pub fn create_topic(&self, name: &str, partitions: i32) {
        self.topic(name, partitions);
    }

    fn topic(&self, name: &str, partitions: i32) -> Arc<Topic> {
        self.inner
            .topics
            .lock()
            .unwrap()
            .entry(name.to_owned())
            .or_insert_with(|| Topic::new(name, partitions))
            .clone()
    }

    /// Every record of a topic, in partition then offset order.
    pub fn records(&self, topic: &str) -> Vec<Record> {
        let topic = self.inner.topics.lock().unwrap().get(topic).cloned();
        topic
            .map(|t| {
                t.partitions
                    .lock()
                    .unwrap()
                    .iter()
                    .flatten()
                    .cloned()
                    .collect()
            })
            .unwrap_or_default()
    }

    /// The offsets committed by a consumer group.
    pub fn committed(&self, group: &str) -> BTreeMap<TopicPartition, i64> {
        self.inner
            .committed
            .lock()
            .unwrap()
            .get(group)
            .cloned()
            .unwrap_or_default()
    }

    fn matching(&self, subscription: &Matcher) -> Vec<Arc<Topic>> {
        self.inner
            .topics
            .lock()
            .unwrap()
            .values()
            .filter(|t| subscription.matches(&t.name))
            .cloned()
            .collect()
    }
}

#[async_trait]
impl StateStore for MemoryBackbone {
    fn name(&self) -> &'static str {
        NAME
    }

    async fn create_log(&self, spec: &LogSpec) -> BackboneResult<()> {
        self.topic(&spec.topic, spec.partitions);
        Ok(())
    }

    async fn open_log(&self, spec: &LogSpec) -> BackboneResult<Arc<dyn TopicLog>> {
        Ok(Arc::new(MemoryLog {
            topic: self.topic(&spec.topic, spec.partitions),
        }))
    }

    fn group_member(&self, spec: &GroupSpec) -> BackboneResult<Box<dyn GroupClient>> {
        let coordinator = self
            .inner
            .groups
            .lock()
            .unwrap()
            .entry(spec.group_id.clone())
            .or_insert_with(|| MemoryCoordinator::new(spec.session_timeout, spec.rebalance_timeout))
            .clone();
        Ok(Box::new(coordinator.client()))
    }
}

#[async_trait]
impl Backbone for MemoryBackbone {
    fn name(&self) -> &'static str {
        NAME
    }

    async fn cluster_id(&self) -> BackboneResult<String> {
        Ok(NAME.to_owned())
    }

    async fn consumer(&self, spec: &ConsumerSpec) -> BackboneResult<Box<dyn StreamConsumer>> {
        let matcher = match &spec.subscription {
            Subscription::Topics(t) => Matcher::Topics(t.iter().cloned().collect()),
            Subscription::Pattern(p) => Matcher::Pattern(
                Regex::new(&format!(
                    "^(?:{})$",
                    p.trim_start_matches('^').trim_end_matches('$')
                ))
                .map_err(BackboneError::other)?,
            ),
        };
        Ok(Box::new(MemoryConsumer {
            backbone: self.clone(),
            group: spec.group.clone(),
            matcher,
            latest: spec.settings.get("auto.offset.reset") == Some("latest"),
            positions: BTreeMap::new(),
            paused: BTreeSet::new(),
        }))
    }

    async fn producer(&self, _spec: &ProducerSpec) -> BackboneResult<Arc<dyn StreamProducer>> {
        Ok(Arc::new(MemoryProducer {
            backbone: self.clone(),
            transaction: Mutex::new(None),
        }))
    }
}

enum Matcher {
    Topics(BTreeSet<String>),
    Pattern(Regex),
}

impl Matcher {
    fn matches(&self, topic: &str) -> bool {
        match self {
            Matcher::Topics(t) => t.contains(topic),
            Matcher::Pattern(re) => re.is_match(topic),
        }
    }
}

struct MemoryConsumer {
    backbone: MemoryBackbone,
    group: String,
    matcher: Matcher,
    latest: bool,
    /// Assigned partitions and the next offset to read.
    positions: BTreeMap<TopicPartition, i64>,
    paused: BTreeSet<TopicPartition>,
}

impl MemoryConsumer {
    /// Assigns the partitions of the topics that appeared.
    fn refresh(&mut self) -> Vec<Rebalance> {
        let committed = self.backbone.committed(&self.group);
        let mut added = Vec::new();
        for topic in self.backbone.matching(&self.matcher) {
            for p in 0..topic.partition_count() {
                let tp = TopicPartition::new(topic.name.clone(), p);
                if self.positions.contains_key(&tp) {
                    continue;
                }
                let start = committed.get(&tp).copied().unwrap_or(if self.latest {
                    topic.end(p)
                } else {
                    0
                });
                self.positions.insert(tp.clone(), start);
                added.push(tp);
            }
        }
        if added.is_empty() {
            Vec::new()
        } else {
            vec![Rebalance::Assigned(added)]
        }
    }

    fn read(&mut self, max: usize) -> Vec<Record> {
        let topics: HashMap<String, Arc<Topic>> = self
            .backbone
            .matching(&self.matcher)
            .into_iter()
            .map(|t| (t.name.clone(), t))
            .collect();
        let mut out = Vec::new();
        for (tp, next) in self.positions.iter_mut() {
            if out.len() >= max || self.paused.contains(tp) {
                continue;
            }
            if let Some(topic) = topics.get(&tp.topic) {
                let records = topic.read(tp.partition, *next, max - out.len());
                *next += records.len() as i64;
                out.extend(records);
            }
        }
        out
    }
}

#[async_trait]
impl StreamConsumer for MemoryConsumer {
    async fn poll(&mut self, max: usize, timeout: Duration) -> BackboneResult<Polled> {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let rebalances = self.refresh();
            let records = self.read(max);
            if !rebalances.is_empty()
                || !records.is_empty()
                || tokio::time::Instant::now() >= deadline
            {
                return Ok(Polled {
                    rebalances,
                    records,
                });
            }
            tokio::time::sleep(POLL_INTERVAL).await;
        }
    }

    fn pause(&mut self, partitions: &[TopicPartition]) -> BackboneResult<()> {
        self.paused.extend(partitions.iter().cloned());
        Ok(())
    }

    fn resume(&mut self, partitions: &[TopicPartition]) -> BackboneResult<()> {
        for tp in partitions {
            self.paused.remove(tp);
        }
        Ok(())
    }

    fn seek(&mut self, partition: &TopicPartition, offset: i64) -> BackboneResult<()> {
        self.positions.insert(partition.clone(), offset);
        Ok(())
    }

    async fn commit(
        &mut self,
        offsets: &BTreeMap<TopicPartition, i64>,
        _sync: bool,
    ) -> BackboneResult<()> {
        self.backbone
            .inner
            .committed
            .lock()
            .unwrap()
            .entry(self.group.clone())
            .or_default()
            .extend(offsets.iter().map(|(tp, o)| (tp.clone(), *o)));
        Ok(())
    }

    async fn close(&mut self) {}
}

/// A record written in the open transaction: its topic, partition and offset.
type Written = (Arc<Topic>, i32, i64);

struct MemoryProducer {
    backbone: MemoryBackbone,
    /// Records written in the open transaction, to roll back.
    transaction: Mutex<Option<Vec<Written>>>,
}

#[async_trait]
impl StreamProducer for MemoryProducer {
    async fn send(&self, records: &[OutgoingRecord]) -> BackboneResult<Vec<Delivered>> {
        let mut out = Vec::with_capacity(records.len());
        for r in records {
            let topic = self.backbone.topic(&r.topic, 1);
            let d = topic.append(r)?;
            if let Some(undo) = self.transaction.lock().unwrap().as_mut() {
                undo.push((topic, d.partition, d.offset));
            }
            out.push(d);
        }
        Ok(out)
    }

    async fn begin_transaction(&self) -> BackboneResult<()> {
        *self.transaction.lock().unwrap() = Some(Vec::new());
        Ok(())
    }

    async fn commit_transaction(&self) -> BackboneResult<()> {
        self.transaction.lock().unwrap().take();
        Ok(())
    }

    async fn abort_transaction(&self) -> BackboneResult<()> {
        if let Some(undo) = self.transaction.lock().unwrap().take() {
            for (topic, partition, offset) in undo.into_iter().rev() {
                topic.truncate(partition, offset);
            }
        }
        Ok(())
    }

    async fn flush(&self, _timeout: Duration) -> BackboneResult<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn memory_log_reads_incrementally() {
        let log = MemoryLog::new("t", 3);
        let mut pos = LogPosition::new();
        log.send(b"a".to_vec(), Some(b"1".to_vec())).await.unwrap();
        assert_eq!(log.read_to_end(&mut pos).await.unwrap().len(), 1);
        assert!(log.read_to_end(&mut pos).await.unwrap().is_empty());
        log.send(b"b".to_vec(), None).await.unwrap();
        let r = log.read_to_end(&mut pos).await.unwrap();
        assert_eq!(r.len(), 1);
        assert_eq!(r[0].value, None);
    }

    fn record(topic: &str, value: &str) -> OutgoingRecord {
        OutgoingRecord {
            topic: topic.into(),
            value: Some(value.as_bytes().to_vec()),
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn consumers_resume_from_committed_offsets() {
        let backbone = MemoryBackbone::new();
        backbone.create_topic("orders", 2);
        let producer = backbone
            .producer(&ProducerSpec {
                client_id: "p".into(),
                settings: Default::default(),
                transactional_id: None,
            })
            .await
            .unwrap();
        let mut keyed = record("orders", "a");
        keyed.partition = Some(1);
        let d = producer
            .send(&[keyed, record("orders", "b")])
            .await
            .unwrap();
        assert_eq!(
            d[0],
            Delivered {
                partition: 1,
                offset: 0
            }
        );

        let spec = ConsumerSpec {
            group: "g".into(),
            client_id: "c".into(),
            settings: Default::default(),
            subscription: Subscription::Pattern("ord.*".into()),
        };
        let mut c = backbone.consumer(&spec).await.unwrap();
        let polled = c.poll(10, Duration::from_millis(50)).await.unwrap();
        assert_eq!(polled.rebalances.len(), 1);
        assert_eq!(polled.records.len(), 2);
        let tp = TopicPartition::new("orders", 1);
        c.commit(&BTreeMap::from([(tp.clone(), 1)]), true)
            .await
            .unwrap();

        // A transaction rolled back leaves nothing behind.
        producer.begin_transaction().await.unwrap();
        producer.send(&[record("orders", "c")]).await.unwrap();
        producer.abort_transaction().await.unwrap();

        let mut again = backbone.consumer(&spec).await.unwrap();
        let polled = again.poll(10, Duration::from_millis(50)).await.unwrap();
        let values: Vec<_> = polled.records.iter().map(|r| r.value.clone()).collect();
        // Partition 0 from the start, partition 1 from the commit.
        assert_eq!(values, vec![Some(b"b".to_vec())]);
    }
}
