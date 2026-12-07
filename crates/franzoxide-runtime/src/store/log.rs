//! A compacted topic read from the beginning (`KafkaBasedLog`).

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;

use super::StoreResult;

/// Next offset to read, per partition.
pub type LogPosition = BTreeMap<i32, i64>;

/// One record of an internal topic.
#[derive(Debug, Clone, PartialEq)]
pub struct LogRecord {
    pub partition: i32,
    pub offset: i64,
    pub key: Option<Vec<u8>>,
    pub value: Option<Vec<u8>>,
}

impl LogRecord {
    pub fn key_str(&self) -> String {
        self.key
            .as_deref()
            .map(|k| String::from_utf8_lossy(k).into_owned())
            .unwrap_or_default()
    }
}

/// Access to one internal topic.
#[async_trait]
pub trait TopicLog: Send + Sync {
    fn topic(&self) -> &str;

    /// Writes a record (a `None` value is a tombstone) and waits for the ack.
    async fn send(&self, key: Vec<u8>, value: Option<Vec<u8>>) -> StoreResult<()>;

    /// Returns the records after `position` up to the end of the log as of
    /// this call (`readToEnd`), advancing `position`.
    async fn read_to_end(&self, position: &mut LogPosition) -> StoreResult<Vec<LogRecord>>;
}

/// In-memory topic, shared by clones: stands in for Kafka in tests and in
/// single-process setups.
#[derive(Clone)]
pub struct MemoryLog {
    topic: String,
    partitions: i32,
    records: Arc<Mutex<Vec<Vec<LogRecord>>>>,
}

impl MemoryLog {
    pub fn new(topic: impl Into<String>, partitions: i32) -> Self {
        let partitions = partitions.max(1);
        MemoryLog {
            topic: topic.into(),
            partitions,
            records: Arc::new(Mutex::new(vec![Vec::new(); partitions as usize])),
        }
    }

    /// Every record, in partition then offset order.
    pub fn records(&self) -> Vec<LogRecord> {
        self.records
            .lock()
            .unwrap()
            .iter()
            .flatten()
            .cloned()
            .collect()
    }
}

fn partition_for(key: &[u8], partitions: i32) -> i32 {
    (murmur2(key) & 0x7fff_ffff) as i32 % partitions
}

/// Kafka's default partitioner hash (`Utils.murmur2`), so keys land on the
/// same partitions as with the Java producer.
pub(crate) fn murmur2(data: &[u8]) -> u32 {
    murmur2::murmur2(data, murmur2::KAFKA_SEED)
}

#[async_trait]
impl TopicLog for MemoryLog {
    fn topic(&self) -> &str {
        &self.topic
    }

    async fn send(&self, key: Vec<u8>, value: Option<Vec<u8>>) -> StoreResult<()> {
        let partition = partition_for(&key, self.partitions);
        let mut all = self.records.lock().unwrap();
        let log = &mut all[partition as usize];
        let offset = log.len() as i64;
        log.push(LogRecord {
            partition,
            offset,
            key: Some(key),
            value,
        });
        Ok(())
    }

    async fn read_to_end(&self, position: &mut LogPosition) -> StoreResult<Vec<LogRecord>> {
        let all = self.records.lock().unwrap();
        let mut out = Vec::new();
        for (p, log) in all.iter().enumerate() {
            let next = position.entry(p as i32).or_insert(0);
            out.extend(log.iter().skip(*next as usize).cloned());
            *next = log.len() as i64;
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn murmur2_matches_kafka() {
        // Values from org.apache.kafka.common.utils.UtilsTest.
        assert_eq!(murmur2(b"21") as i32, -973932308);
        assert_eq!(murmur2(b"foobar") as i32, -790332482);
        assert_eq!(murmur2(b"a-little-bit-long-string") as i32, -985981536);
        assert_eq!(murmur2(b"a-little-bit-longer-string") as i32, -1486304829);
        assert_eq!(
            murmur2(b"lkjh234lh9fiuh90y23oiuhsafujhadof229phr9h19h89h8") as i32,
            -58897971
        );
        assert_eq!(murmur2(b"abc") as i32, 479470107);
    }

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
}
