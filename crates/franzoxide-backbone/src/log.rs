//! Internal logs: keyed records appended to a log read from the beginning,
//! the last value of a key winning (a compacted Kafka topic, Kafka
//! Connect's `KafkaBasedLog`).

use std::collections::BTreeMap;

use async_trait::async_trait;

use crate::BackboneResult;

/// Next offset to read, per partition.
pub type LogPosition = BTreeMap<i32, i64>;

/// One record of an internal log.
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

/// Access to one internal log.
#[async_trait]
pub trait TopicLog: Send + Sync {
    fn topic(&self) -> &str;

    /// Writes a record (a `None` value is a tombstone) and waits for the ack.
    async fn send(&self, key: Vec<u8>, value: Option<Vec<u8>>) -> BackboneResult<()>;

    /// Returns the records after `position` up to the end of the log as of
    /// this call (`readToEnd`), advancing `position`.
    async fn read_to_end(&self, position: &mut LogPosition) -> BackboneResult<Vec<LogRecord>>;
}

/// Kafka's default partitioner hash (`Utils.murmur2`): keys land on the
/// same partitions as with the Java producer, whatever the backbone.
pub fn murmur2(data: &[u8]) -> u32 {
    murmur2::murmur2(data, murmur2::KAFKA_SEED)
}

/// The partition of a key among `partitions`.
pub fn partition_for(key: &[u8], partitions: i32) -> i32 {
    (murmur2(key) & 0x7fff_ffff) as i32 % partitions.max(1)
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
}
