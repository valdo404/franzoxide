//! [`TopicLog`] over a compacted Kafka topic, like `KafkaBasedLog`: a
//! producer for writes and a consumer assigned to every partition, read to
//! the high watermarks on demand.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use franzoxide_config::ConfigMap;
use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::client::DefaultClientContext;
use rdkafka::consumer::{BaseConsumer, Consumer, StreamConsumer};
use rdkafka::error::RDKafkaErrorCode;
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::{Message, Offset, TopicPartitionList};

use franzoxide_backbone::{BackboneError, LogPosition, LogRecord, TopicLog};

use crate::client_config;

type StoreError = BackboneError;
type StoreResult<T> = Result<T, BackboneError>;

pub(crate) fn kafka_err(topic: &str, e: impl std::fmt::Display) -> BackboneError {
    BackboneError::topic("Kafka", topic, e)
}

/// Creates a compacted topic if it does not exist (the worker does this for
/// its internal topics, like the Java worker).
pub async fn ensure_topic(
    admin_config: &ConfigMap,
    topic: &str,
    partitions: i32,
    replication: i16,
) -> StoreResult<()> {
    let admin: AdminClient<DefaultClientContext> = client_config(admin_config)
        .create()
        .map_err(|e| kafka_err(topic, e))?;
    let new = NewTopic::new(
        topic,
        partitions,
        TopicReplication::Fixed(replication as i32),
    )
    .set("cleanup.policy", "compact");
    let results = admin
        .create_topics(
            &[new],
            &AdminOptions::new().operation_timeout(Some(Duration::from_secs(30))),
        )
        .await
        .map_err(|e| kafka_err(topic, e))?;
    for r in results {
        match r {
            Ok(_) => tracing::info!(topic, partitions, replication, "created internal topic"),
            Err((_, RDKafkaErrorCode::TopicAlreadyExists)) => {}
            Err((_, code)) => return Err(kafka_err(topic, code)),
        }
    }
    Ok(())
}

/// A compacted Kafka topic read from the beginning.
pub struct KafkaLog {
    topic: String,
    producer: FutureProducer,
    consumer: Arc<StreamConsumer>,
    /// Unassigned client for offset queries: on the fetching consumer they
    /// would queue behind its long-poll fetches.
    queries: Arc<BaseConsumer>,
    partitions: Vec<i32>,
    timeout: Duration,
}

impl KafkaLog {
    /// Connects to `topic` (which must exist).
    pub async fn open(
        producer_config: &ConfigMap,
        consumer_config: &ConfigMap,
        topic: &str,
    ) -> StoreResult<Self> {
        let timeout = Duration::from_secs(30);
        let mut p = client_config(producer_config);
        p.set("acks", "all")
            .set("enable.idempotence", "true")
            // Java's default partitioner, so keys land where Java puts them.
            .set("partitioner", "murmur2_random");
        let producer: FutureProducer = p.create().map_err(|e| kafka_err(topic, e))?;

        let mut c = client_config(consumer_config);
        c.set("group.id", format!("franzoxide-log-{topic}"))
            .set("enable.auto.commit", "false")
            .set("enable.partition.eof", "false")
            .set("isolation.level", "read_uncommitted")
            .set("auto.offset.reset", "earliest");
        let consumer: StreamConsumer = c.create().map_err(|e| kafka_err(topic, e))?;
        let queries: BaseConsumer = c.create().map_err(|e| kafka_err(topic, e))?;

        let consumer = Arc::new(consumer);
        // A topic just created may take a moment to show up in metadata.
        let deadline = tokio::time::Instant::now() + timeout;
        let partitions = loop {
            let (meta_consumer, t) = (consumer.clone(), topic.to_string());
            let found = tokio::task::spawn_blocking(move || {
                let md = meta_consumer
                    .fetch_metadata(Some(&t), Duration::from_secs(10))
                    .map_err(|e| kafka_err(&t, e))?;
                let topic_md = md
                    .topics()
                    .iter()
                    .find(|m| m.name() == t)
                    .ok_or_else(|| kafka_err(&t, "topic not found"))?;
                if let Some(err) = topic_md.error() {
                    return Err(kafka_err(&t, format!("{err:?}")));
                }
                Ok::<_, StoreError>(
                    topic_md
                        .partitions()
                        .iter()
                        .map(|p| p.id())
                        .collect::<Vec<_>>(),
                )
            })
            .await
            .map_err(|e| kafka_err(topic, e))?;
            match found {
                Ok(p) if !p.is_empty() => break p,
                Ok(_) | Err(_) if tokio::time::Instant::now() < deadline => {
                    tokio::time::sleep(Duration::from_millis(200)).await;
                }
                Ok(p) => break p,
                Err(e) => return Err(e),
            }
        };
        if partitions.is_empty() {
            return Err(kafka_err(topic, "topic has no partitions"));
        }

        let mut tpl = TopicPartitionList::new();
        for p in &partitions {
            tpl.add_partition_offset(topic, *p, Offset::Beginning)
                .map_err(|e| kafka_err(topic, e))?;
        }
        consumer.assign(&tpl).map_err(|e| kafka_err(topic, e))?;
        Ok(KafkaLog {
            topic: topic.to_string(),
            producer,
            consumer,
            queries: Arc::new(queries),
            partitions,
            timeout,
        })
    }

    pub fn partitions(&self) -> &[i32] {
        &self.partitions
    }
}

#[async_trait]
impl TopicLog for KafkaLog {
    fn topic(&self) -> &str {
        &self.topic
    }

    async fn send(&self, key: Vec<u8>, value: Option<Vec<u8>>) -> StoreResult<()> {
        let mut record: FutureRecord<'_, Vec<u8>, Vec<u8>> =
            FutureRecord::to(&self.topic).key(&key);
        if let Some(v) = value.as_ref() {
            record = record.payload(v);
        }
        self.producer
            .send(record, self.timeout)
            .await
            .map_err(|(e, _)| kafka_err(&self.topic, e))?;
        Ok(())
    }

    async fn read_to_end(&self, position: &mut LogPosition) -> StoreResult<Vec<LogRecord>> {
        // End offsets as of now.
        let (consumer, topic, partitions, timeout) = (
            self.queries.clone(),
            self.topic.clone(),
            self.partitions.clone(),
            self.timeout,
        );
        let started = tokio::time::Instant::now();
        // One batched ListOffsets per bound (-2 earliest, -1 latest), like
        // `Consumer.endOffsets`, instead of a round trip per partition.
        // A topic just created may not have its leaders yet: retry until the
        // deadline.
        let deadline = started + timeout;
        let ends = loop {
            let (consumer, topic, partitions) =
                (consumer.clone(), topic.clone(), partitions.clone());
            let fetched = tokio::task::spawn_blocking(move || {
                let bound = |offset: Offset| {
                    let mut tpl = TopicPartitionList::new();
                    for p in &partitions {
                        tpl.add_partition_offset(&topic, *p, offset)
                            .map_err(|e| kafka_err(&topic, e))?;
                    }
                    let listed = consumer
                        .offsets_for_times(tpl, timeout)
                        .map_err(|e| kafka_err(&topic, e))?;
                    listed
                        .elements()
                        .iter()
                        .map(|e| {
                            e.error().map_err(|err| kafka_err(&topic, err))?;
                            match e.offset() {
                                Offset::Offset(o) => Ok((e.partition(), o)),
                                other => {
                                    Err(kafka_err(&topic, format!("unexpected offset {other:?}")))
                                }
                            }
                        })
                        .collect::<StoreResult<BTreeMap<i32, i64>>>()
                };
                let low = bound(Offset::Beginning)?;
                let high = bound(Offset::End)?;
                Ok::<_, StoreError>(
                    high.into_iter()
                        .map(|(p, h)| (p, low.get(&p).copied().unwrap_or(0), h))
                        .collect::<Vec<_>>(),
                )
            })
            .await
            .map_err(|e| kafka_err(&self.topic, e))?;
            match fetched {
                Ok(ends) => break ends,
                Err(e) if tokio::time::Instant::now() < deadline => {
                    tracing::debug!(topic = %self.topic, "cannot fetch watermarks yet: {e}");
                    tokio::time::sleep(Duration::from_millis(200)).await;
                }
                Err(e) => return Err(e),
            }
        };

        tracing::trace!(topic = %self.topic, ?ends, "watermarks fetched");
        let pending = |position: &LogPosition| {
            ends.iter().any(|(p, low, high)| {
                let next = position.get(p).copied().unwrap_or(0).max(*low);
                next < *high
            })
        };
        let mut out = Vec::new();
        let deadline = tokio::time::Instant::now() + self.timeout;
        while pending(position) {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return Err(kafka_err(
                    &self.topic,
                    "timed out reading to the end of the log",
                ));
            }
            let msg = match tokio::time::timeout(remaining, self.consumer.recv()).await {
                Ok(Ok(m)) => m,
                Ok(Err(e)) => return Err(kafka_err(&self.topic, e)),
                Err(_) => continue,
            };
            position.insert(msg.partition(), msg.offset() + 1);
            out.push(LogRecord {
                partition: msg.partition(),
                offset: msg.offset(),
                key: msg.key().map(<[u8]>::to_vec),
                value: msg.payload().map(<[u8]>::to_vec),
            });
        }
        tracing::trace!(topic = %self.topic, records = out.len(), elapsed = ?started.elapsed(), "read to end");
        Ok(out)
    }
}
