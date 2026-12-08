# franzoxide-kafka

The Kafka backbone of Franzoxide (`franzoxide.backbone=kafka`, the
default): it implements the `franzoxide-backbone` traits over Kafka.

- internal logs: compacted topics read like Kafka Connect's `KafkaBasedLog`;
- group of workers: the Kafka group coordinator (`kafka-protocol`), with the
  eager Connect protocol;
- sink tasks: librdkafka consumers in the group `connect-<connector>`;
- source tasks: idempotent producers, transactional for exactly-once (KIP-618).

Java client settings (`bootstrap.servers`, `security.protocol`, `sasl.*`,
`ssl.*`, `producer.*`, `consumer.*`, `admin.*`) are translated to
librdkafka; `franzoxide.librdkafka.*` passes raw librdkafka properties.

On Kafka, Franzoxide is wire-compatible with Kafka Connect: same internal
topics, same group protocol, same consumer groups.
