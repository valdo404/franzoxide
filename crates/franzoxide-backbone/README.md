# franzoxide-backbone

The message system a Franzoxide worker runs on, as traits:

| Trait | Role |
|---|---|
| `TopicLog` | internal logs (configs, offsets, status), read from the beginning |
| `GroupClient` | membership of the group of workers (join, sync, heartbeat, leave) |
| `StreamConsumer` | records read by sink tasks, with committed offsets and rebalances |
| `StreamProducer` | records written by source tasks, with transactions |
| `Backbone` | creates the above from the worker configuration |

Kafka is one backbone (`franzoxide-kafka`); NATS JetStream, Redis Streams,
Pulsar and RabbitMQ Streams are meant to implement the same traits.
`MemoryBackbone` keeps everything in the process (tests,
`franzoxide.backbone=memory`).
