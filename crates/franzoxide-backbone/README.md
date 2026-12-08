# franzoxide-backbone

The message system a Franzoxide worker runs on, and where it keeps its
state, as traits:

| Trait | Role |
|---|---|
| `TopicLog` | internal logs (configs, offsets, status), read from the beginning |
| `GroupClient` | membership of the group of workers (join, sync, heartbeat, leave) |
| `StreamConsumer` | records read by sink tasks, with committed offsets and rebalances |
| `StreamProducer` | records written by source tasks, with transactions |
| `StateStore` | the state of the worker: opens `TopicLog`s, creates `GroupClient`s |
| `Backbone` | the records of the tasks: creates `StreamConsumer`s and `StreamProducer`s |

Kafka implements both roles (`franzoxide-kafka`); NATS JetStream, Redis
Streams, Pulsar and RabbitMQ Streams are meant to implement `Backbone`, and
`StateStore` where they keep state well. The state can also live in a SQL
database (`franzoxide-sql-state`).
`MemoryBackbone` keeps everything in the process (tests,
`franzoxide.backbone=memory`).
