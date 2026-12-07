# franzoxide-converters

Kafka Connect converters in Rust. They are selected by their Java class name
(or the simple name) so existing `key.converter` / `value.converter`
settings work unchanged.

| Class | Notes |
|---|---|
| `org.apache.kafka.connect.json.JsonConverter` | `schemas.enable`, the Java schema envelope, `decimal.format` |
| `org.apache.kafka.connect.storage.StringConverter` | |
| `org.apache.kafka.connect.converters.ByteArrayConverter` | |
| `org.apache.kafka.connect.converters.{Short,Integer,Long,Float,Double,Boolean}Converter` | |
| `io.confluent.connect.avro.AvroConverter` | Confluent wire format, logical types, `connect.*` schema properties |
| `io.confluent.connect.json.JsonSchemaConverter` | Mapping of Confluent's `JsonSchemaData`, payload validation |
| `io.confluent.connect.protobuf.ProtobufConverter` | `.proto` compilation (protox), oneofs, enums, well-known and Confluent types |
| `org.apache.kafka.connect.storage.SimpleHeaderConverter` | Header converter |

The Confluent converters share a Schema Registry client (`registry`):
`schema.registry.url`, basic auth, `auto.register.schemas`,
`use.latest.version`, `key.subject.name.strategy` /
`value.subject.name.strategy` (TopicName, RecordName, TopicRecordName) and
schema references. A mock registry is available for tests.

```rust
use franzoxide_converters::create_converter;

let converter = create_converter("AvroConverter", &config, /* is_key */ false)?;
let data = converter.to_connect_data("orders", &headers, Some(&bytes)).await?;
```
