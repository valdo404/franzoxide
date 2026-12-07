# franzoxide-connect-data

The Kafka Connect data model in Rust, mirroring `org.apache.kafka.connect.data`
closely enough to port converters, transforms and connectors with the same
semantics:

- `Schema` / `SchemaBuilder`: primitive, array, map and struct schemas, with
  name, version, doc, parameters, optionality and defaults;
- logical types: `Decimal`, `Date`, `Time`, `Timestamp`;
- `Value` / `Struct`, validated against their schema;
- `ConnectRecord`, `TopicPartition`, headers;
- `Values`: the schemaless parsing and conversions of `org.apache.kafka.connect.data.Values`;
- conversions to and from the plugin protocol types (`proto`) and JSON.

```rust
use franzoxide_connect_data::{SchemaBuilder, SchemaType};

let schema = SchemaBuilder::struct_()
    .name("io.example.Order")
    .field("id", SchemaBuilder::new(SchemaType::Int64).build())
    .field("note", SchemaBuilder::new(SchemaType::String).optional().build())
    .build();
```
