# franzoxide-transforms

Kafka Connect single message transforms (SMTs) and predicates in Rust,
created from their Java class names so `transforms.*` and `predicates.*`
configurations written for Kafka Connect work as-is. `$Key` / `$Value`
select the part of the record a transform changes.

Transforms (`org.apache.kafka.connect.transforms.*`): `InsertField`,
`ReplaceField`, `MaskField`, `Cast`, `ExtractField`, `HoistField`, `Flatten`,
`SetSchemaMetadata`, `ValueToKey`, `TimestampConverter`, `RegexRouter`,
`TimestampRouter`, `Filter`, `InsertHeader`, `DropHeaders`, `HeaderFrom`.

Predicates (`org.apache.kafka.connect.transforms.predicates.*`):
`TopicNameMatches`, `HasHeaderKey`, `RecordIsTombstone`, with `negate`.

`TimestampConverter` and `TimestampRouter` accept Java `SimpleDateFormat`
patterns through [`franzoxide-datefmt`](../franzoxide-datefmt).

```properties
transforms=route,drop
transforms.route.type=org.apache.kafka.connect.transforms.RegexRouter
transforms.route.regex=orders-(.*)
transforms.route.replacement=o-$1
transforms.drop.type=org.apache.kafka.connect.transforms.Filter
transforms.drop.predicate=tombstone
predicates=tombstone
predicates.tombstone.type=org.apache.kafka.connect.transforms.predicates.RecordIsTombstone
```
