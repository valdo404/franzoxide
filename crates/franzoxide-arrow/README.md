# franzoxide-arrow

Kafka Connect data to Apache Arrow record batches, shared by the Parquet
format of the S3 sink and the Iceberg sink.

- `arrow_schema(schema, &Options)`: the Arrow columns of a Connect schema
  (struct fields, or one `value` column), with logical types mapped to
  `Decimal128`, `Date32`, `Time32`/`Time64` and `Timestamp`.
- `Options::PARQUET` keeps the Confluent Parquet types (milliseconds);
  `Options::ICEBERG` uses the Iceberg ones (microseconds, `int8`/`int16`
  widened to `Int32`, `LargeBinary`).
- `record_batch(target, schema, values)` converts values to a *target*
  schema, typically the one of an existing table: struct fields are matched
  by name and missing nullable columns filled with nulls (evolved tables),
  integers widened, time units converted and decimals rescaled.

The Arrow version follows the one used by `iceberg-rust`.
