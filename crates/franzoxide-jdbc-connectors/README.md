# franzoxide-jdbc-connectors

JDBC sink and source connectors for Franzoxide, configured like the
Confluent JDBC connector and registered under its classes:

| Connector | Class | Alias |
|---|---|---|
| Sink | `io.confluent.connect.jdbc.JdbcSinkConnector` | `JdbcSink` |
| Source | `io.confluent.connect.jdbc.JdbcSourceConnector` | `JdbcSource` |

They talk to PostgreSQL, MySQL / MariaDB and SQLite through
[sqlx](https://github.com/launchbadge/sqlx), with no JVM and no JDBC driver:
`jdbc:` URLs are translated (`jdbc:postgresql://db:5432/app` →
`postgres://db:5432/app`); sqlx URLs (`postgres://`, `mysql://`, `sqlite:`)
are accepted too.

## Sink

```json
{
  "connector.class": "io.confluent.connect.jdbc.JdbcSinkConnector",
  "topics": "orders",
  "connection.url": "jdbc:postgresql://postgres:5432/franzoxide",
  "connection.user": "franzoxide",
  "connection.password": "franzoxide",
  "insert.mode": "upsert",
  "pk.mode": "record_value",
  "pk.fields": "id",
  "auto.create": "true",
  "auto.evolve": "true",
  "value.converter": "io.confluent.connect.avro.AvroConverter",
  "value.converter.schema.registry.url": "http://schema-registry:8081"
}
```

Records need struct values with a schema (Avro, JSON Schema, Protobuf, or
JSON with schemas). Each `put` runs in transactions of at most `batch.size`
statements and returns once they are committed; with `insert.mode=upsert`,
records replayed after a failure rewrite the same rows.

| Key | Default | |
|---|---|---|
| `connection.url` | required | `jdbc:postgresql://`, `jdbc:mysql://`, `jdbc:mariadb://` or `jdbc:sqlite:`. |
| `connection.user`, `connection.password` | | Credentials (also accepted in the URL). |
| `connection.attempts`, `connection.backoff.ms` | `3`, `10000` | Connection retries. |
| `insert.mode` | `insert` | `insert`, `upsert` (`ON CONFLICT` / `ON DUPLICATE KEY`) or `update`. |
| `pk.mode` | `none` | `none`, `kafka`, `record_key` or `record_value`. |
| `pk.fields` | | Key columns: the `__connect_topic/partition/offset` names (kafka), the key's fields or the primitive key's column (record_key), value fields (record_value). |
| `fields.whitelist` / `fields.include` | all | Value fields to write. |
| `delete.enabled` | `false` | Tombstones delete rows (needs `pk.mode=record_key`); otherwise they are skipped. |
| `table.name.format` | `${topic}` | Table; `schema.table` is accepted. |
| `auto.create` | `false` | Creates missing tables, with the key columns as primary key. |
| `auto.evolve` | `false` | Adds missing columns (optional fields only). |
| `batch.size` | `3000` | Statements per transaction. |
| `quote.sql.identifiers` | `ALWAYS` | `ALWAYS` or `NEVER`. |
| `dialect.name` | | Checked against the URL when set. |

Column types created: integers, `REAL`/`DOUBLE`, `BOOLEAN`, `TEXT`,
`BYTEA`/`BLOB`, `DECIMAL(65, scale)`, `DATE`, `TIME`, `TIMESTAMP`
(`DATETIME(3)` in MySQL), and arrays, maps and structs as `JSONB` /
`JSON` (an extension: the Confluent sink rejects them). SQLite stores
decimals as `TEXT`, to keep their digits. Timestamps are written in UTC.

## Source

```json
{
  "connector.class": "io.confluent.connect.jdbc.JdbcSourceConnector",
  "connection.url": "jdbc:mysql://mysql:3306/shop",
  "connection.user": "reader",
  "connection.password": "secret",
  "mode": "timestamp+incrementing",
  "timestamp.column.name": "updated_at",
  "incrementing.column.name": "id",
  "table.whitelist": "orders,customers",
  "topic.prefix": "shop-",
  "tasks.max": "2"
}
```

| Key | Default | |
|---|---|---|
| `mode` | required | `bulk`, `incrementing`, `timestamp` or `timestamp+incrementing`. |
| `incrementing.column.name` | | Strictly increasing integer column. |
| `timestamp.column.name` | | Modification timestamp columns (the first non null is used). |
| `table.whitelist` / `table.include.list` | | Tables, spread over the tasks; `schema.table` is accepted. |
| `query` | | A query instead of tables (one task); it is wrapped as a subquery. |
| `topic.prefix` | | Topic: prefix + table name (the prefix alone with `query`). |
| `poll.interval.ms` | `5000` | Wait between polls of a table that is caught up. |
| `batch.max.rows` | `100` | Rows per query (`incrementing` and `timestamp+incrementing`). |
| `timestamp.delay.interval.ms` | `0` | Rows newer than now minus this delay wait for the next poll. |
| `timestamp.initial` | | Start timestamp without offsets, in epoch millis (`-1`: now). |

Records have no key (add one with the `ValueToKey` SMT) and a struct value
named after the table, with optional fields. Offsets use the Confluent
fields: partition `{"table": "orders"}` (or `{"query": ...}`), offset
`{"incrementing": 42}`, `{"timestamp": 1700000000000, "timestamp_nanos":
123456789}` or both; with exactly once source support they are committed
with the records. `DECIMAL` / `NUMERIC` columns with a declared scale become
Connect `Decimal`s; without one (queries, unconstrained `NUMERIC`, SQLite)
they are read as strings. JSON columns become strings; unsupported column
types are skipped with a warning.

Not supported: table discovery without `table.whitelist`
(`catalog.pattern`, `schema.pattern`, `table.blacklist`), `numeric.mapping`,
and databases other than PostgreSQL, MySQL / MariaDB and SQLite.

## Tests

`cargo test -p franzoxide-jdbc-connectors` runs the sink and the source on
SQLite; `POSTGRES_URL` and `MYSQL_URL` (`jdbc:postgresql://localhost:5432/franzoxide?user=franzoxide&password=franzoxide`,
`jdbc:mysql://franzoxide:franzoxide@localhost:3306/franzoxide`) add the same
scenario on PostgreSQL and MySQL.
