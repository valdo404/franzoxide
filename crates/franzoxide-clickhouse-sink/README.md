# franzoxide-clickhouse-sink

ClickHouse sink for Franzoxide, configured like the ClickHouse Kafka Connect
sink and registered under its class,
`com.clickhouse.kafka.connect.ClickHouseSinkConnector` (alias
`ClickHouseSink`).

```json
{
  "connector.class": "com.clickhouse.kafka.connect.ClickHouseSinkConnector",
  "topics": "orders",
  "hostname": "clickhouse",
  "port": "8123",
  "ssl": "false",
  "database": "franzoxide",
  "username": "franzoxide",
  "password": "franzoxide",
  "topic2TableMap": "orders=orders_v2",
  "value.converter": "io.confluent.connect.avro.AvroConverter",
  "value.converter.schema.registry.url": "http://schema-registry:8081"
}
```

Records are inserted over the HTTP interface as `JSONEachRow`, one insert
per table and Kafka partition in each `put`; tables must exist. Struct
values with a schema and schemaless maps (JSON without schemas) are
accepted. Decimals are sent as exact strings, dates as `YYYY-MM-DD`,
timestamps as `YYYY-MM-DD hh:mm:ss.sss` in UTC; structs become JSON objects
(for `Tuple`, `Nested` or `JSON` columns). Tombstones are skipped.

Each insert carries an `insert_deduplication_token` made of its topic,
partition and offset range: an insert retried after a failure is stored
once by `MergeTree` tables (replicated ones, or others with
`non_replicated_deduplication_window`). Records consumed again after a
restart can be grouped differently and stored twice: use a
`ReplacingMergeTree` table when duplicates matter. `put` returns once
ClickHouse acknowledged every insert. The error code of a failed insert
decides whether it is retried (timeouts, network, memory, too many parts,
Keeper errors...) or fails the task (missing table, type mismatch...).

| Key | Default | |
|---|---|---|
| `hostname` | required | Server. |
| `port` | `8443` | HTTP(S) port (`8123` for plain HTTP). |
| `ssl` | `true` | HTTPS or HTTP. |
| `database` | `default` | Database of the tables. |
| `username`, `password` | `default`, empty | Credentials. |
| `topic2TableMap` | | `topic=table` pairs, comma separated; the table is the topic otherwise. |
| `clickhouseSettings` | | `key=value` settings sent with every insert (`async_insert=1`...). |
| `exactlyOnce` | `false` | `true` (KeeperMap state) is not supported. |
| `franzoxide.clickhouse.timeout.ms` | `30000` | HTTP request timeout. |

Not supported: the KeeperMap exactly once mode, `tableRefreshInterval`,
`keeperOnCluster`, `bypassRowBinary` and the other settings of the native
protocol (inserts always go through `JSONEachRow`).

## Tests

`CLICKHOUSE_URL=http://localhost:8123` (with `CLICKHOUSE_USER` and
`CLICKHOUSE_PASSWORD`) runs the sink against a server:
`cargo test -p franzoxide-clickhouse-sink`.
