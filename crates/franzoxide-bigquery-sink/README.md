# franzoxide-bigquery-sink

BigQuery sink connector, built into the `franzoxide` worker. It reads the
configuration of the WePay / Confluent BigQuery sink
(`com.wepay.kafka.connect.bigquery.BigQuerySinkConnector`, alias
`FranzoxideBigQuerySink`) and streams rows with `tabledata.insertAll`
through [gcp-bigquery-client](https://github.com/lquerel/gcp-bigquery-client).

Two ways to get Kafka data into BigQuery:

* **Native** (this connector): rows streamed into BigQuery tables.
* **Over Iceberg**: the [Iceberg sink](../franzoxide-iceberg-sink) with
  `iceberg.catalog.type=biglake` writes Iceberg tables in GCS through the
  BigLake REST catalog, which BigQuery queries.

## Example

```json
{
  "connector.class": "com.wepay.kafka.connect.bigquery.BigQuerySinkConnector",
  "topics": "orders",
  "project": "my-project",
  "defaultDataset": "sales",
  "keyfile": "/secrets/sa.json",
  "autoCreateTables": "true",
  "allowNewBigQueryFields": "true",
  "timestampPartitionFieldName": "created_at",
  "kafkaDataFieldName": "kafka",
  "value.converter": "io.confluent.connect.avro.AvroConverter",
  "value.converter.schema.registry.url": "http://schema-registry:8081"
}
```

## Settings

| Key | Default | |
|---|---|---|
| `project`, `defaultDataset` | | Destination |
| `keyfile`, `keySource` | `FILE` | Service account key path (`FILE`) or content (`JSON`), `APPLICATION_DEFAULT`, or `NONE` (emulators) |
| `topic2TableMap` | | `topic:table` pairs, `table` may be `dataset.table` |
| `sanitizeTopics`, `sanitizeFieldNames` | `false` | Replace invalid characters with `_` |
| `autoCreateTables` | `false` | Create missing tables from the record schema |
| `timePartitioningType` | `DAY` | `HOUR`, `DAY`, `MONTH`, `YEAR` or `NONE` for created tables |
| `timestampPartitionFieldName` | | Partitioning column (else ingestion time) |
| `clusteringPartitionFieldNames` | | Clustering columns |
| `allowNewBigQueryFields` | `false` | Add new record fields as nullable columns |
| `allowBigQueryRequiredFieldRelaxation` | `false` | Make required columns missing from records nullable |
| `kafkaKeyFieldName` | | Column receiving the key |
| `kafkaDataFieldName` | | Record column with `topic`, `partition`, `offset`, `insertTime` |
| `bigQueryRetry`, `bigQueryRetryWait` | `0`, `1000` | Retries of failed calls (429, 5xx, network) |
| `franzoxide.bigquery.url` | | API root, e.g. `http://bigquery:9050/bigquery/v2` for the emulator |

Types follow the WePay connector: integers `INTEGER`, floats `FLOAT`,
`Decimal` `NUMERIC` (`BIGNUMERIC` past a scale of 9), `Date`, `Time`,
`Timestamp`, structs `RECORD`, arrays `REPEATED`, maps repeated
`{key, value}` records. Not supported: upserts and deletes
(`upsertEnabled`, `deleteEnabled`), GCS batch loading and the Storage Write
API.

## Delivery

Rows are inserted during `put`, so the offsets of a batch are committed
once BigQuery accepted it. Each row carries the insert id
`<topic>-<partition>-<offset>`, which BigQuery uses to drop duplicates
(best effort) when records are consumed again.
