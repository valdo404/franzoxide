# franzoxide-iceberg-sink

Apache Iceberg sink connector, built into the `franzoxide` worker. It reads
the configuration of the Apache Iceberg Kafka Connect sink
(`org.apache.iceberg.connect.IcebergSinkConnector`, alias
`FranzoxideIcebergSink`) and writes Parquet data files with
[iceberg-rust](https://github.com/apache/iceberg-rust).

## Catalogs

| `iceberg.catalog.type` | Catalog |
|---|---|
| `rest` (default) | Iceberg REST catalog: `uri`, `warehouse`, `token`, `credential`, `oauth2-server-uri`, `scope`, `header.*` |
| `glue` | AWS Glue: `warehouse` (`s3://...`), `glue.id`, `client.region`, `client.profile`, `glue.endpoint` |
| `biglake` | Google BigLake REST catalog (BigQuery reads the tables): `warehouse` (`gs://bucket` or `bq://projects/<project>`), `gcp.project`, `gcp.credentials-file` |
| `memory` | In-process catalog (tests) |

`iceberg.catalog.catalog-impl=org.apache.iceberg.aws.glue.GlueCatalog` or
`org.apache.iceberg.rest.RESTCatalog` is accepted as in Java. The other
`iceberg.catalog.*` settings go to the catalog and its file IO
(`s3.endpoint`, `s3.access-key-id`, `s3.secret-access-key`, `s3.region`,
`s3.path-style-access`, `gcs.*`...).

`rest.auth.type=google` authenticates any REST catalog with Google
credentials: `gcp.credentials-file` (service account key) or the
application default credentials, refreshed before they expire.

## Over BigQuery

```json
{
  "connector.class": "org.apache.iceberg.connect.IcebergSinkConnector",
  "topics": "orders",
  "iceberg.tables": "sales.orders",
  "iceberg.tables.auto-create-enabled": "true",
  "iceberg.catalog.type": "biglake",
  "iceberg.catalog.warehouse": "gs://my-bucket/warehouse",
  "iceberg.catalog.gcp.project": "my-project"
}
```

Data files go to GCS with the same service account (`gcp.credentials-file`),
else with the application default credentials.

## Example

```json
{
  "connector.class": "org.apache.iceberg.connect.IcebergSinkConnector",
  "topics": "orders",
  "iceberg.tables": "sales.orders",
  "iceberg.tables.auto-create-enabled": "true",
  "iceberg.tables.evolve-schema-enabled": "true",
  "iceberg.tables.default-partition-by": "days(ts), bucket(16, id)",
  "iceberg.control.commit.interval-ms": "60000",
  "iceberg.catalog.type": "glue",
  "iceberg.catalog.warehouse": "s3://my-bucket/warehouse",
  "iceberg.catalog.client.region": "eu-west-3",
  "value.converter": "io.confluent.connect.avro.AvroConverter",
  "value.converter.schema.registry.url": "http://schema-registry:8081"
}
```

## Settings

| Key | Default | |
|---|---|---|
| `iceberg.tables` | | Tables (`namespace.table`) |
| `iceberg.tables.route-field` | | Field routing records (dotted path) |
| `iceberg.table.<table>.route-regex` | | Records whose route field matches go to `<table>` |
| `iceberg.tables.dynamic-enabled` | `false` | Table named by the route field (lower case) |
| `iceberg.tables.auto-create-enabled` | `false` | Create missing tables from the record schema |
| `iceberg.tables.default-partition-by`, `iceberg.table.<table>.partition-by` | | `col`, `identity(col)`, `years/months/days/hours(ts)`, `bucket(n, col)`, `truncate(n, col)` |
| `iceberg.tables.auto-create-props.*` | | Properties of created tables |
| `iceberg.tables.schema-force-optional` | `false` | Created columns are all optional |
| `iceberg.tables.evolve-schema-enabled` | `false` | Add new record fields (nested included) as optional columns |
| `iceberg.control.commit.interval-ms` | `300000` | Interval between commits |

Records need a schema (Avro, JSON Schema, Protobuf, JSON with schemas) to
create or evolve tables; schemaless maps are written to existing tables by
column name. Tombstones are skipped.

## Delivery

There is no commit coordinator: each task appends its own data files to
each table every commit interval and when partitions are revoked. The
snapshot summary property `franzoxide.kafka.offsets.<connector>` holds the
next offset of the partitions in the commit, and the Kafka offsets are
committed afterwards. Records below the offset committed in a table are
skipped, so records consumed again after a failure are written once.
