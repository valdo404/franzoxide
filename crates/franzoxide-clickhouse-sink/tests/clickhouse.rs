//! The ClickHouse sink against a server: `CLICKHOUSE_URL=http://localhost:8123`
//! with `CLICKHOUSE_USER` / `CLICKHOUSE_PASSWORD`; skipped when unset.

use franzoxide_clickhouse_sink::ClickHouseSinkTask;
use franzoxide_config::ConfigMap;
use franzoxide_connect_data::logical::{self, Decimal};
use franzoxide_connect_data::{ConnectRecord, Schema, SchemaBuilder, SchemaRef, Struct, Value};
use franzoxide_plugin_sdk::{SinkTask, SinkTaskContext};

struct Server {
    url: String,
    user: String,
    password: String,
    http: reqwest::Client,
}

impl Server {
    async fn sql(&self, query: &str) -> String {
        let res = self
            .http
            .post(&self.url)
            .header("X-ClickHouse-User", &self.user)
            .header("X-ClickHouse-Key", &self.password)
            .body(query.to_owned())
            .send()
            .await
            .unwrap();
        let status = res.status();
        let body = res.text().await.unwrap();
        assert!(status.is_success(), "{query}: {body}");
        body
    }
}

fn schema() -> SchemaRef {
    SchemaBuilder::struct_()
        .field("id", Schema::int64())
        .field("amount", logical::decimal_schema(2))
        .field("at", logical::timestamp_builder().build())
        .field("tags", SchemaBuilder::array(Schema::string()).build())
        .field("note", Schema::optional_string())
        .build()
}

fn record(topic: &str, offset: i64) -> ConnectRecord {
    let schema = schema();
    let mut s = Struct::new(schema.clone());
    s.put("id", offset).unwrap();
    s.put(
        "amount",
        Value::Bytes(
            Decimal::parse(&format!("{offset}.25"), 2)
                .unwrap()
                .to_bytes(),
        ),
    )
    .unwrap();
    s.put("at", Value::Int64(1_700_000_000_000 + offset))
        .unwrap();
    s.put(
        "tags",
        Value::Array(vec![Value::String(format!("t{offset}"))]),
    )
    .unwrap();
    let mut r = ConnectRecord::new(topic, Value::Struct(s));
    r.value_schema = Some(schema);
    r.kafka_partition = Some(0);
    r.kafka_offset = offset;
    r
}

#[tokio::test]
async fn inserts_rows_once() {
    let Ok(url) = std::env::var("CLICKHOUSE_URL") else {
        eprintln!("skipped: set CLICKHOUSE_URL");
        return;
    };
    let server = Server {
        url: url.clone(),
        user: std::env::var("CLICKHOUSE_USER").unwrap_or_else(|_| "default".into()),
        password: std::env::var("CLICKHOUSE_PASSWORD").unwrap_or_default(),
        http: reqwest::Client::new(),
    };
    server.sql("DROP TABLE IF EXISTS orders_ch").await;
    server
        .sql(
            "CREATE TABLE orders_ch (id Int64, amount Decimal(18, 2), at DateTime64(3, 'UTC'), \
             tags Array(String), note Nullable(String)) ENGINE = MergeTree ORDER BY id \
             SETTINGS non_replicated_deduplication_window = 100",
        )
        .await;
    server.sql("DROP TABLE IF EXISTS raw_ch").await;
    server
        .sql("CREATE TABLE raw_ch (k String, n Int64) ENGINE = MergeTree ORDER BY k")
        .await;

    let parsed = reqwest::Url::parse(&url).unwrap();
    let port = parsed.port().unwrap_or(8123).to_string();
    let config: ConfigMap = [
        ("hostname", parsed.host_str().unwrap()),
        ("port", port.as_str()),
        ("ssl", "false"),
        ("username", server.user.as_str()),
        ("password", server.password.as_str()),
        ("topic2TableMap", "orders=orders_ch,raw=raw_ch"),
    ]
    .into_iter()
    .collect();
    let mut task = ClickHouseSinkTask::default();
    task.start(SinkTaskContext::new(), config).await.unwrap();
    let batch: Vec<_> = (0..3).map(|o| record("orders", o)).collect();
    task.put(batch.clone()).await.unwrap();
    // A retried put: deduplicated by its token.
    task.put(batch).await.unwrap();
    // Schemaless values (JSON without schemas).
    let mut raw = ConnectRecord::new(
        "raw",
        Value::Map(vec![
            (Value::String("k".into()), Value::String("x".into())),
            (Value::String("n".into()), Value::Int64(5)),
        ]),
    );
    raw.kafka_partition = Some(0);
    task.put(vec![raw]).await.unwrap();
    task.stop().await.unwrap();

    assert_eq!(
        server
            .sql("SELECT id, amount, at, tags, note FROM orders_ch ORDER BY id FORMAT CSV")
            .await,
        "0,0.25,\"2023-11-14 22:13:20.000\",\"['t0']\",\\N\n\
         1,1.25,\"2023-11-14 22:13:20.001\",\"['t1']\",\\N\n\
         2,2.25,\"2023-11-14 22:13:20.002\",\"['t2']\",\\N\n"
    );
    assert_eq!(
        server.sql("SELECT k, n FROM raw_ch FORMAT CSV").await,
        "\"x\",5\n"
    );

    // A missing table is not retried.
    let mut task = ClickHouseSinkTask::default();
    let config: ConfigMap = [
        ("hostname", parsed.host_str().unwrap()),
        ("port", port.as_str()),
        ("ssl", "false"),
        ("username", server.user.as_str()),
        ("password", server.password.as_str()),
    ]
    .into_iter()
    .collect();
    task.start(SinkTaskContext::new(), config).await.unwrap();
    let e = task
        .put(vec![record("missing_table", 0)])
        .await
        .unwrap_err();
    assert!(!e.retriable, "{e:?}");
}
