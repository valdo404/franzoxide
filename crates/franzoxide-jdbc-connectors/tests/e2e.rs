//! End to end test against the docker compose stack with
//! `docker-compose.databases.yml`: Avro orders are upserted by the JDBC sink
//! into PostgreSQL and MySQL tables it creates, then the JDBC source copies
//! the PostgreSQL table back to Kafka.
//!
//! `scripts/e2e.sh` starts the stack and runs it; against a running stack
//! (with `COMPOSE_FILE` naming the overlays):
//! `FRANZOXIDE_E2E=1 cargo test -p franzoxide-jdbc-connectors --test e2e`.

use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::time::Duration;

use serde_json::{Value, json};

const WORKERS: [&str; 2] = ["http://localhost:8083", "http://localhost:8084"];
const CUSTOMERS: [&str; 3] = ["alice", "bob", "carol"];

const AVRO_SCHEMA: &str = r#"{
  "type": "record", "name": "Order", "namespace": "io.franzoxide.e2e",
  "fields": [
    {"name": "id", "type": "long"},
    {"name": "customer", "type": "string"},
    {"name": "amount", "type": "double"},
    {"name": "created_at", "type": {"type": "long", "logicalType": "timestamp-millis"}}
  ]
}"#;

fn compose(args: &[&str], stdin: Option<&str>) -> String {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
    let mut cmd = Command::new("docker");
    cmd.arg("compose").args(args).current_dir(root);
    cmd.stdin(if stdin.is_some() {
        Stdio::piped()
    } else {
        Stdio::null()
    });
    cmd.stdout(Stdio::piped()).stderr(Stdio::null());
    let mut child = cmd.spawn().expect("docker compose");
    if let Some(input) = stdin {
        use std::io::Write as _;
        child
            .stdin
            .take()
            .unwrap()
            .write_all(input.as_bytes())
            .unwrap();
    }
    let out = child.wait_with_output().expect("docker compose");
    assert!(out.status.success(), "docker compose {args:?} failed");
    String::from_utf8_lossy(&out.stdout).into_owned()
}

fn produce(topic: &str) {
    let lines: String = CUSTOMERS
        .iter()
        .enumerate()
        .map(|(i, c)| {
            format!(
                "{}\n",
                json!({"id": i + 1, "customer": c, "amount": 10.5 * (i + 1) as f64,
                       "created_at": 1_700_000_000_000_i64 + i as i64})
            )
        })
        .collect();
    let schema = format!("value.schema={AVRO_SCHEMA}");
    compose(
        &[
            "exec",
            "-T",
            "schema-registry",
            "kafka-avro-console-producer",
            "--bootstrap-server",
            "kafka:9092",
            "--topic",
            topic,
            "--property",
            "schema.registry.url=http://schema-registry:8081",
            "--property",
            &schema,
        ],
        Some(&lines),
    );
}

async fn create_connector(http: &reqwest::Client, worker: &str, name: &str, config: Value) {
    let res = http
        .put(format!("{worker}/connectors/{name}/config"))
        .json(&config)
        .send()
        .await
        .expect("PUT /connectors");
    let status = res.status();
    let body = res.text().await.unwrap_or_default();
    assert!(status.is_success(), "creating {name}: {status} {body}");
}

async fn status(http: &reqwest::Client, name: &str) -> String {
    match http
        .get(format!("{}/connectors/{name}/status", WORKERS[0]))
        .send()
        .await
    {
        Ok(r) => r.text().await.unwrap_or_default(),
        Err(e) => e.to_string(),
    }
}

/// Runs `query` until it prints `expected`.
async fn wait_rows(http: &reqwest::Client, connector: &str, query: &[&str], expected: &str) {
    let mut got = String::new();
    for _ in 0..120 {
        let mut args = vec!["exec", "-T"];
        args.extend_from_slice(query);
        // The table may not exist yet.
        let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
        let out = Command::new("docker")
            .arg("compose")
            .args(&args)
            .current_dir(root)
            .stderr(Stdio::null())
            .output()
            .expect("docker compose");
        got = String::from_utf8_lossy(&out.stdout).trim().to_owned();
        if got == expected {
            return;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    panic!(
        "{connector}: got {got:?}, expected {expected:?}; status: {}",
        status(http, connector).await
    );
}

fn sink_config(topic: &str, table: &str, url: &str) -> Value {
    json!({
        "connector.class": "io.confluent.connect.jdbc.JdbcSinkConnector",
        "topics": topic,
        "connection.url": url,
        "connection.user": "franzoxide",
        "connection.password": "franzoxide",
        "table.name.format": table,
        "insert.mode": "upsert",
        "pk.mode": "record_value",
        "pk.fields": "id",
        "auto.create": "true",
        "value.converter": "io.confluent.connect.avro.AvroConverter",
        "value.converter.schema.registry.url": "http://schema-registry:8081",
    })
}

#[tokio::test]
async fn kafka_to_databases_and_back() {
    if std::env::var_os("FRANZOXIDE_E2E").is_none() {
        eprintln!("skipped: set FRANZOXIDE_E2E=1 with the compose stack up (scripts/e2e.sh)");
        return;
    }
    let run = chrono::Utc::now().timestamp_millis();
    let http = reqwest::Client::new();
    let topic = format!("e2e-jdbc-{run}");
    let table = format!("orders_{run}");
    produce(&topic);

    let pg = format!("e2e-jdbc-pg-{run}");
    let my = format!("e2e-jdbc-mysql-{run}");
    create_connector(
        &http,
        WORKERS[0],
        &pg,
        sink_config(&topic, &table, "jdbc:postgresql://postgres:5432/franzoxide"),
    )
    .await;
    create_connector(
        &http,
        WORKERS[1],
        &my,
        sink_config(&topic, &table, "jdbc:mysql://mysql:3306/franzoxide"),
    )
    .await;

    let pg_query = format!("SELECT string_agg(customer, ',' ORDER BY id) FROM \"{table}\"");
    wait_rows(
        &http,
        &pg,
        &[
            "postgres",
            "psql",
            "-U",
            "franzoxide",
            "-d",
            "franzoxide",
            "-tAc",
            &pg_query,
        ],
        "alice,bob,carol",
    )
    .await;
    eprintln!("ok postgres sink");
    let my_query = format!("SELECT GROUP_CONCAT(customer ORDER BY id) FROM `{table}`");
    wait_rows(
        &http,
        &my,
        &[
            "mysql",
            "mysql",
            "-ufranzoxide",
            "-pfranzoxide",
            "-N",
            "-D",
            "franzoxide",
            "-e",
            &my_query,
        ],
        "alice,bob,carol",
    )
    .await;
    eprintln!("ok mysql sink");

    // The PostgreSQL table back to Kafka.
    let source = format!("e2e-jdbc-source-{run}");
    create_connector(
        &http,
        WORKERS[1],
        &source,
        json!({
            "connector.class": "io.confluent.connect.jdbc.JdbcSourceConnector",
            "connection.url": "jdbc:postgresql://postgres:5432/franzoxide",
            "connection.user": "franzoxide",
            "connection.password": "franzoxide",
            "mode": "incrementing",
            "incrementing.column.name": "id",
            "table.whitelist": table,
            "topic.prefix": "e2e-jdbc-pg-",
            "poll.interval.ms": "500",
            "value.converter": "org.apache.kafka.connect.json.JsonConverter",
            "value.converter.schemas.enable": "false",
        }),
    )
    .await;
    let out_topic = format!("e2e-jdbc-pg-{table}");
    let mut out = String::new();
    for _ in 0..12 {
        out = compose(
            &[
                "exec",
                "-T",
                "kafka",
                "/opt/kafka/bin/kafka-console-consumer.sh",
                "--bootstrap-server",
                "kafka:9092",
                "--topic",
                &out_topic,
                "--from-beginning",
                "--max-messages",
                "3",
                "--timeout-ms",
                "10000",
            ],
            None,
        );
        if out.lines().count() >= 3 {
            break;
        }
    }
    // Records without keys are spread over the partitions: order by id.
    let mut rows: Vec<Value> = out
        .lines()
        .map(|l| serde_json::from_str(l).expect("JSON record"))
        .collect();
    rows.sort_by_key(|r| r["id"].as_i64());
    let customers: Vec<_> = rows.iter().map(|r| r["customer"].clone()).collect();
    assert_eq!(
        customers,
        CUSTOMERS.map(|c| json!(c)),
        "source status: {}",
        status(&http, &source).await
    );
    assert_eq!(rows[2]["created_at"], json!(1_700_000_000_002_i64));
    eprintln!("ok postgres source: {out_topic}");
}
