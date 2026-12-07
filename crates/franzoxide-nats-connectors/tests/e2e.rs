//! End to end test against the docker compose stack of the repository: the
//! workers load the NATS connectors from the `franzoxide-nats` gRPC plugin.
//! Lines produced to Kafka go through the JetStream sink to a stream, and
//! the JetStream source writes the stream back to another Kafka topic.
//!
//! `scripts/e2e.sh` starts the stack with `docker-compose.nats.yml` and runs
//! it; against a running stack (with `COMPOSE_FILE` naming both files):
//! `FRANZOXIDE_E2E=1 cargo test -p franzoxide-nats-connectors --test e2e`.

use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::time::Duration;

use async_nats::jetstream;
use serde_json::{Value, json};

const WORKERS: [&str; 2] = ["http://localhost:8083", "http://localhost:8084"];
const STREAM: &str = "E2E_ORDERS";
const LINES: [&str; 3] = ["alpha", "beta", "gamma"];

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

fn kafka(tool: &str, args: &[&str], stdin: Option<&str>) -> String {
    let tool = format!("/opt/kafka/bin/{tool}");
    let mut all = vec![
        "exec",
        "-T",
        "kafka",
        tool.as_str(),
        "--bootstrap-server",
        "kafka:9092",
    ];
    all.extend_from_slice(args);
    compose(&all, stdin)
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

async fn status(http: &reqwest::Client, name: &str) -> Value {
    http.get(format!("{}/connectors/{name}/status", WORKERS[0]))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap_or_default()
}

#[tokio::test]
async fn kafka_to_jetstream_and_back() {
    if std::env::var_os("FRANZOXIDE_E2E").is_none() {
        eprintln!("skipped: set FRANZOXIDE_E2E=1 with the compose stack running");
        return;
    }
    let http = reqwest::Client::new();
    let plugins: Value = http
        .get(format!("{}/connector-plugins", WORKERS[0]))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let grpc: Vec<&str> = plugins
        .as_array()
        .unwrap()
        .iter()
        .filter(|p| {
            p["class"]
                .as_str()
                .unwrap_or_default()
                .contains("JetStream")
        })
        .map(|p| p["class"].as_str().unwrap())
        .collect();
    assert_eq!(grpc.len(), 2, "plugins: {plugins}");

    let client = async_nats::connect("nats://localhost:4222").await.unwrap();
    let js = jetstream::new(client);
    let _ = js.delete_stream(STREAM).await;
    let mut stream = js
        .create_stream(jetstream::stream::Config {
            name: STREAM.into(),
            subjects: vec!["e2e.orders.>".into()],
            ..Default::default()
        })
        .await
        .unwrap();

    kafka(
        "kafka-topics.sh",
        &[
            "--create",
            "--if-not-exists",
            "--topic",
            "nats-in",
            "--partitions",
            "1",
            "--replication-factor",
            "1",
        ],
        None,
    );
    let lines: String = LINES.iter().map(|l| format!("{l}\n")).collect();
    kafka(
        "kafka-console-producer.sh",
        &["--topic", "nats-in"],
        Some(&lines),
    );

    create_connector(
        &http,
        WORKERS[0],
        "nats-sink",
        json!({
            "connector.class": "io.franzoxide.connect.nats.JetStreamSinkConnector",
            "topics": "nats-in",
            "nats.url": "nats://nats:4222",
            "nats.subject": "e2e.orders.${topic}",
            "value.converter": "org.apache.kafka.connect.storage.StringConverter",
        }),
    )
    .await;

    let mut messages = 0;
    for _ in 0..120 {
        messages = stream.info().await.unwrap().state.messages;
        if messages >= LINES.len() as u64 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    assert_eq!(
        messages,
        3,
        "sink status: {}",
        status(&http, "nats-sink").await
    );
    for (i, line) in LINES.iter().enumerate() {
        let m = stream.get_raw_message(i as u64 + 1).await.unwrap();
        assert_eq!(m.subject.as_str(), "e2e.orders.nats-in");
        assert_eq!(&m.payload[..], line.as_bytes());
    }

    create_connector(
        &http,
        WORKERS[1],
        "nats-source",
        json!({
            "connector.class": "io.franzoxide.connect.nats.JetStreamSourceConnector",
            "nats.url": "nats://nats:4222",
            "nats.stream": STREAM,
            "kafka.topic": "nats-out",
            "value.format": "string",
            "key.converter": "org.apache.kafka.connect.storage.StringConverter",
            "value.converter": "org.apache.kafka.connect.storage.StringConverter",
        }),
    )
    .await;

    let mut out = String::new();
    for _ in 0..12 {
        out = kafka(
            "kafka-console-consumer.sh",
            &[
                "--topic",
                "nats-out",
                "--from-beginning",
                "--max-messages",
                "3",
                "--timeout-ms",
                "10000",
                "--property",
                "print.key=true",
            ],
            None,
        );
        if out.lines().count() >= 3 {
            break;
        }
    }
    let got: Vec<&str> = out.lines().collect();
    assert_eq!(
        got,
        LINES
            .iter()
            .map(|l| format!("e2e.orders.nats-in\t{l}"))
            .collect::<Vec<_>>(),
        "source status: {}",
        status(&http, "nats-source").await
    );
    js.delete_stream(STREAM).await.unwrap();
}
