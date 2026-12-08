//! End to end test against the docker compose stack with
//! `docker-compose.jvm.yml`: the Kafka Connect FileStream connectors (the
//! `connect-file` jar in `plugin.path`) run by the two workers through
//! `franzoxide-jvm`: Kafka → file → Kafka.
//!
//! `scripts/e2e.sh` starts the stack and runs it; against a running stack
//! (with `COMPOSE_FILE` naming the overlays):
//! `FRANZOXIDE_E2E=1 cargo test -p franzoxide-jvm-host --test e2e`.

use std::io::Write as _;
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::time::Duration;

use serde_json::{Value, json};

const WORKERS: [&str; 2] = ["http://localhost:8083", "http://localhost:8084"];
const SINK: &str = "org.apache.kafka.connect.file.FileStreamSinkConnector";
const SOURCE: &str = "org.apache.kafka.connect.file.FileStreamSourceConnector";
const LINES: [&str; 3] = ["alpha", "beta", "gamma"];

fn compose(args: &[&str], stdin: Option<&str>) -> String {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
    let mut child = Command::new("docker")
        .arg("compose")
        .args(args)
        .current_dir(root)
        .stdin(if stdin.is_some() {
            Stdio::piped()
        } else {
            Stdio::null()
        })
        .stdout(Stdio::piped())
        .spawn()
        .expect("docker compose");
    if let Some(input) = stdin {
        child
            .stdin
            .take()
            .unwrap()
            .write_all(input.as_bytes())
            .unwrap();
    }
    let out = child.wait_with_output().unwrap();
    String::from_utf8_lossy(&out.stdout).into_owned()
}

async fn put_connector(http: &reqwest::Client, worker: &str, name: &str, config: Value) {
    let res = http
        .put(format!("{worker}/connectors/{name}/config"))
        .json(&config)
        .send()
        .await
        .unwrap();
    assert!(res.status().is_success(), "{}", res.text().await.unwrap());
}

async fn status(http: &reqwest::Client, name: &str) -> String {
    http.get(format!("{}/connectors/{name}/status", WORKERS[0]))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap()
}

#[tokio::test]
async fn kafka_to_a_file_and_back_through_jars() {
    if std::env::var_os("FRANZOXIDE_E2E").is_none() {
        eprintln!("skipped: set FRANZOXIDE_E2E=1 with the compose stack up (scripts/e2e.sh)");
        return;
    }
    let http = reqwest::Client::new();
    let run = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis();

    // Both workers list the connectors of the jar.
    for worker in WORKERS {
        let plugins: Vec<Value> = http
            .get(format!("{worker}/connector-plugins"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        for class in [SINK, SOURCE] {
            assert!(
                plugins.iter().any(|p| p["class"] == class),
                "{worker} does not list {class}: {plugins:?}"
            );
        }
    }

    let topic = format!("e2e-jvm-{run}");
    let lines: String = LINES.iter().map(|l| format!("{l}\n")).collect();
    compose(
        &[
            "exec",
            "-T",
            "kafka",
            "/opt/kafka/bin/kafka-console-producer.sh",
            "--bootstrap-server",
            "kafka:9092",
            "--topic",
            &topic,
        ],
        Some(&lines),
    );

    // Sink: the topic to a file of the shared volume.
    let file = format!("/var/lib/franzoxide/files/{run}.txt");
    let sink = format!("e2e-jvm-sink-{run}");
    put_connector(
        &http,
        WORKERS[0],
        &sink,
        json!({
            "connector.class": SINK,
            "topics": topic,
            "file": file,
            "value.converter": "org.apache.kafka.connect.storage.StringConverter",
        }),
    )
    .await;
    let expected = lines.clone();
    let mut written = String::new();
    for _ in 0..120 {
        written = compose(&["exec", "-T", "franzoxide-2", "cat", &file], None);
        if written == expected {
            break;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    assert_eq!(
        written,
        expected,
        "sink status: {}",
        status(&http, &sink).await
    );
    eprintln!("ok jvm sink: {file}");

    // Source: the file back to another topic.
    let out_topic = format!("e2e-jvm-out-{run}");
    let source = format!("e2e-jvm-source-{run}");
    put_connector(
        &http,
        WORKERS[1],
        &source,
        json!({
            "connector.class": "FileStreamSource",
            "topic": out_topic,
            "file": file,
            "value.converter": "org.apache.kafka.connect.storage.StringConverter",
        }),
    )
    .await;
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
    let mut got: Vec<&str> = out.lines().collect();
    got.sort_unstable();
    assert_eq!(
        got,
        LINES.to_vec(),
        "source status: {}",
        status(&http, &source).await
    );
    eprintln!("ok jvm source: {out_topic}");
}
