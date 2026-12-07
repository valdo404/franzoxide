//! `FileStreamSource` and `FileStreamSink`, the reference connectors of
//! Kafka Connect, rewritten on the Franzoxide SDK. Same configuration keys
//! and same source offsets (`{"filename": ...}` → `{"position": ...}`), so
//! offsets written by the Java connector are understood.

use std::collections::BTreeMap;
use std::time::Duration;

use async_trait::async_trait;
use franzoxide_config::ConfigMap;
use franzoxide_connect_data::{ConnectRecord, Schema, TopicPartition, Value};
use franzoxide_plugin_sdk::*;
use tokio::fs::{File, OpenOptions};
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt, SeekFrom};

pub const SOURCE_CLASS: &str = "io.franzoxide.connect.file.FileStreamSourceConnector";
pub const SINK_CLASS: &str = "io.franzoxide.connect.file.FileStreamSinkConnector";

const FILE: &str = "file";
const TOPIC: &str = "topic";
const BATCH_SIZE: &str = "batch.size";
const FILENAME_FIELD: &str = "filename";
const POSITION_FIELD: &str = "position";
const IDLE_WAIT: Duration = Duration::from_millis(100);

/// Both connectors.
pub fn bundle() -> PluginBundle {
    PluginBundle::new()
        .source(
            source_descriptor(),
            FileStreamSourceConnector::default,
            FileStreamSourceTask::default,
        )
        .sink(
            sink_descriptor(),
            FileStreamSinkConnector::default,
            FileStreamSinkTask::default,
        )
}

fn version() -> String {
    env!("CARGO_PKG_VERSION").to_string()
}

pub fn source_descriptor() -> ConnectorDescriptor {
    ConnectorDescriptor {
        class_name: SOURCE_CLASS.into(),
        aliases: vec!["FranzoxideFileStreamSource".into()],
        connector_type: ConnectorType::Source,
        version: version(),
        config_keys: vec![
            ConfigKey::required(FILE, ConfigType::String, "Source filename."),
            ConfigKey::required(TOPIC, ConfigType::String, "The topic to publish data to."),
            ConfigKey::optional(
                BATCH_SIZE,
                ConfigType::Int,
                "2000",
                "The maximum number of records the source task can read from the file each time it is polled.",
            ),
        ],
    }
}

pub fn sink_descriptor() -> ConnectorDescriptor {
    ConnectorDescriptor {
        class_name: SINK_CLASS.into(),
        aliases: vec!["FranzoxideFileStreamSink".into()],
        connector_type: ConnectorType::Sink,
        version: version(),
        config_keys: vec![ConfigKey::required(
            FILE,
            ConfigType::String,
            "Destination filename.",
        )],
    }
}

/// Connector shared by source and sink: one task, config replicated.
#[derive(Default)]
pub struct SingleTaskConnector {
    config: ConfigMap,
}

#[async_trait]
impl Connector for SingleTaskConnector {
    async fn start(&mut self, _ctx: ConnectorContext, config: ConfigMap) -> ConnectResult<()> {
        self.config = config;
        Ok(())
    }

    async fn task_configs(&mut self, _max_tasks: u32) -> ConnectResult<Vec<ConfigMap>> {
        Ok(vec![self.config.clone()])
    }

    async fn stop(&mut self) -> ConnectResult<()> {
        Ok(())
    }
}

pub type FileStreamSinkConnector = SingleTaskConnector;

/// Source connector; validates its config on start.
#[derive(Default)]
pub struct FileStreamSourceConnector(SingleTaskConnector);

#[async_trait]
impl Connector for FileStreamSourceConnector {
    async fn start(&mut self, ctx: ConnectorContext, config: ConfigMap) -> ConnectResult<()> {
        config.require(FILE)?;
        config.require(TOPIC)?;
        if config.require(TOPIC)?.contains(',') {
            return Err(ConnectError::new(
                "'topic' in FileStreamSourceConnector configuration requires definition of a single topic",
            ));
        }
        self.0.start(ctx, config).await
    }

    async fn task_configs(&mut self, max_tasks: u32) -> ConnectResult<Vec<ConfigMap>> {
        self.0.task_configs(max_tasks).await
    }

    async fn stop(&mut self) -> ConnectResult<()> {
        self.0.stop().await
    }
}

/// Reads lines appended to a file.
#[derive(Default)]
pub struct FileStreamSourceTask {
    filename: String,
    topic: String,
    batch_size: usize,
    position: u64,
    pending: Vec<u8>,
    file: Option<File>,
}

impl FileStreamSourceTask {
    fn partition(&self) -> Value {
        Value::string_map([(FILENAME_FIELD, Value::String(self.filename.clone()))])
    }
}

#[async_trait]
impl SourceTask for FileStreamSourceTask {
    async fn start(&mut self, ctx: SourceTaskContext, config: ConfigMap) -> ConnectResult<()> {
        self.filename = config.require(FILE)?.to_string();
        self.topic = config.require(TOPIC)?.to_string();
        self.batch_size = config.get_i32(BATCH_SIZE, 2000)?.max(1) as usize;
        self.position = ctx
            .offset(&self.partition())
            .and_then(|o| o.map_get(POSITION_FIELD).and_then(Value::as_i64))
            .unwrap_or(0)
            .max(0) as u64;
        tracing::info!(file = %self.filename, position = self.position, "FileStreamSourceTask started");
        Ok(())
    }

    async fn poll(&mut self, max_records: u32) -> ConnectResult<Vec<ConnectRecord>> {
        if self.file.is_none() {
            match File::open(&self.filename).await {
                Ok(mut f) => {
                    f.seek(SeekFrom::Start(self.position)).await?;
                    self.pending.clear();
                    self.file = Some(f);
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    tokio::time::sleep(IDLE_WAIT).await;
                    return Ok(Vec::new());
                }
                Err(e) => return Err(e.into()),
            }
        }
        let file = self.file.as_mut().expect("opened above");
        let mut chunk = vec![0u8; 64 * 1024];
        let n = file.read(&mut chunk).await?;
        self.pending.extend_from_slice(&chunk[..n]);

        let limit = self.batch_size.min(max_records.max(1) as usize);
        let mut records = Vec::new();
        while records.len() < limit {
            let Some(nl) = self.pending.iter().position(|b| *b == b'\n') else {
                break;
            };
            let mut line: Vec<u8> = self.pending.drain(..=nl).collect();
            self.position += line.len() as u64;
            line.pop();
            if line.last() == Some(&b'\r') {
                line.pop();
            }
            let mut record = ConnectRecord::new(
                self.topic.clone(),
                Value::String(String::from_utf8_lossy(&line).into_owned()),
            );
            record.value_schema = Some(Schema::string());
            record.source_partition = Some(self.partition());
            record.source_offset = Some(Value::string_map([(
                POSITION_FIELD,
                Value::Int64(self.position as i64),
            )]));
            records.push(record);
        }
        if records.is_empty() && n == 0 {
            tokio::time::sleep(IDLE_WAIT).await;
        }
        Ok(records)
    }

    async fn stop(&mut self) -> ConnectResult<()> {
        self.file = None;
        Ok(())
    }
}

/// Appends `value.toString()` of each record to a file.
#[derive(Default)]
pub struct FileStreamSinkTask {
    file: Option<File>,
}

#[async_trait]
impl SinkTask for FileStreamSinkTask {
    async fn start(&mut self, _ctx: SinkTaskContext, config: ConfigMap) -> ConnectResult<()> {
        let filename = config.require(FILE)?;
        self.file = Some(
            OpenOptions::new()
                .create(true)
                .append(true)
                .open(filename)
                .await
                .map_err(|e| {
                    ConnectError::new(format!(
                        "Couldn't find or create file '{filename}' for FileStreamSinkTask: {e}"
                    ))
                })?,
        );
        Ok(())
    }

    async fn put(&mut self, records: Vec<ConnectRecord>) -> ConnectResult<()> {
        let file = self
            .file
            .as_mut()
            .ok_or_else(|| ConnectError::new("sink task not started"))?;
        let mut out = String::new();
        for r in &records {
            out.push_str(&r.value.to_string());
            out.push('\n');
        }
        file.write_all(out.as_bytes()).await?;
        Ok(())
    }

    async fn flush(&mut self, _offsets: &BTreeMap<TopicPartition, i64>) -> ConnectResult<()> {
        if let Some(f) = self.file.as_mut() {
            f.flush().await?;
            f.sync_data().await?;
        }
        Ok(())
    }

    async fn stop(&mut self) -> ConnectResult<()> {
        if let Some(mut f) = self.file.take() {
            f.flush().await?;
        }
        Ok(())
    }
}
