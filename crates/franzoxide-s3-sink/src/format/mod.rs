//! Output formats (`format.class`).

mod avro;
mod bytearray;
mod json;
mod parquet;

use franzoxide_connect_data::{ConnectRecord, SchemaRef};
use franzoxide_plugin_sdk::{ConnectError, ConnectResult};

use crate::config::S3SinkConfig;

const PREFIX: &str = "io.confluent.connect.s3.format.";

/// Writes the records of one object.
pub trait RecordWriter: Send {
    fn write(&mut self, record: &ConnectRecord) -> ConnectResult<()>;
    /// The object's bytes.
    fn finish(self: Box<Self>) -> ConnectResult<Vec<u8>>;
}

/// A `format.class`.
pub trait Format: Send + Sync {
    /// Object name extension, with the dot (`.json`, `.snappy.parquet`...).
    fn extension(&self) -> String;
    /// Whether the format embeds the value schema: a schema change then
    /// starts a new object.
    fn schema_bound(&self) -> bool;
    fn writer(&self, schema: Option<&SchemaRef>) -> ConnectResult<Box<dyn RecordWriter>>;
}

pub fn create(config: &S3SinkConfig) -> ConnectResult<Box<dyn Format>> {
    let class = config.format.as_str();
    let simple = class
        .strip_prefix(PREFIX)
        .and_then(|c| c.rsplit('.').next())
        .unwrap_or(class);
    Ok(match simple {
        "JsonFormat" => Box::new(json::JsonFormat::new(config.gzip)),
        "ByteArrayFormat" => Box::new(bytearray::ByteArrayFormat::new(config)),
        "AvroFormat" => Box::new(avro::AvroFormat::new(&config.avro_codec)?),
        "ParquetFormat" => Box::new(parquet::ParquetFormat::new(&config.parquet_codec)?),
        other => {
            return Err(
                ConnectError::new(format!("unsupported format.class {other}"))
                    .with_class("org.apache.kafka.common.config.ConfigException"),
            );
        }
    })
}

pub(crate) fn gzip(bytes: Vec<u8>) -> ConnectResult<Vec<u8>> {
    use std::io::Write as _;
    let mut e = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    e.write_all(&bytes)
        .and_then(|_| e.finish())
        .map_err(|e| ConnectError::new(format!("gzip failed: {e}")))
}
