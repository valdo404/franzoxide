//! Configuration, with the keys of the Confluent S3 sink connector.

use std::time::Duration;

use franzoxide_config::ConfigMap;
use franzoxide_plugin_sdk::{ConfigKey, ConfigType, ConnectError, ConnectResult};

pub const BUCKET: &str = "s3.bucket.name";
pub const REGION: &str = "s3.region";
pub const STORE_URL: &str = "store.url";
pub const PATH_STYLE: &str = "s3.path.style.access.enabled";
pub const ACCESS_KEY: &str = "aws.access.key.id";
pub const SECRET_KEY: &str = "aws.secret.access.key";
pub const TOPICS_DIR: &str = "topics.dir";
pub const DIRECTORY_DELIM: &str = "directory.delim";
pub const FILE_DELIM: &str = "file.delim";
pub const FLUSH_SIZE: &str = "flush.size";
pub const ROTATE_INTERVAL: &str = "rotate.interval.ms";
pub const ROTATE_SCHEDULE_INTERVAL: &str = "rotate.schedule.interval.ms";
pub const FORMAT_CLASS: &str = "format.class";
pub const PARTITIONER_CLASS: &str = "partitioner.class";
pub const PARTITION_FIELD: &str = "partition.field.name";
pub const PATH_FORMAT: &str = "path.format";
pub const PARTITION_DURATION: &str = "partition.duration.ms";
pub const TIMEZONE: &str = "timezone";
pub const TIMESTAMP_EXTRACTOR: &str = "timestamp.extractor";
pub const TIMESTAMP_FIELD: &str = "timestamp.field";
pub const AVRO_CODEC: &str = "avro.codec";
pub const PARQUET_CODEC: &str = "parquet.codec";
pub const COMPRESSION: &str = "s3.compression.type";
pub const NULL_VALUES: &str = "behavior.on.null.values";
pub const BYTEARRAY_EXTENSION: &str = "format.bytearray.extension";
pub const BYTEARRAY_SEPARATOR: &str = "format.bytearray.separator";
pub const ZERO_PAD: &str = "filename.offset.zero.pad.width";
/// Testing hook: `memory` keeps objects in a process-wide in-memory store.
pub const STORE_KIND: &str = "franzoxide.s3.store";

/// What to do with tombstones (`behavior.on.null.values`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NullBehavior {
    Fail,
    Ignore,
}

#[derive(Debug, Clone)]
pub struct S3SinkConfig {
    pub bucket: String,
    pub region: String,
    pub store_url: Option<String>,
    pub path_style: bool,
    pub access_key: Option<String>,
    pub secret_key: Option<String>,
    pub memory_store: bool,
    pub topics_dir: String,
    pub directory_delim: String,
    pub file_delim: String,
    pub flush_size: usize,
    pub rotate_interval: Option<Duration>,
    pub rotate_schedule_interval: Option<Duration>,
    pub format: String,
    pub partitioner: String,
    pub avro_codec: String,
    pub parquet_codec: String,
    pub gzip: bool,
    pub null_values: NullBehavior,
    pub bytearray_extension: String,
    pub bytearray_separator: Vec<u8>,
    pub zero_pad: usize,
    pub raw: ConfigMap,
}

fn err(e: impl std::fmt::Display) -> ConnectError {
    ConnectError::new(e.to_string()).with_class("org.apache.kafka.common.config.ConfigException")
}

fn opt_ms(config: &ConfigMap, key: &str) -> ConnectResult<Option<Duration>> {
    let v = config.get_i64(key, -1).map_err(err)?;
    Ok((v > 0).then(|| Duration::from_millis(v as u64)))
}

impl S3SinkConfig {
    pub fn parse(config: &ConfigMap) -> ConnectResult<Self> {
        let flush_size = config
            .require(FLUSH_SIZE)
            .map_err(err)?
            .trim()
            .parse::<usize>()
            .map_err(|e| err(format!("invalid {FLUSH_SIZE}: {e}")))?;
        if flush_size == 0 {
            return Err(err(format!("{FLUSH_SIZE} must be at least 1")));
        }
        let null_values = match config
            .get_string_or(NULL_VALUES, "fail")
            .to_ascii_lowercase()
            .as_str()
        {
            "fail" => NullBehavior::Fail,
            "ignore" => NullBehavior::Ignore,
            other => return Err(err(format!("unsupported {NULL_VALUES} {other}"))),
        };
        let gzip = match config
            .get_string_or(COMPRESSION, "none")
            .to_ascii_lowercase()
            .as_str()
        {
            "none" => false,
            "gzip" => true,
            other => return Err(err(format!("unsupported {COMPRESSION} {other}"))),
        };
        Ok(S3SinkConfig {
            bucket: config.require(BUCKET).map_err(err)?.to_owned(),
            region: config.get_string_or(REGION, "us-west-2").to_owned(),
            store_url: config.get_non_blank(STORE_URL).map(str::to_owned),
            path_style: config.get_bool(PATH_STYLE, false).map_err(err)?,
            access_key: config.get_non_blank(ACCESS_KEY).map(str::to_owned),
            secret_key: config.get_non_blank(SECRET_KEY).map(str::to_owned),
            memory_store: config.get_string_or(STORE_KIND, "s3") == "memory",
            topics_dir: config.get_string_or(TOPICS_DIR, "topics").to_owned(),
            directory_delim: config.get_string_or(DIRECTORY_DELIM, "/").to_owned(),
            file_delim: config.get_string_or(FILE_DELIM, "+").to_owned(),
            flush_size,
            rotate_interval: opt_ms(config, ROTATE_INTERVAL)?,
            rotate_schedule_interval: opt_ms(config, ROTATE_SCHEDULE_INTERVAL)?,
            format: config.require(FORMAT_CLASS).map_err(err)?.to_owned(),
            partitioner: config
                .get_string_or(
                    PARTITIONER_CLASS,
                    "io.confluent.connect.storage.partitioner.DefaultPartitioner",
                )
                .to_owned(),
            avro_codec: config.get_string_or(AVRO_CODEC, "null").to_owned(),
            parquet_codec: config.get_string_or(PARQUET_CODEC, "snappy").to_owned(),
            gzip,
            null_values,
            bytearray_extension: config.get_string_or(BYTEARRAY_EXTENSION, ".bin").to_owned(),
            bytearray_separator: config
                .get(BYTEARRAY_SEPARATOR)
                .map(|s| unescape(s).into_bytes())
                .unwrap_or_else(|| b"\n".to_vec()),
            zero_pad: config.get_i32(ZERO_PAD, 10).map_err(err)?.max(0) as usize,
            raw: config.clone(),
        })
    }
}

fn unescape(s: &str) -> String {
    s.replace("\\n", "\n")
        .replace("\\r", "\r")
        .replace("\\t", "\t")
}

/// Config definitions shown by `/connector-plugins/.../config/validate`.
pub fn config_keys() -> Vec<ConfigKey> {
    use ConfigType::*;
    vec![
        ConfigKey::required(BUCKET, String, "The S3 bucket."),
        ConfigKey::optional(REGION, String, "us-west-2", "The AWS region."),
        ConfigKey::optional(
            STORE_URL,
            String,
            "",
            "Endpoint of an S3 compatible store (MinIO, SeaweedFS...).",
        ),
        ConfigKey::optional(
            PATH_STYLE,
            Boolean,
            "false",
            "Use path style access instead of virtual hosted buckets.",
        ),
        ConfigKey::optional(
            ACCESS_KEY,
            String,
            "",
            "Access key; the AWS default chain is used when unset.",
        ),
        ConfigKey::optional(SECRET_KEY, Password, "", "Secret key."),
        ConfigKey::optional(
            TOPICS_DIR,
            String,
            "topics",
            "Top level directory of the objects.",
        ),
        ConfigKey::optional(DIRECTORY_DELIM, String, "/", "Directory delimiter."),
        ConfigKey::optional(
            FILE_DELIM,
            String,
            "+",
            "Delimiter between topic, partition and offset in file names.",
        ),
        ConfigKey::required(FLUSH_SIZE, Int, "Number of records written per object."),
        ConfigKey::optional(
            ROTATE_INTERVAL,
            Long,
            "-1",
            "Rotation interval, in record time.",
        ),
        ConfigKey::optional(
            ROTATE_SCHEDULE_INTERVAL,
            Long,
            "-1",
            "Rotation interval, in wall clock time.",
        ),
        ConfigKey::required(
            FORMAT_CLASS,
            Class,
            "JsonFormat, AvroFormat, ParquetFormat or ByteArrayFormat.",
        ),
        ConfigKey::optional(
            PARTITIONER_CLASS,
            Class,
            "io.confluent.connect.storage.partitioner.DefaultPartitioner",
            "Default, Field, TimeBased, Hourly or Daily partitioner.",
        ),
        ConfigKey::optional(
            PARTITION_FIELD,
            List,
            "",
            "Fields used by the FieldPartitioner.",
        ),
        ConfigKey::optional(
            PATH_FORMAT,
            String,
            "",
            "Joda pattern of the time based partitioners.",
        ),
        ConfigKey::optional(
            PARTITION_DURATION,
            Long,
            "-1",
            "Duration of a time based partition.",
        ),
        ConfigKey::optional(
            TIMEZONE,
            String,
            "",
            "Time zone of the time based partitioners.",
        ),
        ConfigKey::optional(
            TIMESTAMP_EXTRACTOR,
            String,
            "Wallclock",
            "Wallclock, Record or RecordField.",
        ),
        ConfigKey::optional(
            TIMESTAMP_FIELD,
            String,
            "timestamp",
            "Field holding the timestamp (RecordField).",
        ),
        ConfigKey::optional(
            AVRO_CODEC,
            String,
            "null",
            "null, deflate, snappy or zstandard.",
        ),
        ConfigKey::optional(
            PARQUET_CODEC,
            String,
            "snappy",
            "none, snappy, gzip or zstd.",
        ),
        ConfigKey::optional(
            COMPRESSION,
            String,
            "none",
            "none or gzip (JSON and ByteArray).",
        ),
        ConfigKey::optional(NULL_VALUES, String, "fail", "fail or ignore."),
        ConfigKey::optional(
            ZERO_PAD,
            Int,
            "10",
            "Width of the zero padded offset in file names.",
        ),
    ]
}
