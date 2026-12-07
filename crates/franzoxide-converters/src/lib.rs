//! Kafka Connect converters implemented in Rust.
//!
//! Converters translate between Kafka record bytes and Connect data. They are
//! selected by their Java class name (or a short alias) so that existing
//! connector configurations work unchanged.

pub mod avro;
mod header;
mod json;
pub mod jsonschema;
pub mod protobuf;
pub mod registry;
mod simple;

use std::sync::Arc;

use async_trait::async_trait;
use franzoxide_config::ConfigMap;
use franzoxide_connect_data::{Headers, SchemaRef, Value};
use thiserror::Error;

pub use header::SimpleHeaderConverter;
pub use json::JsonConverter;
pub use jsonschema::JsonSchemaConverter;
pub use protobuf::ProtobufConverter;
pub use simple::{ByteArrayConverter, NumberConverter, NumberKind, StringConverter};

/// Conversion failure (`DataException` / `SerializationException`).
#[derive(Debug, Error, Clone)]
pub enum ConverterError {
    #[error("{0}")]
    Data(String),
    #[error("configuration error: {0}")]
    Config(String),
    #[error("schema registry error: {0}")]
    Registry(String),
}

impl ConverterError {
    pub fn data(msg: impl Into<String>) -> Self {
        ConverterError::Data(msg.into())
    }
}

impl From<franzoxide_connect_data::DataError> for ConverterError {
    fn from(e: franzoxide_connect_data::DataError) -> Self {
        ConverterError::Data(e.to_string())
    }
}

pub type Result<T, E = ConverterError> = std::result::Result<T, E>;

/// A schema and a value (`SchemaAndValue`).
#[derive(Debug, Clone, PartialEq, Default)]
pub struct SchemaAndValue {
    pub schema: Option<SchemaRef>,
    pub value: Value,
}

impl SchemaAndValue {
    pub fn new(schema: Option<SchemaRef>, value: Value) -> Self {
        SchemaAndValue { schema, value }
    }

    pub fn null() -> Self {
        Self::default()
    }
}

/// `org.apache.kafka.connect.storage.Converter`.
#[allow(clippy::wrong_self_convention)] // Method names mirror the Java API.
#[async_trait]
pub trait Converter: Send + Sync {
    /// Serializes Connect data. `None` means a null Kafka key/value.
    async fn from_connect_data(
        &self,
        topic: &str,
        headers: &Headers,
        schema: Option<&SchemaRef>,
        value: &Value,
    ) -> Result<Option<Vec<u8>>>;

    /// Deserializes Kafka bytes. `None` is a null key/value (tombstone).
    async fn to_connect_data(
        &self,
        topic: &str,
        headers: &Headers,
        data: Option<&[u8]>,
    ) -> Result<SchemaAndValue>;
}

/// `org.apache.kafka.connect.storage.HeaderConverter`.
#[allow(clippy::wrong_self_convention)]
pub trait HeaderConverter: Send + Sync {
    fn from_connect_header(
        &self,
        topic: &str,
        key: &str,
        schema: Option<&SchemaRef>,
        value: &Value,
    ) -> Result<Option<Vec<u8>>>;

    fn to_connect_header(
        &self,
        topic: &str,
        key: &str,
        data: Option<&[u8]>,
    ) -> Result<SchemaAndValue>;
}

/// Known converter classes and their short aliases.
pub const CONVERTER_CLASSES: &[(&str, &str)] = &[
    (
        "org.apache.kafka.connect.json.JsonConverter",
        "JsonConverter",
    ),
    (
        "org.apache.kafka.connect.storage.StringConverter",
        "StringConverter",
    ),
    (
        "org.apache.kafka.connect.converters.ByteArrayConverter",
        "ByteArrayConverter",
    ),
    (
        "org.apache.kafka.connect.converters.ShortConverter",
        "ShortConverter",
    ),
    (
        "org.apache.kafka.connect.converters.IntegerConverter",
        "IntegerConverter",
    ),
    (
        "org.apache.kafka.connect.converters.LongConverter",
        "LongConverter",
    ),
    (
        "org.apache.kafka.connect.converters.FloatConverter",
        "FloatConverter",
    ),
    (
        "org.apache.kafka.connect.converters.DoubleConverter",
        "DoubleConverter",
    ),
    (
        "org.apache.kafka.connect.converters.BooleanConverter",
        "BooleanConverter",
    ),
    ("io.confluent.connect.avro.AvroConverter", "AvroConverter"),
    (
        "io.confluent.connect.json.JsonSchemaConverter",
        "JsonSchemaConverter",
    ),
    (
        "io.confluent.connect.protobuf.ProtobufConverter",
        "ProtobufConverter",
    ),
];

fn canonical(class: &str) -> Option<&'static str> {
    CONVERTER_CLASSES
        .iter()
        .find(|(full, alias)| *full == class || *alias == class)
        .map(|(full, _)| *full)
}

/// Whether a native implementation exists for this converter class.
pub fn is_supported(class: &str) -> bool {
    canonical(class).is_some()
}

/// Instantiates and configures a converter (`Converter.configure(configs, isKey)`).
/// `config` holds the converter settings with the `key.converter.` /
/// `value.converter.` prefix stripped.
pub fn create_converter(
    class: &str,
    config: &ConfigMap,
    is_key: bool,
) -> Result<Arc<dyn Converter>> {
    let Some(full) = canonical(class) else {
        return Err(ConverterError::Config(format!(
            "Class {class} could not be found (no native implementation)"
        )));
    };
    Ok(match full {
        "org.apache.kafka.connect.json.JsonConverter" => {
            Arc::new(JsonConverter::configure(config, is_key)?)
        }
        "org.apache.kafka.connect.storage.StringConverter" => {
            Arc::new(StringConverter::configure(config, is_key)?)
        }
        "org.apache.kafka.connect.converters.ByteArrayConverter" => Arc::new(ByteArrayConverter),
        "org.apache.kafka.connect.converters.ShortConverter" => {
            Arc::new(NumberConverter::new(NumberKind::Short))
        }
        "org.apache.kafka.connect.converters.IntegerConverter" => {
            Arc::new(NumberConverter::new(NumberKind::Integer))
        }
        "org.apache.kafka.connect.converters.LongConverter" => {
            Arc::new(NumberConverter::new(NumberKind::Long))
        }
        "org.apache.kafka.connect.converters.FloatConverter" => {
            Arc::new(NumberConverter::new(NumberKind::Float))
        }
        "org.apache.kafka.connect.converters.DoubleConverter" => {
            Arc::new(NumberConverter::new(NumberKind::Double))
        }
        "org.apache.kafka.connect.converters.BooleanConverter" => {
            Arc::new(NumberConverter::new(NumberKind::Boolean))
        }
        "io.confluent.connect.avro.AvroConverter" => {
            Arc::new(avro::AvroConverter::configure(config, is_key)?)
        }
        "io.confluent.connect.json.JsonSchemaConverter" => {
            Arc::new(jsonschema::JsonSchemaConverter::configure(config, is_key)?)
        }
        "io.confluent.connect.protobuf.ProtobufConverter" => {
            Arc::new(protobuf::ProtobufConverter::configure(config, is_key)?)
        }
        _ => unreachable!("canonical() only returns known classes"),
    })
}

/// Instantiates a header converter.
pub fn create_header_converter(
    class: &str,
    config: &ConfigMap,
) -> Result<Arc<dyn HeaderConverter>> {
    match class {
        "org.apache.kafka.connect.storage.SimpleHeaderConverter" | "SimpleHeaderConverter" => {
            Ok(Arc::new(SimpleHeaderConverter))
        }
        "org.apache.kafka.connect.storage.StringConverter" | "StringConverter" => {
            Ok(Arc::new(StringConverter::configure(config, false)?))
        }
        "org.apache.kafka.connect.json.JsonConverter" | "JsonConverter" => {
            Ok(Arc::new(JsonConverter::configure(config, false)?))
        }
        "org.apache.kafka.connect.converters.ByteArrayConverter" | "ByteArrayConverter" => {
            Ok(Arc::new(ByteArrayConverter))
        }
        other => Err(ConverterError::Config(format!(
            "Header converter {other} has no native implementation"
        ))),
    }
}
