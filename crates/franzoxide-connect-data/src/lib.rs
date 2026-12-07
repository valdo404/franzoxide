//! Kafka Connect data model.
//!
//! This crate mirrors `org.apache.kafka.connect.data` and the record classes of
//! Kafka Connect closely enough that converters, transforms and connectors can
//! be ported from Java with the same semantics.

mod error;
pub mod json;
pub mod logical;
mod proto;
mod record;
mod schema;
mod value;
pub mod values;

pub use error::DataError;
pub use proto::{record_from_proto, record_to_proto, schema_from_proto, schema_to_proto};
pub use proto::{value_from_proto, value_to_proto};
pub use record::{ConnectRecord, Header, Headers, TimestampType, TopicPartition};
pub use schema::{Field, Schema, SchemaBuilder, SchemaRef, SchemaType};
pub use value::{Struct, Value};

/// Result alias for this crate.
pub type Result<T, E = DataError> = std::result::Result<T, E>;
