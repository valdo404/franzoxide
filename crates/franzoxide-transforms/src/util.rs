use franzoxide_config::ConfigMap;
use franzoxide_connect_data::{ConnectRecord, Schema, SchemaBuilder, SchemaRef, Struct, Value};

use crate::{Result, Side, TransformError};

/// The (schema, value) a transform operates on.
pub fn operating(record: &ConnectRecord, side: Side) -> (Option<&SchemaRef>, &Value) {
    match side {
        Side::Key => (record.key_schema.as_ref(), &record.key),
        Side::Value => (record.value_schema.as_ref(), &record.value),
    }
}

/// `newRecord` replacing the operated side.
pub fn with_side(
    mut record: ConnectRecord,
    side: Side,
    schema: Option<SchemaRef>,
    value: Value,
) -> ConnectRecord {
    match side {
        Side::Key => {
            record.key_schema = schema;
            record.key = value;
        }
        Side::Value => {
            record.value_schema = schema;
            record.value = value;
        }
    }
    record
}

/// `Requirements.requireStruct`.
pub fn require_struct<'a>(value: &'a Value, purpose: &str) -> Result<&'a Struct> {
    value.as_struct().ok_or_else(|| {
        TransformError::Data(format!(
            "Only Struct objects supported for [{purpose}], found: {}",
            value.type_name()
        ))
    })
}

/// `Requirements.requireMap` (string keys).
pub fn require_map<'a>(value: &'a Value, purpose: &str) -> Result<&'a Vec<(Value, Value)>> {
    match value {
        Value::Map(m) => Ok(m),
        other => Err(TransformError::Data(format!(
            "Only Map objects supported in absence of schema for [{purpose}], found: {}",
            other.type_name()
        ))),
    }
}

/// `SchemaUtil.copySchemaBasics`: a struct builder with the same metadata.
pub fn copy_struct_basics(schema: &Schema) -> SchemaBuilder {
    let mut b = SchemaBuilder::struct_();
    if let Some(n) = &schema.name {
        b = b.name(n.clone());
    }
    if let Some(v) = schema.version {
        b = b.version(v);
    }
    if let Some(d) = &schema.doc {
        b = b.doc(d.clone());
    }
    for (k, v) in &schema.parameters {
        b = b.parameter(k.clone(), v.clone());
    }
    if schema.optional {
        b = b.optional();
    }
    b
}

/// Returns a copy of `schema` made optional.
pub fn optional(schema: &SchemaRef) -> SchemaRef {
    if schema.optional {
        return schema.clone();
    }
    let mut s = (**schema).clone();
    s.optional = true;
    std::sync::Arc::new(s)
}

/// Required config value.
pub fn required<'a>(config: &'a ConfigMap, key: &str) -> Result<&'a str> {
    Ok(config.require(key)?)
}

/// Looks up a key in a string-keyed map value.
pub fn map_get<'a>(entries: &'a [(Value, Value)], key: &str) -> Option<&'a Value> {
    entries
        .iter()
        .find(|(k, _)| k.as_str() == Some(key))
        .map(|(_, v)| v)
}
