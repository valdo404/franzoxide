//! Conversions between the data model and `franzoxide.plugin.v1` messages.

use std::sync::Arc;

use franzoxide_proto::plugin::v1 as pb;
use indexmap::IndexMap;

use crate::{
    ConnectRecord, DataError, Field, Header, Headers, Result, Schema, SchemaRef, SchemaType,
    Struct, TimestampType, Value,
};

fn type_to_proto(t: SchemaType) -> pb::SchemaType {
    match t {
        SchemaType::Int8 => pb::SchemaType::Int8,
        SchemaType::Int16 => pb::SchemaType::Int16,
        SchemaType::Int32 => pb::SchemaType::Int32,
        SchemaType::Int64 => pb::SchemaType::Int64,
        SchemaType::Float32 => pb::SchemaType::Float32,
        SchemaType::Float64 => pb::SchemaType::Float64,
        SchemaType::Boolean => pb::SchemaType::Boolean,
        SchemaType::String => pb::SchemaType::String,
        SchemaType::Bytes => pb::SchemaType::Bytes,
        SchemaType::Array => pb::SchemaType::Array,
        SchemaType::Map => pb::SchemaType::Map,
        SchemaType::Struct => pb::SchemaType::Struct,
    }
}

fn type_from_proto(t: i32) -> Result<SchemaType> {
    Ok(
        match pb::SchemaType::try_from(t)
            .map_err(|_| DataError::invalid(format!("unknown schema type {t}")))?
        {
            pb::SchemaType::Int8 => SchemaType::Int8,
            pb::SchemaType::Int16 => SchemaType::Int16,
            pb::SchemaType::Int32 => SchemaType::Int32,
            pb::SchemaType::Int64 => SchemaType::Int64,
            pb::SchemaType::Float32 => SchemaType::Float32,
            pb::SchemaType::Float64 => SchemaType::Float64,
            pb::SchemaType::Boolean => SchemaType::Boolean,
            pb::SchemaType::String => SchemaType::String,
            pb::SchemaType::Bytes => SchemaType::Bytes,
            pb::SchemaType::Array => SchemaType::Array,
            pb::SchemaType::Map => SchemaType::Map,
            pb::SchemaType::Struct => SchemaType::Struct,
            pb::SchemaType::Unspecified => {
                return Err(DataError::invalid("unspecified schema type"));
            }
        },
    )
}

pub fn schema_to_proto(s: &Schema) -> pb::Schema {
    pb::Schema {
        r#type: type_to_proto(s.schema_type) as i32,
        optional: s.optional,
        default_value: s.default_value.as_ref().map(value_to_proto),
        name: s.name.clone(),
        version: s.version,
        doc: s.doc.clone(),
        parameters: s
            .parameters
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect(),
        fields: s
            .fields
            .iter()
            .map(|f| pb::Field {
                name: f.name.clone(),
                schema: Some(schema_to_proto(&f.schema)),
            })
            .collect(),
        key_schema: s
            .key_schema
            .as_deref()
            .map(|k| Box::new(schema_to_proto(k))),
        value_schema: s
            .value_schema
            .as_deref()
            .map(|v| Box::new(schema_to_proto(v))),
    }
}

pub fn schema_from_proto(s: &pb::Schema) -> Result<SchemaRef> {
    let schema_type = type_from_proto(s.r#type)?;
    let mut fields = Vec::with_capacity(s.fields.len());
    for (index, f) in s.fields.iter().enumerate() {
        let fs = f
            .schema
            .as_ref()
            .ok_or_else(|| DataError::invalid(format!("field `{}` has no schema", f.name)))?;
        fields.push(Field {
            name: f.name.clone(),
            index,
            schema: schema_from_proto(fs)?,
        });
    }
    let key_schema = s.key_schema.as_deref().map(schema_from_proto).transpose()?;
    let value_schema = s
        .value_schema
        .as_deref()
        .map(schema_from_proto)
        .transpose()?;
    let mut schema = Schema {
        schema_type,
        optional: s.optional,
        default_value: None,
        name: s.name.clone(),
        version: s.version,
        doc: s.doc.clone(),
        // Proto maps are unordered: sort for determinism.
        parameters: {
            let mut p: Vec<_> = s.parameters.iter().collect();
            p.sort();
            p.into_iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect::<IndexMap<_, _>>()
        },
        fields,
        key_schema,
        value_schema,
    };
    if let Some(d) = &s.default_value {
        let tmp = Arc::new(schema.clone());
        schema.default_value = Some(value_from_proto(d, Some(&tmp))?);
    }
    Ok(Arc::new(schema))
}

pub fn value_to_proto(v: &Value) -> pb::Value {
    use pb::value::Kind;
    let kind = match v {
        Value::Null => None,
        Value::Int8(x) => Some(Kind::Int8(*x as i32)),
        Value::Int16(x) => Some(Kind::Int16(*x as i32)),
        Value::Int32(x) => Some(Kind::Int32(*x)),
        Value::Int64(x) => Some(Kind::Int64(*x)),
        Value::Float32(x) => Some(Kind::Float32(*x)),
        Value::Float64(x) => Some(Kind::Float64(*x)),
        Value::Boolean(x) => Some(Kind::Boolean(*x)),
        Value::String(x) => Some(Kind::String(x.clone())),
        Value::Bytes(x) => Some(Kind::Bytes(x.clone())),
        Value::Array(items) => Some(Kind::Array(pb::ArrayValue {
            items: items.iter().map(value_to_proto).collect(),
        })),
        Value::Map(entries) => Some(Kind::Map(pb::MapValue {
            entries: entries
                .iter()
                .map(|(k, v)| pb::MapEntry {
                    key: Some(value_to_proto(k)),
                    value: Some(value_to_proto(v)),
                })
                .collect(),
        })),
        Value::Struct(s) => Some(Kind::Struct(pb::StructValue {
            fields: s.values().iter().map(value_to_proto).collect(),
        })),
    };
    pb::Value { kind }
}

/// Converts a proto value. The schema is required to decode structs and is
/// used to pick the element schemas of arrays and maps.
pub fn value_from_proto(v: &pb::Value, schema: Option<&SchemaRef>) -> Result<Value> {
    use pb::value::Kind;
    let Some(kind) = &v.kind else {
        return Ok(Value::Null);
    };
    Ok(match kind {
        Kind::Int8(x) => Value::Int8(*x as i8),
        Kind::Int16(x) => Value::Int16(*x as i16),
        Kind::Int32(x) => Value::Int32(*x),
        Kind::Int64(x) => Value::Int64(*x),
        Kind::Float32(x) => Value::Float32(*x),
        Kind::Float64(x) => Value::Float64(*x),
        Kind::Boolean(x) => Value::Boolean(*x),
        Kind::String(x) => Value::String(x.clone()),
        Kind::Bytes(x) => Value::Bytes(x.clone()),
        Kind::Array(a) => {
            let vs = schema.and_then(|s| s.value_schema.as_ref());
            Value::Array(
                a.items
                    .iter()
                    .map(|i| value_from_proto(i, vs))
                    .collect::<Result<_>>()?,
            )
        }
        Kind::Map(m) => {
            let ks = schema.and_then(|s| s.key_schema.as_ref());
            let vs = schema.and_then(|s| s.value_schema.as_ref());
            Value::Map(
                m.entries
                    .iter()
                    .map(|e| {
                        let k = e
                            .key
                            .as_ref()
                            .map_or(Ok(Value::Null), |k| value_from_proto(k, ks))?;
                        let v = e
                            .value
                            .as_ref()
                            .map_or(Ok(Value::Null), |v| value_from_proto(v, vs))?;
                        Ok((k, v))
                    })
                    .collect::<Result<_>>()?,
            )
        }
        Kind::Struct(sv) => {
            let schema = schema
                .filter(|s| s.schema_type == SchemaType::Struct)
                .ok_or_else(|| DataError::invalid("struct value without struct schema"))?;
            let values = sv
                .fields
                .iter()
                .zip(schema.fields.iter())
                .map(|(v, f)| value_from_proto(v, Some(&f.schema)))
                .collect::<Result<Vec<_>>>()?;
            Value::Struct(Struct::from_values(schema.clone(), values)?)
        }
    })
}

fn opt_value_to_proto(v: &Value) -> Option<pb::Value> {
    (!v.is_null()).then(|| value_to_proto(v))
}

pub fn record_to_proto(r: &ConnectRecord) -> pb::ConnectRecord {
    pb::ConnectRecord {
        topic: r.topic.clone(),
        kafka_partition: r.kafka_partition,
        key_schema: r.key_schema.as_deref().map(schema_to_proto),
        key: opt_value_to_proto(&r.key),
        value_schema: r.value_schema.as_deref().map(schema_to_proto),
        value: opt_value_to_proto(&r.value),
        timestamp: r.timestamp,
        headers: r
            .headers
            .iter()
            .map(|h| pb::Header {
                key: h.key.clone(),
                schema: h.schema.as_deref().map(schema_to_proto),
                value: Some(value_to_proto(&h.value)),
            })
            .collect(),
        kafka_offset: r.kafka_offset,
        timestamp_type: match r.timestamp_type {
            TimestampType::NoTimestampType => pb::TimestampType::NoTimestampType,
            TimestampType::CreateTime => pb::TimestampType::CreateTime,
            TimestampType::LogAppendTime => pb::TimestampType::LogAppendTime,
        } as i32,
        source_partition: r.source_partition.as_ref().map(value_to_proto),
        source_offset: r.source_offset.as_ref().map(value_to_proto),
    }
}

pub fn record_from_proto(r: &pb::ConnectRecord) -> Result<ConnectRecord> {
    let key_schema = r.key_schema.as_ref().map(schema_from_proto).transpose()?;
    let value_schema = r.value_schema.as_ref().map(schema_from_proto).transpose()?;
    let key = r.key.as_ref().map_or(Ok(Value::Null), |k| {
        value_from_proto(k, key_schema.as_ref())
    })?;
    let value = r.value.as_ref().map_or(Ok(Value::Null), |v| {
        value_from_proto(v, value_schema.as_ref())
    })?;
    let mut headers = Headers::new();
    for h in &r.headers {
        let schema = h.schema.as_ref().map(schema_from_proto).transpose()?;
        let value = h
            .value
            .as_ref()
            .map_or(Ok(Value::Null), |v| value_from_proto(v, schema.as_ref()))?;
        headers.0.push(Header {
            key: h.key.clone(),
            schema,
            value,
        });
    }
    Ok(ConnectRecord {
        topic: r.topic.clone(),
        kafka_partition: r.kafka_partition,
        key_schema,
        key,
        value_schema,
        value,
        timestamp: r.timestamp,
        headers,
        kafka_offset: r.kafka_offset,
        timestamp_type: match pb::TimestampType::try_from(r.timestamp_type) {
            Ok(pb::TimestampType::CreateTime) => TimestampType::CreateTime,
            Ok(pb::TimestampType::LogAppendTime) => TimestampType::LogAppendTime,
            _ => TimestampType::NoTimestampType,
        },
        source_partition: r
            .source_partition
            .as_ref()
            .map(|v| value_from_proto(v, None))
            .transpose()?,
        source_offset: r
            .source_offset
            .as_ref()
            .map(|v| value_from_proto(v, None))
            .transpose()?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{SchemaBuilder, logical};

    #[test]
    fn record_round_trip() {
        let schema = SchemaBuilder::struct_()
            .name("com.example.Order")
            .field("id", Schema::int64())
            .field("amount", logical::decimal_schema(2))
            .field(
                "tags",
                SchemaBuilder::array(Schema::string()).optional().build(),
            )
            .field(
                "attrs",
                SchemaBuilder::map(Schema::string(), Schema::int32()).build(),
            )
            .build();
        let mut s = Struct::new(schema.clone());
        s.put("id", 7i64).unwrap();
        s.put("amount", Value::Bytes(vec![0x04, 0xD2])).unwrap();
        s.put("attrs", Value::string_map([("a", Value::Int32(1))]))
            .unwrap();
        let mut rec = ConnectRecord::new("orders", Value::Struct(s));
        rec.value_schema = Some(schema);
        rec.kafka_partition = Some(3);
        rec.kafka_offset = 99;
        rec.timestamp = Some(1_700_000_000_000);
        rec.timestamp_type = TimestampType::CreateTime;
        rec.headers.add("h", Some(Schema::string()), "v".into());
        rec.source_partition = Some(Value::string_map([("file", "x".into())]));

        let back = record_from_proto(&record_to_proto(&rec)).unwrap();
        assert_eq!(back, rec);
    }
}
