//! Connect schemas to BigQuery table schemas, and values to `insertAll`
//! rows, with the conventions of the WePay connector: maps are repeated
//! `{key, value}` records, timestamps `yyyy-MM-dd HH:mm:ss.SSS` in UTC,
//! bytes in base64, decimals as `NUMERIC` (`BIGNUMERIC` past 9 digits of
//! scale).

use base64::Engine as _;
use chrono::{DateTime, NaiveTime};
use franzoxide_connect_data::{Schema, SchemaType, Value, logical};
use gcp_bigquery_client::model::field_type::FieldType;
use gcp_bigquery_client::model::table_field_schema::TableFieldSchema;
use serde_json::{Map, Value as Json};

pub const NULLABLE: &str = "NULLABLE";
pub const REQUIRED: &str = "REQUIRED";
pub const REPEATED: &str = "REPEATED";

#[derive(Debug, Clone, Copy, Default)]
pub struct Naming {
    pub sanitize: bool,
}

impl Naming {
    pub fn name(&self, name: &str) -> String {
        if self.sanitize {
            crate::config::sanitize(name)
        } else {
            name.to_owned()
        }
    }
}

/// Columns of a struct schema.
pub fn table_fields(schema: &Schema, naming: Naming) -> Vec<TableFieldSchema> {
    if schema.schema_type == SchemaType::Struct {
        schema
            .fields
            .iter()
            .map(|f| field(&naming.name(&f.name), &f.schema, naming))
            .collect()
    } else {
        vec![field("value", schema, naming)]
    }
}

pub fn field(name: &str, schema: &Schema, naming: Naming) -> TableFieldSchema {
    let (mut f, repeated) = match schema.schema_type {
        SchemaType::Array => {
            let item = schema.value_schema.as_deref().expect("array item schema");
            // BigQuery has no arrays of arrays: wrap them in records.
            let f = if item.schema_type == SchemaType::Array {
                TableFieldSchema::record(name, vec![field("value", item, naming)])
            } else {
                field(name, item, naming)
            };
            (f, true)
        }
        SchemaType::Map => {
            let k = schema.key_schema.as_deref().expect("map key schema");
            let v = schema.value_schema.as_deref().expect("map value schema");
            (
                TableFieldSchema::record(
                    name,
                    vec![field("key", k, naming), field("value", v, naming)],
                ),
                true,
            )
        }
        _ => (TableFieldSchema::new(name, primitive_type(schema)), false),
    };
    if schema.schema_type == SchemaType::Struct {
        f.fields = Some(table_fields(schema, naming));
    }
    f.mode = Some(
        if repeated {
            REPEATED
        } else if schema.optional {
            NULLABLE
        } else {
            REQUIRED
        }
        .to_owned(),
    );
    if let Some(doc) = &schema.doc {
        f.description = Some(doc.clone());
    }
    f
}

fn primitive_type(schema: &Schema) -> FieldType {
    match logical::logical_name(schema) {
        Some(logical::DECIMAL) => {
            return if logical::decimal_scale(schema).unwrap_or(0) > 9 {
                FieldType::Bignumeric
            } else {
                FieldType::Numeric
            };
        }
        Some(logical::DATE) => return FieldType::Date,
        Some(logical::TIME) => return FieldType::Time,
        Some(logical::TIMESTAMP) => return FieldType::Timestamp,
        _ => {}
    }
    match schema.schema_type {
        SchemaType::Int8 | SchemaType::Int16 | SchemaType::Int32 | SchemaType::Int64 => {
            FieldType::Integer
        }
        SchemaType::Float32 | SchemaType::Float64 => FieldType::Float,
        SchemaType::Boolean => FieldType::Boolean,
        SchemaType::String => FieldType::String,
        SchemaType::Bytes => FieldType::Bytes,
        SchemaType::Struct => FieldType::Record,
        SchemaType::Array | SchemaType::Map => unreachable!("handled by field"),
    }
}

/// A row of `insertAll`: the value of a record with its schema, or a
/// schemaless value (maps become objects).
pub fn row(schema: Option<&Schema>, value: &Value, naming: Naming) -> Result<Json, String> {
    match (schema, value) {
        (Some(s), Value::Struct(_)) => Ok(json(Some(s), value, naming)),
        (Some(s), _) if s.schema_type != SchemaType::Struct => {
            let mut row = Map::new();
            row.insert("value".into(), json(Some(s), value, naming));
            Ok(Json::Object(row))
        }
        (None, Value::Map(_)) | (None, Value::Struct(_)) => Ok(json(None, value, naming)),
        (_, other) => Err(format!(
            "BigQuery rows must be structs or maps, not {}",
            other.type_name()
        )),
    }
}

/// A value in the JSON encoding of `insertAll`.
pub fn json(schema: Option<&Schema>, value: &Value, naming: Naming) -> Json {
    if value.is_null() {
        return Json::Null;
    }
    if let Some(s) = schema {
        match logical::logical_name(s) {
            Some(logical::DECIMAL) => {
                if let Value::Bytes(b) = value {
                    let scale = logical::decimal_scale(s).unwrap_or(0);
                    return Json::String(logical::Decimal::from_bytes(b, scale).to_plain_string());
                }
            }
            Some(logical::DATE) => {
                if let Some(d) = value
                    .as_i64()
                    .and_then(|d| logical::date_to_naive(d as i32))
                {
                    return Json::String(d.format("%Y-%m-%d").to_string());
                }
            }
            Some(logical::TIME) => {
                if let Some(ms) = value.as_i64() {
                    let t = NaiveTime::from_num_seconds_from_midnight_opt(
                        (ms / 1000) as u32,
                        ((ms % 1000) * 1_000_000) as u32,
                    );
                    if let Some(t) = t {
                        return Json::String(t.format("%H:%M:%S%.3f").to_string());
                    }
                }
            }
            Some(logical::TIMESTAMP) => {
                if let Some(ts) = value.as_i64().and_then(DateTime::from_timestamp_millis) {
                    return Json::String(ts.format("%Y-%m-%d %H:%M:%S%.3f").to_string());
                }
            }
            _ => {}
        }
    }
    match value {
        Value::Null => Json::Null,
        Value::Int8(v) => (*v).into(),
        Value::Int16(v) => (*v).into(),
        Value::Int32(v) => (*v).into(),
        Value::Int64(v) => (*v).into(),
        Value::Float32(v) => {
            serde_json::Number::from_f64(*v as f64).map_or(Json::Null, Json::Number)
        }
        Value::Float64(v) => serde_json::Number::from_f64(*v).map_or(Json::Null, Json::Number),
        Value::Boolean(v) => (*v).into(),
        Value::String(v) => v.clone().into(),
        Value::Bytes(b) => base64::engine::general_purpose::STANDARD.encode(b).into(),
        Value::Array(items) => {
            let item = schema.and_then(|s| s.value_schema.as_deref());
            let nested = item.is_some_and(|i| i.schema_type == SchemaType::Array);
            Json::Array(
                items
                    .iter()
                    .map(|v| {
                        let j = json(item, v, naming);
                        if nested {
                            let mut o = Map::new();
                            o.insert("value".into(), j);
                            Json::Object(o)
                        } else {
                            j
                        }
                    })
                    .collect(),
            )
        }
        Value::Map(entries) => match schema {
            Some(s) => {
                let (k, v) = (s.key_schema.as_deref(), s.value_schema.as_deref());
                Json::Array(
                    entries
                        .iter()
                        .map(|(key, value)| {
                            let mut o = Map::new();
                            o.insert("key".into(), json(k, key, naming));
                            o.insert("value".into(), json(v, value, naming));
                            Json::Object(o)
                        })
                        .collect(),
                )
            }
            None => Json::Object(
                entries
                    .iter()
                    .map(|(k, v)| {
                        let key = match k {
                            Value::String(s) => s.clone(),
                            other => {
                                franzoxide_connect_data::json::value_to_json(other).to_string()
                            }
                        };
                        (naming.name(&key), json(None, v, naming))
                    })
                    .collect(),
            ),
        },
        Value::Struct(s) => Json::Object(
            s.schema()
                .fields
                .iter()
                .zip(s.values())
                .map(|(f, v)| (naming.name(&f.name), json(Some(&f.schema), v, naming)))
                .collect(),
        ),
    }
}

/// Merges `incoming` into `current`: new fields are added as nullable (or
/// repeated) when `add` is set; required fields missing from `incoming` or
/// nullable there become nullable when `relax` is set. Returns whether the
/// schema changed.
pub fn merge(
    current: &mut Vec<TableFieldSchema>,
    incoming: &[TableFieldSchema],
    add: bool,
    relax: bool,
) -> bool {
    let mut changed = false;
    if relax {
        for f in current.iter_mut() {
            let required = f.mode.as_deref() == Some(REQUIRED);
            let still_required = incoming
                .iter()
                .any(|i| i.name == f.name && i.mode.as_deref() == Some(REQUIRED));
            if required && !still_required {
                f.mode = Some(NULLABLE.to_owned());
                changed = true;
            }
        }
    }
    for i in incoming {
        match current.iter_mut().find(|f| f.name == i.name) {
            Some(f) => {
                if let (Some(cf), Some(inf)) = (f.fields.as_mut(), i.fields.as_ref()) {
                    changed |= merge(cf, inf, add, relax);
                }
            }
            None if add => {
                let mut new = i.clone();
                if new.mode.as_deref() == Some(REQUIRED) {
                    new.mode = Some(NULLABLE.to_owned());
                }
                current.push(new);
                changed = true;
            }
            None => {}
        }
    }
    changed
}

#[cfg(test)]
mod tests {
    use super::*;
    use franzoxide_connect_data::{SchemaBuilder, Struct};

    fn order_schema() -> franzoxide_connect_data::SchemaRef {
        SchemaBuilder::struct_()
            .field("id", Schema::int64())
            .field("note", Schema::optional_string())
            .field("ts", logical::timestamp_builder().build())
            .field("price", logical::decimal_schema(2))
            .field("tags", SchemaBuilder::array(Schema::string()).build())
            .field(
                "attributes",
                SchemaBuilder::map(Schema::string(), Schema::string()).build(),
            )
            .build()
    }

    #[test]
    fn converts_schemas() {
        let fields = table_fields(&order_schema(), Naming::default());
        let modes: Vec<_> = fields
            .iter()
            .map(|f| (f.name.as_str(), f.mode.as_deref().unwrap()))
            .collect();
        assert_eq!(
            modes,
            [
                ("id", REQUIRED),
                ("note", NULLABLE),
                ("ts", REQUIRED),
                ("price", REQUIRED),
                ("tags", REPEATED),
                ("attributes", REPEATED)
            ]
        );
        assert!(matches!(fields[2].r#type, FieldType::Timestamp));
        assert!(matches!(fields[3].r#type, FieldType::Numeric));
        assert_eq!(fields[5].fields.as_ref().unwrap().len(), 2);
    }

    #[test]
    fn converts_values() {
        let schema = order_schema();
        let mut s = Struct::new(schema.clone());
        s.put("id", 7_i64).unwrap();
        s.put("ts", Value::Int64(1_700_000_000_123)).unwrap();
        s.put("price", Value::Bytes(vec![0x30, 0x39])).unwrap();
        s.put("tags", Value::Array(vec!["a".into()])).unwrap();
        s.put("attributes", Value::Map(vec![("k".into(), "v".into())]))
            .unwrap();
        let row = row(Some(&schema), &Value::Struct(s), Naming::default()).unwrap();
        assert_eq!(
            row,
            serde_json::json!({
                "id": 7, "note": null, "ts": "2023-11-14 22:13:20.123",
                "price": "123.45", "tags": ["a"],
                "attributes": [{"key": "k", "value": "v"}]
            })
        );
    }

    #[test]
    fn merges_schemas() {
        let mut current = table_fields(&order_schema(), Naming::default());
        let mut incoming = current.clone();
        incoming.retain(|f| f.name != "id");
        incoming.push(TableFieldSchema::string("channel"));
        assert!(merge(&mut current, &incoming, true, true));
        assert_eq!(current[0].mode.as_deref(), Some(NULLABLE));
        assert_eq!(current.last().unwrap().name, "channel");
        assert!(!merge(&mut current, &incoming, true, true));
    }
}
