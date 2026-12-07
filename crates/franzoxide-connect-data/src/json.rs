//! Schemaless conversion between Connect values and JSON, with the semantics of
//! `JsonConverter` when `schemas.enable=false`. Also used to store source
//! partitions and offsets in the offsets topic.

use base64::Engine as _;
use serde_json::{Map, Number, Value as Json};

use crate::Value;

/// Converts schemaless JSON to a Connect value: integers become `Int64`, other
/// numbers `Float64`, objects string-keyed maps, arrays lists.
pub fn json_to_value(json: &Json) -> Value {
    match json {
        Json::Null => Value::Null,
        Json::Bool(b) => Value::Boolean(*b),
        Json::Number(n) => {
            if let Some(i) = n.as_i64() {
                Value::Int64(i)
            } else {
                Value::Float64(n.as_f64().unwrap_or(f64::NAN))
            }
        }
        Json::String(s) => Value::String(s.clone()),
        Json::Array(items) => Value::Array(items.iter().map(json_to_value).collect()),
        Json::Object(obj) => Value::Map(
            obj.iter()
                .map(|(k, v)| (Value::String(k.clone()), json_to_value(v)))
                .collect(),
        ),
    }
}

/// Converts a Connect value to JSON without schema information. Bytes are
/// base64 encoded, structs become objects, maps with non-string keys become
/// arrays of `[key, value]` pairs (as `JsonConverter` does).
pub fn value_to_json(value: &Value) -> Json {
    match value {
        Value::Null => Json::Null,
        Value::Int8(v) => Json::from(*v),
        Value::Int16(v) => Json::from(*v),
        Value::Int32(v) => Json::from(*v),
        Value::Int64(v) => Json::from(*v),
        Value::Float32(v) => float(*v as f64),
        Value::Float64(v) => float(*v),
        Value::Boolean(v) => Json::Bool(*v),
        Value::String(v) => Json::String(v.clone()),
        Value::Bytes(v) => Json::String(base64::engine::general_purpose::STANDARD.encode(v)),
        Value::Array(items) => Json::Array(items.iter().map(value_to_json).collect()),
        Value::Map(entries) => {
            if entries.iter().all(|(k, _)| matches!(k, Value::String(_))) {
                let mut obj = Map::new();
                for (k, v) in entries {
                    if let Value::String(k) = k {
                        obj.insert(k.clone(), value_to_json(v));
                    }
                }
                Json::Object(obj)
            } else {
                Json::Array(
                    entries
                        .iter()
                        .map(|(k, v)| Json::Array(vec![value_to_json(k), value_to_json(v)]))
                        .collect(),
                )
            }
        }
        Value::Struct(s) => {
            let mut obj = Map::new();
            for f in &s.schema().fields {
                obj.insert(f.name.clone(), value_to_json(&s.values()[f.index]));
            }
            Json::Object(obj)
        }
    }
}

fn float(v: f64) -> Json {
    Number::from_f64(v).map_or(Json::Null, Json::Number)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trips_offsets_like_maps() {
        let json: Json = serde_json::from_str(r#"{"filename":"/tmp/a","position":42}"#).unwrap();
        let v = json_to_value(&json);
        assert_eq!(v.map_get("position"), Some(&Value::Int64(42)));
        assert_eq!(value_to_json(&v), json);
    }
}
