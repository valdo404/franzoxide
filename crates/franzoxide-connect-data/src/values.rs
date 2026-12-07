//! Helpers from `org.apache.kafka.connect.data.Values`.

use crate::json::value_to_json;
use crate::{Schema, SchemaRef, Value};

/// `Values.parseString` (scalar subset): booleans, the narrowest integer type
/// that fits, doubles, otherwise the string itself.
pub fn parse_string(s: &str) -> (SchemaRef, Value) {
    if s.is_empty() {
        return (Schema::string(), Value::String(String::new()));
    }
    let t = s.trim();
    if t.eq_ignore_ascii_case("true") || t.eq_ignore_ascii_case("false") {
        return (
            Schema::boolean(),
            Value::Boolean(t.eq_ignore_ascii_case("true")),
        );
    }
    if let Ok(i) = t.parse::<i64>() {
        return if let Ok(v) = i8::try_from(i) {
            (Schema::int8(), Value::Int8(v))
        } else if let Ok(v) = i16::try_from(i) {
            (Schema::int16(), Value::Int16(v))
        } else if let Ok(v) = i32::try_from(i) {
            (Schema::int32(), Value::Int32(v))
        } else {
            (Schema::int64(), Value::Int64(i))
        };
    }
    if t.contains(['.', 'e', 'E'])
        && let Ok(f) = t.parse::<f64>()
        && f.is_finite()
    {
        return (Schema::float64(), Value::Float64(f));
    }
    (Schema::string(), Value::String(s.to_owned()))
}

/// `Values.convertToString`.
pub fn convert_to_string(value: &Value) -> String {
    match value {
        Value::Array(_) | Value::Map(_) | Value::Struct(_) => value_to_json(value).to_string(),
        other => other.to_string(),
    }
}
