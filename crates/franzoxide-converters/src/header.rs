//! `org.apache.kafka.connect.storage.SimpleHeaderConverter`.

use franzoxide_connect_data::json::value_to_json;
use franzoxide_connect_data::{Schema, SchemaRef, Value};

use crate::{ConverterError, HeaderConverter, Result, SchemaAndValue};

/// Serializes header values as strings and infers types when reading them
/// back (`Values.parseString`): booleans, the narrowest integer type that fits,
/// doubles, otherwise strings.
#[derive(Debug, Clone, Default)]
pub struct SimpleHeaderConverter;

impl SimpleHeaderConverter {
    /// `Values.parseString` (scalar subset).
    pub fn parse_string(s: &str) -> SchemaAndValue {
        if s.is_empty() {
            return SchemaAndValue::new(Some(Schema::string()), Value::String(String::new()));
        }
        let t = s.trim();
        if t.eq_ignore_ascii_case("true") || t.eq_ignore_ascii_case("false") {
            return SchemaAndValue::new(
                Some(Schema::boolean()),
                Value::Boolean(t.eq_ignore_ascii_case("true")),
            );
        }
        if let Ok(i) = t.parse::<i64>() {
            return if let Ok(v) = i8::try_from(i) {
                SchemaAndValue::new(Some(Schema::int8()), Value::Int8(v))
            } else if let Ok(v) = i16::try_from(i) {
                SchemaAndValue::new(Some(Schema::int16()), Value::Int16(v))
            } else if let Ok(v) = i32::try_from(i) {
                SchemaAndValue::new(Some(Schema::int32()), Value::Int32(v))
            } else {
                SchemaAndValue::new(Some(Schema::int64()), Value::Int64(i))
            };
        }
        if t.contains(['.', 'e', 'E'])
            && let Ok(f) = t.parse::<f64>()
            && f.is_finite()
        {
            return SchemaAndValue::new(Some(Schema::float64()), Value::Float64(f));
        }
        SchemaAndValue::new(Some(Schema::string()), Value::String(s.to_owned()))
    }

    /// `Values.convertToString`.
    pub fn to_string_value(value: &Value) -> String {
        match value {
            Value::Array(_) | Value::Map(_) | Value::Struct(_) => value_to_json(value).to_string(),
            other => other.to_string(),
        }
    }
}

impl HeaderConverter for SimpleHeaderConverter {
    fn from_connect_header(
        &self,
        _topic: &str,
        _key: &str,
        _schema: Option<&SchemaRef>,
        value: &Value,
    ) -> Result<Option<Vec<u8>>> {
        if value.is_null() {
            return Ok(None);
        }
        Ok(Some(Self::to_string_value(value).into_bytes()))
    }

    fn to_connect_header(
        &self,
        _topic: &str,
        _key: &str,
        data: Option<&[u8]>,
    ) -> Result<SchemaAndValue> {
        let Some(b) = data else {
            return Ok(SchemaAndValue::null());
        };
        let s = std::str::from_utf8(b).map_err(|e| ConverterError::data(e.to_string()))?;
        Ok(Self::parse_string(s))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn infers_types() {
        assert_eq!(
            SimpleHeaderConverter::parse_string("12").value,
            Value::Int8(12)
        );
        assert_eq!(
            SimpleHeaderConverter::parse_string("1000").value,
            Value::Int16(1000)
        );
        assert_eq!(
            SimpleHeaderConverter::parse_string("true").value,
            Value::Boolean(true)
        );
        assert_eq!(
            SimpleHeaderConverter::parse_string("1.5").value,
            Value::Float64(1.5)
        );
        assert_eq!(
            SimpleHeaderConverter::parse_string("abc").value,
            Value::String("abc".into())
        );
    }
}
