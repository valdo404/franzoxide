//! `org.apache.kafka.connect.storage.SimpleHeaderConverter`.

use franzoxide_connect_data::{SchemaRef, Value, values};

use crate::{ConverterError, HeaderConverter, Result, SchemaAndValue};

/// Serializes header values as strings and infers types when reading them
/// back (`Values.parseString`): booleans, the narrowest integer type that fits,
/// doubles, otherwise strings.
#[derive(Debug, Clone, Default)]
pub struct SimpleHeaderConverter;

impl SimpleHeaderConverter {
    /// `Values.parseString` (scalar subset).
    pub fn parse_string(s: &str) -> SchemaAndValue {
        let (schema, value) = values::parse_string(s);
        SchemaAndValue::new(Some(schema), value)
    }

    /// `Values.convertToString`.
    pub fn to_string_value(value: &Value) -> String {
        values::convert_to_string(value)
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
