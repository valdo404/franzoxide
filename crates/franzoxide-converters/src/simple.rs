//! `StringConverter`, `ByteArrayConverter` and the numeric converters of
//! `org.apache.kafka.connect.converters`.

use async_trait::async_trait;
use franzoxide_config::ConfigMap;
use franzoxide_connect_data::{Headers, Schema, SchemaRef, SchemaType, Value};

use crate::{Converter, ConverterError, HeaderConverter, Result, SchemaAndValue};

/// `org.apache.kafka.connect.storage.StringConverter` (UTF-8 only).
#[derive(Debug, Clone, Default)]
pub struct StringConverter;

impl StringConverter {
    pub fn configure(config: &ConfigMap, is_key: bool) -> Result<Self> {
        let which = if is_key { "serializer" } else { "deserializer" };
        for key in ["converter.encoding".to_owned(), format!("{which}.encoding")] {
            if let Some(enc) = config.get_non_blank(&key) {
                let e = enc.to_ascii_uppercase().replace('-', "");
                if e != "UTF8" {
                    return Err(ConverterError::Config(format!(
                        "unsupported encoding {enc}: only UTF-8 is supported"
                    )));
                }
            }
        }
        Ok(StringConverter)
    }

    fn encode(value: &Value) -> Option<Vec<u8>> {
        (!value.is_null()).then(|| value.to_string().into_bytes())
    }

    fn decode(data: Option<&[u8]>) -> Result<SchemaAndValue> {
        Ok(match data {
            None => SchemaAndValue::new(Some(Schema::optional_string()), Value::Null),
            Some(b) => SchemaAndValue::new(
                Some(Schema::optional_string()),
                Value::String(
                    String::from_utf8(b.to_vec())
                        .map_err(|e| ConverterError::data(format!("invalid UTF-8: {e}")))?,
                ),
            ),
        })
    }
}

#[async_trait]
impl Converter for StringConverter {
    async fn from_connect_data(
        &self,
        _topic: &str,
        _headers: &Headers,
        _schema: Option<&SchemaRef>,
        value: &Value,
    ) -> Result<Option<Vec<u8>>> {
        Ok(Self::encode(value))
    }

    async fn to_connect_data(
        &self,
        _topic: &str,
        _headers: &Headers,
        data: Option<&[u8]>,
    ) -> Result<SchemaAndValue> {
        Self::decode(data)
    }
}

impl HeaderConverter for StringConverter {
    fn from_connect_header(
        &self,
        _topic: &str,
        _key: &str,
        _schema: Option<&SchemaRef>,
        value: &Value,
    ) -> Result<Option<Vec<u8>>> {
        Ok(Self::encode(value))
    }

    fn to_connect_header(
        &self,
        _topic: &str,
        _key: &str,
        data: Option<&[u8]>,
    ) -> Result<SchemaAndValue> {
        Self::decode(data)
    }
}

/// `org.apache.kafka.connect.converters.ByteArrayConverter`.
#[derive(Debug, Clone, Default)]
pub struct ByteArrayConverter;

impl ByteArrayConverter {
    fn encode(schema: Option<&SchemaRef>, value: &Value) -> Result<Option<Vec<u8>>> {
        if let Some(s) = schema
            && s.schema_type != SchemaType::Bytes
        {
            return Err(ConverterError::data(format!(
                "Invalid schema type for ByteArrayConverter: {}",
                s.schema_type
            )));
        }
        match value {
            Value::Null => Ok(None),
            Value::Bytes(b) => Ok(Some(b.clone())),
            other => Err(ConverterError::data(format!(
                "ByteArrayConverter is not compatible with objects of type {}",
                other.type_name()
            ))),
        }
    }

    fn decode(data: Option<&[u8]>) -> SchemaAndValue {
        SchemaAndValue::new(
            Some(Schema::optional_bytes()),
            data.map_or(Value::Null, |b| Value::Bytes(b.to_vec())),
        )
    }
}

#[async_trait]
impl Converter for ByteArrayConverter {
    async fn from_connect_data(
        &self,
        _topic: &str,
        _headers: &Headers,
        schema: Option<&SchemaRef>,
        value: &Value,
    ) -> Result<Option<Vec<u8>>> {
        Self::encode(schema, value)
    }

    async fn to_connect_data(
        &self,
        _topic: &str,
        _headers: &Headers,
        data: Option<&[u8]>,
    ) -> Result<SchemaAndValue> {
        Ok(Self::decode(data))
    }
}

impl HeaderConverter for ByteArrayConverter {
    fn from_connect_header(
        &self,
        _topic: &str,
        _key: &str,
        schema: Option<&SchemaRef>,
        value: &Value,
    ) -> Result<Option<Vec<u8>>> {
        Self::encode(schema, value)
    }

    fn to_connect_header(
        &self,
        _topic: &str,
        _key: &str,
        data: Option<&[u8]>,
    ) -> Result<SchemaAndValue> {
        Ok(Self::decode(data))
    }
}

/// Kind of a numeric converter.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NumberKind {
    Short,
    Integer,
    Long,
    Float,
    Double,
    Boolean,
}

/// `ShortConverter`, `IntegerConverter`, `LongConverter`, `FloatConverter`,
/// `DoubleConverter` and `BooleanConverter`: big-endian Kafka serializers.
#[derive(Debug, Clone)]
pub struct NumberConverter {
    kind: NumberKind,
}

impl NumberConverter {
    pub fn new(kind: NumberKind) -> Self {
        NumberConverter { kind }
    }

    fn schema(&self) -> SchemaRef {
        match self.kind {
            NumberKind::Short => Schema::optional_int16(),
            NumberKind::Integer => Schema::optional_int32(),
            NumberKind::Long => Schema::optional_int64(),
            NumberKind::Float => Schema::optional_float32(),
            NumberKind::Double => Schema::optional_float64(),
            NumberKind::Boolean => Schema::optional_boolean(),
        }
    }
}

#[async_trait]
impl Converter for NumberConverter {
    async fn from_connect_data(
        &self,
        _topic: &str,
        _headers: &Headers,
        _schema: Option<&SchemaRef>,
        value: &Value,
    ) -> Result<Option<Vec<u8>>> {
        let bad = || {
            ConverterError::data(format!(
                "Failed to serialize to {:?} (was {})",
                self.kind,
                value.type_name()
            ))
        };
        Ok(match (self.kind, value) {
            (_, Value::Null) => None,
            (NumberKind::Short, Value::Int16(v)) => Some(v.to_be_bytes().to_vec()),
            (NumberKind::Integer, Value::Int32(v)) => Some(v.to_be_bytes().to_vec()),
            (NumberKind::Long, Value::Int64(v)) => Some(v.to_be_bytes().to_vec()),
            (NumberKind::Float, Value::Float32(v)) => Some(v.to_be_bytes().to_vec()),
            (NumberKind::Double, Value::Float64(v)) => Some(v.to_be_bytes().to_vec()),
            (NumberKind::Boolean, Value::Boolean(v)) => Some(vec![u8::from(*v)]),
            _ => return Err(bad()),
        })
    }

    async fn to_connect_data(
        &self,
        _topic: &str,
        _headers: &Headers,
        data: Option<&[u8]>,
    ) -> Result<SchemaAndValue> {
        let Some(b) = data else {
            return Ok(SchemaAndValue::new(Some(self.schema()), Value::Null));
        };
        let size = || {
            ConverterError::data(format!(
                "Size of data received by {:?} deserializer is not valid",
                self.kind
            ))
        };
        let v = match self.kind {
            NumberKind::Short => {
                Value::Int16(i16::from_be_bytes(b.try_into().map_err(|_| size())?))
            }
            NumberKind::Integer => {
                Value::Int32(i32::from_be_bytes(b.try_into().map_err(|_| size())?))
            }
            NumberKind::Long => Value::Int64(i64::from_be_bytes(b.try_into().map_err(|_| size())?)),
            NumberKind::Float => {
                Value::Float32(f32::from_be_bytes(b.try_into().map_err(|_| size())?))
            }
            NumberKind::Double => {
                Value::Float64(f64::from_be_bytes(b.try_into().map_err(|_| size())?))
            }
            NumberKind::Boolean => match b {
                [0] => Value::Boolean(false),
                [1] => Value::Boolean(true),
                _ => return Err(size()),
            },
        };
        Ok(SchemaAndValue::new(Some(self.schema()), v))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn numeric_round_trip() {
        let c = NumberConverter::new(NumberKind::Long);
        let h = Headers::new();
        let b = c
            .from_connect_data("t", &h, None, &Value::Int64(-2))
            .await
            .unwrap();
        assert_eq!(b.as_deref(), Some(&(-2i64).to_be_bytes()[..]));
        let back = c.to_connect_data("t", &h, b.as_deref()).await.unwrap();
        assert_eq!(back.value, Value::Int64(-2));
        assert!(c.to_connect_data("t", &h, Some(&[1, 2])).await.is_err());
    }

    #[tokio::test]
    async fn string_and_bytes() {
        let h = Headers::new();
        let s = StringConverter;
        assert_eq!(
            s.from_connect_data("t", &h, None, &Value::Int32(5))
                .await
                .unwrap(),
            Some(b"5".to_vec())
        );
        let b = ByteArrayConverter;
        assert!(
            b.from_connect_data("t", &h, Some(&Schema::string()), &Value::from("x"))
                .await
                .is_err()
        );
    }
}
