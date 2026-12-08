//! Connect values to SQL values (sink) and back (source).

use std::str::FromStr;

use bigdecimal::BigDecimal;
use chrono::{DateTime, NaiveDate, NaiveTime, Timelike};
use franzoxide_connect_data::logical::{self, Decimal};
use franzoxide_connect_data::{Schema, SchemaRef, SchemaType, Value};
use franzoxide_plugin_sdk::{ConnectError, ConnectResult};

use crate::db::SqlValue;

fn epoch() -> NaiveDate {
    NaiveDate::from_ymd_opt(1970, 1, 1).expect("epoch")
}

fn mismatch(schema: &Schema, value: &Value) -> ConnectError {
    ConnectError::new(format!(
        "value {} does not match its schema {:?}",
        value.type_name(),
        schema.schema_type
    ))
}

/// The SQL value of a Connect value; a null keeps the schema's type.
pub fn to_sql(schema: &Schema, value: &Value) -> ConnectResult<SqlValue> {
    let value = match (value, &schema.default_value) {
        (Value::Null, Some(d)) => d,
        _ => value,
    };
    if let Some(name) = logical::logical_name(schema) {
        return Ok(match name {
            logical::DECIMAL => SqlValue::Decimal(match value {
                Value::Null => None,
                Value::Bytes(b) => {
                    let scale = logical::decimal_scale(schema)
                        .map_err(|e| ConnectError::new(e.to_string()))?;
                    let plain = Decimal::from_bytes(b, scale).to_plain_string();
                    Some(
                        BigDecimal::from_str(&plain)
                            .map_err(|e| ConnectError::new(e.to_string()))?,
                    )
                }
                other => return Err(mismatch(schema, other)),
            }),
            logical::DATE => SqlValue::Date(match value {
                Value::Null => None,
                Value::Int32(days) => {
                    epoch().checked_add_signed(chrono::Duration::days(*days as i64))
                }
                other => return Err(mismatch(schema, other)),
            }),
            logical::TIME => SqlValue::Time(match value {
                Value::Null => None,
                Value::Int32(ms) => NaiveTime::from_num_seconds_from_midnight_opt(
                    (*ms / 1000) as u32,
                    ((*ms % 1000) * 1_000_000) as u32,
                ),
                other => return Err(mismatch(schema, other)),
            }),
            logical::TIMESTAMP => SqlValue::Timestamp(match value {
                Value::Null => None,
                Value::Int64(ms) => DateTime::from_timestamp_millis(*ms).map(|t| t.naive_utc()),
                other => return Err(mismatch(schema, other)),
            }),
            _ => unreachable!(),
        });
    }
    Ok(match (schema.schema_type, value) {
        (SchemaType::Int8, Value::Int8(v)) => SqlValue::I16(Some(*v as i16)),
        (SchemaType::Int8, Value::Null) => SqlValue::I16(None),
        (SchemaType::Int16, Value::Int16(v)) => SqlValue::I16(Some(*v)),
        (SchemaType::Int16, Value::Null) => SqlValue::I16(None),
        (SchemaType::Int32, Value::Int32(v)) => SqlValue::I32(Some(*v)),
        (SchemaType::Int32, Value::Null) => SqlValue::I32(None),
        (SchemaType::Int64, Value::Int64(v)) => SqlValue::I64(Some(*v)),
        (SchemaType::Int64, Value::Null) => SqlValue::I64(None),
        (SchemaType::Float32, Value::Float32(v)) => SqlValue::F32(Some(*v)),
        (SchemaType::Float32, Value::Null) => SqlValue::F32(None),
        (SchemaType::Float64, Value::Float64(v)) => SqlValue::F64(Some(*v)),
        (SchemaType::Float64, Value::Null) => SqlValue::F64(None),
        (SchemaType::Boolean, Value::Boolean(v)) => SqlValue::Bool(Some(*v)),
        (SchemaType::Boolean, Value::Null) => SqlValue::Bool(None),
        (SchemaType::String, Value::String(v)) => SqlValue::Text(Some(v.clone())),
        (SchemaType::String, Value::Null) => SqlValue::Text(None),
        (SchemaType::Bytes, Value::Bytes(v)) => SqlValue::Bytes(Some(v.clone())),
        (SchemaType::Bytes, Value::Null) => SqlValue::Bytes(None),
        (SchemaType::Array | SchemaType::Map | SchemaType::Struct, Value::Null) => {
            SqlValue::Json(None)
        }
        (SchemaType::Array | SchemaType::Map | SchemaType::Struct, v) => {
            SqlValue::Json(Some(franzoxide_connect_data::json::value_to_json(v)))
        }
        (_, other) => return Err(mismatch(schema, other)),
    })
}

/// A source column: its Connect schema (optional) and the value of a row.
/// `scale` is the declared scale of a DECIMAL column; without it decimals
/// are read as strings.
pub fn from_sql(v: &SqlValue, scale: Option<i32>) -> ConnectResult<(SchemaRef, Value)> {
    fn opt<T>(v: &Option<T>, f: impl FnOnce(&T) -> Value) -> Value {
        v.as_ref().map(f).unwrap_or(Value::Null)
    }
    Ok(match v {
        SqlValue::Bool(x) => (Schema::optional_boolean(), opt(x, |b| Value::Boolean(*b))),
        SqlValue::I16(x) => (Schema::optional_int16(), opt(x, |n| Value::Int16(*n))),
        SqlValue::I32(x) => (Schema::optional_int32(), opt(x, |n| Value::Int32(*n))),
        SqlValue::I64(x) => (Schema::optional_int64(), opt(x, |n| Value::Int64(*n))),
        SqlValue::F32(x) => (Schema::optional_float32(), opt(x, |n| Value::Float32(*n))),
        SqlValue::F64(x) => (Schema::optional_float64(), opt(x, |n| Value::Float64(*n))),
        SqlValue::Text(x) => (
            Schema::optional_string(),
            opt(x, |s| Value::String(s.clone())),
        ),
        SqlValue::Bytes(x) => (
            Schema::optional_bytes(),
            opt(x, |b| Value::Bytes(b.clone())),
        ),
        SqlValue::Json(x) => (
            Schema::optional_string(),
            opt(x, |j| Value::String(j.to_string())),
        ),
        SqlValue::Decimal(x) => match scale {
            Some(scale) => (
                logical::decimal_builder(scale).optional().build(),
                opt(x, |d| {
                    let (unscaled, _) = d.with_scale(scale as i64).into_bigint_and_exponent();
                    Value::Bytes(unscaled.to_signed_bytes_be())
                }),
            ),
            None => (
                Schema::optional_string(),
                opt(x, |d| Value::String(d.to_plain_string())),
            ),
        },
        SqlValue::Date(x) => (
            logical::date_builder().optional().build(),
            opt(x, |d| Value::Int32((*d - epoch()).num_days() as i32)),
        ),
        SqlValue::Time(x) => (
            logical::time_builder().optional().build(),
            opt(x, |t| {
                Value::Int32(
                    (t.num_seconds_from_midnight() * 1000 + t.nanosecond() / 1_000_000) as i32,
                )
            }),
        ),
        SqlValue::Timestamp(x) => (
            logical::timestamp_builder().optional().build(),
            opt(x, |t| Value::Int64(t.and_utc().timestamp_millis())),
        ),
    })
}

/// Epoch millis of a timestamp value.
pub fn millis(v: &SqlValue) -> Option<i64> {
    match v {
        SqlValue::Timestamp(Some(t)) => Some(t.and_utc().timestamp_millis()),
        SqlValue::Date(Some(d)) => Some((*d - epoch()).num_days() * logical::MILLIS_PER_DAY),
        SqlValue::I64(Some(n)) => Some(*n),
        _ => None,
    }
}

/// An integer column's value.
pub fn integer(v: &SqlValue) -> Option<i64> {
    match v {
        SqlValue::I16(Some(n)) => Some(*n as i64),
        SqlValue::I32(Some(n)) => Some(*n as i64),
        SqlValue::I64(Some(n)) => Some(*n),
        SqlValue::Decimal(Some(d)) => d.to_string().parse().ok(),
        SqlValue::Text(Some(s)) => s.parse().ok(),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trips_logical_values() {
        let dec = logical::decimal_schema(2);
        let bytes = Decimal::parse("-12.34", 2).unwrap().to_bytes();
        let sql = to_sql(&dec, &Value::Bytes(bytes.clone())).unwrap();
        assert_eq!(
            sql,
            SqlValue::Decimal(Some(BigDecimal::from_str("-12.34").unwrap()))
        );
        assert_eq!(from_sql(&sql, Some(2)).unwrap().1, Value::Bytes(bytes));
        assert_eq!(
            from_sql(&sql, None).unwrap().1,
            Value::String("-12.34".into())
        );

        let ts = logical::timestamp_builder().build();
        let sql = to_sql(&ts, &Value::Int64(1_700_000_000_123)).unwrap();
        assert_eq!(millis(&sql), Some(1_700_000_000_123));
        assert_eq!(
            from_sql(&sql, None).unwrap().1,
            Value::Int64(1_700_000_000_123)
        );

        let date = logical::date_builder().build();
        let sql = to_sql(&date, &Value::Int32(19_000)).unwrap();
        assert_eq!(from_sql(&sql, None).unwrap().1, Value::Int32(19_000));

        let time = logical::time_builder().build();
        let sql = to_sql(&time, &Value::Int32(3_723_004)).unwrap();
        assert_eq!(from_sql(&sql, None).unwrap().1, Value::Int32(3_723_004));
    }

    #[test]
    fn keeps_null_types() {
        assert_eq!(
            to_sql(&Schema::optional_int64(), &Value::Null).unwrap(),
            SqlValue::I64(None)
        );
        assert!(to_sql(&Schema::int64(), &Value::String("x".into())).is_err());
    }
}
