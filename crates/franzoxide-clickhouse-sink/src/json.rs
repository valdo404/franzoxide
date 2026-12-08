//! Connect values to `JSONEachRow` rows. Logical types become the text
//! ClickHouse parses: decimals as exact strings, dates as `YYYY-MM-DD`,
//! timestamps as `YYYY-MM-DD hh:mm:ss.sss` (UTC).

use chrono::{DateTime, NaiveDate, NaiveTime};
use franzoxide_connect_data::logical::{self, Decimal};
use franzoxide_connect_data::{Schema, SchemaType, Value};
use franzoxide_plugin_sdk::{ConnectError, ConnectResult};
use serde_json::{Map, Value as Json};

/// A record value as a JSON object (a row).
pub fn record_to_json(schema: Option<&Schema>, value: &Value) -> ConnectResult<Json> {
    let json = to_json(schema, value)?;
    if !json.is_object() {
        return Err(ConnectError::new(format!(
            "the ClickHouse sink needs struct or map values (got {})",
            value.type_name()
        )));
    }
    Ok(json)
}

fn to_json(schema: Option<&Schema>, value: &Value) -> ConnectResult<Json> {
    let Some(schema) = schema else {
        return Ok(franzoxide_connect_data::json::value_to_json(value));
    };
    if value.is_null() {
        return Ok(Json::Null);
    }
    if let Some(name) = logical::logical_name(schema) {
        let text = match (name, value) {
            (logical::DECIMAL, Value::Bytes(b)) => {
                let scale =
                    logical::decimal_scale(schema).map_err(|e| ConnectError::new(e.to_string()))?;
                Decimal::from_bytes(b, scale).to_plain_string()
            }
            (logical::DATE, Value::Int32(days)) => NaiveDate::from_ymd_opt(1970, 1, 1)
                .and_then(|d| d.checked_add_signed(chrono::Duration::days(*days as i64)))
                .map(|d| d.to_string())
                .unwrap_or_default(),
            (logical::TIME, Value::Int32(ms)) => NaiveTime::from_num_seconds_from_midnight_opt(
                (*ms / 1000) as u32,
                ((*ms % 1000) * 1_000_000) as u32,
            )
            .map(|t| t.format("%H:%M:%S%.3f").to_string())
            .unwrap_or_default(),
            (logical::TIMESTAMP, Value::Int64(ms)) => DateTime::from_timestamp_millis(*ms)
                .map(|t| t.format("%Y-%m-%d %H:%M:%S%.3f").to_string())
                .unwrap_or_default(),
            (_, v) => {
                return Err(ConnectError::new(format!(
                    "invalid {name} value {}",
                    v.type_name()
                )));
            }
        };
        return Ok(Json::String(text));
    }
    Ok(match (schema.schema_type, value) {
        (SchemaType::Struct, Value::Struct(s)) => {
            let mut m = Map::new();
            for (f, v) in schema.fields.iter().zip(s.values()) {
                m.insert(f.name.clone(), to_json(Some(&f.schema), v)?);
            }
            Json::Object(m)
        }
        (SchemaType::Array, Value::Array(items)) => Json::Array(
            items
                .iter()
                .map(|v| to_json(schema.value_schema.as_deref(), v))
                .collect::<ConnectResult<_>>()?,
        ),
        (SchemaType::Map, Value::Map(entries)) => {
            let mut m = Map::new();
            for (k, v) in entries {
                let key = match to_json(schema.key_schema.as_deref(), k)? {
                    Json::String(s) => s,
                    other => other.to_string(),
                };
                m.insert(key, to_json(schema.value_schema.as_deref(), v)?);
            }
            Json::Object(m)
        }
        // ClickHouse strings are bytes; JSON text needs UTF-8.
        (SchemaType::Bytes, Value::Bytes(b)) => {
            Json::String(String::from_utf8_lossy(b).into_owned())
        }
        (_, v) => franzoxide_connect_data::json::value_to_json(v),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use franzoxide_connect_data::{SchemaBuilder, Struct};

    #[test]
    fn writes_rows() {
        let schema = SchemaBuilder::struct_()
            .field("id", Schema::int64())
            .field("amount", logical::decimal_schema(2))
            .field("day", logical::date_builder().build())
            .field("at", logical::timestamp_builder().build())
            .field("tags", SchemaBuilder::array(Schema::string()).build())
            .field("note", Schema::optional_string())
            .build();
        let mut s = Struct::new(schema.clone());
        s.put("id", 7_i64).unwrap();
        s.put(
            "amount",
            Value::Bytes(Decimal::parse("12.30", 2).unwrap().to_bytes()),
        )
        .unwrap();
        s.put("day", Value::Int32(19_675)).unwrap();
        s.put("at", Value::Int64(1_700_000_000_123)).unwrap();
        s.put("tags", Value::Array(vec![Value::String("a".into())]))
            .unwrap();
        let row = record_to_json(Some(&schema), &Value::Struct(s)).unwrap();
        assert_eq!(
            row.to_string(),
            r#"{"id":7,"amount":"12.30","day":"2023-11-14","at":"2023-11-14 22:13:20.123","tags":["a"],"note":null}"#
        );
        assert!(record_to_json(Some(&Schema::string()), &Value::String("x".into())).is_err());
    }
}
