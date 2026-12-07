//! `org.apache.kafka.connect.transforms.TimestampConverter$Key/$Value`.

use franzoxide_config::ConfigMap;
use franzoxide_connect_data::{
    ConnectRecord, Schema, SchemaBuilder, SchemaRef, SchemaType, Struct, Value, logical,
};

use crate::datefmt::JavaDateFormat;
use crate::util::{copy_struct_basics, operating, require_map, require_struct, with_side};
use crate::{Result, Side, TransformError, Transformation};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Target {
    String,
    Unix,
    Date,
    Time,
    Timestamp,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Precision {
    Seconds,
    Millis,
    Micros,
    Nanos,
}

pub struct TimestampConverter {
    side: Side,
    field: Option<String>,
    target: Target,
    format: Option<JavaDateFormat>,
    precision: Precision,
}

impl TimestampConverter {
    pub fn new(side: Side, c: &ConfigMap) -> Result<Self> {
        let target = match c.require("target.type")? {
            "string" => Target::String,
            "unix" => Target::Unix,
            "Date" => Target::Date,
            "Time" => Target::Time,
            "Timestamp" => Target::Timestamp,
            other => {
                return Err(TransformError::Config(format!(
                    "Unknown timestamp type in TimestampConverter: {other}"
                )));
            }
        };
        let format = c
            .get_non_blank("format")
            .map(JavaDateFormat::new)
            .transpose()?;
        if target == Target::String && format.is_none() {
            return Err(TransformError::Config(
                "TimestampConverter requires format option to be specified when using string timestamps".into(),
            ));
        }
        let precision = match c.get_string_or("unix.precision", "milliseconds") {
            "seconds" => Precision::Seconds,
            "milliseconds" => Precision::Millis,
            "microseconds" => Precision::Micros,
            "nanoseconds" => Precision::Nanos,
            other => {
                return Err(TransformError::Config(format!(
                    "invalid unix.precision {other}"
                )));
            }
        };
        Ok(TimestampConverter {
            side,
            field: c.get_non_blank("field").map(str::to_owned),
            target,
            format,
            precision,
        })
    }

    fn to_millis(&self, schema: Option<&Schema>, v: &Value) -> Result<Option<i64>> {
        if v.is_null() {
            return Ok(None);
        }
        let lname = schema.and_then(logical::logical_name);
        let ms = match (lname, v) {
            (Some(logical::DATE), Value::Int32(d)) => *d as i64 * logical::MILLIS_PER_DAY,
            (Some(logical::TIME | logical::TIMESTAMP), x) => x.as_i64().unwrap_or_default(),
            (_, Value::String(s)) => self
                .format
                .as_ref()
                .ok_or_else(|| {
                    TransformError::Config("format is required to parse string timestamps".into())
                })?
                .parse_millis(s)?,
            (_, Value::Int64(u)) => match self.precision {
                Precision::Seconds => u * 1000,
                Precision::Millis => *u,
                Precision::Micros => u / 1000,
                Precision::Nanos => u / 1_000_000,
            },
            (_, other) => {
                return Err(TransformError::Data(format!(
                    "Expected a timestamp, found {}",
                    other.type_name()
                )));
            }
        };
        Ok(Some(ms))
    }

    fn target_schema(&self, optional: bool) -> SchemaRef {
        let b = match self.target {
            Target::String => SchemaBuilder::new(SchemaType::String),
            Target::Unix => SchemaBuilder::new(SchemaType::Int64),
            Target::Date => logical::date_builder(),
            Target::Time => logical::time_builder(),
            Target::Timestamp => logical::timestamp_builder(),
        };
        if optional {
            b.optional().build()
        } else {
            b.build()
        }
    }

    fn millis_to_target(&self, ms: Option<i64>) -> Value {
        let Some(ms) = ms else {
            return Value::Null;
        };
        match self.target {
            Target::String => Value::String(
                self.format
                    .as_ref()
                    .expect("validated")
                    .format_millis(ms, &chrono::Utc),
            ),
            Target::Unix => Value::Int64(match self.precision {
                Precision::Seconds => ms.div_euclid(1000),
                Precision::Millis => ms,
                Precision::Micros => ms * 1000,
                Precision::Nanos => ms * 1_000_000,
            }),
            Target::Date => Value::Int32(ms.div_euclid(logical::MILLIS_PER_DAY) as i32),
            Target::Time => Value::Int32(ms.rem_euclid(logical::MILLIS_PER_DAY) as i32),
            Target::Timestamp => Value::Int64(ms),
        }
    }
}

impl Transformation for TimestampConverter {
    fn apply(&self, record: ConnectRecord) -> Result<Option<ConnectRecord>> {
        let (schema, value) = operating(&record, self.side);
        let side = self.side;
        match (&self.field, schema) {
            (None, s) => {
                let ms = self.to_millis(s.map(|s| s.as_ref()), value)?;
                let ns = s.map(|s| self.target_schema(s.optional));
                Ok(Some(with_side(record, side, ns, self.millis_to_target(ms))))
            }
            (Some(field), None) => {
                if value.is_null() {
                    return Ok(Some(record));
                }
                let mut map = require_map(value, "converting timestamp formats")?.clone();
                for (k, v) in map.iter_mut() {
                    if k.as_str() == Some(field) {
                        *v = self.millis_to_target(self.to_millis(None, v)?);
                    }
                }
                Ok(Some(with_side(record, side, None, Value::Map(map))))
            }
            (Some(field), Some(schema)) => {
                if value.is_null() {
                    return Ok(Some(record));
                }
                let s = require_struct(value, "converting timestamp formats")?;
                let mut b = copy_struct_basics(schema);
                let mut values = Vec::new();
                for f in &schema.fields {
                    let v = &s.values()[f.index];
                    if &f.name == field {
                        b = b.field(f.name.clone(), self.target_schema(f.schema.optional));
                        values.push(self.millis_to_target(self.to_millis(Some(&f.schema), v)?));
                    } else {
                        b = b.field(f.name.clone(), f.schema.clone());
                        values.push(v.clone());
                    }
                }
                let ns = b.build();
                let st = Struct::from_values(ns.clone(), values)?;
                Ok(Some(with_side(record, side, Some(ns), Value::Struct(st))))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn converts_string_to_timestamp_and_back() {
        let c: ConfigMap = [
            ("target.type", "Timestamp"),
            ("format", "yyyy-MM-dd HH:mm:ss"),
        ]
        .into_iter()
        .collect();
        let t = TimestampConverter::new(Side::Value, &c).unwrap();
        let mut r = ConnectRecord::new("t", Value::from("2023-11-14 22:13:20"));
        r.value_schema = Some(Schema::string());
        let out = t.apply(r).unwrap().unwrap();
        assert_eq!(out.value, Value::Int64(1_700_000_000_000));
        assert_eq!(
            out.value_schema.unwrap().name.as_deref(),
            Some(logical::TIMESTAMP)
        );

        let c: ConfigMap = [
            ("target.type", "string"),
            ("format", "yyyy-MM-dd"),
            ("field", "ts"),
        ]
        .into_iter()
        .collect();
        let t = TimestampConverter::new(Side::Value, &c).unwrap();
        let r = ConnectRecord::new("t", Value::string_map([("ts", Value::Int64(0))]));
        let out = t.apply(r).unwrap().unwrap();
        assert_eq!(out.value.map_get("ts"), Some(&Value::from("1970-01-01")));
    }
}
