//! Kafka Connect data to Apache Arrow.
//!
//! * [`arrow_schema`] / [`arrow_type`]: the Arrow types of a Connect schema,
//!   in the flavour of the destination ([`Options::PARQUET`] or
//!   [`Options::ICEBERG`]);
//! * [`record_batch`]: a batch of Connect values converted to a *target*
//!   Arrow schema. The target drives the conversion: struct fields are
//!   matched by name (missing ones are null, which supports evolved table
//!   schemas), integers are widened, time units and decimal scales adjusted.

use std::sync::Arc;

use arrow_array::types::{
    Time32MillisecondType, Time64MicrosecondType, Time64NanosecondType, TimestampMicrosecondType,
    TimestampMillisecondType, TimestampNanosecondType, TimestampSecondType,
};
use arrow_array::{
    ArrayRef, BinaryArray, BooleanArray, Date32Array, Decimal128Array, FixedSizeBinaryArray,
    Float32Array, Float64Array, Int8Array, Int16Array, Int32Array, Int64Array, LargeBinaryArray,
    LargeStringArray, ListArray, MapArray, PrimitiveArray, RecordBatch, StringArray, StructArray,
    new_null_array,
};
use arrow_buffer::{NullBuffer, OffsetBuffer};
use arrow_schema::{
    DataType, Field, FieldRef, Fields, Schema as ArrowSchema, SchemaRef as ArrowSchemaRef, TimeUnit,
};
use franzoxide_connect_data::{Schema, SchemaType, Value, logical};

#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub struct ConversionError(pub String);

pub type Result<T> = std::result::Result<T, ConversionError>;

fn err(msg: impl Into<String>) -> ConversionError {
    ConversionError(msg.into())
}

/// How Connect types map to Arrow types.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Options {
    /// Unit of `Timestamp` columns (and of `Time` columns when not seconds or
    /// milliseconds, which use `Time32`).
    pub time_unit: TimeUnit,
    /// Time zone of `Timestamp` columns.
    pub timezone: &'static str,
    /// `int8` and `int16` become `Int32` (Iceberg has no smaller integers).
    pub widen_small_ints: bool,
    /// `bytes` become `LargeBinary`.
    pub large_binary: bool,
    /// Precision of decimals (Connect decimals have none).
    pub decimal_precision: u8,
}

impl Options {
    /// Same types as the Confluent Parquet format: milliseconds.
    pub const PARQUET: Options = Options {
        time_unit: TimeUnit::Millisecond,
        timezone: "UTC",
        widen_small_ints: false,
        large_binary: false,
        decimal_precision: 38,
    };

    /// The types Iceberg maps to Arrow: microseconds, no small integers.
    pub const ICEBERG: Options = Options {
        time_unit: TimeUnit::Microsecond,
        timezone: "+00:00",
        widen_small_ints: true,
        large_binary: true,
        decimal_precision: 38,
    };
}

/// Columns of a Connect schema: the fields of a struct, else one `value`
/// column.
pub fn arrow_schema(schema: &Schema, options: &Options) -> ArrowSchema {
    if schema.schema_type == SchemaType::Struct {
        ArrowSchema::new(struct_fields(schema, options))
    } else {
        ArrowSchema::new(vec![arrow_field("value", schema, options)])
    }
}

pub fn arrow_field(name: &str, schema: &Schema, options: &Options) -> Field {
    Field::new(name, arrow_type(schema, options), schema.optional)
}

pub fn arrow_type(schema: &Schema, options: &Options) -> DataType {
    match logical::logical_name(schema) {
        Some(logical::DECIMAL) => {
            let scale = logical::decimal_scale(schema).unwrap_or(0);
            return DataType::Decimal128(options.decimal_precision, scale as i8);
        }
        Some(logical::DATE) => return DataType::Date32,
        Some(logical::TIME) => {
            return match options.time_unit {
                TimeUnit::Second | TimeUnit::Millisecond => DataType::Time32(options.time_unit),
                unit => DataType::Time64(unit),
            };
        }
        Some(logical::TIMESTAMP) => {
            return DataType::Timestamp(options.time_unit, Some(options.timezone.into()));
        }
        _ => {}
    }
    match schema.schema_type {
        SchemaType::Int8 if options.widen_small_ints => DataType::Int32,
        SchemaType::Int16 if options.widen_small_ints => DataType::Int32,
        SchemaType::Int8 => DataType::Int8,
        SchemaType::Int16 => DataType::Int16,
        SchemaType::Int32 => DataType::Int32,
        SchemaType::Int64 => DataType::Int64,
        SchemaType::Float32 => DataType::Float32,
        SchemaType::Float64 => DataType::Float64,
        SchemaType::Boolean => DataType::Boolean,
        SchemaType::String => DataType::Utf8,
        SchemaType::Bytes if options.large_binary => DataType::LargeBinary,
        SchemaType::Bytes => DataType::Binary,
        SchemaType::Array => {
            let item = schema.value_schema.as_deref().expect("array item schema");
            DataType::List(Arc::new(arrow_field("element", item, options)))
        }
        SchemaType::Map => {
            let (k, v) = map_schemas(schema);
            DataType::Map(Arc::new(map_entries_field(k, v, options)), false)
        }
        SchemaType::Struct => DataType::Struct(struct_fields(schema, options)),
    }
}

fn map_schemas(schema: &Schema) -> (&Schema, &Schema) {
    (
        schema.key_schema.as_deref().expect("map key schema"),
        schema.value_schema.as_deref().expect("map value schema"),
    )
}

fn map_entries_field(k: &Schema, v: &Schema, options: &Options) -> Field {
    Field::new(
        "key_value",
        DataType::Struct(Fields::from(vec![
            Field::new("key", arrow_type(k, options), false),
            arrow_field("value", v, options),
        ])),
        false,
    )
}

fn struct_fields(schema: &Schema, options: &Options) -> Fields {
    Fields::from(
        schema
            .fields
            .iter()
            .map(|f| arrow_field(&f.name, &f.schema, options))
            .collect::<Vec<_>>(),
    )
}

/// Values sharing the Connect `schema`, converted to the `target` schema.
pub fn record_batch(
    target: ArrowSchemaRef,
    schema: &Schema,
    values: &[Value],
) -> Result<RecordBatch> {
    let refs: Vec<&Value> = values.iter().collect();
    let mut columns = Vec::with_capacity(target.fields().len());
    if schema.schema_type == SchemaType::Struct {
        for field in target.fields() {
            let source = schema.fields.iter().position(|f| &f.name == field.name());
            columns.push(match source {
                Some(i) => {
                    let child: Vec<&Value> = refs.iter().map(|v| struct_child(v, i)).collect();
                    column(field, Some(&schema.fields[i].schema), &child)?
                }
                None => absent(field, values.len())?,
            });
        }
    } else {
        for field in target.fields() {
            columns.push(if field.name() == "value" {
                column(field, Some(schema), &refs)?
            } else {
                absent(field, values.len())?
            });
        }
    }
    RecordBatch::try_new(target, columns).map_err(|e| err(format!("cannot build Arrow batch: {e}")))
}

/// Values without a Connect schema (maps decoded from schemaless JSON, or
/// structs), converted to the `target` schema by field name.
pub fn record_batch_schemaless(target: ArrowSchemaRef, values: &[Value]) -> Result<RecordBatch> {
    let refs: Vec<&Value> = values.iter().collect();
    let mut columns = Vec::with_capacity(target.fields().len());
    for field in target.fields() {
        let child: Vec<&Value> = refs.iter().map(|v| named_child(v, field.name())).collect();
        let schema = field_schema(None, &refs, field.name());
        columns.push(match child.iter().all(|v| v.is_null()) {
            true => absent(field, values.len())?,
            false => column(field, schema, &child)?,
        });
    }
    RecordBatch::try_new(target, columns).map_err(|e| err(format!("cannot build Arrow batch: {e}")))
}

/// A column the records do not have: nulls, if allowed.
fn absent(field: &FieldRef, len: usize) -> Result<ArrayRef> {
    if !field.is_nullable() {
        return Err(err(format!("required column {} is missing", field.name())));
    }
    Ok(new_null_array(field.data_type(), len))
}

fn column(field: &FieldRef, schema: Option<&Schema>, values: &[&Value]) -> Result<ArrayRef> {
    let array = build(field.data_type(), schema, values)
        .map_err(|e| err(format!("column {}: {}", field.name(), e.0)))?;
    if !field.is_nullable() && array.null_count() > 0 {
        return Err(err(format!(
            "null value in required column {}",
            field.name()
        )));
    }
    Ok(array)
}

static NULL: Value = Value::Null;

fn struct_child(v: &Value, i: usize) -> &Value {
    match v {
        Value::Struct(s) => s.values().get(i).unwrap_or(&NULL),
        _ => &NULL,
    }
}

/// The value of field `name` in a struct (or a schemaless map).
fn named_child<'a>(v: &'a Value, name: &str) -> &'a Value {
    match v {
        Value::Struct(s) => s
            .schema()
            .fields
            .iter()
            .position(|f| f.name == name)
            .and_then(|i| s.values().get(i))
            .unwrap_or(&NULL),
        Value::Map(entries) => entries
            .iter()
            .find(|(k, _)| matches!(k, Value::String(s) if s == name))
            .map(|(_, v)| v)
            .unwrap_or(&NULL),
        _ => &NULL,
    }
}

fn mismatch(dt: &DataType, v: &Value) -> ConversionError {
    err(format!("cannot convert a {} value to {dt}", v.type_name()))
}

fn nulls(values: &[&Value]) -> Option<NullBuffer> {
    values
        .iter()
        .any(|v| v.is_null())
        .then(|| NullBuffer::from(values.iter().map(|v| !v.is_null()).collect::<Vec<_>>()))
}

macro_rules! primitive {
    ($array:ty, $dt:expr, $values:expr, $($pat:pat => $out:expr),+) => {{
        let mut out = Vec::with_capacity($values.len());
        for v in $values {
            out.push(match v {
                Value::Null => None,
                $($pat => Some($out),)+
                other => return Err(mismatch($dt, other)),
            });
        }
        Arc::new(<$array>::from(out)) as ArrayRef
    }};
}

fn integer(v: &Value) -> Option<i64> {
    Some(match v {
        Value::Int8(i) => *i as i64,
        Value::Int16(i) => *i as i64,
        Value::Int32(i) => *i as i64,
        Value::Int64(i) => *i,
        _ => return None,
    })
}

/// Milliseconds (Connect `Time` and `Timestamp`) to `unit`.
fn from_millis(ms: i64, unit: TimeUnit) -> i64 {
    match unit {
        TimeUnit::Second => ms.div_euclid(1000),
        TimeUnit::Millisecond => ms,
        TimeUnit::Microsecond => ms * 1_000,
        TimeUnit::Nanosecond => ms * 1_000_000,
    }
}

fn temporal<T>(dt: &DataType, values: &[&Value], unit: TimeUnit) -> Result<PrimitiveArray<T>>
where
    T: arrow_array::ArrowPrimitiveType,
    T::Native: TryFrom<i64>,
{
    let mut out = Vec::with_capacity(values.len());
    for v in values {
        out.push(match v {
            Value::Null => None,
            v => match integer(v) {
                Some(ms) => Some(
                    T::Native::try_from(from_millis(ms, unit))
                        .map_err(|_| err(format!("{ms} is out of range for {dt}")))?,
                ),
                None => return Err(mismatch(dt, v)),
            },
        });
    }
    Ok(out.into_iter().collect::<PrimitiveArray<T>>())
}

fn decimal_i128(bytes: &[u8]) -> Result<i128> {
    if bytes.len() > 16 {
        return Err(err("decimal does not fit in 38 digits"));
    }
    let fill = if bytes.first().is_some_and(|b| b & 0x80 != 0) {
        0xff
    } else {
        0
    };
    let mut buf = [fill; 16];
    buf[16 - bytes.len()..].copy_from_slice(bytes);
    Ok(i128::from_be_bytes(buf))
}

fn rescale(unscaled: i128, from: i32, to: i32) -> Result<i128> {
    let factor = |d: i32| 10i128.checked_pow(d.unsigned_abs());
    if to >= from {
        factor(to - from)
            .and_then(|f| unscaled.checked_mul(f))
            .ok_or_else(|| err("decimal overflow"))
    } else {
        let f = factor(from - to).ok_or_else(|| err("decimal overflow"))?;
        if unscaled % f != 0 {
            return Err(err(format!("decimal scale {from} does not fit scale {to}")));
        }
        Ok(unscaled / f)
    }
}

/// The Connect schema of a nested value: from the parent schema, or from
/// the struct values themselves.
fn field_schema<'a>(
    schema: Option<&'a Schema>,
    values: &[&'a Value],
    name: &str,
) -> Option<&'a Schema> {
    if let Some(s) = schema
        && let Some(f) = s.fields.iter().find(|f| f.name == name)
    {
        return Some(&f.schema);
    }
    values.iter().find_map(|v| match v {
        Value::Struct(s) => s
            .schema()
            .fields
            .iter()
            .find(|f| f.name == name)
            .map(|f| &*f.schema),
        _ => None,
    })
}

fn build(dt: &DataType, schema: Option<&Schema>, values: &[&Value]) -> Result<ArrayRef> {
    if values.iter().all(|v| v.is_null()) {
        return Ok(new_null_array(dt, values.len()));
    }
    Ok(match dt {
        DataType::Boolean => primitive!(BooleanArray, dt, values, Value::Boolean(b) => *b),
        DataType::Int8 => primitive!(Int8Array, dt, values, Value::Int8(i) => *i),
        DataType::Int16 => {
            primitive!(Int16Array, dt, values, Value::Int8(i) => *i as i16, Value::Int16(i) => *i)
        }
        DataType::Int32 => primitive!(Int32Array, dt, values,
            Value::Int8(i) => *i as i32, Value::Int16(i) => *i as i32, Value::Int32(i) => *i,
            // Schemaless JSON numbers are longs.
            Value::Int64(i) => i32::try_from(*i)
                .map_err(|_| err(format!("{i} does not fit in Int32")))?),
        DataType::Int64 => primitive!(Int64Array, dt, values,
            Value::Int8(i) => *i as i64, Value::Int16(i) => *i as i64,
            Value::Int32(i) => *i as i64, Value::Int64(i) => *i),
        DataType::Float32 => primitive!(Float32Array, dt, values,
            Value::Float32(f) => *f, Value::Float64(f) => *f as f32),
        DataType::Float64 => primitive!(Float64Array, dt, values,
            Value::Float32(f) => *f as f64, Value::Float64(f) => *f),
        DataType::Utf8 => primitive!(StringArray, dt, values, Value::String(s) => s.as_str()),
        DataType::LargeUtf8 => {
            primitive!(LargeStringArray, dt, values, Value::String(s) => s.as_str())
        }
        DataType::Binary => primitive!(BinaryArray, dt, values, Value::Bytes(b) => b.as_slice()),
        DataType::LargeBinary => {
            primitive!(LargeBinaryArray, dt, values, Value::Bytes(b) => b.as_slice())
        }
        DataType::FixedSizeBinary(len) => {
            let mut out = Vec::with_capacity(values.len());
            for v in values {
                out.push(match v {
                    Value::Null => None,
                    Value::Bytes(b) if b.len() == *len as usize => Some(b.as_slice()),
                    other => return Err(mismatch(dt, other)),
                });
            }
            Arc::new(
                FixedSizeBinaryArray::try_from_sparse_iter_with_size(out.into_iter(), *len)
                    .map_err(|e| err(e.to_string()))?,
            )
        }
        DataType::Date32 => primitive!(Date32Array, dt, values, Value::Int32(i) => *i),
        DataType::Time32(TimeUnit::Millisecond) => Arc::new(temporal::<Time32MillisecondType>(
            dt,
            values,
            TimeUnit::Millisecond,
        )?),
        DataType::Time64(TimeUnit::Microsecond) => Arc::new(temporal::<Time64MicrosecondType>(
            dt,
            values,
            TimeUnit::Microsecond,
        )?),
        DataType::Time64(TimeUnit::Nanosecond) => Arc::new(temporal::<Time64NanosecondType>(
            dt,
            values,
            TimeUnit::Nanosecond,
        )?),
        DataType::Timestamp(unit, tz) => {
            let a: ArrayRef = match unit {
                TimeUnit::Second => Arc::new(
                    temporal::<TimestampSecondType>(dt, values, *unit)?
                        .with_timezone_opt(tz.clone()),
                ),
                TimeUnit::Millisecond => Arc::new(
                    temporal::<TimestampMillisecondType>(dt, values, *unit)?
                        .with_timezone_opt(tz.clone()),
                ),
                TimeUnit::Microsecond => Arc::new(
                    temporal::<TimestampMicrosecondType>(dt, values, *unit)?
                        .with_timezone_opt(tz.clone()),
                ),
                TimeUnit::Nanosecond => Arc::new(
                    temporal::<TimestampNanosecondType>(dt, values, *unit)?
                        .with_timezone_opt(tz.clone()),
                ),
            };
            a
        }
        DataType::Decimal128(precision, scale) => {
            let from = match schema {
                Some(s) if logical::logical_name(s) == Some(logical::DECIMAL) => {
                    logical::decimal_scale(s).map_err(|e| err(e.to_string()))?
                }
                _ => *scale as i32,
            };
            let mut out = Vec::with_capacity(values.len());
            for v in values {
                out.push(match v {
                    Value::Null => None,
                    Value::Bytes(b) => Some(rescale(decimal_i128(b)?, from, *scale as i32)?),
                    other => match integer(other) {
                        Some(i) => Some(rescale(i as i128, 0, *scale as i32)?),
                        None => return Err(mismatch(dt, other)),
                    },
                });
            }
            Arc::new(
                Decimal128Array::from(out)
                    .with_precision_and_scale(*precision, *scale)
                    .map_err(|e| err(e.to_string()))?,
            )
        }
        DataType::Struct(fields) => {
            for v in values {
                if !matches!(v, Value::Null | Value::Struct(_) | Value::Map(_)) {
                    return Err(mismatch(dt, v));
                }
            }
            let mut columns = Vec::with_capacity(fields.len());
            for f in fields {
                let child: Vec<&Value> = values.iter().map(|v| named_child(v, f.name())).collect();
                let child_schema = field_schema(schema, values, f.name());
                columns.push(match child.iter().all(|v| v.is_null()) {
                    true if f.is_nullable() => new_null_array(f.data_type(), child.len()),
                    _ => column(f, child_schema, &child)?,
                });
            }
            Arc::new(
                StructArray::try_new(fields.clone(), columns, nulls(values))
                    .map_err(|e| err(e.to_string()))?,
            )
        }
        DataType::List(item) => {
            let item_schema = schema.and_then(|s| s.value_schema.as_deref());
            let mut children: Vec<&Value> = Vec::new();
            for v in values {
                match v {
                    Value::Null => {}
                    Value::Array(items) => children.extend(items.iter()),
                    other => return Err(mismatch(dt, other)),
                }
            }
            let child = build(item.data_type(), item_schema, &children)?;
            Arc::new(
                ListArray::try_new(
                    item.clone(),
                    OffsetBuffer::from_lengths(values.iter().map(|v| match v {
                        Value::Array(i) => i.len(),
                        _ => 0,
                    })),
                    child,
                    nulls(values),
                )
                .map_err(|e| err(e.to_string()))?,
            )
        }
        DataType::Map(entries_field, sorted) => {
            let DataType::Struct(entry_fields) = entries_field.data_type() else {
                return Err(err("map entries must be a struct"));
            };
            let (key_schema, value_schema) = match schema {
                Some(s) if s.schema_type == SchemaType::Map => {
                    (s.key_schema.as_deref(), s.value_schema.as_deref())
                }
                _ => (None, None),
            };
            let mut keys: Vec<&Value> = Vec::new();
            let mut vals: Vec<&Value> = Vec::new();
            for value in values {
                match value {
                    Value::Null => {}
                    Value::Map(entries) => {
                        for (k, v) in entries {
                            keys.push(k);
                            vals.push(v);
                        }
                    }
                    other => return Err(mismatch(dt, other)),
                }
            }
            let entries = StructArray::try_new(
                entry_fields.clone(),
                vec![
                    build(entry_fields[0].data_type(), key_schema, &keys)?,
                    build(entry_fields[1].data_type(), value_schema, &vals)?,
                ],
                None,
            )
            .map_err(|e| err(e.to_string()))?;
            Arc::new(
                MapArray::try_new(
                    entries_field.clone(),
                    OffsetBuffer::from_lengths(values.iter().map(|v| match v {
                        Value::Map(e) => e.len(),
                        _ => 0,
                    })),
                    entries,
                    nulls(values),
                    *sorted,
                )
                .map_err(|e| err(e.to_string()))?,
            )
        }
        other => return Err(err(format!("unsupported Arrow type {other}"))),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{Array, TimestampMicrosecondArray};
    use franzoxide_connect_data::{Schema as S, SchemaBuilder, Struct};

    fn order_schema() -> (
        franzoxide_connect_data::SchemaRef,
        franzoxide_connect_data::SchemaRef,
    ) {
        let item = SchemaBuilder::struct_()
            .name("Item")
            .field("sku", S::string())
            .field("qty", S::optional_int32())
            .build();
        let schema = SchemaBuilder::struct_()
            .name("Order")
            .field("id", S::int64())
            .field("small", S::int16())
            .field("price", logical::decimal_schema(2))
            .field("at", logical::timestamp_builder().optional().build())
            .field(
                "items",
                SchemaBuilder::array(item.clone()).optional().build(),
            )
            .field(
                "attrs",
                SchemaBuilder::map(S::string(), S::optional_string())
                    .optional()
                    .build(),
            )
            .build();
        (schema, item)
    }

    fn values() -> Vec<Value> {
        let (schema, item) = order_schema();
        (0..3i64)
            .map(|i| {
                let mut it = Struct::new(item.clone());
                it.put("sku", Value::String(format!("s{i}"))).unwrap();
                it.put(
                    "qty",
                    if i == 1 {
                        Value::Null
                    } else {
                        Value::Int32(i as i32)
                    },
                )
                .unwrap();
                let mut s = Struct::new(schema.clone());
                s.put("id", Value::Int64(i)).unwrap();
                s.put("small", Value::Int16(i as i16)).unwrap();
                s.put(
                    "price",
                    Value::Bytes(logical::Decimal::parse("-1.25", 2).unwrap().to_bytes()),
                )
                .unwrap();
                s.put(
                    "at",
                    if i == 2 {
                        Value::Null
                    } else {
                        Value::Int64(1000 * i)
                    },
                )
                .unwrap();
                s.put(
                    "items",
                    if i == 0 {
                        Value::Null
                    } else {
                        Value::Array(vec![Value::Struct(it)])
                    },
                )
                .unwrap();
                s.put(
                    "attrs",
                    Value::Map(vec![(Value::String("k".into()), Value::String("v".into()))]),
                )
                .unwrap();
                Value::Struct(s)
            })
            .collect()
    }

    #[test]
    fn converts_with_the_parquet_flavour() {
        let (schema, _) = order_schema();
        let target = Arc::new(arrow_schema(&schema, &Options::PARQUET));
        let batch = record_batch(target, &schema, &values()).unwrap();
        assert_eq!(batch.num_rows(), 3);
        let price = batch
            .column(2)
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .unwrap();
        assert_eq!(price.value_as_string(0), "-1.25");
        assert_eq!(batch.column(1).data_type(), &DataType::Int16);
    }

    #[test]
    fn converts_to_an_evolved_iceberg_schema() {
        let (schema, _) = order_schema();
        let mut fields: Vec<Field> = arrow_schema(&schema, &Options::ICEBERG)
            .fields()
            .iter()
            .map(|f| f.as_ref().clone())
            .collect();
        // A column added to the table, and a wider decimal scale.
        fields.push(Field::new("added", DataType::Utf8, true));
        fields[2] = Field::new("price", DataType::Decimal128(38, 4), false);
        let target = Arc::new(ArrowSchema::new(fields));
        let batch = record_batch(target, &schema, &values()).unwrap();
        assert_eq!(batch.column(1).data_type(), &DataType::Int32);
        let price = batch
            .column(2)
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .unwrap();
        assert_eq!(price.value_as_string(0), "-1.2500");
        let at = batch
            .column(3)
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .unwrap();
        assert_eq!(at.value(1), 1_000_000);
        assert!(at.is_null(2));
        assert_eq!(batch.column(6).null_count(), 3);
    }

    #[test]
    fn rejects_missing_required_columns() {
        let (schema, _) = order_schema();
        let target = Arc::new(ArrowSchema::new(vec![Field::new(
            "other",
            DataType::Int64,
            false,
        )]));
        assert!(record_batch(target, &schema, &values()).is_err());
    }
}
