//! `ParquetFormat`: Connect records converted to Arrow record batches and
//! written with the `parquet` crate. A non-struct value is written as a
//! single `value` column.

use std::sync::Arc;

use arrow_array::{
    ArrayRef, BinaryArray, BooleanArray, Date32Array, Decimal128Array, Float32Array, Float64Array,
    Int8Array, Int16Array, Int32Array, Int64Array, ListArray, MapArray, RecordBatch, StringArray,
    StructArray, Time32MillisecondArray, TimestampMillisecondArray, new_null_array,
};
use arrow_buffer::{NullBuffer, OffsetBuffer};
use arrow_schema::{DataType, Field, Fields, Schema as ArrowSchema, TimeUnit};
use franzoxide_connect_data::{ConnectRecord, Schema, SchemaRef, SchemaType, Value, logical};
use franzoxide_plugin_sdk::{ConnectError, ConnectResult};
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, GzipLevel, ZstdLevel};
use parquet::file::properties::WriterProperties;

use super::{Format, RecordWriter};

const DECIMAL_PRECISION: u8 = 38;

pub struct ParquetFormat {
    codec: Compression,
    codec_name: String,
}

impl ParquetFormat {
    pub fn new(codec: &str) -> ConnectResult<Self> {
        let compression = match codec {
            "none" | "uncompressed" => Compression::UNCOMPRESSED,
            "snappy" => Compression::SNAPPY,
            "gzip" => Compression::GZIP(GzipLevel::default()),
            "zstd" => Compression::ZSTD(ZstdLevel::default()),
            other => {
                return Err(ConnectError::new(format!(
                    "unsupported parquet.codec {other}"
                )));
            }
        };
        Ok(ParquetFormat {
            codec: compression,
            codec_name: codec.to_owned(),
        })
    }
}

impl Format for ParquetFormat {
    fn extension(&self) -> String {
        match self.codec_name.as_str() {
            "none" | "uncompressed" => ".parquet".into(),
            c => format!(".{c}.parquet"),
        }
    }

    fn schema_bound(&self) -> bool {
        true
    }

    fn writer(&self, schema: Option<&SchemaRef>) -> ConnectResult<Box<dyn RecordWriter>> {
        let schema = schema
            .ok_or_else(|| ConnectError::new("ParquetFormat requires records with a value schema"))?
            .clone();
        Ok(Box::new(ParquetWriter {
            schema,
            codec: self.codec,
            values: Vec::new(),
        }))
    }
}

struct ParquetWriter {
    schema: SchemaRef,
    codec: Compression,
    values: Vec<Value>,
}

impl RecordWriter for ParquetWriter {
    fn write(&mut self, record: &ConnectRecord) -> ConnectResult<()> {
        self.values.push(record.value.clone());
        Ok(())
    }

    fn finish(self: Box<Self>) -> ConnectResult<Vec<u8>> {
        let batch = record_batch(&self.schema, &self.values)?;
        let props = WriterProperties::builder()
            .set_compression(self.codec)
            .build();
        let err = |e: parquet::errors::ParquetError| {
            ConnectError::new(format!("Parquet write failed: {e}"))
        };
        let mut out = Vec::new();
        let mut w = ArrowWriter::try_new(&mut out, batch.schema(), Some(props)).map_err(err)?;
        w.write(&batch).map_err(err)?;
        w.close().map_err(err)?;
        Ok(out)
    }
}

/// A record batch of values sharing a Connect schema.
pub fn record_batch(schema: &SchemaRef, values: &[Value]) -> ConnectResult<RecordBatch> {
    let refs: Vec<&Value> = values.iter().collect();
    let (fields, columns): (Vec<Field>, Vec<ArrayRef>) = if schema.schema_type == SchemaType::Struct
    {
        let mut fields = Vec::new();
        let mut columns = Vec::new();
        for (i, f) in schema.fields.iter().enumerate() {
            let child: Vec<&Value> = refs.iter().map(|v| struct_child(v, i)).collect();
            fields.push(arrow_field(&f.name, &f.schema));
            columns.push(build(&f.schema, &child)?);
        }
        (fields, columns)
    } else {
        (
            vec![arrow_field("value", schema)],
            vec![build(schema, &refs)?],
        )
    };
    RecordBatch::try_new(Arc::new(ArrowSchema::new(fields)), columns)
        .map_err(|e| ConnectError::new(format!("cannot build Arrow batch: {e}")))
}

static NULL: Value = Value::Null;

fn struct_child(v: &Value, i: usize) -> &Value {
    match v {
        Value::Struct(s) => s.values().get(i).unwrap_or(&NULL),
        _ => &NULL,
    }
}

fn arrow_field(name: &str, schema: &Schema) -> Field {
    Field::new(name, arrow_type(schema), schema.optional)
}

fn arrow_type(schema: &Schema) -> DataType {
    match logical::logical_name(schema) {
        Some(logical::DECIMAL) => {
            let scale = logical::decimal_scale(schema).unwrap_or(0);
            return DataType::Decimal128(DECIMAL_PRECISION, scale as i8);
        }
        Some(logical::DATE) => return DataType::Date32,
        Some(logical::TIME) => return DataType::Time32(TimeUnit::Millisecond),
        Some(logical::TIMESTAMP) => {
            return DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into()));
        }
        _ => {}
    }
    match schema.schema_type {
        SchemaType::Int8 => DataType::Int8,
        SchemaType::Int16 => DataType::Int16,
        SchemaType::Int32 => DataType::Int32,
        SchemaType::Int64 => DataType::Int64,
        SchemaType::Float32 => DataType::Float32,
        SchemaType::Float64 => DataType::Float64,
        SchemaType::Boolean => DataType::Boolean,
        SchemaType::String => DataType::Utf8,
        SchemaType::Bytes => DataType::Binary,
        SchemaType::Array => {
            let item = schema.value_schema.as_deref().expect("array item schema");
            DataType::List(Arc::new(arrow_field("element", item)))
        }
        SchemaType::Map => {
            let (k, v) = map_schemas(schema);
            DataType::Map(Arc::new(map_entries_field(k, v)), false)
        }
        SchemaType::Struct => DataType::Struct(struct_fields(schema)),
    }
}

fn map_schemas(schema: &Schema) -> (&Schema, &Schema) {
    (
        schema.key_schema.as_deref().expect("map key schema"),
        schema.value_schema.as_deref().expect("map value schema"),
    )
}

fn map_entries_field(k: &Schema, v: &Schema) -> Field {
    Field::new(
        "key_value",
        DataType::Struct(Fields::from(vec![
            Field::new("key", arrow_type(k), false),
            arrow_field("value", v),
        ])),
        false,
    )
}

fn struct_fields(schema: &Schema) -> Fields {
    Fields::from(
        schema
            .fields
            .iter()
            .map(|f| arrow_field(&f.name, &f.schema))
            .collect::<Vec<_>>(),
    )
}

fn mismatch(schema: &Schema, v: &Value) -> ConnectError {
    ConnectError::new(format!(
        "cannot write a {} value in a {} Parquet column",
        v.type_name(),
        schema.schema_type
    ))
}

fn nulls(values: &[&Value]) -> Option<NullBuffer> {
    if values.iter().any(|v| v.is_null()) {
        Some(NullBuffer::from(
            values.iter().map(|v| !v.is_null()).collect::<Vec<_>>(),
        ))
    } else {
        None
    }
}

macro_rules! primitive {
    ($array:ty, $values:expr, $schema:expr, $($pat:pat => $out:expr),+) => {{
        let mut out = Vec::with_capacity($values.len());
        for v in $values {
            out.push(match v {
                Value::Null => None,
                $($pat => Some($out),)+
                other => return Err(mismatch($schema, other)),
            });
        }
        Arc::new(<$array>::from(out)) as ArrayRef
    }};
}

fn decimal_i128(bytes: &[u8]) -> ConnectResult<i128> {
    if bytes.len() > 16 {
        return Err(ConnectError::new("decimal does not fit in 38 digits"));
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

fn build(schema: &Schema, values: &[&Value]) -> ConnectResult<ArrayRef> {
    if values.is_empty() {
        return Ok(new_null_array(&arrow_type(schema), 0));
    }
    match logical::logical_name(schema) {
        Some(logical::DECIMAL) => {
            let scale =
                logical::decimal_scale(schema).map_err(|e| ConnectError::new(e.to_string()))?;
            let mut out = Vec::with_capacity(values.len());
            for v in values {
                out.push(match v {
                    Value::Null => None,
                    Value::Bytes(b) => Some(decimal_i128(b)?),
                    other => return Err(mismatch(schema, other)),
                });
            }
            let a = Decimal128Array::from(out)
                .with_precision_and_scale(DECIMAL_PRECISION, scale as i8)
                .map_err(|e| ConnectError::new(e.to_string()))?;
            return Ok(Arc::new(a));
        }
        Some(logical::DATE) => {
            return Ok(primitive!(Date32Array, values, schema, Value::Int32(i) => *i));
        }
        Some(logical::TIME) => {
            return Ok(primitive!(Time32MillisecondArray, values, schema, Value::Int32(i) => *i));
        }
        Some(logical::TIMESTAMP) => {
            let a =
                match primitive!(TimestampMillisecondArray, values, schema, Value::Int64(i) => *i)
                    .as_any()
                    .downcast_ref::<TimestampMillisecondArray>()
                {
                    Some(a) => a.clone().with_timezone("UTC"),
                    None => unreachable!("built a timestamp array"),
                };
            return Ok(Arc::new(a));
        }
        _ => {}
    }
    Ok(match schema.schema_type {
        SchemaType::Int8 => primitive!(Int8Array, values, schema, Value::Int8(i) => *i),
        SchemaType::Int16 => primitive!(Int16Array, values, schema, Value::Int16(i) => *i),
        SchemaType::Int32 => primitive!(Int32Array, values, schema, Value::Int32(i) => *i),
        SchemaType::Int64 => primitive!(Int64Array, values, schema, Value::Int64(i) => *i),
        SchemaType::Float32 => primitive!(Float32Array, values, schema, Value::Float32(f) => *f),
        SchemaType::Float64 => primitive!(Float64Array, values, schema, Value::Float64(f) => *f),
        SchemaType::Boolean => primitive!(BooleanArray, values, schema, Value::Boolean(b) => *b),
        SchemaType::String => {
            primitive!(StringArray, values, schema, Value::String(s) => s.as_str())
        }
        SchemaType::Bytes => {
            primitive!(BinaryArray, values, schema, Value::Bytes(b) => b.as_slice())
        }
        SchemaType::Struct => {
            let fields = struct_fields(schema);
            let mut columns = Vec::with_capacity(schema.fields.len());
            for (i, f) in schema.fields.iter().enumerate() {
                let child: Vec<&Value> = values.iter().map(|v| struct_child(v, i)).collect();
                columns.push(build(&f.schema, &child)?);
            }
            for v in values {
                if !matches!(v, Value::Null | Value::Struct(_)) {
                    return Err(mismatch(schema, v));
                }
            }
            Arc::new(
                StructArray::try_new(fields, columns, nulls(values))
                    .map_err(|e| ConnectError::new(e.to_string()))?,
            )
        }
        SchemaType::Array => {
            let item = schema.value_schema.as_deref().expect("array item schema");
            let mut children: Vec<&Value> = Vec::new();
            for v in values {
                match v {
                    Value::Null => {}
                    Value::Array(items) => children.extend(items.iter()),
                    other => return Err(mismatch(schema, other)),
                }
            }
            let child = build(item, &children)?;
            Arc::new(
                ListArray::try_new(
                    Arc::new(arrow_field("element", item)),
                    OffsetBuffer::from_lengths(lengths(values, |v| match v {
                        Value::Array(i) => i.len(),
                        _ => 0,
                    })),
                    child,
                    nulls(values),
                )
                .map_err(|e| ConnectError::new(e.to_string()))?,
            )
        }
        SchemaType::Map => {
            let (k, v) = map_schemas(schema);
            let mut keys: Vec<&Value> = Vec::new();
            let mut vals: Vec<&Value> = Vec::new();
            for value in values {
                match value {
                    Value::Null => {}
                    Value::Map(entries) => {
                        for (ek, ev) in entries {
                            keys.push(ek);
                            vals.push(ev);
                        }
                    }
                    other => return Err(mismatch(schema, other)),
                }
            }
            let entries_field = map_entries_field(k, v);
            let DataType::Struct(entry_fields) = entries_field.data_type().clone() else {
                unreachable!("map entries are structs")
            };
            let entries =
                StructArray::try_new(entry_fields, vec![build(k, &keys)?, build(v, &vals)?], None)
                    .map_err(|e| ConnectError::new(e.to_string()))?;
            Arc::new(
                MapArray::try_new(
                    Arc::new(entries_field),
                    OffsetBuffer::from_lengths(lengths(values, |v| match v {
                        Value::Map(e) => e.len(),
                        _ => 0,
                    })),
                    entries,
                    nulls(values),
                    false,
                )
                .map_err(|e| ConnectError::new(e.to_string()))?,
            )
        }
    })
}

fn lengths(values: &[&Value], len: impl Fn(&Value) -> usize) -> Vec<usize> {
    values.iter().map(|v| len(v)).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use franzoxide_connect_data::{Schema as S, SchemaBuilder, Struct};
    use parquet::file::reader::{FileReader, SerializedFileReader};

    #[test]
    fn writes_nested_values() {
        let item = SchemaBuilder::struct_()
            .name("Item")
            .field("sku", S::string())
            .field("qty", S::optional_int32())
            .build();
        let schema = SchemaBuilder::struct_()
            .name("Order")
            .field("id", S::int64())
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
        let mut values = Vec::new();
        for i in 0..3i64 {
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
            values.push(Value::Struct(s));
        }
        let batch = record_batch(&schema, &values).unwrap();
        assert_eq!(batch.num_rows(), 3);
        let price = batch
            .column(1)
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .unwrap();
        assert_eq!(price.value_as_string(0), "-1.25");

        let format = ParquetFormat::new("snappy").unwrap();
        assert_eq!(format.extension(), ".snappy.parquet");
        let mut w = format.writer(Some(&schema)).unwrap();
        for v in &values {
            w.write(&ConnectRecord::new("t", v.clone())).unwrap();
        }
        let bytes = w.finish().unwrap();
        let reader = SerializedFileReader::new(Bytes::from(bytes)).unwrap();
        assert_eq!(reader.metadata().file_metadata().num_rows(), 3);
    }
}
