//! `ParquetFormat`: Connect records converted to Arrow record batches and
//! written with the `parquet` crate. A non-struct value is written as a
//! single `value` column.

use std::sync::Arc;

use arrow_array::RecordBatch;
use franzoxide_arrow::Options;
use franzoxide_connect_data::{ConnectRecord, SchemaRef, Value};
use franzoxide_plugin_sdk::{ConnectError, ConnectResult};
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, GzipLevel, ZstdLevel};
use parquet::file::properties::WriterProperties;

use super::{Format, RecordWriter};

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

/// A record batch of values sharing a Connect schema, with the Confluent
/// Parquet types (milliseconds).
pub fn record_batch(schema: &SchemaRef, values: &[Value]) -> ConnectResult<RecordBatch> {
    let target = Arc::new(franzoxide_arrow::arrow_schema(schema, &Options::PARQUET));
    franzoxide_arrow::record_batch(target, schema, values).map_err(|e| ConnectError::new(e.0))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::Decimal128Array;
    use bytes::Bytes;
    use franzoxide_connect_data::logical;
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
