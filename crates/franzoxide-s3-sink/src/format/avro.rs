//! `AvroFormat`: Avro object container files, with the Avro schema derived
//! from the Connect schema like `AvroData` (the converter's mapping).

use apache_avro::{Codec, Schema as AvroSchema};
use franzoxide_connect_data::{ConnectRecord, SchemaRef};
use franzoxide_converters::avro::data::{self, Node};
use franzoxide_plugin_sdk::{ConnectError, ConnectResult};

use super::{Format, RecordWriter};

pub struct AvroFormat {
    codec: Codec,
}

impl AvroFormat {
    pub fn new(codec: &str) -> ConnectResult<Self> {
        let codec = match codec {
            "null" | "" => Codec::Null,
            "deflate" => Codec::Deflate(Default::default()),
            "snappy" => Codec::Snappy,
            "zstandard" | "zstd" => Codec::Zstandard(Default::default()),
            other => return Err(ConnectError::new(format!("unsupported avro.codec {other}"))),
        };
        Ok(AvroFormat { codec })
    }
}

impl Format for AvroFormat {
    fn extension(&self) -> String {
        ".avro".into()
    }

    fn schema_bound(&self) -> bool {
        true
    }

    fn writer(&self, schema: Option<&SchemaRef>) -> ConnectResult<Box<dyn RecordWriter>> {
        let schema = schema
            .ok_or_else(|| ConnectError::new("AvroFormat requires records with a value schema"))?
            .clone();
        let json = data::connect_to_avro(&schema).to_string();
        let (node, _) =
            data::avro_to_connect(&json).map_err(|e| ConnectError::new(e.to_string()))?;
        let avro = AvroSchema::parse_str(&json)
            .map_err(|e| ConnectError::new(format!("invalid Avro schema: {e}")))?;
        Ok(Box::new(AvroWriter {
            schema,
            node,
            avro,
            codec: self.codec,
            values: Vec::new(),
        }))
    }
}

struct AvroWriter {
    schema: SchemaRef,
    node: Node,
    avro: AvroSchema,
    codec: Codec,
    values: Vec<apache_avro::types::Value>,
}

impl RecordWriter for AvroWriter {
    fn write(&mut self, record: &ConnectRecord) -> ConnectResult<()> {
        let v = data::encode(&self.schema, &record.value, &self.node)
            .map_err(|e| ConnectError::new(e.to_string()))?;
        self.values.push(v);
        Ok(())
    }

    fn finish(self: Box<Self>) -> ConnectResult<Vec<u8>> {
        let err = |e: apache_avro::Error| ConnectError::new(format!("Avro write failed: {e}"));
        let mut w =
            apache_avro::Writer::with_codec(&self.avro, Vec::new(), self.codec).map_err(err)?;
        for v in self.values {
            w.append_value(v).map_err(err)?;
        }
        w.into_inner().map_err(err)
    }
}
