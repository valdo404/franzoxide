//! `JsonFormat`: one JSON document per line, written like `JsonConverter`
//! with `schemas.enable=false`.

use franzoxide_connect_data::{ConnectRecord, SchemaRef};
use franzoxide_converters::JsonConverter;
use franzoxide_plugin_sdk::{ConnectError, ConnectResult};

use super::{Format, RecordWriter, gzip};

pub struct JsonFormat {
    gzip: bool,
}

impl JsonFormat {
    pub fn new(gzip: bool) -> Self {
        JsonFormat { gzip }
    }
}

impl Format for JsonFormat {
    fn extension(&self) -> String {
        if self.gzip {
            ".json.gz".into()
        } else {
            ".json".into()
        }
    }

    fn schema_bound(&self) -> bool {
        false
    }

    fn writer(&self, _schema: Option<&SchemaRef>) -> ConnectResult<Box<dyn RecordWriter>> {
        Ok(Box::new(JsonWriter {
            converter: JsonConverter::with_schemas(false),
            out: Vec::new(),
            gzip: self.gzip,
        }))
    }
}

struct JsonWriter {
    converter: JsonConverter,
    out: Vec<u8>,
    gzip: bool,
}

impl RecordWriter for JsonWriter {
    fn write(&mut self, record: &ConnectRecord) -> ConnectResult<()> {
        let json = self
            .converter
            .to_json(record.value_schema.as_ref(), &record.value)
            .map_err(|e| ConnectError::new(e.to_string()))?;
        serde_json::to_writer(&mut self.out, &json)
            .map_err(|e| ConnectError::new(e.to_string()))?;
        self.out.push(b'\n');
        Ok(())
    }

    fn finish(self: Box<Self>) -> ConnectResult<Vec<u8>> {
        if self.gzip {
            gzip(self.out)
        } else {
            Ok(self.out)
        }
    }
}
