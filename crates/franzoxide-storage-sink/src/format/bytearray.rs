//! `ByteArrayFormat`: raw `BYTES` (or `STRING`) values joined by a separator.

use franzoxide_connect_data::{ConnectRecord, SchemaRef, Value};
use franzoxide_plugin_sdk::{ConnectError, ConnectResult};

use super::{Format, RecordWriter, gzip};
use crate::config::StorageSinkConfig;

pub struct ByteArrayFormat {
    extension: String,
    separator: Vec<u8>,
    gzip: bool,
}

impl ByteArrayFormat {
    pub fn new(config: &StorageSinkConfig) -> Self {
        ByteArrayFormat {
            extension: config.bytearray_extension.clone(),
            separator: config.bytearray_separator.clone(),
            gzip: config.gzip,
        }
    }
}

impl Format for ByteArrayFormat {
    fn extension(&self) -> String {
        if self.gzip {
            format!("{}.gz", self.extension)
        } else {
            self.extension.clone()
        }
    }

    fn schema_bound(&self) -> bool {
        false
    }

    fn writer(&self, _schema: Option<&SchemaRef>) -> ConnectResult<Box<dyn RecordWriter>> {
        Ok(Box::new(ByteArrayWriter {
            separator: self.separator.clone(),
            out: Vec::new(),
            gzip: self.gzip,
        }))
    }
}

struct ByteArrayWriter {
    separator: Vec<u8>,
    out: Vec<u8>,
    gzip: bool,
}

impl RecordWriter for ByteArrayWriter {
    fn write(&mut self, record: &ConnectRecord) -> ConnectResult<()> {
        match &record.value {
            Value::Bytes(b) => self.out.extend_from_slice(b),
            Value::String(s) => self.out.extend_from_slice(s.as_bytes()),
            other => {
                return Err(ConnectError::new(format!(
                    "ByteArrayFormat requires BYTES values (use the ByteArrayConverter), got {}",
                    other.type_name()
                )));
            }
        }
        self.out.extend_from_slice(&self.separator);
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
