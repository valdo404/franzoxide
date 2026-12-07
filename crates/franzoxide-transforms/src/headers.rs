//! InsertHeader, DropHeaders and HeaderFrom.

use franzoxide_config::ConfigMap;
use franzoxide_connect_data::{ConnectRecord, Struct, Value, values};

use crate::util::{
    copy_struct_basics, map_get, operating, require_map, require_struct, required, with_side,
};
use crate::{Result, Side, TransformError, Transformation};

/// `org.apache.kafka.connect.transforms.InsertHeader`.
pub struct InsertHeader {
    header: String,
    schema: franzoxide_connect_data::SchemaRef,
    value: Value,
}

impl InsertHeader {
    pub fn new(c: &ConfigMap) -> Result<Self> {
        let header = required(c, "header")?.to_owned();
        let literal = c
            .get("value.literal")
            .ok_or_else(|| TransformError::Config("value.literal is required".into()))?;
        let (schema, value) = values::parse_string(literal);
        Ok(InsertHeader {
            header,
            schema,
            value,
        })
    }
}

impl Transformation for InsertHeader {
    fn apply(&self, mut record: ConnectRecord) -> Result<Option<ConnectRecord>> {
        record.headers.add(
            self.header.clone(),
            Some(self.schema.clone()),
            self.value.clone(),
        );
        Ok(Some(record))
    }
}

/// `org.apache.kafka.connect.transforms.DropHeaders`.
pub struct DropHeaders {
    headers: Vec<String>,
}

impl DropHeaders {
    pub fn new(c: &ConfigMap) -> Result<Self> {
        let headers = c.get_list("headers");
        if headers.is_empty() {
            return Err(TransformError::Config("headers must not be empty".into()));
        }
        Ok(DropHeaders { headers })
    }
}

impl Transformation for DropHeaders {
    fn apply(&self, mut record: ConnectRecord) -> Result<Option<ConnectRecord>> {
        record.headers.0.retain(|h| !self.headers.contains(&h.key));
        Ok(Some(record))
    }
}

/// `org.apache.kafka.connect.transforms.HeaderFrom$Key/$Value`.
pub struct HeaderFrom {
    side: Side,
    fields: Vec<String>,
    headers: Vec<String>,
    is_move: bool,
}

impl HeaderFrom {
    pub fn new(side: Side, c: &ConfigMap) -> Result<Self> {
        let fields = c.get_list("fields");
        let headers = c.get_list("headers");
        if fields.len() != headers.len() || fields.is_empty() {
            return Err(TransformError::Config(
                "'fields' config must have the same number of elements as 'headers' config".into(),
            ));
        }
        let is_move = match c.require("operation")?.to_ascii_lowercase().as_str() {
            "move" => true,
            "copy" => false,
            other => {
                return Err(TransformError::Config(format!(
                    "operation must be move or copy, was {other}"
                )));
            }
        };
        Ok(HeaderFrom {
            side,
            fields,
            headers,
            is_move,
        })
    }
}

impl Transformation for HeaderFrom {
    fn apply(&self, record: ConnectRecord) -> Result<Option<ConnectRecord>> {
        let (schema, value) = operating(&record, self.side);
        let side = self.side;
        let mut headers = record.headers.clone();
        match schema {
            None => {
                if value.is_null() {
                    return Ok(Some(record));
                }
                let map = require_map(value, "header from")?;
                for (f, h) in self.fields.iter().zip(&self.headers) {
                    headers.add(
                        h.clone(),
                        None,
                        map_get(map, f).cloned().unwrap_or(Value::Null),
                    );
                }
                let new_value = if self.is_move {
                    Value::Map(
                        map.iter()
                            .filter(|(k, _)| {
                                !k.as_str()
                                    .is_some_and(|k| self.fields.iter().any(|f| f == k))
                            })
                            .cloned()
                            .collect(),
                    )
                } else {
                    value.clone()
                };
                let mut r = with_side(record, side, None, new_value);
                r.headers = headers;
                Ok(Some(r))
            }
            Some(schema) => {
                let s = require_struct(value, "header from")?;
                for (f, h) in self.fields.iter().zip(&self.headers) {
                    let field = schema.field(f).ok_or_else(|| {
                        TransformError::Data(format!("Field does not exist: {f}"))
                    })?;
                    headers.add(h.clone(), Some(field.schema.clone()), s.get(f)?.clone());
                }
                let (ns, nv) = if self.is_move {
                    let mut b = copy_struct_basics(schema);
                    let mut values = Vec::new();
                    for f in &schema.fields {
                        if !self.fields.contains(&f.name) {
                            b = b.field(f.name.clone(), f.schema.clone());
                            values.push(s.values()[f.index].clone());
                        }
                    }
                    let ns = b.build();
                    let st = Struct::from_values(ns.clone(), values)?;
                    (ns, Value::Struct(st))
                } else {
                    (schema.clone(), value.clone())
                };
                let mut r = with_side(record, side, Some(ns), nv);
                r.headers = headers;
                Ok(Some(r))
            }
        }
    }
}
