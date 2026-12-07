//! Field level transforms: InsertField, ReplaceField, MaskField, Cast,
//! ExtractField, HoistField, Flatten, SetSchemaMetadata and ValueToKey.

use std::collections::BTreeMap;
use std::sync::Arc;

use franzoxide_config::ConfigMap;
use franzoxide_connect_data::{
    ConnectRecord, Schema, SchemaBuilder, SchemaRef, SchemaType, Struct, Value, logical,
};

use crate::util::{
    copy_struct_basics, map_get, operating, optional, require_map, require_struct, required,
    with_side,
};
use crate::{Result, Side, TransformError, Transformation};

// ---------------------------------------------------------------------------
// InsertField
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
struct InsertionSpec {
    name: String,
    optional: bool,
}

impl InsertionSpec {
    fn parse(spec: Option<&str>) -> Option<Self> {
        let spec = spec?.trim();
        if spec.is_empty() {
            return None;
        }
        Some(if let Some(n) = spec.strip_suffix('!') {
            InsertionSpec {
                name: n.to_owned(),
                optional: false,
            }
        } else if let Some(n) = spec.strip_suffix('?') {
            InsertionSpec {
                name: n.to_owned(),
                optional: true,
            }
        } else {
            InsertionSpec {
                name: spec.to_owned(),
                optional: true,
            }
        })
    }
}

/// `org.apache.kafka.connect.transforms.InsertField$Key/$Value`.
pub struct InsertField {
    side: Side,
    topic: Option<InsertionSpec>,
    partition: Option<InsertionSpec>,
    offset: Option<InsertionSpec>,
    timestamp: Option<InsertionSpec>,
    static_field: Option<InsertionSpec>,
    static_value: Option<String>,
}

impl InsertField {
    pub fn new(side: Side, c: &ConfigMap) -> Result<Self> {
        let t = InsertField {
            side,
            topic: InsertionSpec::parse(c.get("topic.field")),
            partition: InsertionSpec::parse(c.get("partition.field")),
            offset: InsertionSpec::parse(c.get("offset.field")),
            timestamp: InsertionSpec::parse(c.get("timestamp.field")),
            static_field: InsertionSpec::parse(c.get("static.field")),
            static_value: c.get("static.value").map(str::to_owned),
        };
        if t.static_field.is_some() && t.static_value.is_none() {
            return Err(TransformError::Config(
                "static.value must be set when static.field is".into(),
            ));
        }
        Ok(t)
    }

    fn values(&self, r: &ConnectRecord) -> Result<Vec<(&InsertionSpec, SchemaRef, Value)>> {
        let mut out = Vec::new();
        let sch = |s: &InsertionSpec, b: SchemaBuilder| {
            if s.optional {
                b.optional().build()
            } else {
                b.build()
            }
        };
        if let Some(s) = &self.topic {
            out.push((
                s,
                sch(s, SchemaBuilder::new(SchemaType::String)),
                Value::String(r.topic.clone()),
            ));
        }
        if let Some(s) = &self.partition {
            out.push((
                s,
                sch(s, SchemaBuilder::new(SchemaType::Int32)),
                r.kafka_partition.map_or(Value::Null, Value::Int32),
            ));
        }
        if let Some(s) = &self.offset {
            if r.source_partition.is_some() {
                return Err(TransformError::Data(
                    "Only SinkRecord supported for [field insertion], found: SourceRecord".into(),
                ));
            }
            out.push((
                s,
                sch(s, SchemaBuilder::new(SchemaType::Int64)),
                Value::Int64(r.kafka_offset),
            ));
        }
        if let Some(s) = &self.timestamp {
            out.push((
                s,
                sch(s, logical::timestamp_builder()),
                r.timestamp.map_or(Value::Null, Value::Int64),
            ));
        }
        if let (Some(s), Some(v)) = (&self.static_field, &self.static_value) {
            out.push((
                s,
                sch(s, SchemaBuilder::new(SchemaType::String)),
                Value::String(v.clone()),
            ));
        }
        Ok(out)
    }
}

impl Transformation for InsertField {
    fn apply(&self, record: ConnectRecord) -> Result<Option<ConnectRecord>> {
        let (schema, value) = operating(&record, self.side);
        if value.is_null() {
            return Ok(Some(record));
        }
        let inserts = self.values(&record)?;
        match schema {
            None => {
                let mut map = require_map(value, "field insertion")?.clone();
                for (spec, _, v) in inserts {
                    map.retain(|(k, _)| k.as_str() != Some(&spec.name));
                    map.push((Value::String(spec.name.clone()), v));
                }
                let side = self.side;
                Ok(Some(with_side(record, side, None, Value::Map(map))))
            }
            Some(schema) => {
                let s = require_struct(value, "field insertion")?;
                let mut b = copy_struct_basics(schema);
                for f in &schema.fields {
                    b = b.field(f.name.clone(), f.schema.clone());
                }
                for (spec, fs, _) in &inserts {
                    b = b.field(spec.name.clone(), fs.clone());
                }
                let new_schema = b.build();
                let mut values: Vec<Value> = s.values().to_vec();
                values.extend(inserts.into_iter().map(|(_, _, v)| v));
                let ns = Struct::from_values(new_schema.clone(), values)?;
                ns.validate()?;
                let side = self.side;
                Ok(Some(with_side(
                    record,
                    side,
                    Some(new_schema),
                    Value::Struct(ns),
                )))
            }
        }
    }
}

// ---------------------------------------------------------------------------
// ReplaceField
// ---------------------------------------------------------------------------

/// `org.apache.kafka.connect.transforms.ReplaceField$Key/$Value`.
pub struct ReplaceField {
    side: Side,
    exclude: Vec<String>,
    include: Vec<String>,
    renames: BTreeMap<String, String>,
}

impl ReplaceField {
    pub fn new(side: Side, c: &ConfigMap) -> Result<Self> {
        let list = |a: &str, b: &str| {
            let mut v = c.get_list(a);
            v.extend(c.get_list(b));
            v
        };
        let mut renames = BTreeMap::new();
        for pair in c.get_list("renames") {
            let (from, to) = pair
                .split_once(':')
                .ok_or_else(|| TransformError::Config(format!("Invalid rename mapping: {pair}")))?;
            renames.insert(from.to_owned(), to.to_owned());
        }
        Ok(ReplaceField {
            side,
            exclude: list("exclude", "blacklist"),
            include: list("include", "whitelist"),
            renames,
        })
    }

    fn keep(&self, name: &str) -> bool {
        !self.exclude.iter().any(|e| e == name)
            && (self.include.is_empty() || self.include.iter().any(|i| i == name))
    }

    fn renamed<'a>(&'a self, name: &'a str) -> &'a str {
        self.renames.get(name).map_or(name, String::as_str)
    }
}

impl Transformation for ReplaceField {
    fn apply(&self, record: ConnectRecord) -> Result<Option<ConnectRecord>> {
        let (schema, value) = operating(&record, self.side);
        if value.is_null() {
            return Ok(Some(record));
        }
        let side = self.side;
        match schema {
            None => {
                let map = require_map(value, "field replacement")?;
                let out = map
                    .iter()
                    .filter_map(|(k, v)| {
                        let k = k.as_str()?;
                        self.keep(k)
                            .then(|| (Value::String(self.renamed(k).to_owned()), v.clone()))
                    })
                    .collect();
                Ok(Some(with_side(record, side, None, Value::Map(out))))
            }
            Some(schema) => {
                let s = require_struct(value, "field replacement")?;
                let mut b = copy_struct_basics(schema);
                let mut values = Vec::new();
                for f in &schema.fields {
                    if self.keep(&f.name) {
                        b = b.field(self.renamed(&f.name), f.schema.clone());
                        values.push(s.values()[f.index].clone());
                    }
                }
                let ns = b.build();
                let st = Struct::from_values(ns.clone(), values)?;
                Ok(Some(with_side(record, side, Some(ns), Value::Struct(st))))
            }
        }
    }
}

// ---------------------------------------------------------------------------
// MaskField
// ---------------------------------------------------------------------------

/// `org.apache.kafka.connect.transforms.MaskField$Key/$Value`.
pub struct MaskField {
    side: Side,
    fields: Vec<String>,
    replacement: Option<String>,
}

impl MaskField {
    pub fn new(side: Side, c: &ConfigMap) -> Result<Self> {
        let fields = c.get_list("fields");
        if fields.is_empty() {
            return Err(TransformError::Config("fields must not be empty".into()));
        }
        Ok(MaskField {
            side,
            fields,
            replacement: c.get_non_blank("replacement").map(str::to_owned),
        })
    }

    fn masked(&self, v: &Value) -> Result<Value> {
        if let Some(r) = &self.replacement {
            let bad =
                || TransformError::Data(format!("Unable to convert {r} to {}", v.type_name()));
            return Ok(match v {
                Value::Int8(_) => Value::Int8(r.parse().map_err(|_| bad())?),
                Value::Int16(_) => Value::Int16(r.parse().map_err(|_| bad())?),
                Value::Int32(_) => Value::Int32(r.parse().map_err(|_| bad())?),
                Value::Int64(_) => Value::Int64(r.parse().map_err(|_| bad())?),
                Value::Float32(_) => Value::Float32(r.parse().map_err(|_| bad())?),
                Value::Float64(_) => Value::Float64(r.parse().map_err(|_| bad())?),
                Value::String(_) => Value::String(r.clone()),
                Value::Null => Value::Null,
                _ => {
                    return Err(TransformError::Data(format!(
                        "Cannot mask value of type {} with custom replacement",
                        v.type_name()
                    )));
                }
            });
        }
        Ok(match v {
            Value::Null => Value::Null,
            Value::Int8(_) => Value::Int8(0),
            Value::Int16(_) => Value::Int16(0),
            Value::Int32(_) => Value::Int32(0),
            Value::Int64(_) => Value::Int64(0),
            Value::Float32(_) => Value::Float32(0.0),
            Value::Float64(_) => Value::Float64(0.0),
            Value::Boolean(_) => Value::Boolean(false),
            Value::String(_) => Value::String(String::new()),
            Value::Bytes(_) => Value::Bytes(Vec::new()),
            Value::Array(_) => Value::Array(Vec::new()),
            Value::Map(_) => Value::Map(Vec::new()),
            Value::Struct(_) => {
                return Err(TransformError::Data("Cannot mask Struct values".into()));
            }
        })
    }
}

impl Transformation for MaskField {
    fn apply(&self, record: ConnectRecord) -> Result<Option<ConnectRecord>> {
        let (schema, value) = operating(&record, self.side);
        if value.is_null() {
            return Ok(Some(record));
        }
        let side = self.side;
        match schema {
            None => {
                let mut map = require_map(value, "masking fields")?.clone();
                for (k, v) in map.iter_mut() {
                    if k.as_str()
                        .is_some_and(|k| self.fields.iter().any(|f| f == k))
                    {
                        *v = self.masked(v)?;
                    }
                }
                Ok(Some(with_side(record, side, None, Value::Map(map))))
            }
            Some(schema) => {
                let s = require_struct(value, "masking fields")?;
                let mut values = s.values().to_vec();
                for f in &schema.fields {
                    if self.fields.contains(&f.name) {
                        values[f.index] = self.masked(&values[f.index])?;
                    }
                }
                let st = Struct::from_values(schema.clone(), values)?;
                let schema = schema.clone();
                Ok(Some(with_side(
                    record,
                    side,
                    Some(schema),
                    Value::Struct(st),
                )))
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Cast
// ---------------------------------------------------------------------------

/// `org.apache.kafka.connect.transforms.Cast$Key/$Value`.
pub struct Cast {
    side: Side,
    whole: Option<SchemaType>,
    fields: BTreeMap<String, SchemaType>,
}

fn cast_type(name: &str) -> Result<SchemaType> {
    let t = match name.trim().to_ascii_lowercase().as_str() {
        "int8" => SchemaType::Int8,
        "int16" => SchemaType::Int16,
        "int32" => SchemaType::Int32,
        "int64" => SchemaType::Int64,
        "float32" => SchemaType::Float32,
        "float64" => SchemaType::Float64,
        "boolean" => SchemaType::Boolean,
        "string" => SchemaType::String,
        other => {
            return Err(TransformError::Config(format!(
                "Invalid type found in casting spec: {other}"
            )));
        }
    };
    Ok(t)
}

impl Cast {
    pub fn new(side: Side, c: &ConfigMap) -> Result<Self> {
        let spec = c.get_list("spec");
        if spec.is_empty() {
            return Err(TransformError::Config(
                "Must specify at least one field to cast.".into(),
            ));
        }
        let mut whole = None;
        let mut fields = BTreeMap::new();
        for s in &spec {
            match s.split_once(':') {
                Some((f, t)) => {
                    fields.insert(f.trim().to_owned(), cast_type(t)?);
                }
                None => {
                    if spec.len() > 1 {
                        return Err(TransformError::Config(
                            "Cast transformations that specify a type to cast the entire value to may only specify a single cast in their spec".into(),
                        ));
                    }
                    whole = Some(cast_type(s)?);
                }
            }
        }
        Ok(Cast {
            side,
            whole,
            fields,
        })
    }
}

/// `Cast.castValueToType`.
pub fn cast_value(schema: Option<&Schema>, v: &Value, to: SchemaType) -> Result<Value> {
    if v.is_null() {
        return Ok(Value::Null);
    }
    if let Some(s) = schema
        && logical::logical_name(s) == Some(logical::DECIMAL)
        && let Value::Bytes(b) = v
    {
        let d = logical::Decimal::from_bytes(b, logical::decimal_scale(s)?);
        return cast_value(None, &Value::String(d.to_plain_string()), to);
    }
    let bad = || {
        TransformError::Data(format!(
            "Unexpected type in Cast transformation: cannot cast {} to {to}",
            v.type_name()
        ))
    };
    let as_f64 = || -> Result<f64> {
        match v {
            Value::Boolean(b) => Ok(if *b { 1.0 } else { 0.0 }),
            Value::String(s) => s.trim().parse().map_err(|_| bad()),
            other => other.as_f64().ok_or_else(bad),
        }
    };
    let as_i64 = || -> Result<i64> {
        match v {
            Value::Boolean(b) => Ok(i64::from(*b)),
            Value::Float32(f) => Ok(*f as i64),
            Value::Float64(f) => Ok(*f as i64),
            Value::String(s) => s.trim().parse().map_err(|_| bad()),
            other => other.as_i64().ok_or_else(bad),
        }
    };
    Ok(match to {
        SchemaType::Int8 => Value::Int8(as_i64()? as i8),
        SchemaType::Int16 => Value::Int16(as_i64()? as i16),
        SchemaType::Int32 => Value::Int32(as_i64()? as i32),
        SchemaType::Int64 => Value::Int64(as_i64()?),
        SchemaType::Float32 => Value::Float32(as_f64()? as f32),
        SchemaType::Float64 => Value::Float64(as_f64()?),
        SchemaType::Boolean => match v {
            Value::String(s) => Value::Boolean(s.trim().eq_ignore_ascii_case("true")),
            Value::Boolean(b) => Value::Boolean(*b),
            _ => Value::Boolean(as_f64()? != 0.0),
        },
        SchemaType::String => match v {
            Value::Bytes(b) => Value::String(base64_like(b)),
            other => Value::String(other.to_string()),
        },
        _ => return Err(bad()),
    })
}

fn base64_like(b: &[u8]) -> String {
    // Java's Cast uses Base64 for byte arrays.
    const ALPHABET: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::new();
    for chunk in b.chunks(3) {
        let n = chunk.len();
        let v = (u32::from(chunk[0]) << 16)
            | (u32::from(*chunk.get(1).unwrap_or(&0)) << 8)
            | u32::from(*chunk.get(2).unwrap_or(&0));
        for i in 0..4 {
            if i <= n {
                out.push(ALPHABET[((v >> (18 - 6 * i)) & 63) as usize] as char);
            } else {
                out.push('=');
            }
        }
    }
    out
}

fn cast_schema(original: &Schema, to: SchemaType) -> Result<SchemaRef> {
    let mut b = SchemaBuilder::new(to);
    if original.optional {
        b = b.optional();
    }
    if let Some(d) = &original.default_value {
        b = b.default_value(cast_value(Some(original), d, to)?);
    }
    Ok(b.build())
}

impl Transformation for Cast {
    fn apply(&self, record: ConnectRecord) -> Result<Option<ConnectRecord>> {
        let (schema, value) = operating(&record, self.side);
        let side = self.side;
        if let Some(to) = self.whole {
            let new_schema = schema.map(|s| cast_schema(s, to)).transpose()?;
            let v = cast_value(schema.map(|s| s.as_ref()), value, to)?;
            return Ok(Some(with_side(record, side, new_schema, v)));
        }
        if value.is_null() {
            return Ok(Some(record));
        }
        match schema {
            None => {
                let mut map = require_map(value, "cast types")?.clone();
                for (k, v) in map.iter_mut() {
                    if let Some(to) = k.as_str().and_then(|k| self.fields.get(k)) {
                        *v = cast_value(None, v, *to)?;
                    }
                }
                Ok(Some(with_side(record, side, None, Value::Map(map))))
            }
            Some(schema) => {
                let s = require_struct(value, "cast types")?;
                let mut b = copy_struct_basics(schema);
                let mut values = Vec::new();
                for f in &schema.fields {
                    match self.fields.get(&f.name) {
                        Some(to) => {
                            b = b.field(f.name.clone(), cast_schema(&f.schema, *to)?);
                            values.push(cast_value(Some(&f.schema), &s.values()[f.index], *to)?);
                        }
                        None => {
                            b = b.field(f.name.clone(), f.schema.clone());
                            values.push(s.values()[f.index].clone());
                        }
                    }
                }
                let ns = b.build();
                let st = Struct::from_values(ns.clone(), values)?;
                Ok(Some(with_side(record, side, Some(ns), Value::Struct(st))))
            }
        }
    }
}

// ---------------------------------------------------------------------------
// ExtractField / HoistField
// ---------------------------------------------------------------------------

/// `org.apache.kafka.connect.transforms.ExtractField$Key/$Value`.
pub struct ExtractField {
    side: Side,
    field: String,
}

impl ExtractField {
    pub fn new(side: Side, c: &ConfigMap) -> Result<Self> {
        Ok(ExtractField {
            side,
            field: required(c, "field")?.to_owned(),
        })
    }
}

impl Transformation for ExtractField {
    fn apply(&self, record: ConnectRecord) -> Result<Option<ConnectRecord>> {
        let (schema, value) = operating(&record, self.side);
        let side = self.side;
        match schema {
            None => {
                let v = if value.is_null() {
                    Value::Null
                } else {
                    map_get(require_map(value, "field extraction")?, &self.field)
                        .cloned()
                        .unwrap_or(Value::Null)
                };
                Ok(Some(with_side(record, side, None, v)))
            }
            Some(schema) => {
                let f = schema.field(&self.field).ok_or_else(|| {
                    TransformError::Data(format!("Unknown field: {}", self.field))
                })?;
                let fs = f.schema.clone();
                let v = if value.is_null() {
                    Value::Null
                } else {
                    require_struct(value, "field extraction")?
                        .get(&self.field)?
                        .clone()
                };
                Ok(Some(with_side(record, side, Some(fs), v)))
            }
        }
    }
}

/// `org.apache.kafka.connect.transforms.HoistField$Key/$Value`.
pub struct HoistField {
    side: Side,
    field: String,
}

impl HoistField {
    pub fn new(side: Side, c: &ConfigMap) -> Result<Self> {
        Ok(HoistField {
            side,
            field: required(c, "field")?.to_owned(),
        })
    }
}

impl Transformation for HoistField {
    fn apply(&self, record: ConnectRecord) -> Result<Option<ConnectRecord>> {
        let (schema, value) = operating(&record, self.side);
        let side = self.side;
        match schema {
            None => {
                let v = Value::string_map([(self.field.clone(), value.clone())]);
                Ok(Some(with_side(record, side, None, v)))
            }
            Some(schema) => {
                let ns = SchemaBuilder::struct_()
                    .field(self.field.clone(), schema.clone())
                    .build();
                let st = Struct::from_values(ns.clone(), vec![value.clone()])?;
                Ok(Some(with_side(record, side, Some(ns), Value::Struct(st))))
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Flatten
// ---------------------------------------------------------------------------

/// `org.apache.kafka.connect.transforms.Flatten$Key/$Value`.
pub struct Flatten {
    side: Side,
    delimiter: String,
}

impl Flatten {
    pub fn new(side: Side, c: &ConfigMap) -> Result<Self> {
        Ok(Flatten {
            side,
            delimiter: c.get("delimiter").unwrap_or(".").to_owned(),
        })
    }

    fn name(&self, prefix: &str, name: &str) -> String {
        if prefix.is_empty() {
            name.to_owned()
        } else {
            format!("{prefix}{}{name}", self.delimiter)
        }
    }

    fn flatten_map(&self, prefix: &str, entries: &[(Value, Value)], out: &mut Vec<(Value, Value)>) {
        for (k, v) in entries {
            let key = self.name(prefix, &k.to_string());
            match v {
                Value::Map(inner) => self.flatten_map(&key, inner, out),
                other => out.push((Value::String(key), other.clone())),
            }
        }
    }

    fn flatten_schema(
        &self,
        prefix: &str,
        schema: &Schema,
        optional_parent: bool,
        b: &mut SchemaBuilder,
    ) {
        for f in &schema.fields {
            let name = self.name(prefix, &f.name);
            if f.schema.schema_type == SchemaType::Struct {
                self.flatten_schema(&name, &f.schema, optional_parent || f.schema.optional, b);
            } else {
                let fs = if optional_parent {
                    optional(&f.schema)
                } else {
                    f.schema.clone()
                };
                *b = std::mem::replace(b, SchemaBuilder::struct_()).field(name, fs);
            }
        }
    }

    fn flatten_values(&self, schema: &Schema, s: Option<&Struct>, out: &mut Vec<Value>) {
        for f in &schema.fields {
            let v = s.map_or(&Value::Null, |s| &s.values()[f.index]);
            if f.schema.schema_type == SchemaType::Struct {
                self.flatten_values(&f.schema, v.as_struct(), out);
            } else {
                out.push(v.clone());
            }
        }
    }
}

impl Transformation for Flatten {
    fn apply(&self, record: ConnectRecord) -> Result<Option<ConnectRecord>> {
        let (schema, value) = operating(&record, self.side);
        if value.is_null() {
            return Ok(Some(record));
        }
        let side = self.side;
        match schema {
            None => {
                let mut out = Vec::new();
                self.flatten_map("", require_map(value, "flattening")?, &mut out);
                Ok(Some(with_side(record, side, None, Value::Map(out))))
            }
            Some(schema) => {
                let s = require_struct(value, "flattening")?;
                let mut b = copy_struct_basics(schema);
                self.flatten_schema("", schema, false, &mut b);
                let ns = b.build();
                let mut values = Vec::new();
                self.flatten_values(schema, Some(s), &mut values);
                let st = Struct::from_values(ns.clone(), values)?;
                Ok(Some(with_side(record, side, Some(ns), Value::Struct(st))))
            }
        }
    }
}

// ---------------------------------------------------------------------------
// SetSchemaMetadata
// ---------------------------------------------------------------------------

/// `org.apache.kafka.connect.transforms.SetSchemaMetadata$Key/$Value`.
pub struct SetSchemaMetadata {
    side: Side,
    name: Option<String>,
    version: Option<i32>,
}

impl SetSchemaMetadata {
    pub fn new(side: Side, c: &ConfigMap) -> Result<Self> {
        let name = c.get_non_blank("schema.name").map(str::to_owned);
        let version = c
            .get_non_blank("schema.version")
            .map(|v| {
                v.parse()
                    .map_err(|_| TransformError::Config(format!("invalid schema.version {v}")))
            })
            .transpose()?;
        if name.is_none() && version.is_none() {
            return Err(TransformError::Config(
                "Neither schema name nor version configured".into(),
            ));
        }
        Ok(SetSchemaMetadata {
            side,
            name,
            version,
        })
    }
}

impl Transformation for SetSchemaMetadata {
    fn apply(&self, record: ConnectRecord) -> Result<Option<ConnectRecord>> {
        let (schema, value) = operating(&record, self.side);
        let schema = schema.ok_or_else(|| {
            TransformError::Data("Schema required for [updating schema metadata]".into())
        })?;
        let mut ns = (**schema).clone();
        if let Some(n) = &self.name {
            ns.name = Some(n.clone());
        }
        if let Some(v) = self.version {
            ns.version = Some(v);
        }
        let ns = Arc::new(ns);
        let v = match value {
            Value::Struct(s) => {
                Value::Struct(Struct::from_values(ns.clone(), s.values().to_vec())?)
            }
            other => other.clone(),
        };
        let side = self.side;
        Ok(Some(with_side(record, side, Some(ns), v)))
    }
}

// ---------------------------------------------------------------------------
// ValueToKey
// ---------------------------------------------------------------------------

/// `org.apache.kafka.connect.transforms.ValueToKey`.
pub struct ValueToKey {
    fields: Vec<String>,
}

impl ValueToKey {
    pub fn new(c: &ConfigMap) -> Result<Self> {
        let fields = c.get_list("fields");
        if fields.is_empty() {
            return Err(TransformError::Config("fields must not be empty".into()));
        }
        Ok(ValueToKey { fields })
    }
}

impl Transformation for ValueToKey {
    fn apply(&self, record: ConnectRecord) -> Result<Option<ConnectRecord>> {
        match &record.value_schema {
            None => {
                let map = require_map(&record.value, "copying fields from value to key")?;
                let key = Value::Map(
                    self.fields
                        .iter()
                        .map(|f| {
                            (
                                Value::String(f.clone()),
                                map_get(map, f).cloned().unwrap_or(Value::Null),
                            )
                        })
                        .collect(),
                );
                Ok(Some(with_side(record, Side::Key, None, key)))
            }
            Some(schema) => {
                let s = require_struct(&record.value, "copying fields from value to key")?;
                let mut b = SchemaBuilder::struct_();
                let mut values = Vec::new();
                for f in &self.fields {
                    let field = schema.field(f).ok_or_else(|| {
                        TransformError::Data(format!("Field does not exist: {f}"))
                    })?;
                    b = b.field(f.clone(), field.schema.clone());
                    values.push(s.get_without_default(f)?.clone());
                }
                let ks = b.build();
                let st = Struct::from_values(ks.clone(), values)?;
                Ok(Some(with_side(
                    record,
                    Side::Key,
                    Some(ks),
                    Value::Struct(st),
                )))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rec() -> ConnectRecord {
        let schema = SchemaBuilder::struct_()
            .name("r")
            .field("id", Schema::int32())
            .field("ssn", Schema::string())
            .field(
                "addr",
                SchemaBuilder::struct_()
                    .field("city", Schema::string())
                    .optional()
                    .build(),
            )
            .build();
        let addr_schema = schema.field("addr").unwrap().schema.clone();
        let mut addr = Struct::new(addr_schema);
        addr.put("city", "Paris").unwrap();
        let mut s = Struct::new(schema.clone());
        s.put("id", 1i32).unwrap();
        s.put("ssn", "123").unwrap();
        s.put("addr", Value::Struct(addr)).unwrap();
        let mut r = ConnectRecord::new("t", Value::Struct(s));
        r.value_schema = Some(schema);
        r.kafka_partition = Some(2);
        r.kafka_offset = 10;
        r.timestamp = Some(5);
        r
    }

    fn cfg(pairs: &[(&str, &str)]) -> ConfigMap {
        pairs.iter().copied().collect()
    }

    #[test]
    fn insert_field_with_schema() {
        let t = InsertField::new(
            Side::Value,
            &cfg(&[
                ("topic.field", "t!"),
                ("offset.field", "o"),
                ("static.field", "s"),
                ("static.value", "v"),
            ]),
        )
        .unwrap();
        let out = t.apply(rec()).unwrap().unwrap();
        let s = out.value.as_struct().unwrap();
        assert_eq!(s.get("t").unwrap(), &Value::String("t".into()));
        assert_eq!(s.get("o").unwrap(), &Value::Int64(10));
        assert_eq!(s.get("s").unwrap(), &Value::String("v".into()));
        assert!(
            !out.value_schema
                .unwrap()
                .field("t")
                .unwrap()
                .schema
                .optional
        );
    }

    #[test]
    fn replace_mask_cast_flatten() {
        let r = ReplaceField::new(
            Side::Value,
            &cfg(&[("exclude", "ssn"), ("renames", "id:key")]),
        )
        .unwrap()
        .apply(rec())
        .unwrap()
        .unwrap();
        let s = r.value.as_struct().unwrap();
        assert_eq!(s.get("key").unwrap(), &Value::Int32(1));
        assert!(s.get("ssn").is_err());

        let m = MaskField::new(Side::Value, &cfg(&[("fields", "ssn,id")]))
            .unwrap()
            .apply(rec())
            .unwrap()
            .unwrap();
        let s = m.value.as_struct().unwrap();
        assert_eq!(s.get("ssn").unwrap(), &Value::String(String::new()));
        assert_eq!(s.get("id").unwrap(), &Value::Int32(0));

        let c = Cast::new(Side::Value, &cfg(&[("spec", "id:string")]))
            .unwrap()
            .apply(rec())
            .unwrap()
            .unwrap();
        assert_eq!(
            c.value.as_struct().unwrap().get("id").unwrap(),
            &Value::String("1".into())
        );

        let f = Flatten::new(Side::Value, &cfg(&[("delimiter", "_")]))
            .unwrap()
            .apply(rec())
            .unwrap()
            .unwrap();
        let fs = f.value_schema.unwrap();
        assert!(fs.field("addr_city").unwrap().schema.optional);
        assert_eq!(
            f.value.as_struct().unwrap().get("addr_city").unwrap(),
            &Value::String("Paris".into())
        );
    }

    #[test]
    fn extract_hoist_and_value_to_key_schemaless() {
        let mut r = ConnectRecord::new(
            "t",
            Value::string_map([("id", Value::Int64(7)), ("x", Value::from("y"))]),
        );
        r = ValueToKey::new(&cfg(&[("fields", "id")]))
            .unwrap()
            .apply(r)
            .unwrap()
            .unwrap();
        assert_eq!(r.key.map_get("id"), Some(&Value::Int64(7)));
        r = ExtractField::new(Side::Key, &cfg(&[("field", "id")]))
            .unwrap()
            .apply(r)
            .unwrap()
            .unwrap();
        assert_eq!(r.key, Value::Int64(7));
        r = HoistField::new(Side::Key, &cfg(&[("field", "k")]))
            .unwrap()
            .apply(r)
            .unwrap()
            .unwrap();
        assert_eq!(r.key.map_get("k"), Some(&Value::Int64(7)));
        assert_eq!(base64_like(b"hello"), "aGVsbG8=");
    }
}
