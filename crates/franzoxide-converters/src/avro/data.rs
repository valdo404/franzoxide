//! Connect <-> Avro mapping, following Confluent's `AvroData` conventions
//! (`connect.type`, `connect.name`, `connect.version`, `connect.parameters`,
//! optional types as `["null", T]` unions, `MapEntry` arrays for maps with
//! non-string keys, Connect logical types as Avro logical types).

use std::collections::HashMap;
use std::sync::Arc;

use apache_avro::types::Value as AvroValue;
use franzoxide_connect_data::{
    Schema, SchemaBuilder, SchemaRef, SchemaType, Struct, Value, logical,
};
use serde_json::{Map, Value as Json, json};

use crate::{ConverterError, Result};

pub const NAMESPACE: &str = "io.confluent.connect.avro";
pub const DEFAULT_RECORD: &str = "ConnectDefault";
pub const UNION_NAME: &str = "io.confluent.connect.avro.Union";
pub const ENUM_PARAM: &str = "io.confluent.connect.avro.Enum";
const PRECISION_PARAM: &str = "connect.decimal.precision";
const FIXED_SIZE_PARAM: &str = "connect.fixed.size";
const MAP_ENTRY: &str = "MapEntry";

/// Avro structure needed to encode/decode values for a Connect schema.
#[derive(Debug, Clone)]
pub enum Node {
    Null,
    Boolean,
    Int,
    Long,
    Float,
    Double,
    Bytes,
    String,
    Fixed(usize),
    Enum(Vec<String>),
    Array(Box<Node>),
    Map(Box<Node>),
    /// Array of `{key, value}` records encoding a map with non-string keys.
    MapEntries(Box<Node>, Box<Node>),
    Record(Arc<Vec<(String, Node)>>),
    Union(Vec<Node>),
}

impl Node {
    fn is_null(&self) -> bool {
        matches!(self, Node::Null)
    }
}

// ---------------------------------------------------------------------------
// Connect schema -> Avro schema JSON
// ---------------------------------------------------------------------------

#[derive(Default)]
struct ToAvroCtx {
    defined: HashMap<String, ()>,
    default_records: usize,
    map_entries: usize,
}

/// Builds the Avro schema (JSON) for a Connect schema.
pub fn connect_to_avro(schema: &Schema) -> Json {
    let mut ctx = ToAvroCtx::default();
    to_avro(schema, &mut ctx, true)
}

fn split_name(full: &str) -> (Option<&str>, &str) {
    match full.rsplit_once('.') {
        Some((ns, n)) => (Some(ns), n),
        None => (None, full),
    }
}

fn to_avro(schema: &Schema, ctx: &mut ToAvroCtx, wrap_optional: bool) -> Json {
    let base = to_avro_base(schema, ctx);
    if wrap_optional && schema.optional {
        let non_null_default = schema.default_value.as_ref().is_some_and(|d| !d.is_null());
        if non_null_default {
            Json::Array(vec![base, Json::String("null".into())])
        } else {
            Json::Array(vec![Json::String("null".into()), base])
        }
    } else {
        base
    }
}

fn to_avro_base(schema: &Schema, ctx: &mut ToAvroCtx) -> Json {
    let lname = logical::logical_name(schema);
    let mut obj: Map<String, Json> = Map::new();
    let mut add_meta = true;
    match schema.schema_type {
        SchemaType::Int8 => {
            obj.insert("type".into(), "int".into());
            obj.insert("connect.type".into(), "int8".into());
        }
        SchemaType::Int16 => {
            obj.insert("type".into(), "int".into());
            obj.insert("connect.type".into(), "int16".into());
        }
        SchemaType::Int32 => {
            obj.insert("type".into(), "int".into());
            match lname {
                Some(logical::DATE) => {
                    obj.insert("logicalType".into(), "date".into());
                }
                Some(logical::TIME) => {
                    obj.insert("logicalType".into(), "time-millis".into());
                }
                _ => {}
            }
        }
        SchemaType::Int64 => {
            obj.insert("type".into(), "long".into());
            if lname == Some(logical::TIMESTAMP) {
                obj.insert("logicalType".into(), "timestamp-millis".into());
            }
        }
        SchemaType::Float32 => {
            obj.insert("type".into(), "float".into());
        }
        SchemaType::Float64 => {
            obj.insert("type".into(), "double".into());
        }
        SchemaType::Boolean => {
            obj.insert("type".into(), "boolean".into());
        }
        SchemaType::String => {
            obj.insert("type".into(), "string".into());
        }
        SchemaType::Bytes => {
            obj.insert("type".into(), "bytes".into());
            if lname == Some(logical::DECIMAL) {
                let scale = logical::decimal_scale(schema).unwrap_or(0);
                let precision: i64 = schema
                    .parameters
                    .get(PRECISION_PARAM)
                    .and_then(|p| p.parse().ok())
                    .unwrap_or(64);
                obj.insert("logicalType".into(), "decimal".into());
                obj.insert("precision".into(), json!(precision));
                obj.insert("scale".into(), json!(scale));
            }
        }
        SchemaType::Array => {
            obj.insert("type".into(), "array".into());
            let items = schema
                .value_schema
                .as_deref()
                .map_or(Json::String("null".into()), |s| to_avro(s, ctx, true));
            obj.insert("items".into(), items);
        }
        SchemaType::Map => {
            let string_keys = schema
                .key_schema
                .as_ref()
                .is_some_and(|k| k.schema_type == SchemaType::String && !k.optional);
            let values = schema
                .value_schema
                .as_deref()
                .map_or(Json::String("null".into()), |s| to_avro(s, ctx, true));
            if string_keys {
                obj.insert("type".into(), "map".into());
                obj.insert("values".into(), values);
            } else {
                ctx.map_entries += 1;
                let name = if ctx.map_entries == 1 {
                    MAP_ENTRY.to_owned()
                } else {
                    format!("{MAP_ENTRY}{}", ctx.map_entries)
                };
                let keys = schema
                    .key_schema
                    .as_deref()
                    .map_or(Json::String("null".into()), |s| to_avro(s, ctx, true));
                obj.insert("type".into(), "array".into());
                obj.insert(
                    "items".into(),
                    json!({
                        "type": "record",
                        "name": name,
                        "namespace": NAMESPACE,
                        "fields": [
                            {"name": "key", "type": keys},
                            {"name": "value", "type": values},
                        ],
                    }),
                );
            }
        }
        SchemaType::Struct => {
            let full = match &schema.name {
                Some(n) => n.clone(),
                None => {
                    ctx.default_records += 1;
                    if ctx.default_records == 1 {
                        format!("{NAMESPACE}.{DEFAULT_RECORD}")
                    } else {
                        format!("{NAMESPACE}.{DEFAULT_RECORD}{}", ctx.default_records)
                    }
                }
            };
            if ctx.defined.contains_key(&full) {
                return Json::String(full);
            }
            ctx.defined.insert(full.clone(), ());
            let (ns, n) = split_name(&full);
            obj.insert("type".into(), "record".into());
            obj.insert("name".into(), n.into());
            if let Some(ns) = ns {
                obj.insert("namespace".into(), ns.into());
            }
            if let Some(doc) = &schema.doc {
                obj.insert("doc".into(), doc.clone().into());
            }
            let fields: Vec<Json> = schema
                .fields
                .iter()
                .map(|f| {
                    let mut fo = Map::new();
                    fo.insert("name".into(), f.name.clone().into());
                    fo.insert("type".into(), to_avro(&f.schema, ctx, true));
                    if let Some(d) = &f.schema.default_value {
                        fo.insert("default".into(), default_to_avro_json(&f.schema, d));
                    } else if f.schema.optional {
                        fo.insert("default".into(), Json::Null);
                    }
                    Json::Object(fo)
                })
                .collect();
            obj.insert("fields".into(), Json::Array(fields));
            if let Some(v) = schema.version {
                obj.insert("connect.version".into(), json!(v));
            }
            if !schema.parameters.is_empty() {
                obj.insert("connect.parameters".into(), params_json(schema));
            }
            add_meta = false;
        }
    }
    if add_meta {
        if let Some(doc) = &schema.doc {
            obj.insert("connect.doc".into(), doc.clone().into());
        }
        if let Some(v) = schema.version {
            obj.insert("connect.version".into(), json!(v));
        }
        if !schema.parameters.is_empty() {
            obj.insert("connect.parameters".into(), params_json(schema));
        }
        if let Some(n) = &schema.name {
            obj.insert("connect.name".into(), n.clone().into());
        }
    }
    if obj.len() == 1 {
        obj.remove("type").expect("type")
    } else {
        Json::Object(obj)
    }
}

fn params_json(schema: &Schema) -> Json {
    Json::Object(
        schema
            .parameters
            .iter()
            .map(|(k, v)| (k.clone(), Json::String(v.clone())))
            .collect(),
    )
}

/// Avro JSON encoding of a default value.
fn default_to_avro_json(schema: &Schema, v: &Value) -> Json {
    match v {
        Value::Null => Json::Null,
        Value::Bytes(b) => Json::String(b.iter().map(|&c| c as char).collect()),
        Value::Struct(s) => Json::Object(
            s.schema()
                .fields
                .iter()
                .map(|f| {
                    (
                        f.name.clone(),
                        default_to_avro_json(&f.schema, &s.values()[f.index]),
                    )
                })
                .collect(),
        ),
        Value::Array(items) => Json::Array(
            items
                .iter()
                .map(|i| match schema.value_schema.as_deref() {
                    Some(vs) => default_to_avro_json(vs, i),
                    None => Json::Null,
                })
                .collect(),
        ),
        other => franzoxide_connect_data::json::value_to_json(other),
    }
}

// ---------------------------------------------------------------------------
// Avro schema JSON -> Connect schema
// ---------------------------------------------------------------------------

#[derive(Default)]
struct FromAvroCtx {
    named: HashMap<String, (Node, SchemaRef)>,
}

/// Parses an Avro schema (JSON text) into a Connect schema and the Avro node
/// tree used to decode values.
pub fn avro_to_connect(schema_json: &str) -> Result<(Node, SchemaRef)> {
    let json: Json = serde_json::from_str(schema_json)
        .map_err(|e| ConverterError::data(format!("invalid Avro schema: {e}")))?;
    let mut ctx = FromAvroCtx::default();
    from_avro(&json, &mut ctx, None)
}

fn qualify(name: &str, ns: Option<&str>) -> String {
    if name.contains('.') {
        name.to_owned()
    } else {
        match ns {
            Some(ns) if !ns.is_empty() => format!("{ns}.{name}"),
            _ => name.to_owned(),
        }
    }
}

fn primitive(name: &str) -> Option<(Node, SchemaRef)> {
    Some(match name {
        "null" => (
            Node::Null,
            Arc::new(
                SchemaBuilder::new(SchemaType::String)
                    .optional()
                    .build_schema(),
            ),
        ),
        "boolean" => (Node::Boolean, Schema::boolean()),
        "int" => (Node::Int, Schema::int32()),
        "long" => (Node::Long, Schema::int64()),
        "float" => (Node::Float, Schema::float32()),
        "double" => (Node::Double, Schema::float64()),
        "bytes" => (Node::Bytes, Schema::bytes()),
        "string" => (Node::String, Schema::string()),
        _ => return None,
    })
}

fn from_avro(json: &Json, ctx: &mut FromAvroCtx, ns: Option<&str>) -> Result<(Node, SchemaRef)> {
    match json {
        Json::String(name) => {
            if let Some(p) = primitive(name) {
                return Ok(p);
            }
            let full = qualify(name, ns);
            ctx.named
                .get(&full)
                .or_else(|| ctx.named.get(name))
                .cloned()
                .ok_or_else(|| ConverterError::data(format!("unknown Avro type `{name}`")))
        }
        Json::Array(branches) => {
            let mut nodes = Vec::new();
            let mut schemas = Vec::new();
            for b in branches {
                let (n, s) = from_avro(b, ctx, ns)?;
                nodes.push(n);
                schemas.push((b.clone(), s));
            }
            let has_null = nodes.iter().any(Node::is_null);
            let non_null: Vec<_> = nodes
                .iter()
                .zip(schemas.iter())
                .filter(|(n, _)| !n.is_null())
                .collect();
            let schema = if non_null.len() == 1 {
                let s = &non_null[0].1.1;
                let mut s = (**s).clone();
                s.optional = has_null || s.optional;
                Arc::new(s)
            } else {
                let mut b = SchemaBuilder::struct_().name(UNION_NAME);
                for (_, (bj, s)) in &non_null {
                    let field_name = union_branch_name(bj, s);
                    let mut fs = (**s).clone();
                    fs.optional = true;
                    b = b.field(field_name, Arc::new(fs));
                }
                if has_null {
                    b = b.optional();
                }
                b.build()
            };
            Ok((Node::Union(nodes), schema))
        }
        Json::Object(o) => {
            let t = o
                .get("type")
                .ok_or_else(|| ConverterError::data("Avro schema object without `type`"))?;
            let (node, schema) = match t.as_str() {
                Some("record" | "error") => return parse_record(o, ctx, ns),
                Some("enum") => {
                    let name = o.get("name").and_then(Json::as_str).unwrap_or("enum");
                    let full = qualify(name, o.get("namespace").and_then(Json::as_str).or(ns));
                    let symbols: Vec<String> = o
                        .get("symbols")
                        .and_then(Json::as_array)
                        .map(|a| {
                            a.iter()
                                .filter_map(|s| s.as_str().map(str::to_owned))
                                .collect()
                        })
                        .unwrap_or_default();
                    let mut b = SchemaBuilder::new(SchemaType::String)
                        .name(full.clone())
                        .parameter(ENUM_PARAM, full.clone());
                    for s in &symbols {
                        b = b.parameter(format!("{ENUM_PARAM}.{s}"), s.clone());
                    }
                    let r = (Node::Enum(symbols), b.build());
                    ctx.named.insert(full, r.clone());
                    return Ok(r);
                }
                Some("fixed") => {
                    let name = o.get("name").and_then(Json::as_str).unwrap_or("fixed");
                    let full = qualify(name, o.get("namespace").and_then(Json::as_str).or(ns));
                    let size = o.get("size").and_then(Json::as_u64).unwrap_or(0) as usize;
                    let mut b = SchemaBuilder::new(SchemaType::Bytes)
                        .name(full.clone())
                        .parameter(FIXED_SIZE_PARAM, size.to_string());
                    if o.get("logicalType").and_then(Json::as_str) == Some("decimal") {
                        b = decimal_from(o);
                    }
                    let r = (Node::Fixed(size), b.build());
                    ctx.named.insert(full, r.clone());
                    return Ok(r);
                }
                Some("array") => {
                    let items = o
                        .get("items")
                        .ok_or_else(|| ConverterError::data("array without items"))?;
                    let (inode, ischema) = from_avro(items, ctx, ns)?;
                    if let Node::Record(fields) = &inode
                        && is_map_entry(items, &fields[..])
                    {
                        let ks = ischema.field("key").map(|f| f.schema.clone());
                        let vs = ischema.field("value").map(|f| f.schema.clone());
                        let (kn, vn) = (fields[0].1.clone(), fields[1].1.clone());
                        (
                            Node::MapEntries(Box::new(kn), Box::new(vn)),
                            SchemaBuilder::map(
                                ks.unwrap_or_else(Schema::string),
                                vs.unwrap_or_else(Schema::string),
                            )
                            .build(),
                        )
                    } else {
                        (
                            Node::Array(Box::new(inode)),
                            SchemaBuilder::array(ischema).build(),
                        )
                    }
                }
                Some("map") => {
                    let values = o
                        .get("values")
                        .ok_or_else(|| ConverterError::data("map without values"))?;
                    let (vnode, vschema) = from_avro(values, ctx, ns)?;
                    (
                        Node::Map(Box::new(vnode)),
                        SchemaBuilder::map(Schema::string(), vschema).build(),
                    )
                }
                Some(p) => {
                    let (node, base) = primitive(p).ok_or_else(|| {
                        // A named type reference written as {"type": "Name"}.
                        ConverterError::data(format!("unknown Avro type `{p}`"))
                    })?;
                    let mut b = base.to_builder();
                    match (p, o.get("logicalType").and_then(Json::as_str)) {
                        ("int", Some("date")) => b = logical::date_builder(),
                        ("int", Some("time-millis")) => b = logical::time_builder(),
                        ("long", Some("timestamp-millis")) => b = logical::timestamp_builder(),
                        ("bytes", Some("decimal")) => b = decimal_from(o),
                        _ => {}
                    }
                    match o.get("connect.type").and_then(Json::as_str) {
                        Some("int8") => b = SchemaBuilder::new(SchemaType::Int8),
                        Some("int16") => b = SchemaBuilder::new(SchemaType::Int16),
                        _ => {}
                    }
                    (node, apply_connect_meta(b, o).build())
                }
                None => from_avro(t, ctx, ns)?,
            };
            Ok((node, schema))
        }
        other => Err(ConverterError::data(format!(
            "invalid Avro schema: {other}"
        ))),
    }
}

fn decimal_from(o: &Map<String, Json>) -> SchemaBuilder {
    let scale = o.get("scale").and_then(Json::as_i64).unwrap_or(0) as i32;
    let mut b = logical::decimal_builder(scale);
    if let Some(p) = o.get("precision").and_then(Json::as_i64) {
        b = b.parameter(PRECISION_PARAM, p.to_string());
    }
    b
}

fn is_map_entry(items: &Json, fields: &[(String, Node)]) -> bool {
    let named_map_entry = match items {
        Json::Object(o) => {
            o.get("connect.internal.type").and_then(Json::as_str) == Some(MAP_ENTRY)
                || (o.get("namespace").and_then(Json::as_str) == Some(NAMESPACE)
                    && o.get("name")
                        .and_then(Json::as_str)
                        .is_some_and(|n| n.starts_with(MAP_ENTRY)))
        }
        _ => false,
    };
    named_map_entry && fields.len() == 2 && fields[0].0 == "key" && fields[1].0 == "value"
}

fn union_branch_name(json: &Json, schema: &Schema) -> String {
    if let Some(n) = &schema.name {
        return n.rsplit('.').next().unwrap_or(n).to_owned();
    }
    match json {
        Json::String(s) => s.clone(),
        Json::Object(o) => o
            .get("type")
            .and_then(Json::as_str)
            .unwrap_or("unknown")
            .to_owned(),
        _ => "unknown".into(),
    }
}

fn apply_connect_meta(mut b: SchemaBuilder, o: &Map<String, Json>) -> SchemaBuilder {
    if let Some(n) = o.get("connect.name").and_then(Json::as_str) {
        b = b.name(n);
    }
    if let Some(v) = o.get("connect.version").and_then(Json::as_i64) {
        b = b.version(v as i32);
    }
    if let Some(d) = o.get("connect.doc").and_then(Json::as_str) {
        b = b.doc(d);
    }
    if let Some(Json::Object(p)) = o.get("connect.parameters") {
        for (k, v) in p {
            b = b.parameter(k.clone(), v.as_str().unwrap_or_default());
        }
    }
    b
}

fn parse_record(
    o: &Map<String, Json>,
    ctx: &mut FromAvroCtx,
    ns: Option<&str>,
) -> Result<(Node, SchemaRef)> {
    let name = o
        .get("name")
        .and_then(Json::as_str)
        .ok_or_else(|| ConverterError::data("record without name"))?;
    let record_ns = o.get("namespace").and_then(Json::as_str).or(ns);
    let full = qualify(name, record_ns);
    let inner_ns = full.rsplit_once('.').map(|(n, _)| n.to_owned());
    let mut b = SchemaBuilder::struct_().name(full.clone());
    if let Some(d) = o.get("doc").and_then(Json::as_str) {
        b = b.doc(d);
    }
    if let Some(v) = o.get("connect.version").and_then(Json::as_i64) {
        b = b.version(v as i32);
    }
    if let Some(Json::Object(p)) = o.get("connect.parameters") {
        for (k, v) in p {
            b = b.parameter(k.clone(), v.as_str().unwrap_or_default());
        }
    }
    let mut nodes = Vec::new();
    for f in o
        .get("fields")
        .and_then(Json::as_array)
        .ok_or_else(|| ConverterError::data("record without fields"))?
    {
        let fname = f
            .get("name")
            .and_then(Json::as_str)
            .ok_or_else(|| ConverterError::data("record field without name"))?;
        let ftype = f
            .get("type")
            .ok_or_else(|| ConverterError::data("record field without type"))?;
        let (node, mut fschema) = from_avro(ftype, ctx, inner_ns.as_deref())?;
        if let Some(d) = f.get("default").filter(|d| !d.is_null()) {
            let dv = avro_default_to_connect(&fschema, d);
            if !dv.is_null() {
                let mut s = (*fschema).clone();
                s.default_value = Some(dv);
                fschema = Arc::new(s);
            }
        }
        nodes.push((fname.to_owned(), node));
        b = b.field(fname, fschema);
    }
    let r = (Node::Record(Arc::new(nodes)), b.build());
    ctx.named.insert(full, r.clone());
    Ok(r)
}

fn avro_default_to_connect(schema: &Schema, d: &Json) -> Value {
    match (schema.schema_type, d) {
        (SchemaType::Int8, Json::Number(n)) => {
            n.as_i64().map_or(Value::Null, |v| Value::Int8(v as i8))
        }
        (SchemaType::Int16, Json::Number(n)) => {
            n.as_i64().map_or(Value::Null, |v| Value::Int16(v as i16))
        }
        (SchemaType::Int32, Json::Number(n)) => {
            n.as_i64().map_or(Value::Null, |v| Value::Int32(v as i32))
        }
        (SchemaType::Int64, Json::Number(n)) => n.as_i64().map_or(Value::Null, Value::Int64),
        (SchemaType::Float32, Json::Number(n)) => {
            n.as_f64().map_or(Value::Null, |v| Value::Float32(v as f32))
        }
        (SchemaType::Float64, Json::Number(n)) => n.as_f64().map_or(Value::Null, Value::Float64),
        (SchemaType::Boolean, Json::Bool(b)) => Value::Boolean(*b),
        (SchemaType::String, Json::String(s)) => Value::String(s.clone()),
        (SchemaType::Bytes, Json::String(s)) => {
            Value::Bytes(s.chars().map(|c| c as u32 as u8).collect())
        }
        _ => Value::Null,
    }
}

// ---------------------------------------------------------------------------
// Values
// ---------------------------------------------------------------------------

/// Converts a Connect value to an Avro value.
pub fn encode(schema: &Schema, value: &Value, node: &Node) -> Result<AvroValue> {
    if let Node::Union(branches) = node {
        if value.is_null() {
            let idx = branches
                .iter()
                .position(Node::is_null)
                .ok_or_else(|| ConverterError::data("null value for non-optional union"))?;
            return Ok(AvroValue::Union(idx as u32, Box::new(AvroValue::Null)));
        }
        if schema.name.as_deref() == Some(UNION_NAME)
            && let Value::Struct(s) = value
        {
            let (k, v) = s
                .values()
                .iter()
                .enumerate()
                .find(|(_, v)| !v.is_null())
                .ok_or_else(|| ConverterError::data("union struct with no branch set"))?;
            let (idx, branch) = branches
                .iter()
                .enumerate()
                .filter(|(_, b)| !b.is_null())
                .nth(k)
                .ok_or_else(|| ConverterError::data("union branch out of range"))?;
            let fschema = &schema.fields[k].schema;
            return Ok(AvroValue::Union(
                idx as u32,
                Box::new(encode(fschema, v, branch)?),
            ));
        }
        let (idx, branch) = branches
            .iter()
            .enumerate()
            .find(|(_, b)| !b.is_null())
            .ok_or_else(|| ConverterError::data("union without non-null branch"))?;
        return Ok(AvroValue::Union(
            idx as u32,
            Box::new(encode(schema, value, branch)?),
        ));
    }
    let lname = logical::logical_name(schema);
    let mismatch = || {
        ConverterError::data(format!(
            "cannot encode {} as Avro {:?}",
            value.type_name(),
            node
        ))
    };
    Ok(match (node, value) {
        (_, Value::Null) => {
            if let Some(d) = &schema.default_value {
                return encode(schema, d, node);
            }
            return Err(ConverterError::data("null value for required field"));
        }
        (Node::Boolean, Value::Boolean(b)) => AvroValue::Boolean(*b),
        (Node::Int, Value::Int8(v)) => AvroValue::Int(*v as i32),
        (Node::Int, Value::Int16(v)) => AvroValue::Int(*v as i32),
        (Node::Int, Value::Int32(v)) => match lname {
            Some(logical::DATE) => AvroValue::Date(*v),
            Some(logical::TIME) => AvroValue::TimeMillis(*v),
            _ => AvroValue::Int(*v),
        },
        (Node::Long, Value::Int64(v)) => match lname {
            Some(logical::TIMESTAMP) => AvroValue::TimestampMillis(*v),
            _ => AvroValue::Long(*v),
        },
        (Node::Float, Value::Float32(v)) => AvroValue::Float(*v),
        (Node::Double, Value::Float64(v)) => AvroValue::Double(*v),
        (Node::String, Value::String(s)) => AvroValue::String(s.clone()),
        (Node::Enum(symbols), Value::String(s)) => {
            let idx = symbols
                .iter()
                .position(|x| x == s)
                .ok_or_else(|| ConverterError::data(format!("`{s}` is not an enum symbol")))?;
            AvroValue::Enum(idx as u32, s.clone())
        }
        (Node::Bytes, Value::Bytes(b)) => match lname {
            Some(logical::DECIMAL) => AvroValue::Decimal(
                apache_avro::Decimal::new(if b.is_empty() { &[0u8][..] } else { b })
                    .map_err(|e| ConverterError::data(e.to_string()))?,
            ),
            _ => AvroValue::Bytes(b.clone()),
        },
        (Node::Fixed(size), Value::Bytes(b)) => match lname {
            Some(logical::DECIMAL) => AvroValue::Decimal(
                apache_avro::Decimal::new(b).map_err(|e| ConverterError::data(e.to_string()))?,
            ),
            _ => AvroValue::Fixed(*size, b.clone()),
        },
        (Node::Array(inode), Value::Array(items)) => {
            let is = schema.value_schema.as_deref().ok_or_else(mismatch)?;
            AvroValue::Array(
                items
                    .iter()
                    .map(|i| encode(is, i, inode))
                    .collect::<Result<_>>()?,
            )
        }
        (Node::Map(vnode), Value::Map(entries)) => {
            let vs = schema.value_schema.as_deref().ok_or_else(mismatch)?;
            AvroValue::Map(
                entries
                    .iter()
                    .map(|(k, v)| {
                        let k = k.as_str().ok_or_else(mismatch)?.to_owned();
                        Ok((k, encode(vs, v, vnode)?))
                    })
                    .collect::<Result<HashMap<_, _>>>()?,
            )
        }
        (Node::MapEntries(knode, vnode), Value::Map(entries)) => {
            let ks = schema.key_schema.as_deref().ok_or_else(mismatch)?;
            let vs = schema.value_schema.as_deref().ok_or_else(mismatch)?;
            AvroValue::Array(
                entries
                    .iter()
                    .map(|(k, v)| {
                        Ok(AvroValue::Record(vec![
                            ("key".into(), encode(ks, k, knode)?),
                            ("value".into(), encode(vs, v, vnode)?),
                        ]))
                    })
                    .collect::<Result<_>>()?,
            )
        }
        (Node::Record(fields), Value::Struct(s)) => AvroValue::Record(
            fields
                .iter()
                .zip(schema.fields.iter())
                .map(|((name, fnode), f)| {
                    Ok((
                        name.clone(),
                        encode(&f.schema, &s.values()[f.index], fnode)?,
                    ))
                })
                .collect::<Result<_>>()?,
        ),
        _ => return Err(mismatch()),
    })
}

/// Converts an Avro value to a Connect value.
pub fn decode(schema: &SchemaRef, value: AvroValue, node: &Node) -> Result<Value> {
    let mismatch =
        |v: &AvroValue| ConverterError::data(format!("unexpected Avro value {v:?} for {node:?}"));
    Ok(match (node, value) {
        (_, AvroValue::Null) => Value::Null,
        (Node::Union(branches), AvroValue::Union(idx, inner)) => {
            let idx = idx as usize;
            let branch = branches
                .get(idx)
                .ok_or_else(|| ConverterError::data("union index out of range"))?;
            if branch.is_null() || matches!(*inner, AvroValue::Null) {
                return Ok(Value::Null);
            }
            if schema.name.as_deref() == Some(UNION_NAME) && schema.is_struct() {
                let k = branches[..idx].iter().filter(|b| !b.is_null()).count();
                let fschema = schema.fields[k].schema.clone();
                let mut s = Struct::new(schema.clone());
                let v = decode(&fschema, *inner, branch)?;
                let fname = schema.fields[k].name.clone();
                s.put(&fname, v)?;
                Value::Struct(s)
            } else {
                decode(schema, *inner, branch)?
            }
        }
        (_, AvroValue::Union(_, inner)) => decode(schema, *inner, node)?,
        (_, AvroValue::Boolean(b)) => Value::Boolean(b),
        (_, AvroValue::Int(v) | AvroValue::Date(v) | AvroValue::TimeMillis(v)) => {
            match schema.schema_type {
                SchemaType::Int8 => Value::Int8(v as i8),
                SchemaType::Int16 => Value::Int16(v as i16),
                _ => Value::Int32(v),
            }
        }
        (
            _,
            AvroValue::Long(v)
            | AvroValue::TimestampMillis(v)
            | AvroValue::TimestampMicros(v)
            | AvroValue::TimestampNanos(v)
            | AvroValue::TimeMicros(v)
            | AvroValue::LocalTimestampMillis(v)
            | AvroValue::LocalTimestampMicros(v)
            | AvroValue::LocalTimestampNanos(v),
        ) => Value::Int64(v),
        (_, AvroValue::Float(v)) => Value::Float32(v),
        (_, AvroValue::Double(v)) => Value::Float64(v),
        (_, AvroValue::String(s) | AvroValue::Enum(_, s)) => Value::String(s),
        (_, AvroValue::Uuid(u)) => Value::String(u.to_string()),
        (_, AvroValue::Bytes(b) | AvroValue::Fixed(_, b)) => Value::Bytes(b),
        (_, AvroValue::Decimal(d)) => {
            Value::Bytes(Vec::<u8>::try_from(&d).map_err(|e| ConverterError::data(e.to_string()))?)
        }
        (Node::Array(inode), AvroValue::Array(items)) => {
            let is = schema
                .value_schema
                .clone()
                .ok_or_else(|| ConverterError::data("array schema without items"))?;
            Value::Array(
                items
                    .into_iter()
                    .map(|i| decode(&is, i, inode))
                    .collect::<Result<_>>()?,
            )
        }
        (Node::MapEntries(knode, vnode), AvroValue::Array(items)) => {
            let ks = schema
                .key_schema
                .clone()
                .ok_or_else(|| ConverterError::data("map without key schema"))?;
            let vs = schema
                .value_schema
                .clone()
                .ok_or_else(|| ConverterError::data("map without value schema"))?;
            let mut out = Vec::with_capacity(items.len());
            for item in items {
                let AvroValue::Record(fields) = item else {
                    return Err(ConverterError::data("MapEntry is not a record"));
                };
                let mut k = Value::Null;
                let mut v = Value::Null;
                for (n, fv) in fields {
                    match n.as_str() {
                        "key" => k = decode(&ks, fv, knode)?,
                        "value" => v = decode(&vs, fv, vnode)?,
                        _ => {}
                    }
                }
                out.push((k, v));
            }
            Value::Map(out)
        }
        (Node::Map(vnode), AvroValue::Map(entries)) => {
            let vs = schema
                .value_schema
                .clone()
                .ok_or_else(|| ConverterError::data("map without value schema"))?;
            let mut entries: Vec<_> = entries.into_iter().collect();
            entries.sort_by(|a, b| a.0.cmp(&b.0));
            Value::Map(
                entries
                    .into_iter()
                    .map(|(k, v)| Ok((Value::String(k), decode(&vs, v, vnode)?)))
                    .collect::<Result<_>>()?,
            )
        }
        (Node::Record(fnodes), AvroValue::Record(fields)) => {
            let mut s = Struct::new(schema.clone());
            for ((name, fnode), (_, fv)) in fnodes.iter().zip(fields) {
                let f = schema
                    .field(name)
                    .ok_or_else(|| ConverterError::data(format!("unknown field {name}")))?;
                let v = decode(&f.schema, fv, fnode)?;
                s.put(name, v)?;
            }
            Value::Struct(s)
        }
        (_, other) => return Err(mismatch(&other)),
    })
}
