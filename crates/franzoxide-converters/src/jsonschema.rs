//! `io.confluent.connect.json.JsonSchemaConverter`: Confluent wire format
//! (magic byte, schema id, JSON document) with JSON Schemas registered as
//! `schemaType: JSON`, mapped to Connect schemas like `JsonSchemaData`.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use base64::Engine as _;
use franzoxide_config::ConfigMap;
use franzoxide_connect_data::{
    Schema, SchemaBuilder, SchemaRef, SchemaType, Struct, Value, logical,
};
use serde_json::{Map, Value as Json, json};

use crate::registry::{
    RegisteredSchema, SchemaRegistry, SchemaType as RegistryType, SerdeConfig, frame, unframe,
};
use crate::{Converter, ConverterError, Headers, Result, SchemaAndValue};

const B64: base64::engine::GeneralPurpose = base64::engine::general_purpose::STANDARD;
const CONNECT_TYPE: &str = "connect.type";
const CONNECT_INDEX: &str = "connect.index";
const CONNECT_VERSION: &str = "connect.version";
const CONNECT_PARAMETERS: &str = "connect.parameters";
const ONE_OF: &str = "io.confluent.connect.json.OneOf";
const CACHE_LIMIT: usize = 1000;

struct Reader {
    schema: SchemaRef,
    validator: Option<jsonschema::Validator>,
}

/// JSON Schema converter backed by a Schema Registry.
pub struct JsonSchemaConverter {
    serde: SerdeConfig,
    validate: bool,
    optional_for_non_required: bool,
    writers: Mutex<HashMap<(String, String), i32>>,
    readers: Mutex<HashMap<i32, Arc<Reader>>>,
}

impl JsonSchemaConverter {
    pub fn configure(config: &ConfigMap, is_key: bool) -> Result<Self> {
        let cfg_err = |e: franzoxide_config::ConfigError| ConverterError::Config(e.to_string());
        let mut c = Self::new(SerdeConfig::parse(config, is_key)?);
        c.validate = config
            .get_bool("json.fail.invalid.schema", false)
            .map_err(cfg_err)?;
        c.optional_for_non_required = config
            .get_bool("use.optional.for.nonrequired.properties", false)
            .map_err(cfg_err)?;
        Ok(c)
    }

    pub fn with_registry(registry: Arc<dyn SchemaRegistry>, is_key: bool) -> Self {
        Self::new(SerdeConfig::with_registry(registry, is_key))
    }

    fn new(serde: SerdeConfig) -> Self {
        JsonSchemaConverter {
            serde,
            validate: false,
            optional_for_non_required: false,
            writers: Mutex::default(),
            readers: Mutex::default(),
        }
    }

    async fn reader(&self, id: i32) -> Result<Arc<Reader>> {
        if let Some(r) = self.readers.lock().expect("json schema cache").get(&id) {
            return Ok(r.clone());
        }
        let registered = self.serde.registry.schema_by_id(id).await?;
        if registered.schema_type != RegistryType::Json {
            return Err(ConverterError::data(format!(
                "schema {id} is a {:?} schema, not a JSON Schema",
                registered.schema_type
            )));
        }
        let doc: Json = serde_json::from_str(&registered.schema)
            .map_err(|e| ConverterError::data(format!("invalid JSON Schema {id}: {e}")))?;
        let schema = to_connect_schema(&doc, self.optional_for_non_required)?;
        let validator = if self.validate {
            Some(
                jsonschema::validator_for(&doc)
                    .map_err(|e| ConverterError::data(format!("invalid JSON Schema {id}: {e}")))?,
            )
        } else {
            None
        };
        let r = Arc::new(Reader { schema, validator });
        let mut cache = self.readers.lock().expect("json schema cache");
        if cache.len() >= CACHE_LIMIT {
            cache.clear();
        }
        cache.insert(id, r.clone());
        Ok(r)
    }
}

#[async_trait]
impl Converter for JsonSchemaConverter {
    async fn from_connect_data(
        &self,
        topic: &str,
        _headers: &Headers,
        schema: Option<&SchemaRef>,
        value: &Value,
    ) -> Result<Option<Vec<u8>>> {
        if value.is_null() {
            return Ok(None);
        }
        let schema = schema.ok_or_else(|| {
            ConverterError::data("JsonSchemaConverter requires a schema for non-null values")
        })?;
        let doc = from_connect_schema(schema).to_string();
        let subject = self.serde.subject(topic, schema.name.as_deref())?;
        let key = (subject, doc);
        let cached = self
            .writers
            .lock()
            .expect("json schema cache")
            .get(&key)
            .copied();
        let id = match cached {
            Some(id) => id,
            None => {
                let registered = RegisteredSchema::new(RegistryType::Json, key.1.clone());
                let (id, _) = self.serde.writer_id(&key.0, &registered).await?;
                let mut cache = self.writers.lock().expect("json schema cache");
                if cache.len() >= CACHE_LIMIT {
                    cache.clear();
                }
                cache.insert(key, id);
                id
            }
        };
        let body = serde_json::to_vec(&to_json(Some(schema), value)?)
            .map_err(|e| ConverterError::data(e.to_string()))?;
        Ok(Some(frame(id, &[], &body)))
    }

    async fn to_connect_data(
        &self,
        topic: &str,
        _headers: &Headers,
        data: Option<&[u8]>,
    ) -> Result<SchemaAndValue> {
        let Some(bytes) = data else {
            return Ok(SchemaAndValue::null());
        };
        let (id, body) = unframe(topic, "JSON Schema", bytes)?;
        let reader = self.reader(id).await?;
        let json: Json = serde_json::from_slice(body).map_err(|e| {
            ConverterError::data(format!("Failed to deserialize JSON for topic {topic}: {e}"))
        })?;
        if let Some(v) = &reader.validator
            && let Err(e) = v.validate(&json)
        {
            return Err(ConverterError::data(format!(
                "JSON for topic {topic} does not match schema {id}: {e}"
            )));
        }
        let value = to_connect(&reader.schema, &json)?;
        Ok(SchemaAndValue::new(Some(reader.schema.clone()), value))
    }
}

// ---------------------------------------------------------------------
// Connect -> JSON Schema
// ---------------------------------------------------------------------

/// JSON Schema of a Connect schema, annotated like Confluent's
/// `JsonSchemaData.fromConnectSchema`.
pub fn from_connect_schema(schema: &Schema) -> Json {
    let mut out = Map::new();
    match logical::logical_name(schema) {
        Some(logical::DECIMAL) => {
            out.insert("type".into(), json!("number"));
        }
        _ => describe_type(schema, &mut out),
    }
    if let Some(name) = &schema.name {
        out.insert("title".into(), json!(name));
    }
    if let Some(v) = schema.version {
        out.insert(CONNECT_VERSION.into(), json!(v));
    }
    if let Some(doc) = &schema.doc {
        out.insert("description".into(), json!(doc));
    }
    if !schema.parameters.is_empty() {
        out.insert(CONNECT_PARAMETERS.into(), json!(schema.parameters));
    }
    if let Some(d) = &schema.default_value
        && let Ok(d) = to_json(Some(&Arc::new(schema.clone())), d)
    {
        out.insert("default".into(), d);
    }
    let body = Json::Object(out);
    if schema.optional {
        json!({ "oneOf": [{ "type": "null" }, body] })
    } else {
        body
    }
}

fn describe_type(schema: &Schema, out: &mut Map<String, Json>) {
    let (ty, connect) = match schema.schema_type {
        SchemaType::Int8 => ("integer", Some("int8")),
        SchemaType::Int16 => ("integer", Some("int16")),
        SchemaType::Int32 => ("integer", Some("int32")),
        SchemaType::Int64 => ("integer", Some("int64")),
        SchemaType::Float32 => ("number", Some("float32")),
        SchemaType::Float64 => ("number", Some("float64")),
        SchemaType::Boolean => ("boolean", None),
        SchemaType::String => ("string", None),
        SchemaType::Bytes => ("string", Some("bytes")),
        SchemaType::Array => {
            out.insert("type".into(), json!("array"));
            if let Some(items) = &schema.value_schema {
                out.insert("items".into(), from_connect_schema(items));
            }
            return;
        }
        SchemaType::Map => {
            out.insert(CONNECT_TYPE.into(), json!("map"));
            let value = schema.value_schema.as_deref().map(from_connect_schema);
            let string_keys = schema
                .key_schema
                .as_ref()
                .is_none_or(|k| k.schema_type == SchemaType::String && !k.optional);
            if string_keys {
                out.insert("type".into(), json!("object"));
                out.insert("additionalProperties".into(), value.unwrap_or(json!(true)));
            } else {
                let key = schema.key_schema.as_deref().map(from_connect_schema);
                out.insert("type".into(), json!("array"));
                out.insert(
                    "items".into(),
                    json!({
                        "type": "object",
                        "properties": {
                            "key": with_index(key.unwrap_or(json!({})), 0),
                            "value": with_index(value.unwrap_or(json!({})), 1),
                        },
                    }),
                );
            }
            return;
        }
        SchemaType::Struct => {
            out.insert("type".into(), json!("object"));
            let mut props = Map::new();
            for f in &schema.fields {
                props.insert(
                    f.name.clone(),
                    with_index(from_connect_schema(&f.schema), f.index),
                );
            }
            out.insert("properties".into(), Json::Object(props));
            return;
        }
    };
    out.insert("type".into(), json!(ty));
    if let Some(c) = connect {
        out.insert(CONNECT_TYPE.into(), json!(c));
    }
}

fn with_index(mut schema: Json, index: usize) -> Json {
    if let Json::Object(o) = &mut schema {
        o.insert(CONNECT_INDEX.into(), json!(index));
    }
    schema
}

// ---------------------------------------------------------------------
// JSON Schema -> Connect
// ---------------------------------------------------------------------

/// Connect schema of a JSON Schema document (`JsonSchemaData.toConnectSchema`).
/// Local `$ref`s (`#/definitions/...`, `#/$defs/...`) are resolved.
pub fn to_connect_schema(doc: &Json, optional_for_non_required: bool) -> Result<SchemaRef> {
    Mapper {
        root: doc,
        optional_for_non_required,
        depth: std::cell::Cell::new(0),
    }
    .schema(doc, false)
}

struct Mapper<'a> {
    root: &'a Json,
    optional_for_non_required: bool,
    depth: std::cell::Cell<usize>,
}

fn types_of(s: &Map<String, Json>) -> Vec<&str> {
    match s.get("type") {
        Some(Json::String(t)) => vec![t.as_str()],
        Some(Json::Array(ts)) => ts.iter().filter_map(Json::as_str).collect(),
        _ => Vec::new(),
    }
}

impl Mapper<'_> {
    fn resolve<'b>(&'b self, s: &'b Json) -> Result<&'b Json> {
        let Some(r) = s.get("$ref").and_then(Json::as_str) else {
            return Ok(s);
        };
        let pointer = r.strip_prefix('#').ok_or_else(|| {
            ConverterError::data(format!("unsupported non-local JSON Schema reference {r}"))
        })?;
        self.root
            .pointer(pointer)
            .ok_or_else(|| ConverterError::data(format!("unresolved JSON Schema reference {r}")))
    }

    fn schema(&self, s: &Json, optional: bool) -> Result<SchemaRef> {
        self.depth.set(self.depth.get() + 1);
        if self.depth.get() > 64 {
            return Err(ConverterError::data(
                "JSON Schema nesting too deep (recursive schema?)",
            ));
        }
        let r = self.schema_inner(s, optional);
        self.depth.set(self.depth.get() - 1);
        r
    }

    fn schema_inner(&self, s: &Json, mut optional: bool) -> Result<SchemaRef> {
        let s = self.resolve(s)?;
        let obj = match s {
            Json::Object(o) => o,
            // `true` / `{}` accept anything: keep the raw JSON as a string.
            _ => return Ok(SchemaBuilder::new(SchemaType::String).optional().build()),
        };
        // oneOf / anyOf with null: an optional schema.
        for combiner in ["oneOf", "anyOf"] {
            if let Some(Json::Array(alts)) = obj.get(combiner) {
                let non_null: Vec<&Json> = alts
                    .iter()
                    .filter(|a| {
                        self.resolve(a)
                            .map(|a| types_of(a.as_object().unwrap_or(&Map::new())) != ["null"])
                            .unwrap_or(true)
                    })
                    .collect();
                let nullable = non_null.len() < alts.len();
                if non_null.len() == 1 {
                    return self.schema(non_null[0], optional || nullable);
                }
                let mut b = SchemaBuilder::struct_().name(ONE_OF);
                for (i, alt) in non_null.into_iter().enumerate() {
                    b = b.field(format!("{ONE_OF}.field.{i}"), self.schema(alt, true)?);
                }
                if optional || nullable {
                    b = b.optional();
                }
                return Ok(b.build());
            }
        }
        if let Some(Json::Array(all)) = obj.get("allOf")
            && all.len() == 1
        {
            return self.schema(&all[0], optional);
        }

        let mut types = types_of(obj);
        if types.contains(&"null") {
            optional = true;
            types.retain(|t| *t != "null");
        }
        let connect = obj.get(CONNECT_TYPE).and_then(Json::as_str);
        let title = obj.get("title").and_then(Json::as_str);
        let mut b = match (connect, types.first().copied()) {
            (Some("int8"), _) => SchemaBuilder::new(SchemaType::Int8),
            (Some("int16"), _) => SchemaBuilder::new(SchemaType::Int16),
            (Some("int32"), _) => SchemaBuilder::new(SchemaType::Int32),
            (Some("int64"), _) | (None, Some("integer")) => SchemaBuilder::new(SchemaType::Int64),
            (Some("float32"), _) => SchemaBuilder::new(SchemaType::Float32),
            (Some("float64"), _) => SchemaBuilder::new(SchemaType::Float64),
            (Some("bytes"), _) => SchemaBuilder::new(SchemaType::Bytes),
            (_, Some("number")) if title == Some(logical::DECIMAL) => {
                SchemaBuilder::new(SchemaType::Bytes)
            }
            (_, Some("number")) => SchemaBuilder::new(SchemaType::Float64),
            (_, Some("boolean")) => SchemaBuilder::new(SchemaType::Boolean),
            (_, Some("string")) => SchemaBuilder::new(SchemaType::String),
            (Some("map"), Some("array")) => {
                let item = obj.get("items").map(|i| self.resolve(i)).transpose()?;
                let props = item.and_then(|i| i.get("properties"));
                let key = props
                    .and_then(|p| p.get("key"))
                    .unwrap_or(&Json::Bool(true));
                let value = props
                    .and_then(|p| p.get("value"))
                    .unwrap_or(&Json::Bool(true));
                SchemaBuilder::map(self.schema(key, false)?, self.schema(value, false)?)
            }
            (_, Some("array")) => {
                let items = obj.get("items").unwrap_or(&Json::Bool(true));
                SchemaBuilder::array(self.schema(items, false)?)
            }
            (Some("map"), _) => {
                let value = obj.get("additionalProperties").unwrap_or(&Json::Bool(true));
                SchemaBuilder::map(
                    SchemaBuilder::new(SchemaType::String).build(),
                    self.schema(value, false)?,
                )
            }
            (_, Some("object")) | (_, None) if obj.contains_key("properties") => {
                self.struct_schema(obj)?
            }
            (_, Some("object")) => match obj.get("additionalProperties") {
                Some(v @ Json::Object(_)) => SchemaBuilder::map(
                    SchemaBuilder::new(SchemaType::String).build(),
                    self.schema(v, false)?,
                ),
                _ => SchemaBuilder::struct_(),
            },
            // enum / const without a type.
            (_, None) if obj.contains_key("enum") || obj.contains_key("const") => {
                SchemaBuilder::new(SchemaType::String)
            }
            (c, t) => {
                return Err(ConverterError::data(format!(
                    "unsupported JSON Schema type {t:?} (connect.type {c:?})"
                )));
            }
        };
        if let Some(t) = title {
            b = b.name(t);
        }
        if let Some(v) = obj.get(CONNECT_VERSION).and_then(Json::as_i64) {
            b = b.version(v as i32);
        }
        if let Some(d) = obj.get("description").and_then(Json::as_str) {
            b = b.doc(d);
        }
        if let Some(Json::Object(params)) = obj.get(CONNECT_PARAMETERS) {
            for (k, v) in params {
                b = b.parameter(
                    k.clone(),
                    v.as_str().map_or_else(|| v.to_string(), str::to_owned),
                );
            }
        }
        if title == Some(logical::DECIMAL)
            && !b.clone().build_schema().parameters.contains_key("scale")
        {
            b = b.parameter(logical::DECIMAL_SCALE, "0");
        }
        if optional {
            b = b.optional();
        }
        if let Some(d) = obj.get("default") {
            let schema = b.clone().build();
            if let Ok(v) = to_connect(&schema, d) {
                b = b.default_value(v);
            }
        }
        Ok(b.build())
    }

    fn struct_schema(&self, obj: &Map<String, Json>) -> Result<SchemaBuilder> {
        let required: Vec<&str> = obj
            .get("required")
            .and_then(Json::as_array)
            .map(|r| r.iter().filter_map(Json::as_str).collect())
            .unwrap_or_default();
        let mut props: Vec<(&String, &Json)> = obj
            .get("properties")
            .and_then(Json::as_object)
            .map(|p| p.iter().collect())
            .unwrap_or_default();
        // Generated schemas carry the field order in connect.index.
        props.sort_by_key(|(_, p)| {
            p.get(CONNECT_INDEX)
                .and_then(Json::as_u64)
                .unwrap_or(u64::MAX)
        });
        let mut b = SchemaBuilder::struct_();
        for (name, prop) in props {
            let optional = self.optional_for_non_required && !required.contains(&name.as_str());
            b = b.field(name.clone(), self.schema(prop, optional)?);
        }
        Ok(b)
    }
}

// ---------------------------------------------------------------------
// Values
// ---------------------------------------------------------------------

fn mismatch(schema: &Schema, json: &Json) -> ConverterError {
    ConverterError::data(format!(
        "Invalid JSON for {} schema: {json}",
        schema.schema_type
    ))
}

/// JSON document to Connect value, guided by the schema.
pub fn to_connect(schema: &SchemaRef, json: &Json) -> Result<Value> {
    if json.is_null() {
        if let Some(d) = &schema.default_value {
            return Ok(d.clone());
        }
        if schema.optional {
            return Ok(Value::Null);
        }
        return Err(ConverterError::data(
            "Invalid null value for required field",
        ));
    }
    let err = || mismatch(schema, json);
    if logical::logical_name(schema) == Some(logical::DECIMAL) {
        let scale = logical::decimal_scale(schema)?;
        let text = match json {
            Json::Number(n) => n.to_string(),
            Json::String(s) => s.clone(),
            _ => return Err(err()),
        };
        return Ok(Value::Bytes(
            logical::Decimal::parse(&text, scale)?.to_bytes(),
        ));
    }
    Ok(match schema.schema_type {
        SchemaType::Int8 => Value::Int8(json.as_i64().ok_or_else(err)? as i8),
        SchemaType::Int16 => Value::Int16(json.as_i64().ok_or_else(err)? as i16),
        SchemaType::Int32 => Value::Int32(json.as_i64().ok_or_else(err)? as i32),
        SchemaType::Int64 => Value::Int64(json.as_i64().ok_or_else(err)?),
        SchemaType::Float32 => Value::Float32(json.as_f64().ok_or_else(err)? as f32),
        SchemaType::Float64 => Value::Float64(json.as_f64().ok_or_else(err)?),
        SchemaType::Boolean => Value::Boolean(json.as_bool().ok_or_else(err)?),
        SchemaType::String => match json {
            Json::String(s) => Value::String(s.clone()),
            // Schemaless parts (`{}`) and enums of other types keep the JSON text.
            other => Value::String(other.to_string()),
        },
        SchemaType::Bytes => Value::Bytes(
            B64.decode(json.as_str().ok_or_else(err)?)
                .map_err(|e| ConverterError::data(format!("Invalid bytes field: {e}")))?,
        ),
        SchemaType::Array => {
            let items = schema.value_schema.as_ref().ok_or_else(err)?;
            Value::Array(
                json.as_array()
                    .ok_or_else(err)?
                    .iter()
                    .map(|i| to_connect(items, i))
                    .collect::<Result<_>>()?,
            )
        }
        SchemaType::Map => {
            let (k, v) = schema
                .key_schema
                .as_ref()
                .zip(schema.value_schema.as_ref())
                .ok_or_else(err)?;
            match json {
                Json::Object(o) => Value::Map(
                    o.iter()
                        .map(|(key, val)| Ok((Value::String(key.clone()), to_connect(v, val)?)))
                        .collect::<Result<_>>()?,
                ),
                Json::Array(entries) => Value::Map(
                    entries
                        .iter()
                        .map(|e| {
                            Ok((
                                to_connect(k, e.get("key").unwrap_or(&Json::Null))?,
                                to_connect(v, e.get("value").unwrap_or(&Json::Null))?,
                            ))
                        })
                        .collect::<Result<_>>()?,
                ),
                _ => return Err(err()),
            }
        }
        SchemaType::Struct if schema.name.as_deref() == Some(ONE_OF) => {
            // The first alternative the value converts to.
            let mut s = Struct::new(schema.clone());
            let matched = schema
                .fields
                .iter()
                .find_map(|f| Some((f, to_connect(&f.schema, json).ok()?)))
                .ok_or_else(err)?;
            s.put(&matched.0.name, matched.1)?;
            Value::Struct(s)
        }
        SchemaType::Struct => {
            let o = json.as_object().ok_or_else(err)?;
            let mut s = Struct::new(schema.clone());
            for f in &schema.fields {
                let v = to_connect(&f.schema, o.get(&f.name).unwrap_or(&Json::Null))
                    .map_err(|e| ConverterError::data(format!("field {}: {e}", f.name)))?;
                s.put(&f.name, v)?;
            }
            Value::Struct(s)
        }
    })
}

/// Connect value to a JSON document.
pub fn to_json(schema: Option<&SchemaRef>, value: &Value) -> Result<Json> {
    if let Some(s) = schema
        && logical::logical_name(s) == Some(logical::DECIMAL)
        && let Value::Bytes(b) = value
    {
        let d = logical::Decimal::from_bytes(b, logical::decimal_scale(s)?);
        return serde_json::from_str(&d.to_plain_string())
            .map_err(|e| ConverterError::data(e.to_string()));
    }
    Ok(match value {
        Value::Null => Json::Null,
        Value::Int8(v) => json!(v),
        Value::Int16(v) => json!(v),
        Value::Int32(v) => json!(v),
        Value::Int64(v) => json!(v),
        Value::Float32(v) => json!(v),
        Value::Float64(v) => json!(v),
        Value::Boolean(v) => json!(v),
        Value::String(v) => json!(v),
        Value::Bytes(v) => json!(B64.encode(v)),
        Value::Array(items) => {
            let item_schema = schema.and_then(|s| s.value_schema.as_ref());
            Json::Array(
                items
                    .iter()
                    .map(|i| to_json(item_schema, i))
                    .collect::<Result<_>>()?,
            )
        }
        Value::Map(entries) => {
            let key_schema = schema.and_then(|s| s.key_schema.as_ref());
            let value_schema = schema.and_then(|s| s.value_schema.as_ref());
            let string_keys =
                key_schema.is_none_or(|k| k.schema_type == SchemaType::String && !k.optional);
            if string_keys && entries.iter().all(|(k, _)| matches!(k, Value::String(_))) {
                let mut o = Map::new();
                for (k, v) in entries {
                    o.insert(
                        k.as_str().unwrap_or_default().to_owned(),
                        to_json(value_schema, v)?,
                    );
                }
                Json::Object(o)
            } else {
                Json::Array(
                    entries
                        .iter()
                        .map(|(k, v)| {
                            Ok(json!({ "key": to_json(key_schema, k)?, "value": to_json(value_schema, v)? }))
                        })
                        .collect::<Result<_>>()?,
                )
            }
        }
        Value::Struct(s) => {
            let mut o = Map::new();
            for (f, v) in s.schema().fields.iter().zip(s.values()) {
                if s.schema().name.as_deref() == Some(ONE_OF) {
                    if !v.is_null() {
                        return to_json(Some(&f.schema), v);
                    }
                    continue;
                }
                o.insert(f.name.clone(), to_json(Some(&f.schema), v)?);
            }
            Json::Object(o)
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::registry::MockSchemaRegistry;
    use franzoxide_connect_data::Schema as S;

    fn order_schema() -> SchemaRef {
        SchemaBuilder::struct_()
            .name("shop.Order")
            .field("id", S::int64())
            .field("qty", S::int16())
            .field("price", logical::decimal_schema(2))
            .field("note", S::optional_string())
            .field("tags", SchemaBuilder::array(S::string()).build())
            .field("attrs", SchemaBuilder::map(S::string(), S::int32()).build())
            .field("raw", S::bytes())
            .build()
    }

    fn order_value(schema: &SchemaRef) -> Value {
        let mut s = Struct::new(schema.clone());
        s.put("id", Value::Int64(42)).unwrap();
        s.put("qty", Value::Int16(3)).unwrap();
        s.put(
            "price",
            Value::Bytes(logical::Decimal::parse("19.99", 2).unwrap().to_bytes()),
        )
        .unwrap();
        s.put("note", Value::Null).unwrap();
        s.put(
            "tags",
            Value::Array(vec![Value::String("a".into()), Value::String("b".into())]),
        )
        .unwrap();
        s.put(
            "attrs",
            Value::Map(vec![(Value::String("x".into()), Value::Int32(1))]),
        )
        .unwrap();
        s.put("raw", Value::Bytes(vec![1, 2, 3])).unwrap();
        Value::Struct(s)
    }

    #[tokio::test]
    async fn round_trip_through_the_registry() {
        let registry = MockSchemaRegistry::scope("json-schema-round-trip");
        let c = JsonSchemaConverter::with_registry(registry.clone(), false);
        let schema = order_schema();
        let value = order_value(&schema);
        let bytes = c
            .from_connect_data("orders", &Headers::new(), Some(&schema), &value)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(bytes[0], 0);
        let body: Json = serde_json::from_slice(&bytes[5..]).unwrap();
        assert_eq!(body["price"], json!(19.99));
        assert_eq!(body["raw"], json!("AQID"));
        assert_eq!(body["attrs"], json!({ "x": 1 }));

        let (_, registered) = registry.latest("orders-value").await.unwrap();
        assert_eq!(registered.schema_type, RegistryType::Json);
        let doc: Json = serde_json::from_str(&registered.schema).unwrap();
        assert_eq!(doc["title"], "shop.Order");
        assert_eq!(doc["properties"]["qty"]["connect.type"], "int16");
        assert_eq!(doc["properties"]["note"]["oneOf"][0]["type"], "null");

        let back = c
            .to_connect_data("orders", &Headers::new(), Some(&bytes))
            .await
            .unwrap();
        let back_schema = back.schema.unwrap();
        assert_eq!(back_schema.name.as_deref(), Some("shop.Order"));
        assert_eq!(
            back_schema
                .fields
                .iter()
                .map(|f| f.name.as_str())
                .collect::<Vec<_>>(),
            ["id", "qty", "price", "note", "tags", "attrs", "raw"]
        );
        assert_eq!(back.value, value);
    }

    /// A schema written by hand, as `kafka-json-schema-console-producer` users do.
    #[tokio::test]
    async fn foreign_schema() {
        let registry = MockSchemaRegistry::scope("json-schema-foreign");
        let doc = json!({
            "$schema": "http://json-schema.org/draft-07/schema#",
            "title": "User",
            "type": "object",
            "properties": {
                "name": { "type": "string" },
                "age": { "type": "integer" },
                "score": { "type": ["number", "null"] },
                "address": { "$ref": "#/definitions/Address" },
                "emails": { "type": "array", "items": { "type": "string" } }
            },
            "required": ["name"],
            "definitions": {
                "Address": {
                    "type": "object",
                    "properties": { "city": { "type": "string" } }
                }
            }
        });
        let id = registry
            .register(
                "users-value",
                &RegisteredSchema::new(RegistryType::Json, doc.to_string()),
            )
            .await
            .unwrap();
        let payload = json!({
            "name": "ada", "age": 36, "score": null,
            "address": { "city": "Paris" }, "emails": ["a@b.c"]
        });
        let bytes = frame(id, &[], payload.to_string().as_bytes());
        let mut config = ConfigMap::new();
        config.insert("schema.registry.url", "mock://json-schema-foreign");
        config.insert("json.fail.invalid.schema", "true");
        let c = JsonSchemaConverter::configure(&config, false).unwrap();
        let back = c
            .to_connect_data("users", &Headers::new(), Some(&bytes))
            .await
            .unwrap();
        let s = back.value.as_struct().unwrap();
        assert_eq!(s.get("name").unwrap(), &Value::String("ada".into()));
        assert_eq!(s.get("age").unwrap(), &Value::Int64(36));
        assert_eq!(s.get("score").unwrap(), &Value::Null);
        assert_eq!(
            s.get("address")
                .unwrap()
                .as_struct()
                .unwrap()
                .get("city")
                .unwrap(),
            &Value::String("Paris".into())
        );

        // Validation rejects a document not matching the schema.
        let bad = frame(id, &[], json!({ "name": 1 }).to_string().as_bytes());
        assert!(
            c.to_connect_data("users", &Headers::new(), Some(&bad))
                .await
                .is_err()
        );
    }
}
