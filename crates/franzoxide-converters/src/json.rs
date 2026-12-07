//! `org.apache.kafka.connect.json.JsonConverter`, byte-compatible with Java for
//! the envelope (`{"schema":...,"payload":...}`) and the schema JSON layout.

use std::sync::Arc;

use async_trait::async_trait;
use base64::Engine as _;
use franzoxide_config::ConfigMap;
use franzoxide_connect_data::json::{json_to_value, value_to_json};
use franzoxide_connect_data::{
    Headers, Schema, SchemaBuilder, SchemaRef, SchemaType, Struct, Value, logical,
};
use serde_json::{Map, Number, Value as Json};

use crate::{Converter, ConverterError, HeaderConverter, Result, SchemaAndValue};

const B64: base64::engine::GeneralPurpose = base64::engine::general_purpose::STANDARD;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DecimalFormat {
    Base64,
    Numeric,
}

/// JSON converter.
#[derive(Debug, Clone)]
pub struct JsonConverter {
    schemas_enable: bool,
    decimal_format: DecimalFormat,
    replace_null_with_default: bool,
}

impl Default for JsonConverter {
    fn default() -> Self {
        JsonConverter {
            schemas_enable: true,
            decimal_format: DecimalFormat::Base64,
            replace_null_with_default: true,
        }
    }
}

impl JsonConverter {
    pub fn configure(config: &ConfigMap, _is_key: bool) -> Result<Self> {
        let cfg_err = |e: franzoxide_config::ConfigError| ConverterError::Config(e.to_string());
        let decimal_format = match config
            .get_string_or("decimal.format", "BASE64")
            .to_ascii_uppercase()
            .as_str()
        {
            "BASE64" => DecimalFormat::Base64,
            "NUMERIC" => DecimalFormat::Numeric,
            other => {
                return Err(ConverterError::Config(format!(
                    "invalid decimal.format {other}"
                )));
            }
        };
        Ok(JsonConverter {
            schemas_enable: config.get_bool("schemas.enable", true).map_err(cfg_err)?,
            decimal_format,
            replace_null_with_default: config
                .get_bool("replace.null.with.default", true)
                .map_err(cfg_err)?,
        })
    }

    pub fn with_schemas(schemas_enable: bool) -> Self {
        JsonConverter {
            schemas_enable,
            ..Default::default()
        }
    }

    /// Serializes to a JSON tree (envelope included when schemas are enabled).
    pub fn to_json(&self, schema: Option<&SchemaRef>, value: &Value) -> Result<Json> {
        let payload = self.convert_to_json(schema.map(Arc::as_ref), value)?;
        if self.schemas_enable {
            let mut env = Map::new();
            env.insert(
                "schema".into(),
                schema.map_or(Json::Null, |s| self.as_json_schema(s)),
            );
            env.insert("payload".into(), payload);
            Ok(Json::Object(env))
        } else {
            Ok(payload)
        }
    }

    /// Deserializes a JSON tree.
    pub fn from_json(&self, json: &Json) -> Result<SchemaAndValue> {
        if !self.schemas_enable {
            return Ok(SchemaAndValue::new(None, json_to_value(json)));
        }
        let env = match json {
            Json::Object(o)
                if o.len() == 2 && o.contains_key("schema") && o.contains_key("payload") =>
            {
                o
            }
            _ => {
                return Err(ConverterError::data(
                    "JsonConverter with schemas.enable requires \"schema\" and \"payload\" fields and may not contain additional fields. If you are trying to deserialize plain JSON data, set schemas.enable=false in your converter configuration.",
                ));
            }
        };
        let schema = match &env["schema"] {
            Json::Null => None,
            s => Some(as_connect_schema(s)?),
        };
        let value = convert_to_connect(schema.as_ref(), &env["payload"])?;
        Ok(SchemaAndValue::new(schema, value))
    }

    /// `asJsonSchema`.
    pub fn as_json_schema(&self, schema: &Schema) -> Json {
        let mut o = Map::new();
        o.insert(
            "type".into(),
            Json::String(schema.schema_type.json_name().into()),
        );
        match schema.schema_type {
            SchemaType::Array => {
                if let Some(vs) = &schema.value_schema {
                    o.insert("items".into(), self.as_json_schema(vs));
                }
            }
            SchemaType::Map => {
                if let Some(ks) = &schema.key_schema {
                    o.insert("keys".into(), self.as_json_schema(ks));
                }
                if let Some(vs) = &schema.value_schema {
                    o.insert("values".into(), self.as_json_schema(vs));
                }
            }
            SchemaType::Struct => {
                let fields = schema
                    .fields
                    .iter()
                    .map(|f| {
                        let mut fj = self.as_json_schema(&f.schema);
                        if let Json::Object(m) = &mut fj {
                            m.insert("field".into(), Json::String(f.name.clone()));
                        }
                        fj
                    })
                    .collect();
                o.insert("fields".into(), Json::Array(fields));
            }
            _ => {}
        }
        o.insert("optional".into(), Json::Bool(schema.optional));
        if let Some(n) = &schema.name {
            o.insert("name".into(), Json::String(n.clone()));
        }
        if let Some(v) = schema.version {
            o.insert("version".into(), Json::from(v));
        }
        if let Some(d) = &schema.doc {
            o.insert("doc".into(), Json::String(d.clone()));
        }
        if !schema.parameters.is_empty() {
            let p = schema
                .parameters
                .iter()
                .map(|(k, v)| (k.clone(), Json::String(v.clone())))
                .collect();
            o.insert("parameters".into(), Json::Object(p));
        }
        if let Some(d) = &schema.default_value
            && let Ok(j) = self.convert_to_json(Some(schema), d)
        {
            o.insert("default".into(), j);
        }
        Json::Object(o)
    }

    /// `convertToJson`.
    fn convert_to_json(&self, schema: Option<&Schema>, value: &Value) -> Result<Json> {
        let Some(schema) = schema else {
            return Ok(value_to_json(value));
        };
        if value.is_null() {
            if self.replace_null_with_default
                && let Some(d) = &schema.default_value
            {
                return self.convert_to_json(Some(schema), d);
            }
            if schema.optional {
                return Ok(Json::Null);
            }
            return Err(ConverterError::data(
                "Conversion error: null value for field that is required and has no default value",
            ));
        }
        if let Some(name) = logical::logical_name(schema) {
            match (name, value) {
                (logical::DECIMAL, Value::Bytes(b)) => {
                    return Ok(match self.decimal_format {
                        DecimalFormat::Base64 => Json::String(B64.encode(b)),
                        DecimalFormat::Numeric => {
                            let d =
                                logical::Decimal::from_bytes(b, logical::decimal_scale(schema)?);
                            serde_json::from_str(&d.to_plain_string())
                                .unwrap_or(Json::String(d.to_plain_string()))
                        }
                    });
                }
                (logical::DATE | logical::TIME, Value::Int32(v)) => return Ok(Json::from(*v)),
                (logical::TIMESTAMP, Value::Int64(v)) => return Ok(Json::from(*v)),
                _ => {}
            }
        }
        Ok(match (schema.schema_type, value) {
            (SchemaType::Int8, Value::Int8(v)) => Json::from(*v),
            (SchemaType::Int16, Value::Int16(v)) => Json::from(*v),
            (SchemaType::Int32, Value::Int32(v)) => Json::from(*v),
            (SchemaType::Int64, Value::Int64(v)) => Json::from(*v),
            (SchemaType::Float32, Value::Float32(v)) => float(*v as f64),
            (SchemaType::Float64, Value::Float64(v)) => float(*v),
            (SchemaType::Boolean, Value::Boolean(v)) => Json::Bool(*v),
            (SchemaType::String, Value::String(v)) => Json::String(v.clone()),
            (SchemaType::Bytes, Value::Bytes(v)) => Json::String(B64.encode(v)),
            (SchemaType::Array, Value::Array(items)) => Json::Array(
                items
                    .iter()
                    .map(|i| self.convert_to_json(schema.value_schema.as_deref(), i))
                    .collect::<Result<_>>()?,
            ),
            (SchemaType::Map, Value::Map(entries)) => {
                let string_keys = schema
                    .key_schema
                    .as_ref()
                    .is_some_and(|k| k.schema_type == SchemaType::String);
                if string_keys {
                    let mut o = Map::new();
                    for (k, v) in entries {
                        let k = k
                            .as_str()
                            .ok_or_else(|| ConverterError::data("map key is not a string"))?;
                        o.insert(
                            k.to_owned(),
                            self.convert_to_json(schema.value_schema.as_deref(), v)?,
                        );
                    }
                    Json::Object(o)
                } else {
                    Json::Array(
                        entries
                            .iter()
                            .map(|(k, v)| {
                                Ok(Json::Array(vec![
                                    self.convert_to_json(schema.key_schema.as_deref(), k)?,
                                    self.convert_to_json(schema.value_schema.as_deref(), v)?,
                                ]))
                            })
                            .collect::<Result<_>>()?,
                    )
                }
            }
            (SchemaType::Struct, Value::Struct(s)) => {
                if s.schema().as_ref() != schema {
                    return Err(ConverterError::data("Mismatching schema."));
                }
                let mut o = Map::new();
                for f in &schema.fields {
                    o.insert(
                        f.name.clone(),
                        self.convert_to_json(Some(&f.schema), &s.values()[f.index])?,
                    );
                }
                Json::Object(o)
            }
            (t, v) => {
                return Err(ConverterError::data(format!(
                    "Invalid type for {t}: {}",
                    v.type_name()
                )));
            }
        })
    }
}

fn float(v: f64) -> Json {
    Number::from_f64(v).map_or(Json::Null, Json::Number)
}

/// `asConnectSchema`.
pub fn as_connect_schema(json: &Json) -> Result<SchemaRef> {
    let o = json
        .as_object()
        .ok_or_else(|| ConverterError::data("Schema must be a JSON object"))?;
    let type_name = o
        .get("type")
        .and_then(Json::as_str)
        .ok_or_else(|| ConverterError::data("Schema must contain 'type' field"))?;
    let t = SchemaType::from_json_name(type_name)
        .ok_or_else(|| ConverterError::data(format!("Unknown schema type: {type_name}")))?;
    let mut b = match t {
        SchemaType::Array => {
            let items = o.get("items").ok_or_else(|| {
                ConverterError::data("Array schema did not specify the element type")
            })?;
            SchemaBuilder::array(as_connect_schema(items)?)
        }
        SchemaType::Map => {
            let k = o
                .get("keys")
                .ok_or_else(|| ConverterError::data("Map schema did not specify the key type"))?;
            let v = o
                .get("values")
                .ok_or_else(|| ConverterError::data("Map schema did not specify the value type"))?;
            SchemaBuilder::map(as_connect_schema(k)?, as_connect_schema(v)?)
        }
        SchemaType::Struct => {
            let mut b = SchemaBuilder::struct_();
            let fields = o.get("fields").and_then(Json::as_array).ok_or_else(|| {
                ConverterError::data("Struct schema's \"fields\" argument is not an array.")
            })?;
            for f in fields {
                let name = f.get("field").and_then(Json::as_str).ok_or_else(|| {
                    ConverterError::data("Struct schema's field name not specified properly")
                })?;
                b = b.field(name, as_connect_schema(f)?);
            }
            b
        }
        _ => SchemaBuilder::new(t),
    };
    if o.get("optional").and_then(Json::as_bool).unwrap_or(false) {
        b = b.optional();
    }
    if let Some(n) = o.get("name").and_then(Json::as_str) {
        b = b.name(n);
    }
    if let Some(v) = o.get("version").and_then(Json::as_i64) {
        b = b.version(v as i32);
    }
    if let Some(d) = o.get("doc").and_then(Json::as_str) {
        b = b.doc(d);
    }
    if let Some(Json::Object(p)) = o.get("parameters") {
        for (k, v) in p {
            b = b.parameter(
                k.clone(),
                v.as_str().map_or_else(|| v.to_string(), str::to_owned),
            );
        }
    }
    let schema = b.build();
    if let Some(d) = o.get("default").filter(|d| !d.is_null()) {
        let dv = convert_to_connect(Some(&schema), d)?;
        let mut s = (*schema).clone();
        s.default_value = Some(dv);
        return Ok(Arc::new(s));
    }
    Ok(schema)
}

/// `convertToConnect`.
pub fn convert_to_connect(schema: Option<&SchemaRef>, json: &Json) -> Result<Value> {
    let Some(schema) = schema else {
        return Ok(json_to_value(json));
    };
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
    let mismatch = || {
        ConverterError::data(format!(
            "Invalid JSON for {} schema: {json}",
            schema.schema_type
        ))
    };
    if logical::logical_name(schema) == Some(logical::DECIMAL) {
        let scale = logical::decimal_scale(schema)?;
        return Ok(match json {
            Json::String(s) => Value::Bytes(
                B64.decode(s)
                    .map_err(|e| ConverterError::data(format!("Invalid bytes field: {e}")))?,
            ),
            Json::Number(n) => {
                Value::Bytes(logical::Decimal::parse(&n.to_string(), scale)?.to_bytes())
            }
            _ => return Err(mismatch()),
        });
    }
    Ok(match schema.schema_type {
        SchemaType::Int8 => Value::Int8(json.as_i64().ok_or_else(mismatch)? as i8),
        SchemaType::Int16 => Value::Int16(json.as_i64().ok_or_else(mismatch)? as i16),
        SchemaType::Int32 => Value::Int32(json.as_i64().ok_or_else(mismatch)? as i32),
        SchemaType::Int64 => Value::Int64(json.as_i64().ok_or_else(mismatch)?),
        SchemaType::Float32 => Value::Float32(json.as_f64().ok_or_else(mismatch)? as f32),
        SchemaType::Float64 => Value::Float64(json.as_f64().ok_or_else(mismatch)?),
        SchemaType::Boolean => Value::Boolean(json.as_bool().ok_or_else(mismatch)?),
        SchemaType::String => Value::String(json.as_str().ok_or_else(mismatch)?.to_owned()),
        SchemaType::Bytes => Value::Bytes(
            B64.decode(json.as_str().ok_or_else(mismatch)?)
                .map_err(|e| ConverterError::data(format!("Invalid bytes field: {e}")))?,
        ),
        SchemaType::Array => Value::Array(
            json.as_array()
                .ok_or_else(mismatch)?
                .iter()
                .map(|i| convert_to_connect(schema.value_schema.as_ref(), i))
                .collect::<Result<_>>()?,
        ),
        SchemaType::Map => {
            let string_keys = schema
                .key_schema
                .as_ref()
                .is_none_or(|k| k.schema_type == SchemaType::String);
            match json {
                Json::Object(o) if string_keys => Value::Map(
                    o.iter()
                        .map(|(k, v)| {
                            Ok((
                                Value::String(k.clone()),
                                convert_to_connect(schema.value_schema.as_ref(), v)?,
                            ))
                        })
                        .collect::<Result<_>>()?,
                ),
                Json::Array(pairs) => Value::Map(
                    pairs
                        .iter()
                        .map(|p| match p.as_array().map(Vec::as_slice) {
                            Some([k, v]) => Ok((
                                convert_to_connect(schema.key_schema.as_ref(), k)?,
                                convert_to_connect(schema.value_schema.as_ref(), v)?,
                            )),
                            _ => Err(ConverterError::data(
                                "Found invalid map entry instead of array tuple",
                            )),
                        })
                        .collect::<Result<_>>()?,
                ),
                _ => return Err(mismatch()),
            }
        }
        SchemaType::Struct => {
            let o = json.as_object().ok_or_else(mismatch)?;
            let mut s = Struct::new(schema.clone());
            for f in &schema.fields {
                let v = convert_to_connect(Some(&f.schema), o.get(&f.name).unwrap_or(&Json::Null))?;
                s.put(&f.name, v)?;
            }
            Value::Struct(s)
        }
    })
}

#[async_trait]
impl Converter for JsonConverter {
    async fn from_connect_data(
        &self,
        _topic: &str,
        _headers: &Headers,
        schema: Option<&SchemaRef>,
        value: &Value,
    ) -> Result<Option<Vec<u8>>> {
        if value.is_null() && schema.is_none() {
            return Ok(None);
        }
        let json = self.to_json(schema, value)?;
        if json.is_null() {
            return Ok(None);
        }
        serde_json::to_vec(&json).map(Some).map_err(|e| {
            ConverterError::data(format!(
                "Converting Kafka Connect data to byte[] failed due to serialization error: {e}"
            ))
        })
    }

    async fn to_connect_data(
        &self,
        _topic: &str,
        _headers: &Headers,
        data: Option<&[u8]>,
    ) -> Result<SchemaAndValue> {
        let Some(data) = data else {
            return Ok(SchemaAndValue::null());
        };
        let json: Json = serde_json::from_slice(data).map_err(|e| {
            ConverterError::data(format!(
                "Converting byte[] to Kafka Connect data failed due to serialization error: {e}"
            ))
        })?;
        self.from_json(&json)
    }
}

impl HeaderConverter for JsonConverter {
    fn from_connect_header(
        &self,
        _topic: &str,
        _key: &str,
        schema: Option<&SchemaRef>,
        value: &Value,
    ) -> Result<Option<Vec<u8>>> {
        if value.is_null() && schema.is_none() {
            return Ok(None);
        }
        let json = self.to_json(schema, value)?;
        Ok(Some(
            serde_json::to_vec(&json).map_err(|e| ConverterError::data(e.to_string()))?,
        ))
    }

    fn to_connect_header(
        &self,
        _topic: &str,
        _key: &str,
        data: Option<&[u8]>,
    ) -> Result<SchemaAndValue> {
        let Some(data) = data else {
            return Ok(SchemaAndValue::null());
        };
        let json: Json =
            serde_json::from_slice(data).map_err(|e| ConverterError::data(e.to_string()))?;
        self.from_json(&json)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn order_schema() -> SchemaRef {
        SchemaBuilder::struct_()
            .name("com.example.Order")
            .version(2)
            .field("id", Schema::int64())
            .field("note", Schema::optional_string())
            .field("amount", logical::decimal_builder(2).optional().build())
            .field(
                "tags",
                SchemaBuilder::array(Schema::string()).optional().build(),
            )
            .build()
    }

    #[tokio::test]
    async fn envelope_matches_java_layout() {
        let schema = order_schema();
        let mut s = Struct::new(schema.clone());
        s.put("id", 1i64).unwrap();
        s.put("amount", Value::Bytes(vec![0x04, 0xD2])).unwrap();
        let conv = JsonConverter::default();
        let bytes = conv
            .from_connect_data(
                "t",
                &Headers::new(),
                Some(&schema),
                &Value::Struct(s.clone()),
            )
            .await
            .unwrap()
            .unwrap();
        let text = String::from_utf8(bytes.clone()).unwrap();
        // Same layout as Java's JsonConverter output.
        assert_eq!(
            text,
            r#"{"schema":{"type":"struct","fields":[{"type":"int64","optional":false,"field":"id"},{"type":"string","optional":true,"field":"note"},{"type":"bytes","optional":true,"name":"org.apache.kafka.connect.data.Decimal","version":1,"parameters":{"scale":"2"},"field":"amount"},{"type":"array","items":{"type":"string","optional":false},"optional":true,"field":"tags"}],"optional":false,"name":"com.example.Order","version":2},"payload":{"id":1,"note":null,"amount":"BNI=","tags":null}}"#
        );
        let back = conv
            .to_connect_data("t", &Headers::new(), Some(&bytes))
            .await
            .unwrap();
        assert_eq!(back.schema.as_deref(), Some(schema.as_ref()));
        assert_eq!(back.value, Value::Struct(s));
    }

    #[tokio::test]
    async fn schemaless_mode() {
        let conv = JsonConverter::with_schemas(false);
        let sv = conv
            .to_connect_data("t", &Headers::new(), Some(br#"{"a":1,"b":[true,1.5]}"#))
            .await
            .unwrap();
        assert!(sv.schema.is_none());
        assert_eq!(sv.value.map_get("a"), Some(&Value::Int64(1)));
        let out = conv
            .from_connect_data("t", &Headers::new(), None, &sv.value)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(out, br#"{"a":1,"b":[true,1.5]}"#);
        assert!(
            conv.to_connect_data("t", &Headers::new(), None)
                .await
                .unwrap()
                .value
                .is_null()
        );
    }

    #[tokio::test]
    async fn rejects_plain_json_when_schemas_enabled() {
        let conv = JsonConverter::default();
        let err = conv
            .to_connect_data("t", &Headers::new(), Some(br#"{"a":1}"#))
            .await
            .unwrap_err();
        assert!(err.to_string().contains("schemas.enable=false"));
    }

    #[test]
    fn parses_java_produced_schema_with_default_and_map() {
        let j: Json = serde_json::from_str(
            r#"{"type":"struct","fields":[
                {"type":"map","keys":{"type":"int32","optional":false},"values":{"type":"string","optional":false},"optional":false,"field":"m"},
                {"type":"int32","optional":true,"default":5,"field":"d"}],
              "optional":false,"name":"x"}"#,
        )
        .unwrap();
        let schema = as_connect_schema(&j).unwrap();
        let v = convert_to_connect(
            Some(&schema),
            &serde_json::from_str(r#"{"m":[[1,"a"]],"d":null}"#).unwrap(),
        )
        .unwrap();
        let s = v.as_struct().unwrap();
        assert_eq!(s.get("d").unwrap(), &Value::Int32(5));
        assert_eq!(
            s.get("m").unwrap(),
            &Value::Map(vec![(Value::Int32(1), Value::String("a".into()))])
        );
    }
}
