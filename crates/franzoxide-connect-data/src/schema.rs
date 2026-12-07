use std::fmt;
use std::sync::Arc;

use indexmap::IndexMap;

use crate::{DataError, Result, Value};

/// Shared schema reference. Schemas are immutable once built.
pub type SchemaRef = Arc<Schema>;

/// Physical schema types (`Schema.Type`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SchemaType {
    Int8,
    Int16,
    Int32,
    Int64,
    Float32,
    Float64,
    Boolean,
    String,
    Bytes,
    Array,
    Map,
    Struct,
}

impl SchemaType {
    /// Lower-case name as used by `JsonConverter` (`int32`, `struct`...).
    pub fn json_name(self) -> &'static str {
        match self {
            SchemaType::Int8 => "int8",
            SchemaType::Int16 => "int16",
            SchemaType::Int32 => "int32",
            SchemaType::Int64 => "int64",
            SchemaType::Float32 => "float",
            SchemaType::Float64 => "double",
            SchemaType::Boolean => "boolean",
            SchemaType::String => "string",
            SchemaType::Bytes => "bytes",
            SchemaType::Array => "array",
            SchemaType::Map => "map",
            SchemaType::Struct => "struct",
        }
    }

    /// Parses a `JsonConverter` type name.
    pub fn from_json_name(name: &str) -> Option<Self> {
        Some(match name {
            "int8" => SchemaType::Int8,
            "int16" => SchemaType::Int16,
            "int32" => SchemaType::Int32,
            "int64" => SchemaType::Int64,
            "float" => SchemaType::Float32,
            "double" => SchemaType::Float64,
            "boolean" => SchemaType::Boolean,
            "string" => SchemaType::String,
            "bytes" => SchemaType::Bytes,
            "array" => SchemaType::Array,
            "map" => SchemaType::Map,
            "struct" => SchemaType::Struct,
            _ => return None,
        })
    }

    /// Upper-case name, as in Java (`INT32`, `STRUCT`...). Used by `Cast`.
    pub fn java_name(self) -> &'static str {
        match self {
            SchemaType::Int8 => "INT8",
            SchemaType::Int16 => "INT16",
            SchemaType::Int32 => "INT32",
            SchemaType::Int64 => "INT64",
            SchemaType::Float32 => "FLOAT32",
            SchemaType::Float64 => "FLOAT64",
            SchemaType::Boolean => "BOOLEAN",
            SchemaType::String => "STRING",
            SchemaType::Bytes => "BYTES",
            SchemaType::Array => "ARRAY",
            SchemaType::Map => "MAP",
            SchemaType::Struct => "STRUCT",
        }
    }

    pub fn is_primitive(self) -> bool {
        !matches!(
            self,
            SchemaType::Array | SchemaType::Map | SchemaType::Struct
        )
    }
}

impl fmt::Display for SchemaType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.java_name())
    }
}

/// A struct field.
#[derive(Debug, Clone, PartialEq)]
pub struct Field {
    pub name: String,
    pub index: usize,
    pub schema: SchemaRef,
}

/// A Connect schema (`ConnectSchema`).
#[derive(Debug, Clone, PartialEq)]
pub struct Schema {
    pub schema_type: SchemaType,
    pub optional: bool,
    pub default_value: Option<Value>,
    pub name: Option<String>,
    pub version: Option<i32>,
    pub doc: Option<String>,
    pub parameters: IndexMap<String, String>,
    pub fields: Vec<Field>,
    pub key_schema: Option<SchemaRef>,
    pub value_schema: Option<SchemaRef>,
}

macro_rules! primitive_ctors {
    ($($name:ident, $opt:ident => $ty:ident;)*) => {
        $(
            pub fn $name() -> SchemaRef {
                Arc::new(Schema::new(SchemaType::$ty))
            }
            pub fn $opt() -> SchemaRef {
                Arc::new(SchemaBuilder::new(SchemaType::$ty).optional().build_schema())
            }
        )*
    };
}

impl Schema {
    /// A required schema of the given type with no metadata.
    pub fn new(schema_type: SchemaType) -> Self {
        Schema {
            schema_type,
            optional: false,
            default_value: None,
            name: None,
            version: None,
            doc: None,
            parameters: IndexMap::new(),
            fields: Vec::new(),
            key_schema: None,
            value_schema: None,
        }
    }

    primitive_ctors! {
        int8, optional_int8 => Int8;
        int16, optional_int16 => Int16;
        int32, optional_int32 => Int32;
        int64, optional_int64 => Int64;
        float32, optional_float32 => Float32;
        float64, optional_float64 => Float64;
        boolean, optional_boolean => Boolean;
        string, optional_string => String;
        bytes, optional_bytes => Bytes;
    }

    /// Looks up a struct field by name.
    pub fn field(&self, name: &str) -> Option<&Field> {
        self.fields.iter().find(|f| f.name == name)
    }

    /// Whether this schema is a struct.
    pub fn is_struct(&self) -> bool {
        self.schema_type == SchemaType::Struct
    }

    /// Validates a value against this schema (`ConnectSchema.validateValue`).
    pub fn validate_value(&self, value: &Value) -> Result<()> {
        validate(self, value, "")
    }

    /// Returns a copy turned into a builder.
    pub fn to_builder(&self) -> SchemaBuilder {
        SchemaBuilder {
            schema: self.clone(),
        }
    }
}

fn validate(schema: &Schema, value: &Value, path: &str) -> Result<()> {
    let at = |p: &str| {
        if p.is_empty() {
            String::new()
        } else {
            format!(" at `{p}`")
        }
    };
    if value.is_null() {
        if schema.optional || schema.default_value.is_some() {
            return Ok(());
        }
        return Err(DataError::invalid(format!(
            "invalid value: null used for required field{}, schema type: {}",
            at(path),
            schema.schema_type
        )));
    }
    let ok = match (schema.schema_type, value) {
        (SchemaType::Int8, Value::Int8(_))
        | (SchemaType::Int16, Value::Int16(_))
        | (SchemaType::Int32, Value::Int32(_))
        | (SchemaType::Int64, Value::Int64(_))
        | (SchemaType::Float32, Value::Float32(_))
        | (SchemaType::Float64, Value::Float64(_))
        | (SchemaType::Boolean, Value::Boolean(_))
        | (SchemaType::String, Value::String(_))
        | (SchemaType::Bytes, Value::Bytes(_)) => true,
        (SchemaType::Array, Value::Array(items)) => {
            if let Some(vs) = &schema.value_schema {
                for (i, item) in items.iter().enumerate() {
                    validate(vs, item, &format!("{path}[{i}]"))?;
                }
            }
            true
        }
        (SchemaType::Map, Value::Map(entries)) => {
            for (k, v) in entries {
                if let Some(ks) = &schema.key_schema {
                    validate(ks, k, &format!("{path}.<key>"))?;
                }
                if let Some(vs) = &schema.value_schema {
                    validate(vs, v, &format!("{path}.<value>"))?;
                }
            }
            true
        }
        (SchemaType::Struct, Value::Struct(s)) => {
            if s.schema().as_ref() != schema {
                return Err(DataError::invalid(format!(
                    "struct schemas do not match{}",
                    at(path)
                )));
            }
            s.validate()?;
            true
        }
        _ => false,
    };
    if ok {
        Ok(())
    } else {
        Err(DataError::invalid(format!(
            "invalid Java object for schema type {}: {}{}",
            schema.schema_type,
            value.type_name(),
            at(path)
        )))
    }
}

/// Builder for schemas (`SchemaBuilder`).
#[derive(Debug, Clone)]
pub struct SchemaBuilder {
    schema: Schema,
}

impl SchemaBuilder {
    pub fn new(schema_type: SchemaType) -> Self {
        SchemaBuilder {
            schema: Schema::new(schema_type),
        }
    }

    pub fn struct_() -> Self {
        Self::new(SchemaType::Struct)
    }

    pub fn array(value_schema: SchemaRef) -> Self {
        let mut b = Self::new(SchemaType::Array);
        b.schema.value_schema = Some(value_schema);
        b
    }

    pub fn map(key_schema: SchemaRef, value_schema: SchemaRef) -> Self {
        let mut b = Self::new(SchemaType::Map);
        b.schema.key_schema = Some(key_schema);
        b.schema.value_schema = Some(value_schema);
        b
    }

    pub fn optional(mut self) -> Self {
        self.schema.optional = true;
        self
    }

    pub fn required(mut self) -> Self {
        self.schema.optional = false;
        self
    }

    pub fn name(mut self, name: impl Into<String>) -> Self {
        self.schema.name = Some(name.into());
        self
    }

    pub fn version(mut self, version: i32) -> Self {
        self.schema.version = Some(version);
        self
    }

    pub fn doc(mut self, doc: impl Into<String>) -> Self {
        self.schema.doc = Some(doc.into());
        self
    }

    pub fn default_value(mut self, value: Value) -> Self {
        self.schema.default_value = Some(value);
        self
    }

    pub fn parameter(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.schema.parameters.insert(key.into(), value.into());
        self
    }

    pub fn field(mut self, name: impl Into<String>, schema: SchemaRef) -> Self {
        let index = self.schema.fields.len();
        self.schema.fields.push(Field {
            name: name.into(),
            index,
            schema,
        });
        self
    }

    pub fn build_schema(self) -> Schema {
        self.schema
    }

    pub fn build(self) -> SchemaRef {
        Arc::new(self.schema)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Struct;

    #[test]
    fn validates_structs_and_optionals() {
        let schema = SchemaBuilder::struct_()
            .name("person")
            .field("name", Schema::string())
            .field("age", Schema::optional_int32())
            .build();
        let mut s = Struct::new(schema.clone());
        s.put("name", Value::String("ada".into())).unwrap();
        assert!(schema.validate_value(&Value::Struct(s.clone())).is_ok());

        let missing = Struct::new(schema.clone());
        assert!(schema.validate_value(&Value::Struct(missing)).is_err());

        assert!(Schema::int32().validate_value(&Value::Int64(1)).is_err());
        assert!(
            Schema::optional_int32()
                .validate_value(&Value::Null)
                .is_ok()
        );
    }
}
