//! `io.confluent.connect.avro.AvroConverter`: Confluent wire format (magic
//! byte `0`, 4-byte big-endian schema id, Avro binary datum) with a Schema
//! Registry.

pub mod data;

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use apache_avro::Schema as AvroSchema;
use async_trait::async_trait;
use franzoxide_config::ConfigMap;
use franzoxide_connect_data::{Headers, SchemaRef, Value};

use self::data::Node;
/// Kept for compatibility: the registry is shared by all converters.
pub use crate::registry;
use crate::registry::{RegisteredSchema, SchemaRegistry, SchemaType, SerdeConfig, frame, unframe};
use crate::{Converter, ConverterError, Result, SchemaAndValue};

const CACHE_LIMIT: usize = 1000;

struct Encoded {
    schema: SchemaRef,
    json: String,
    node: Node,
}

struct Decoded {
    schema: SchemaRef,
    node: Node,
    avro: AvroSchema,
}

struct Writer {
    id: i32,
    node: Node,
    avro: AvroSchema,
    schema: SchemaRef,
}

/// Avro converter backed by a Schema Registry.
pub struct AvroConverter {
    serde: SerdeConfig,
    encoded: Mutex<HashMap<usize, Arc<Encoded>>>,
    writers: Mutex<HashMap<(String, String), Arc<Writer>>>,
    decoded: Mutex<HashMap<i32, Arc<Decoded>>>,
}

impl AvroConverter {
    pub fn configure(config: &ConfigMap, is_key: bool) -> Result<Self> {
        Ok(Self::new(SerdeConfig::parse(config, is_key)?))
    }

    /// Converter using an explicit registry (tests, embedding).
    pub fn with_registry(registry: Arc<dyn SchemaRegistry>, is_key: bool) -> Self {
        Self::new(SerdeConfig::with_registry(registry, is_key))
    }

    fn new(serde: SerdeConfig) -> Self {
        AvroConverter {
            serde,
            encoded: Mutex::default(),
            writers: Mutex::default(),
            decoded: Mutex::default(),
        }
    }

    fn encoded_schema(&self, schema: &SchemaRef) -> Result<Arc<Encoded>> {
        let key = Arc::as_ptr(schema) as usize;
        let mut cache = self.encoded.lock().expect("avro cache");
        if let Some(e) = cache.get(&key)
            && Arc::ptr_eq(&e.schema, schema)
        {
            return Ok(e.clone());
        }
        let json = data::connect_to_avro(schema).to_string();
        let (node, _) = data::avro_to_connect(&json)?;
        let e = Arc::new(Encoded {
            schema: schema.clone(),
            json,
            node,
        });
        if cache.len() >= CACHE_LIMIT {
            cache.clear();
        }
        cache.insert(key, e.clone());
        Ok(e)
    }

    async fn writer(&self, subject: &str, enc: &Encoded) -> Result<Arc<Writer>> {
        let key = (subject.to_owned(), enc.json.clone());
        if let Some(w) = self.writers.lock().expect("avro cache").get(&key) {
            return Ok(w.clone());
        }
        let (id, latest) = self
            .serde
            .writer_id(subject, &RegisteredSchema::avro(enc.json.clone()))
            .await?;
        let w = match latest {
            Some(latest) => {
                let (node, schema) = data::avro_to_connect(&latest.schema)?;
                Writer {
                    id,
                    node,
                    avro: parse_avro(&latest.schema)?,
                    schema,
                }
            }
            None => Writer {
                id,
                node: enc.node.clone(),
                avro: parse_avro(&enc.json)?,
                schema: enc.schema.clone(),
            },
        };
        let w = Arc::new(w);
        let mut cache = self.writers.lock().expect("avro cache");
        if cache.len() >= CACHE_LIMIT {
            cache.clear();
        }
        cache.insert(key, w.clone());
        Ok(w)
    }

    async fn decoded(&self, id: i32) -> Result<Arc<Decoded>> {
        if let Some(d) = self.decoded.lock().expect("avro cache").get(&id) {
            return Ok(d.clone());
        }
        let registered = self.serde.registry.schema_by_id(id).await?;
        if registered.schema_type != SchemaType::Avro {
            return Err(ConverterError::data(format!(
                "schema {id} is a {:?} schema, not Avro",
                registered.schema_type
            )));
        }
        let json = registered.schema;
        let (node, schema) = data::avro_to_connect(&json)?;
        let d = Arc::new(Decoded {
            schema,
            node,
            avro: parse_avro(&json)?,
        });
        self.decoded
            .lock()
            .expect("avro cache")
            .insert(id, d.clone());
        Ok(d)
    }
}

fn parse_avro(json: &str) -> Result<AvroSchema> {
    AvroSchema::parse_str(json)
        .map_err(|e| ConverterError::data(format!("invalid Avro schema: {e}")))
}

#[async_trait]
impl Converter for AvroConverter {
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
            ConverterError::data("AvroConverter requires a schema for non-null values")
        })?;
        let enc = self.encoded_schema(schema)?;
        let subject = self.serde.subject(topic, schema.name.as_deref())?;
        let writer = self.writer(&subject, &enc).await?;
        let avro_value = data::encode(&writer.schema, value, &writer.node)?;
        let body = apache_avro::writer::datum::GenericDatumWriter::builder(&writer.avro)
            .build()
            .and_then(|w| w.write_value_to_vec(avro_value))
            .map_err(|e| {
                ConverterError::data(format!(
                    "Failed to serialize Avro data from topic {topic}: {e}"
                ))
            })?;
        Ok(Some(frame(writer.id, &[], &body)))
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
        let (id, mut reader) = unframe(topic, "Avro", bytes)?;
        let d = self.decoded(id).await?;
        let v = apache_avro::reader::datum::GenericDatumReader::builder(&d.avro)
            .build()
            .and_then(|r| r.read_value(&mut reader))
            .map_err(|e| {
                ConverterError::data(format!(
                    "Failed to deserialize Avro data for topic {topic}: {e}"
                ))
            })?;
        let value = data::decode(&d.schema, v, &d.node)?;
        Ok(SchemaAndValue::new(Some(d.schema.clone()), value))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use franzoxide_connect_data::{Schema, SchemaBuilder, Struct, logical};
    use registry::MockSchemaRegistry;

    fn schema() -> SchemaRef {
        SchemaBuilder::struct_()
            .name("com.example.Order")
            .field("id", Schema::int64())
            .field("qty", Schema::int16())
            .field("note", Schema::optional_string())
            .field("price", logical::decimal_schema(2))
            .field("day", logical::date_builder().build())
            .field("ts", logical::timestamp_builder().optional().build())
            .field("tags", SchemaBuilder::array(Schema::string()).build())
            .field(
                "attrs",
                SchemaBuilder::map(Schema::string(), Schema::int32()).build(),
            )
            .field(
                "by_id",
                SchemaBuilder::map(Schema::int32(), Schema::string()).build(),
            )
            .field(
                "nested",
                SchemaBuilder::struct_()
                    .field("a", Schema::boolean())
                    .optional()
                    .build(),
            )
            .build()
    }

    #[tokio::test]
    async fn round_trip_through_mock_registry() {
        let registry = MockSchemaRegistry::scope("avro-round-trip");
        let conv = AvroConverter::with_registry(registry.clone(), false);
        let schema = schema();
        let mut s = Struct::new(schema.clone());
        s.put("id", 42i64).unwrap();
        s.put("qty", Value::Int16(3)).unwrap();
        s.put("price", Value::Bytes(vec![0x04, 0xD2])).unwrap();
        s.put("day", Value::Int32(19000)).unwrap();
        s.put("ts", Value::Int64(1_700_000_000_000)).unwrap();
        s.put("tags", Value::Array(vec!["x".into()])).unwrap();
        s.put("attrs", Value::string_map([("k", Value::Int32(1))]))
            .unwrap();
        s.put(
            "by_id",
            Value::Map(vec![(Value::Int32(7), Value::String("seven".into()))]),
        )
        .unwrap();
        let headers = Headers::new();
        let bytes = conv
            .from_connect_data("orders", &headers, Some(&schema), &Value::Struct(s.clone()))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(bytes[0], 0);
        assert_eq!(i32::from_be_bytes(bytes[1..5].try_into().unwrap()), 1);
        let (_, registered) = registry.latest("orders-value").await.unwrap();
        assert!(registered.schema.contains("\"connect.type\":\"int16\""));

        let fresh = AvroConverter::with_registry(registry, false);
        let back = fresh
            .to_connect_data("orders", &headers, Some(&bytes))
            .await
            .unwrap();
        let bs = back.value.as_struct().unwrap();
        assert_eq!(bs.get("id").unwrap(), &Value::Int64(42));
        assert_eq!(bs.get("qty").unwrap(), &Value::Int16(3));
        assert_eq!(bs.get("note").unwrap(), &Value::Null);
        assert_eq!(bs.get("price").unwrap(), &Value::Bytes(vec![0x04, 0xD2]));
        assert_eq!(bs.get("day").unwrap(), &Value::Int32(19000));
        assert_eq!(bs.get("ts").unwrap(), &Value::Int64(1_700_000_000_000));
        assert_eq!(
            bs.get("by_id").unwrap(),
            &Value::Map(vec![(Value::Int32(7), Value::String("seven".into()))])
        );
        let rs = back.schema.unwrap();
        assert_eq!(rs.name.as_deref(), Some("com.example.Order"));
        assert_eq!(
            rs.field("price").unwrap().schema.name.as_deref(),
            Some(logical::DECIMAL)
        );
        assert!(rs.field("nested").unwrap().schema.optional);
    }

    #[tokio::test]
    async fn reads_foreign_avro_with_enum_and_general_union() {
        let registry = MockSchemaRegistry::scope("avro-foreign");
        let avro_json = r#"{"type":"record","name":"Ev","namespace":"x","fields":[
            {"name":"kind","type":{"type":"enum","name":"Kind","symbols":["A","B"]}},
            {"name":"u","type":["null","int","string"]}]}"#;
        let id = registry
            .register("ev-value", &RegisteredSchema::avro(avro_json))
            .await
            .unwrap();
        let avro = AvroSchema::parse_str(avro_json).unwrap();
        let datum = apache_avro::writer::datum::GenericDatumWriter::builder(&avro)
            .build()
            .unwrap()
            .write_value_to_vec(apache_avro::types::Value::Record(vec![
                (
                    "kind".into(),
                    apache_avro::types::Value::Enum(1, "B".into()),
                ),
                (
                    "u".into(),
                    apache_avro::types::Value::Union(2, Box::new("hi".into())),
                ),
            ]))
            .unwrap();
        let mut bytes = vec![0u8];
        bytes.extend_from_slice(&id.to_be_bytes());
        bytes.extend_from_slice(&datum);
        let conv = AvroConverter::with_registry(registry, false);
        let sv = conv
            .to_connect_data("ev", &Headers::new(), Some(&bytes))
            .await
            .unwrap();
        let s = sv.value.as_struct().unwrap();
        assert_eq!(s.get("kind").unwrap(), &Value::String("B".into()));
        let u = s.get("u").unwrap().as_struct().unwrap();
        assert_eq!(u.get("string").unwrap(), &Value::String("hi".into()));
        assert_eq!(u.schema().name.as_deref(), Some(data::UNION_NAME));
    }
}
