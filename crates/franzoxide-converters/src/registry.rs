//! Confluent Schema Registry: HTTP and in-memory (`mock://scope`) clients,
//! the wire format (magic byte + schema id) and the subject name strategies
//! shared by the Avro, JSON Schema and Protobuf converters.

use std::collections::HashMap;
use std::sync::{Arc, LazyLock, Mutex};

use async_trait::async_trait;
use franzoxide_config::ConfigMap;
use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::{ConverterError, Result};

/// `schemaType` of a registered schema (absent means Avro).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum SchemaType {
    #[default]
    Avro,
    Json,
    Protobuf,
}

/// A reference to another registered schema (`import` in Protobuf, `$ref`
/// in JSON Schema).
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct SchemaReference {
    pub name: String,
    pub subject: String,
    pub version: i32,
}

/// A schema as stored in the registry.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct RegisteredSchema {
    pub schema: String,
    pub schema_type: SchemaType,
    pub references: Vec<SchemaReference>,
}

impl RegisteredSchema {
    pub fn new(schema_type: SchemaType, schema: impl Into<String>) -> Self {
        RegisteredSchema {
            schema: schema.into(),
            schema_type,
            references: Vec::new(),
        }
    }

    pub fn avro(schema: impl Into<String>) -> Self {
        Self::new(SchemaType::Avro, schema)
    }

    fn body(&self) -> serde_json::Value {
        let mut body = json!({ "schema": self.schema });
        if self.schema_type != SchemaType::Avro {
            body["schemaType"] = json!(self.schema_type);
        }
        if !self.references.is_empty() {
            body["references"] = json!(self.references);
        }
        body
    }
}

/// Schema Registry API used by the converters.
#[async_trait]
pub trait SchemaRegistry: Send + Sync {
    /// Registers (or looks up) a schema under a subject and returns its id.
    async fn register(&self, subject: &str, schema: &RegisteredSchema) -> Result<i32>;
    /// Looks up the id of an already registered schema.
    async fn lookup(&self, subject: &str, schema: &RegisteredSchema) -> Result<i32>;
    /// Fetches a schema by id.
    async fn schema_by_id(&self, id: i32) -> Result<RegisteredSchema>;
    /// A version (`-1` for the latest) registered under a subject, with its id.
    async fn version(&self, subject: &str, version: i32) -> Result<(i32, RegisteredSchema)>;

    /// Latest (id, schema) registered under a subject.
    async fn latest(&self, subject: &str) -> Result<(i32, RegisteredSchema)> {
        self.version(subject, -1).await
    }
}

/// Builds a registry client from `schema.registry.url` and auth settings.
pub fn registry_from_config(
    urls: &[String],
    user_info: Option<String>,
) -> Result<Arc<dyn SchemaRegistry>> {
    let first = urls.first().ok_or_else(|| {
        ConverterError::Config("Missing required configuration \"schema.registry.url\"".into())
    })?;
    if let Some(scope) = first.strip_prefix("mock://") {
        return Ok(MockSchemaRegistry::scope(scope));
    }
    Ok(Arc::new(HttpSchemaRegistry::new(urls.to_vec(), user_info)?))
}

/// Subject naming strategy (`key.subject.name.strategy`/`value.subject.name.strategy`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SubjectStrategy {
    TopicName,
    RecordName,
    TopicRecordName,
}

impl SubjectStrategy {
    /// Subject for a topic, a key or value, and the record (schema) name.
    pub fn subject(&self, topic: &str, is_key: bool, record_name: Option<&str>) -> Result<String> {
        let suffix = if is_key { "key" } else { "value" };
        let record_name = || {
            record_name.ok_or_else(|| {
                ConverterError::Config("record name strategies require a named schema".into())
            })
        };
        Ok(match self {
            SubjectStrategy::TopicName => format!("{topic}-{suffix}"),
            SubjectStrategy::RecordName => record_name()?.to_owned(),
            SubjectStrategy::TopicRecordName => format!("{topic}-{}", record_name()?),
        })
    }
}

/// Settings common to the Schema Registry converters
/// (`AbstractKafkaSchemaSerDeConfig`).
pub struct SerdeConfig {
    pub registry: Arc<dyn SchemaRegistry>,
    pub is_key: bool,
    pub auto_register: bool,
    pub use_latest: bool,
    pub strategy: SubjectStrategy,
}

impl SerdeConfig {
    pub fn parse(config: &ConfigMap, is_key: bool) -> Result<Self> {
        let cfg_err = |e: franzoxide_config::ConfigError| ConverterError::Config(e.to_string());
        let urls = config.get_list("schema.registry.url");
        let user_info = match config
            .get_string_or("basic.auth.credentials.source", "URL")
            .to_ascii_uppercase()
            .as_str()
        {
            "USER_INFO" => config
                .get_non_blank("basic.auth.user.info")
                .or_else(|| config.get_non_blank("schema.registry.basic.auth.user.info"))
                .map(str::to_owned),
            _ => None,
        };
        let strategy_key = if is_key {
            "key.subject.name.strategy"
        } else {
            "value.subject.name.strategy"
        };
        let strategy = match config
            .get_string_or(strategy_key, "TopicNameStrategy")
            .rsplit('.')
            .next()
            .unwrap_or_default()
        {
            "TopicNameStrategy" => SubjectStrategy::TopicName,
            "RecordNameStrategy" => SubjectStrategy::RecordName,
            "TopicRecordNameStrategy" => SubjectStrategy::TopicRecordName,
            other => {
                return Err(ConverterError::Config(format!(
                    "unsupported subject name strategy {other}"
                )));
            }
        };
        Ok(SerdeConfig {
            registry: registry_from_config(&urls, user_info)?,
            is_key,
            auto_register: config
                .get_bool("auto.register.schemas", true)
                .map_err(cfg_err)?,
            use_latest: config
                .get_bool("use.latest.version", false)
                .map_err(cfg_err)?,
            strategy,
        })
    }

    /// Defaults with an explicit registry (tests, embedding).
    pub fn with_registry(registry: Arc<dyn SchemaRegistry>, is_key: bool) -> Self {
        SerdeConfig {
            registry,
            is_key,
            auto_register: true,
            use_latest: false,
            strategy: SubjectStrategy::TopicName,
        }
    }

    pub fn subject(&self, topic: &str, record_name: Option<&str>) -> Result<String> {
        self.strategy.subject(topic, self.is_key, record_name)
    }

    /// Id used to write `schema` under `subject`: the latest version with
    /// `use.latest.version`, else the registered (or looked up) schema.
    pub async fn writer_id(
        &self,
        subject: &str,
        schema: &RegisteredSchema,
    ) -> Result<(i32, Option<RegisteredSchema>)> {
        if self.use_latest {
            let (id, latest) = self.registry.latest(subject).await?;
            Ok((id, Some(latest)))
        } else if self.auto_register {
            Ok((self.registry.register(subject, schema).await?, None))
        } else {
            Ok((self.registry.lookup(subject, schema).await?, None))
        }
    }
}

/// Confluent wire format magic byte.
pub const MAGIC: u8 = 0;

/// Prefixes a payload with the magic byte and the schema id.
pub fn frame(id: i32, prefix: &[u8], body: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(5 + prefix.len() + body.len());
    out.push(MAGIC);
    out.extend_from_slice(&id.to_be_bytes());
    out.extend_from_slice(prefix);
    out.extend_from_slice(body);
    out
}

/// Splits a Confluent framed payload into the schema id and the rest.
pub fn unframe<'a>(topic: &str, format: &str, bytes: &'a [u8]) -> Result<(i32, &'a [u8])> {
    if bytes.len() < 5 || bytes[0] != MAGIC {
        return Err(ConverterError::data(format!(
            "Failed to deserialize data for topic {topic} to {format}: Unknown magic byte!"
        )));
    }
    let id = i32::from_be_bytes(bytes[1..5].try_into().expect("4 bytes"));
    Ok((id, &bytes[5..]))
}

/// HTTP client for the Confluent Schema Registry REST API.
pub struct HttpSchemaRegistry {
    urls: Vec<String>,
    user_info: Option<(String, String)>,
    client: reqwest::Client,
}

#[derive(Deserialize)]
struct IdResponse {
    id: i32,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct SchemaResponse {
    #[serde(default)]
    id: i32,
    schema: String,
    #[serde(default)]
    schema_type: SchemaType,
    #[serde(default)]
    references: Vec<SchemaReference>,
}

impl SchemaResponse {
    fn into_schema(self) -> RegisteredSchema {
        RegisteredSchema {
            schema: self.schema,
            schema_type: self.schema_type,
            references: self.references,
        }
    }
}

const CONTENT_TYPE: &str = "application/vnd.schemaregistry.v1+json";

impl HttpSchemaRegistry {
    pub fn new(urls: Vec<String>, user_info: Option<String>) -> Result<Self> {
        let user_info = user_info.map(|ui| match ui.split_once(':') {
            Some((u, p)) => (u.to_owned(), p.to_owned()),
            None => (ui, String::new()),
        });
        let client = reqwest::Client::builder()
            .timeout(std::time::Duration::from_secs(30))
            .build()
            .map_err(|e| ConverterError::Registry(e.to_string()))?;
        Ok(HttpSchemaRegistry {
            urls: urls
                .into_iter()
                .map(|u| u.trim_end_matches('/').to_owned())
                .collect(),
            user_info,
            client,
        })
    }

    async fn send<T: for<'de> Deserialize<'de>>(
        &self,
        method: reqwest::Method,
        path: &str,
        body: Option<serde_json::Value>,
    ) -> Result<T> {
        let mut last_err = None;
        for base in &self.urls {
            let mut req = self
                .client
                .request(method.clone(), format!("{base}{path}"))
                .header(reqwest::header::ACCEPT, CONTENT_TYPE);
            if let Some((u, p)) = &self.user_info {
                req = req.basic_auth(u, Some(p));
            }
            if let Some(b) = &body {
                req = req
                    .header(reqwest::header::CONTENT_TYPE, CONTENT_TYPE)
                    .body(b.to_string());
            }
            match req.send().await {
                Ok(resp) => {
                    let status = resp.status();
                    let text = resp
                        .text()
                        .await
                        .map_err(|e| ConverterError::Registry(e.to_string()))?;
                    if !status.is_success() {
                        return Err(ConverterError::Registry(format!(
                            "{method} {path} failed with HTTP {status}: {text}"
                        )));
                    }
                    return serde_json::from_str(&text)
                        .map_err(|e| ConverterError::Registry(format!("invalid response: {e}")));
                }
                Err(e) => last_err = Some(e),
            }
        }
        Err(ConverterError::Registry(format!(
            "schema registry unreachable: {}",
            last_err.map(|e| e.to_string()).unwrap_or_default()
        )))
    }
}

fn encode_subject(subject: &str) -> String {
    subject
        .bytes()
        .map(|b| match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                (b as char).to_string()
            }
            _ => format!("%{b:02X}"),
        })
        .collect()
}

#[async_trait]
impl SchemaRegistry for HttpSchemaRegistry {
    async fn register(&self, subject: &str, schema: &RegisteredSchema) -> Result<i32> {
        let r: IdResponse = self
            .send(
                reqwest::Method::POST,
                &format!("/subjects/{}/versions", encode_subject(subject)),
                Some(schema.body()),
            )
            .await?;
        Ok(r.id)
    }

    async fn lookup(&self, subject: &str, schema: &RegisteredSchema) -> Result<i32> {
        let r: IdResponse = self
            .send(
                reqwest::Method::POST,
                &format!("/subjects/{}", encode_subject(subject)),
                Some(schema.body()),
            )
            .await?;
        Ok(r.id)
    }

    async fn schema_by_id(&self, id: i32) -> Result<RegisteredSchema> {
        let r: SchemaResponse = self
            .send(reqwest::Method::GET, &format!("/schemas/ids/{id}"), None)
            .await?;
        Ok(r.into_schema())
    }

    async fn version(&self, subject: &str, version: i32) -> Result<(i32, RegisteredSchema)> {
        let v = if version < 0 {
            "latest".to_owned()
        } else {
            version.to_string()
        };
        let r: SchemaResponse = self
            .send(
                reqwest::Method::GET,
                &format!("/subjects/{}/versions/{v}", encode_subject(subject)),
                None,
            )
            .await?;
        Ok((r.id, r.into_schema()))
    }
}

/// In-memory registry, shared per scope like Confluent's `mock://` URLs.
#[derive(Default)]
pub struct MockSchemaRegistry {
    inner: Mutex<MockState>,
}

#[derive(Default)]
struct MockState {
    by_id: HashMap<i32, RegisteredSchema>,
    ids: HashMap<RegisteredSchema, i32>,
    subjects: HashMap<String, Vec<i32>>,
}

static SCOPES: LazyLock<Mutex<HashMap<String, Arc<MockSchemaRegistry>>>> =
    LazyLock::new(Default::default);

impl MockSchemaRegistry {
    /// The shared registry for a scope.
    pub fn scope(scope: &str) -> Arc<MockSchemaRegistry> {
        SCOPES
            .lock()
            .expect("mock registry lock")
            .entry(scope.to_owned())
            .or_default()
            .clone()
    }
}

#[async_trait]
impl SchemaRegistry for MockSchemaRegistry {
    async fn register(&self, subject: &str, schema: &RegisteredSchema) -> Result<i32> {
        let mut st = self.inner.lock().expect("mock registry lock");
        let next = st.by_id.len() as i32 + 1;
        let id = *st.ids.entry(schema.clone()).or_insert(next);
        st.by_id.insert(id, schema.clone());
        let versions = st.subjects.entry(subject.to_owned()).or_default();
        if !versions.contains(&id) {
            versions.push(id);
        }
        Ok(id)
    }

    async fn lookup(&self, subject: &str, schema: &RegisteredSchema) -> Result<i32> {
        let st = self.inner.lock().expect("mock registry lock");
        st.ids
            .get(schema)
            .copied()
            .filter(|id| st.subjects.get(subject).is_some_and(|v| v.contains(id)))
            .ok_or_else(|| {
                ConverterError::Registry(format!("schema not found under subject {subject}"))
            })
    }

    async fn schema_by_id(&self, id: i32) -> Result<RegisteredSchema> {
        let st = self.inner.lock().expect("mock registry lock");
        st.by_id
            .get(&id)
            .cloned()
            .ok_or_else(|| ConverterError::Registry(format!("schema {id} not found")))
    }

    async fn version(&self, subject: &str, version: i32) -> Result<(i32, RegisteredSchema)> {
        let st = self.inner.lock().expect("mock registry lock");
        let versions = st
            .subjects
            .get(subject)
            .ok_or_else(|| ConverterError::Registry(format!("subject {subject} not found")))?;
        let id = if version < 0 {
            versions.last()
        } else {
            versions.get((version - 1) as usize)
        }
        .copied()
        .ok_or_else(|| {
            ConverterError::Registry(format!("version {version} of {subject} not found"))
        })?;
        Ok((id, st.by_id[&id].clone()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn request_bodies() {
        assert_eq!(
            RegisteredSchema::avro("\"int\"").body(),
            json!({ "schema": "\"int\"" })
        );
        let mut s = RegisteredSchema::new(SchemaType::Protobuf, "syntax = \"proto3\";");
        s.references.push(SchemaReference {
            name: "other.proto".into(),
            subject: "other".into(),
            version: 1,
        });
        assert_eq!(
            s.body(),
            json!({
                "schema": "syntax = \"proto3\";",
                "schemaType": "PROTOBUF",
                "references": [{ "name": "other.proto", "subject": "other", "version": 1 }],
            })
        );
    }

    #[test]
    fn framing() {
        let framed = frame(7, &[0], b"x");
        assert_eq!(framed, [0, 0, 0, 0, 7, 0, b'x']);
        assert_eq!(unframe("t", "Avro", &framed).unwrap(), (7, &[0, b'x'][..]));
        assert!(unframe("t", "Avro", &[1, 0, 0, 0, 1]).is_err());
    }

    #[test]
    fn subjects() {
        assert_eq!(
            SubjectStrategy::TopicName.subject("t", true, None).unwrap(),
            "t-key"
        );
        assert_eq!(
            SubjectStrategy::TopicRecordName
                .subject("t", false, Some("a.B"))
                .unwrap(),
            "t-a.B"
        );
        assert!(
            SubjectStrategy::RecordName
                .subject("t", false, None)
                .is_err()
        );
    }
}
