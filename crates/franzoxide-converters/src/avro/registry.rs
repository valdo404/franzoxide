//! Confluent Schema Registry clients: HTTP and in-memory (`mock://scope`).

use std::collections::HashMap;
use std::sync::{Arc, LazyLock, Mutex};

use async_trait::async_trait;
use serde::Deserialize;
use serde_json::json;

use crate::{ConverterError, Result};

/// Minimal Schema Registry API used by the Avro converter.
#[async_trait]
pub trait SchemaRegistry: Send + Sync {
    /// Registers (or looks up) a schema under a subject and returns its id.
    async fn register(&self, subject: &str, schema: &str) -> Result<i32>;
    /// Looks up the id of an already registered schema.
    async fn lookup(&self, subject: &str, schema: &str) -> Result<i32>;
    /// Fetches a schema by id.
    async fn schema_by_id(&self, id: i32) -> Result<String>;
    /// Latest (id, schema) registered under a subject.
    async fn latest(&self, subject: &str) -> Result<(i32, String)>;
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
struct SchemaResponse {
    schema: String,
}

#[derive(Deserialize)]
struct VersionResponse {
    id: i32,
    schema: String,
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
    async fn register(&self, subject: &str, schema: &str) -> Result<i32> {
        let r: IdResponse = self
            .send(
                reqwest::Method::POST,
                &format!("/subjects/{}/versions", encode_subject(subject)),
                Some(json!({ "schema": schema })),
            )
            .await?;
        Ok(r.id)
    }

    async fn lookup(&self, subject: &str, schema: &str) -> Result<i32> {
        let r: IdResponse = self
            .send(
                reqwest::Method::POST,
                &format!("/subjects/{}", encode_subject(subject)),
                Some(json!({ "schema": schema })),
            )
            .await?;
        Ok(r.id)
    }

    async fn schema_by_id(&self, id: i32) -> Result<String> {
        let r: SchemaResponse = self
            .send(reqwest::Method::GET, &format!("/schemas/ids/{id}"), None)
            .await?;
        Ok(r.schema)
    }

    async fn latest(&self, subject: &str) -> Result<(i32, String)> {
        let r: VersionResponse = self
            .send(
                reqwest::Method::GET,
                &format!("/subjects/{}/versions/latest", encode_subject(subject)),
                None,
            )
            .await?;
        Ok((r.id, r.schema))
    }
}

/// In-memory registry, shared per scope like Confluent's `mock://` URLs.
#[derive(Default)]
pub struct MockSchemaRegistry {
    inner: Mutex<MockState>,
}

#[derive(Default)]
struct MockState {
    by_id: HashMap<i32, String>,
    ids: HashMap<String, i32>,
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
    async fn register(&self, subject: &str, schema: &str) -> Result<i32> {
        let mut st = self.inner.lock().expect("mock registry lock");
        let next = st.by_id.len() as i32 + 1;
        let id = *st.ids.entry(schema.to_owned()).or_insert(next);
        st.by_id.insert(id, schema.to_owned());
        let versions = st.subjects.entry(subject.to_owned()).or_default();
        if !versions.contains(&id) {
            versions.push(id);
        }
        Ok(id)
    }

    async fn lookup(&self, subject: &str, schema: &str) -> Result<i32> {
        let st = self.inner.lock().expect("mock registry lock");
        st.ids
            .get(schema)
            .copied()
            .filter(|id| st.subjects.get(subject).is_some_and(|v| v.contains(id)))
            .ok_or_else(|| {
                ConverterError::Registry(format!("schema not found under subject {subject}"))
            })
    }

    async fn schema_by_id(&self, id: i32) -> Result<String> {
        let st = self.inner.lock().expect("mock registry lock");
        st.by_id
            .get(&id)
            .cloned()
            .ok_or_else(|| ConverterError::Registry(format!("schema {id} not found")))
    }

    async fn latest(&self, subject: &str) -> Result<(i32, String)> {
        let st = self.inner.lock().expect("mock registry lock");
        let id = *st
            .subjects
            .get(subject)
            .and_then(|v| v.last())
            .ok_or_else(|| ConverterError::Registry(format!("subject {subject} not found")))?;
        Ok((id, st.by_id[&id].clone()))
    }
}
