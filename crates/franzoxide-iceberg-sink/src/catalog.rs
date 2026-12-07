//! Catalogs: REST, AWS Glue, Google BigLake (REST with Google
//! authentication), and an in-process memory catalog for tests.
//! File IO resolves the storage from the location scheme (`s3://`,
//! `gs://`, `memory://`...), with the `iceberg.catalog.*` settings.

use std::collections::HashMap;
use std::sync::{Arc, LazyLock, Mutex};

use base64::Engine as _;
use franzoxide_plugin_sdk::{ConnectError, ConnectResult};
use iceberg::io::GCS_CREDENTIALS_JSON;
use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
use iceberg::{Catalog, CatalogBuilder};
use iceberg_catalog_glue::GlueCatalogBuilder;
use iceberg_catalog_rest::RestCatalogBuilder;
use iceberg_storage_opendal::OpenDalResolvingStorageFactory;

use crate::config::{CatalogKind, IcebergSinkConfig};
use crate::google::{self, GoogleAuthManager};

/// Endpoint of the BigLake Iceberg REST catalog.
pub const BIGLAKE_URI: &str = "https://biglake.googleapis.com/iceberg/v1/restcatalog";

pub type CatalogRef = Arc<dyn Catalog>;

static MEMORY: LazyLock<Mutex<HashMap<String, CatalogRef>>> = LazyLock::new(Default::default);

pub(crate) fn iceberg_err(e: iceberg::Error) -> ConnectError {
    if e.retryable() {
        ConnectError::retriable(e.to_string())
    } else {
        ConnectError::new(e.to_string())
    }
}

/// Glue settings under their Java names, translated to iceberg-rust's.
fn glue_props(props: &HashMap<String, String>) -> HashMap<String, String> {
    let mut out = props.clone();
    for (java, rust) in [
        ("glue.endpoint", "uri"),
        ("glue.id", "catalog_id"),
        ("client.region", "region_name"),
        ("client.profile", "profile_name"),
    ] {
        if let Some(v) = props.get(java) {
            out.entry(rust.to_owned()).or_insert_with(|| v.clone());
        }
    }
    out
}

/// BigLake defaults: its endpoint, and a `gs://` warehouse (or
/// `bq://projects/<project>` for BigQuery catalog federation).
fn biglake_props(mut props: HashMap<String, String>) -> ConnectResult<HashMap<String, String>> {
    props
        .entry("uri".to_owned())
        .or_insert_with(|| BIGLAKE_URI.to_owned());
    // The GCS file IO uses the same service account (else the default
    // credentials).
    if let Some(path) = props.get(google::KEY_FILE)
        && !props.contains_key(GCS_CREDENTIALS_JSON)
    {
        let key = std::fs::read(path)
            .map_err(|e| ConnectError::new(format!("cannot read {}: {e}", google::KEY_FILE)))?;
        props.insert(
            GCS_CREDENTIALS_JSON.to_owned(),
            base64::engine::general_purpose::STANDARD.encode(key),
        );
    }
    match props.get("warehouse") {
        Some(w) if w.starts_with("gs://") || w.starts_with("bq://") => Ok(props),
        _ => Err(ConnectError::new(
            "iceberg.catalog.warehouse must be gs://<bucket>[/path] or bq://projects/<project> \
             with the biglake catalog",
        )
        .with_class("org.apache.kafka.common.config.ConfigException")),
    }
}

pub async fn load(config: &IcebergSinkConfig) -> ConnectResult<CatalogRef> {
    let props = config.catalog_props.clone();
    let name = config.catalog_name.clone();
    let factory = Arc::new(OpenDalResolvingStorageFactory::new());
    Ok(match config.catalog_kind {
        CatalogKind::Rest => {
            let mut builder = RestCatalogBuilder::default().with_storage_factory(factory);
            if props.get("rest.auth.type").map(String::as_str) == Some(google::AUTH_TYPE) {
                builder = builder.with_auth_manager(GoogleAuthManager);
            }
            Arc::new(builder.load(name, props).await.map_err(iceberg_err)?)
        }
        CatalogKind::BigLake => Arc::new(
            RestCatalogBuilder::default()
                .with_storage_factory(factory)
                .with_auth_manager(GoogleAuthManager)
                .load(name, biglake_props(props)?)
                .await
                .map_err(iceberg_err)?,
        ),
        CatalogKind::Glue => Arc::new(
            GlueCatalogBuilder::default()
                .with_storage_factory(factory)
                .load(name, glue_props(&props))
                .await
                .map_err(iceberg_err)?,
        ),
        CatalogKind::Memory => {
            let key = format!("{name}|{}", props.get("warehouse").map_or("", |s| s));
            if let Some(c) = MEMORY.lock().expect("memory catalogs").get(&key) {
                return Ok(c.clone());
            }
            let mut props = props;
            props
                .entry(MEMORY_CATALOG_WAREHOUSE.to_owned())
                .or_insert_with(|| "memory://warehouse".to_owned());
            let catalog: CatalogRef = Arc::new(
                MemoryCatalogBuilder::default()
                    .with_storage_factory(factory)
                    .load(name, props)
                    .await
                    .map_err(iceberg_err)?,
            );
            MEMORY
                .lock()
                .expect("memory catalogs")
                .entry(key)
                .or_insert(catalog)
                .clone()
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn biglake_defaults() {
        let props = biglake_props(HashMap::from([(
            "warehouse".to_owned(),
            "gs://bucket/wh".to_owned(),
        )]))
        .unwrap();
        assert_eq!(props["uri"], BIGLAKE_URI);
        assert!(
            biglake_props(HashMap::from([(
                "warehouse".to_owned(),
                "s3://b".to_owned()
            )]))
            .is_err()
        );
    }
}
