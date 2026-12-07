//! Catalogs: REST, AWS Glue, and an in-process memory catalog for tests.
//! File IO resolves the storage from the location scheme (`s3://`,
//! `gs://`, `memory://`...), with the `iceberg.catalog.*` settings.

use std::collections::HashMap;
use std::sync::{Arc, LazyLock, Mutex};

use franzoxide_plugin_sdk::{ConnectError, ConnectResult};
use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
use iceberg::{Catalog, CatalogBuilder};
use iceberg_catalog_glue::GlueCatalogBuilder;
use iceberg_catalog_rest::RestCatalogBuilder;
use iceberg_storage_opendal::OpenDalResolvingStorageFactory;

use crate::config::{CatalogKind, IcebergSinkConfig};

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

pub async fn load(config: &IcebergSinkConfig) -> ConnectResult<CatalogRef> {
    let props = config.catalog_props.clone();
    let name = config.catalog_name.clone();
    let factory = Arc::new(OpenDalResolvingStorageFactory::new());
    Ok(match config.catalog_kind {
        CatalogKind::Rest => Arc::new(
            RestCatalogBuilder::default()
                .with_storage_factory(factory)
                .load(name, props)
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
