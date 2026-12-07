//! Object storage: S3 (or any S3 compatible store) through `object_store`,
//! or a process-wide in-memory store per bucket for tests.

use std::collections::HashMap;
use std::sync::{Arc, LazyLock, Mutex};

use franzoxide_plugin_sdk::{ConnectError, ConnectResult};
use object_store::aws::AmazonS3Builder;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt as _, PutPayload};

use crate::config::S3SinkConfig;

static MEMORY: LazyLock<Mutex<HashMap<String, Arc<InMemory>>>> = LazyLock::new(Default::default);

/// The in-memory store of a bucket (`franzoxide.s3.store=memory`).
pub fn memory_bucket(bucket: &str) -> Arc<InMemory> {
    MEMORY
        .lock()
        .expect("memory store lock")
        .entry(bucket.to_owned())
        .or_default()
        .clone()
}

pub fn open(config: &S3SinkConfig) -> ConnectResult<Arc<dyn ObjectStore>> {
    if config.memory_store {
        return Ok(memory_bucket(&config.bucket));
    }
    // AWS_* environment variables and the default credential chain first,
    // then the connector's settings.
    let mut b = AmazonS3Builder::from_env()
        .with_bucket_name(&config.bucket)
        .with_region(&config.region);
    if let Some(url) = &config.store_url {
        b = b
            .with_endpoint(url)
            .with_allow_http(url.starts_with("http://"));
    }
    // Custom endpoints (MinIO, SeaweedFS...) need path style unless told otherwise.
    let path_style = if config.raw.contains(crate::config::PATH_STYLE) {
        config.path_style
    } else {
        config.store_url.is_some()
    };
    b = b.with_virtual_hosted_style_request(!path_style);
    if let (Some(k), Some(s)) = (&config.access_key, &config.secret_key) {
        b = b.with_access_key_id(k).with_secret_access_key(s);
    }
    let store = b
        .build()
        .map_err(|e| ConnectError::new(format!("cannot configure S3 client: {e}")))?;
    Ok(Arc::new(store))
}

pub async fn put(store: &dyn ObjectStore, key: &str, bytes: Vec<u8>) -> ConnectResult<()> {
    store
        .put(&Path::from(key), PutPayload::from(bytes))
        .await
        .map(|_| ())
        .map_err(|e| ConnectError::retriable(format!("failed to write s3://{key}: {e}")))
}
