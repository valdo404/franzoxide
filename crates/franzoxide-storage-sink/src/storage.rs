//! Object storage through `object_store`: S3 (or any S3 compatible store),
//! Google Cloud Storage and Azure Blob Storage, or a process-wide in-memory
//! store per bucket for tests.

use std::collections::HashMap;
use std::sync::{Arc, LazyLock, Mutex};

use franzoxide_plugin_sdk::{ConnectError, ConnectResult};
use object_store::StaticCredentialProvider;
use object_store::aws::AmazonS3Builder;
use object_store::azure::MicrosoftAzureBuilder;
use object_store::gcp::{GcpCredential, GoogleCloudStorageBuilder};
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt as _, PutPayload};

use crate::config::{Backend, StorageSinkConfig};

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

fn build_err(backend: Backend, e: object_store::Error) -> ConnectError {
    ConnectError::new(format!(
        "cannot configure the {} client: {e}",
        backend.prefix()
    ))
}

pub fn open(config: &StorageSinkConfig) -> ConnectResult<Arc<dyn ObjectStore>> {
    if config.memory_store {
        return Ok(memory_bucket(&config.bucket));
    }
    match config.backend {
        Backend::S3 => open_s3(config),
        Backend::Gcs => open_gcs(config),
        Backend::Azure => open_azure(config),
    }
}

/// GOOGLE_* variables and application default credentials, unless a key is
/// given. With `store.url` and no key (an emulator), requests carry no token.
fn open_gcs(config: &StorageSinkConfig) -> ConnectResult<Arc<dyn ObjectStore>> {
    let mut b = GoogleCloudStorageBuilder::from_env().with_bucket_name(&config.bucket);
    if let Some(path) = &config.gcs_credentials_path {
        b = b.with_service_account_path(path);
    }
    if let Some(json) = &config.gcs_credentials_json {
        b = b.with_service_account_key(json);
    }
    if let Some(url) = &config.store_url {
        b = b.with_base_url(url);
        if config.gcs_credentials_path.is_none() && config.gcs_credentials_json.is_none() {
            // Like `disable_oauth` in a service account file: no token.
            b = b.with_credentials(Arc::new(StaticCredentialProvider::new(GcpCredential {
                bearer: String::new(),
            })));
        }
    }
    let store = b.build().map_err(|e| build_err(Backend::Gcs, e))?;
    Ok(Arc::new(store))
}

/// AZURE_* variables and the Azure credential chain, unless an account key
/// or a SAS token is given.
fn open_azure(config: &StorageSinkConfig) -> ConnectResult<Arc<dyn ObjectStore>> {
    let mut b = MicrosoftAzureBuilder::from_env().with_container_name(&config.bucket);
    if let Some(account) = &config.azure_account {
        b = b.with_account(account);
    }
    if let Some(key) = &config.azure_key {
        b = b.with_access_key(key);
    }
    if let Some(sas) = &config.azure_sas {
        let pairs = url::form_urlencoded::parse(sas.trim_start_matches('?').as_bytes())
            .into_owned()
            .collect::<Vec<_>>();
        b = b.with_sas_authorization(pairs);
    }
    if let Some(url) = &config.store_url {
        b = b
            .with_endpoint(url.clone())
            .with_allow_http(url.starts_with("http://"));
    }
    let store = b.build().map_err(|e| build_err(Backend::Azure, e))?;
    Ok(Arc::new(store))
}

fn open_s3(config: &StorageSinkConfig) -> ConnectResult<Arc<dyn ObjectStore>> {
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
    let store = b.build().map_err(|e| build_err(Backend::S3, e))?;
    Ok(Arc::new(store))
}

pub async fn put(
    store: &dyn ObjectStore,
    config: &StorageSinkConfig,
    key: &str,
    bytes: Vec<u8>,
) -> ConnectResult<()> {
    store
        .put(&Path::from(key), PutPayload::from(bytes))
        .await
        .map(|_| ())
        .map_err(|e| {
            ConnectError::retriable(format!(
                "failed to write {}://{}/{key}: {e}",
                config.backend.scheme(),
                config.bucket
            ))
        })
}
