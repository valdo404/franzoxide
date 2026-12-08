//! The GCS and Azure Blob sinks against their emulators:
//! `GCS_EMULATOR_URL=http://localhost:4443` (fake-gcs-server, bucket
//! `franzoxide`) and `AZURITE_URL=http://localhost:10000/devstoreaccount1`
//! (Azurite, container `franzoxide`); each is skipped when unset.

use std::collections::BTreeMap;

use franzoxide_config::ConfigMap;
use franzoxide_connect_data::{ConnectRecord, Schema, TopicPartition, Value};
use franzoxide_plugin_sdk::{SinkTask, SinkTaskContext};
use franzoxide_storage_sink::StorageSinkTask;
use franzoxide_storage_sink::config::Backend;
use futures::TryStreamExt as _;
use object_store::azure::MicrosoftAzureBuilder;
use object_store::gcp::GoogleCloudStorageBuilder;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt as _};

const AZURITE_KEY: &str =
    "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==";

fn prefix(label: &str) -> String {
    format!(
        "{label}{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    )
}

async fn write(backend: Backend, mut config: ConfigMap, topics_dir: &str) {
    config.insert("topics.dir", topics_dir);
    config.insert("flush.size", "2");
    let mut task = StorageSinkTask::new(backend);
    task.start(SinkTaskContext::new(), config).await.unwrap();
    let tp = TopicPartition::new("orders", 0);
    task.open(std::slice::from_ref(&tp)).await.unwrap();
    let records = ["alpha", "beta", "gamma"]
        .iter()
        .enumerate()
        .map(|(i, v)| {
            let mut r = ConnectRecord::new("orders", Value::String((*v).into()));
            r.value_schema = Some(Schema::string());
            r.kafka_partition = Some(0);
            r.kafka_offset = i as i64;
            r
        })
        .collect();
    task.put(records).await.unwrap();
    let committed = task.pre_commit(BTreeMap::new()).await.unwrap();
    assert_eq!(committed, BTreeMap::from([(tp, 2)]));
    task.stop().await.unwrap();
}

async fn objects(store: &dyn ObjectStore, dir: &str) -> Vec<(String, String)> {
    let metas: Vec<_> = store
        .list(Some(&Path::from(dir)))
        .try_collect()
        .await
        .unwrap();
    let mut out = Vec::new();
    for m in metas {
        let bytes = store.get(&m.location).await.unwrap().bytes().await.unwrap();
        out.push((
            m.location.to_string(),
            String::from_utf8(bytes.to_vec()).unwrap(),
        ));
    }
    out
}

fn expected(dir: &str) -> Vec<(String, String)> {
    vec![(
        format!("{dir}/orders/partition=0/orders+0+0000000000.json"),
        "\"alpha\"\n\"beta\"\n".to_owned(),
    )]
}

#[tokio::test]
async fn gcs_emulator() {
    let Ok(url) = std::env::var("GCS_EMULATOR_URL") else {
        eprintln!("skipped: set GCS_EMULATOR_URL to a fake-gcs-server");
        return;
    };
    let dir = prefix("gcs");
    let config: ConfigMap = [
        ("gcs.bucket.name", "franzoxide"),
        ("store.url", url.as_str()),
        (
            "format.class",
            "io.confluent.connect.gcs.format.json.JsonFormat",
        ),
    ]
    .into_iter()
    .collect();
    write(Backend::Gcs, config, &dir).await;
    let store = GoogleCloudStorageBuilder::new()
        .with_bucket_name("franzoxide")
        .with_base_url(&url)
        .with_credentials(std::sync::Arc::new(
            object_store::StaticCredentialProvider::new(object_store::gcp::GcpCredential {
                bearer: String::new(),
            }),
        ))
        .build()
        .unwrap();
    assert_eq!(objects(&store, &dir).await, expected(&dir));
}

#[tokio::test]
async fn azurite() {
    let Ok(url) = std::env::var("AZURITE_URL") else {
        eprintln!("skipped: set AZURITE_URL to an Azurite blob endpoint");
        return;
    };
    let dir = prefix("azure");
    let config: ConfigMap = [
        ("azblob.account.name", "devstoreaccount1"),
        ("azblob.account.key", AZURITE_KEY),
        ("azblob.container.name", "franzoxide"),
        ("store.url", url.as_str()),
        (
            "format.class",
            "io.confluent.connect.azure.blob.format.json.JsonFormat",
        ),
    ]
    .into_iter()
    .collect();
    write(Backend::Azure, config, &dir).await;
    let store = MicrosoftAzureBuilder::new()
        .with_account("devstoreaccount1")
        .with_access_key(AZURITE_KEY)
        .with_container_name("franzoxide")
        .with_endpoint(url.clone())
        .with_allow_http(true)
        .build()
        .unwrap();
    assert_eq!(objects(&store, &dir).await, expected(&dir));
}
