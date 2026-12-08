//! `offset.storage.topic`: source offsets, keyed by
//! `["<connector>", {<source partition>}]`, value `{<source offset>}`
//! (tombstone = offset reset), both as schemaless JSON.

use std::collections::BTreeMap;
use std::sync::Arc;

use franzoxide_connect_data::Value;
use franzoxide_connect_data::json::{json_to_value, value_to_json};
use serde_json::Value as Json;

use super::StoreResult;
use franzoxide_backbone::{LogPosition, TopicLog};

/// Reads and writes source offsets.
pub struct OffsetStore {
    log: Arc<dyn TopicLog>,
    position: LogPosition,
    /// connector → canonical partition JSON → (partition, offset)
    offsets: BTreeMap<String, BTreeMap<String, (Value, Value)>>,
}

/// Serialized key, byte-identical to the Java worker's for the same input.
pub fn offset_key(connector: &str, partition: &Value) -> Vec<u8> {
    serde_json::to_vec(&Json::Array(vec![
        Json::String(connector.to_string()),
        value_to_json(partition),
    ]))
    .expect("serializable")
}

fn canonical(partition: &Value) -> String {
    value_to_json(partition).to_string()
}

/// Serialized offset value; `None` (tombstone) for `Value::Null`.
pub fn offset_value(offset: &Value) -> Option<Vec<u8>> {
    match offset {
        Value::Null => None,
        o => Some(serde_json::to_vec(&value_to_json(o)).expect("serializable")),
    }
}

impl OffsetStore {
    pub fn new(log: Arc<dyn TopicLog>) -> Self {
        OffsetStore {
            log,
            position: LogPosition::new(),
            offsets: BTreeMap::new(),
        }
    }

    pub async fn refresh(&mut self) -> StoreResult<()> {
        for r in self.log.read_to_end(&mut self.position).await? {
            let Some(key) = r.key.as_deref() else {
                continue;
            };
            let parsed: Result<Json, _> = serde_json::from_slice(key);
            let Ok(Json::Array(parts)) = parsed else {
                tracing::warn!(key = %r.key_str(), "ignoring malformed offset key");
                continue;
            };
            let (Some(Json::String(connector)), Some(partition)) = (parts.first(), parts.get(1))
            else {
                tracing::warn!(key = %r.key_str(), "ignoring malformed offset key");
                continue;
            };
            let partition = json_to_value(partition);
            let entry = self.offsets.entry(connector.clone()).or_default();
            match r.value.as_deref().map(serde_json::from_slice::<Json>) {
                None => {
                    entry.remove(&canonical(&partition));
                }
                Some(Ok(offset)) => {
                    entry.insert(canonical(&partition), (partition, json_to_value(&offset)));
                }
                Some(Err(e)) => {
                    tracing::warn!(key = %r.key_str(), "ignoring malformed offset value: {e}");
                }
            }
        }
        Ok(())
    }

    /// Committed offsets of a connector.
    pub fn offsets(&self, connector: &str) -> Vec<(Value, Value)> {
        self.offsets
            .get(connector)
            .map(|m| m.values().cloned().collect())
            .unwrap_or_default()
    }

    pub fn offset(&self, connector: &str, partition: &Value) -> Option<&Value> {
        self.offsets
            .get(connector)?
            .get(&canonical(partition))
            .map(|(_, o)| o)
    }

    /// Writes offsets; a `Value::Null` offset writes a tombstone.
    pub async fn write(&self, connector: &str, offsets: &[(Value, Value)]) -> StoreResult<()> {
        for (partition, offset) in offsets {
            self.log
                .send(offset_key(connector, partition), offset_value(offset))
                .await?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::MemoryLog;

    #[tokio::test]
    async fn java_offsets_round_trip() {
        let log = MemoryLog::new("connect-offsets", 25);
        // As written by the Java FileStreamSourceTask.
        log.send(
            br#"["file-source",{"filename":"/tmp/in.txt"}]"#.to_vec(),
            Some(br#"{"position":42}"#.to_vec()),
        )
        .await
        .unwrap();
        let mut store = OffsetStore::new(Arc::new(log.clone()));
        store.refresh().await.unwrap();
        let partition = Value::string_map([("filename", Value::String("/tmp/in.txt".into()))]);
        assert_eq!(
            store
                .offset("file-source", &partition)
                .and_then(|o| o.map_get("position"))
                .and_then(Value::as_i64),
            Some(42)
        );

        let next = Value::string_map([("position", Value::Int64(64))]);
        store
            .write("file-source", &[(partition.clone(), next.clone())])
            .await
            .unwrap();
        assert_eq!(
            log.records().last().unwrap().key.as_deref().unwrap(),
            br#"["file-source",{"filename":"/tmp/in.txt"}]"#
        );
        store.refresh().await.unwrap();
        assert_eq!(
            store.offsets("file-source"),
            vec![(partition.clone(), next)]
        );

        store
            .write("file-source", &[(partition.clone(), Value::Null)])
            .await
            .unwrap();
        store.refresh().await.unwrap();
        assert!(store.offsets("file-source").is_empty());
    }
}
