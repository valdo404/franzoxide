//! The SDK connector and task traits, implemented by calls into the JVM.

use std::collections::BTreeMap;

use async_trait::async_trait;
use franzoxide_config::ConfigMap;
use franzoxide_connect_data::{ConnectRecord, TopicPartition};
use franzoxide_plugin_sdk::*;
use serde_json::{Value as Json, json};

use crate::data;
use crate::jvm::{self, Jvm};

/// A Java instance (connector or task) behind a handle.
struct Instance {
    jvm: Jvm,
    handle: Option<i64>,
}

impl Instance {
    fn new(jvm: Jvm) -> Self {
        Instance { jvm, handle: None }
    }

    fn handle(&self) -> ConnectResult<i64> {
        self.handle
            .ok_or_else(|| ConnectError::new("the Java instance is not started"))
    }

    async fn create(&mut self, op: &str, request: Json) -> ConnectResult<i64> {
        self.release().await;
        let handle = self
            .jvm
            .call_async(op, 0, request)
            .await?
            .result
            .as_i64()
            .ok_or_else(|| ConnectError::new(format!("{op} returned no handle")))?;
        self.handle = Some(handle);
        Ok(handle)
    }

    async fn call(&self, op: &str, request: Json) -> ConnectResult<jvm::Response> {
        self.jvm.call_async(op, self.handle()?, request).await
    }

    async fn release(&mut self) {
        if let Some(h) = self.handle.take() {
            jvm::unregister_context(h);
            self.jvm.release(h).await;
        }
    }
}

/// A Kafka Connect `Connector` of a JAR.
pub struct JvmConnector {
    class: String,
    instance: Instance,
}

impl JvmConnector {
    pub fn new(jvm: Jvm, class: String) -> Self {
        JvmConnector {
            class,
            instance: Instance::new(jvm),
        }
    }
}

#[async_trait]
impl Connector for JvmConnector {
    async fn start(&mut self, context: ConnectorContext, config: ConfigMap) -> ConnectResult<()> {
        let handle = self
            .instance
            .create("connector.new", json!({ "class": self.class }))
            .await?;
        jvm::register_context(handle, context);
        self.instance
            .call(
                "connector.start",
                json!({ "config": data::config_json(&config) }),
            )
            .await?;
        Ok(())
    }

    async fn task_configs(&mut self, max_tasks: u32) -> ConnectResult<Vec<ConfigMap>> {
        let r = self
            .instance
            .call("connector.taskConfigs", json!({ "maxTasks": max_tasks }))
            .await?;
        Ok(r.result
            .as_array()
            .map(|a| a.iter().map(data::config_from_json).collect())
            .unwrap_or_default())
    }

    async fn stop(&mut self) -> ConnectResult<()> {
        let result = self.instance.call("connector.stop", Json::Null).await;
        self.instance.release().await;
        result.map(|_| ())
    }
}

/// A Kafka Connect `SinkTask` of a JAR.
pub struct JvmSinkTask {
    connector_class: String,
    instance: Instance,
    context: SinkTaskContext,
}

impl JvmSinkTask {
    pub fn new(jvm: Jvm, connector_class: String) -> Self {
        JvmSinkTask {
            connector_class,
            instance: Instance::new(jvm),
            context: SinkTaskContext::new(),
        }
    }

    /// Calls the task and forwards what it asked through its context.
    async fn call(&self, op: &str, request: Json) -> ConnectResult<Json> {
        let r = self.instance.call(op, request).await?;
        let actions = data::actions_from_json(r.actions.as_ref());
        for (tp, offset) in actions.seek {
            self.context.offset(tp, offset);
        }
        if !actions.pause.is_empty() {
            self.context.pause(&actions.pause);
        }
        if !actions.resume.is_empty() {
            self.context.resume(&actions.resume);
        }
        if actions.request_commit {
            self.context.request_commit();
        }
        if let Some(ms) = actions.retry_timeout_ms {
            self.context.timeout(ms);
        }
        Ok(r.result)
    }
}

#[async_trait]
impl SinkTask for JvmSinkTask {
    async fn start(&mut self, context: SinkTaskContext, config: ConfigMap) -> ConnectResult<()> {
        self.context = context;
        self.instance
            .create(
                "task.new",
                json!({ "connectorClass": self.connector_class }),
            )
            .await?;
        self.call(
            "sink.start",
            json!({ "config": data::config_json(&config) }),
        )
        .await?;
        Ok(())
    }

    async fn open(&mut self, partitions: &[TopicPartition]) -> ConnectResult<()> {
        self.call(
            "sink.open",
            json!({ "partitions": data::partitions_json(partitions) }),
        )
        .await?;
        Ok(())
    }

    async fn put(&mut self, records: Vec<ConnectRecord>) -> ConnectResult<()> {
        let records = records
            .iter()
            .map(data::sink_record_json)
            .collect::<ConnectResult<Vec<_>>>()?;
        self.call("sink.put", json!({ "records": records })).await?;
        Ok(())
    }

    async fn pre_commit(
        &mut self,
        offsets: BTreeMap<TopicPartition, i64>,
    ) -> ConnectResult<BTreeMap<TopicPartition, i64>> {
        let r = self
            .call(
                "sink.preCommit",
                json!({ "offsets": data::offsets_json(&offsets) }),
            )
            .await?;
        Ok(data::offsets_from_json(&r))
    }

    async fn close(&mut self, partitions: &[TopicPartition]) -> ConnectResult<()> {
        self.call(
            "sink.close",
            json!({ "partitions": data::partitions_json(partitions) }),
        )
        .await?;
        Ok(())
    }

    async fn stop(&mut self) -> ConnectResult<()> {
        let result = self.call("sink.stop", Json::Null).await;
        self.instance.release().await;
        result.map(|_| ())
    }
}

/// A Kafka Connect `SourceTask` of a JAR.
pub struct JvmSourceTask {
    connector_class: String,
    instance: Instance,
    /// Metadata of the records written since the last `commit`.
    written: Vec<Json>,
}

impl JvmSourceTask {
    pub fn new(jvm: Jvm, connector_class: String) -> Self {
        JvmSourceTask {
            connector_class,
            instance: Instance::new(jvm),
            written: Vec::new(),
        }
    }
}

#[async_trait]
impl SourceTask for JvmSourceTask {
    async fn start(&mut self, context: SourceTaskContext, config: ConfigMap) -> ConnectResult<()> {
        self.instance
            .create(
                "task.new",
                json!({ "connectorClass": self.connector_class }),
            )
            .await?;
        let offsets: Vec<Json> = context
            .entries()
            .iter()
            .map(|(p, o)| {
                json!({
                    "partition": data::source_map_json(p),
                    "offset": data::source_map_json(o),
                })
            })
            .collect();
        self.instance
            .call(
                "source.start",
                json!({ "config": data::config_json(&config), "offsets": offsets }),
            )
            .await?;
        Ok(())
    }

    async fn poll(&mut self, max_records: u32) -> ConnectResult<Vec<ConnectRecord>> {
        let r = self.instance.call("source.poll", Json::Null).await?;
        let records = r.result.as_array().cloned().unwrap_or_default();
        if records.len() > max_records as usize {
            tracing::debug!(
                returned = records.len(),
                max_records,
                "the Java source task returned more records than asked"
            );
        }
        records.iter().map(data::source_record_from_json).collect()
    }

    async fn commit_record(&mut self, metadata: &RecordMetadata) -> ConnectResult<()> {
        self.written.push(json!({
            "topic": metadata.topic,
            "partition": metadata.partition,
            "offset": metadata.offset,
            "timestamp": metadata.timestamp,
        }));
        Ok(())
    }

    async fn commit(&mut self) -> ConnectResult<()> {
        let metadata = std::mem::take(&mut self.written);
        self.instance
            .call("source.commit", json!({ "metadata": metadata }))
            .await?;
        Ok(())
    }

    async fn stop(&mut self) -> ConnectResult<()> {
        let result = self.instance.call("source.stop", Json::Null).await;
        self.instance.release().await;
        result.map(|_| ())
    }
}
