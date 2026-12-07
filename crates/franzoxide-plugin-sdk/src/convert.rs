//! Conversions between SDK types and `franzoxide.plugin.v1` messages.

use std::collections::BTreeMap;

use franzoxide_config::ConfigMap;
use franzoxide_connect_data::TopicPartition;
use franzoxide_proto::plugin::v1 as pb;

use crate::api::*;

pub fn config_to_proto(c: &ConfigMap) -> std::collections::HashMap<String, String> {
    c.iter().map(|(k, v)| (k.clone(), v.clone())).collect()
}

pub fn config_from_proto(m: &std::collections::HashMap<String, String>) -> ConfigMap {
    m.iter().map(|(k, v)| (k.clone(), v.clone())).collect()
}

pub fn error_to_proto(e: &ConnectError) -> pb::TaskError {
    pb::TaskError {
        message: e.message.clone(),
        error_class: e.error_class.clone(),
        stack_trace: e.stack_trace.clone(),
        retriable: e.retriable,
    }
}

pub fn error_from_proto(e: &pb::TaskError) -> ConnectError {
    ConnectError {
        message: e.message.clone(),
        error_class: e.error_class.clone(),
        stack_trace: e.stack_trace.clone(),
        retriable: e.retriable,
        retry_after_ms: None,
    }
}

pub fn connector_type_to_proto(t: ConnectorType) -> pb::ConnectorType {
    match t {
        ConnectorType::Source => pb::ConnectorType::Source,
        ConnectorType::Sink => pb::ConnectorType::Sink,
    }
}

pub fn config_key_to_proto(k: &ConfigKey) -> pb::ConfigKey {
    pb::ConfigKey {
        name: k.name.clone(),
        r#type: k.config_type.as_str().into(),
        default_value: k.default_value.clone(),
        required: k.required,
        importance: k.importance.clone(),
        documentation: k.documentation.clone(),
        group: k.group.clone(),
        order_in_group: k.order_in_group,
        width: k.width.clone(),
        display_name: k.display_name.clone(),
        dependents: k.dependents.clone(),
    }
}

pub fn config_key_from_proto(k: &pb::ConfigKey) -> ConfigKey {
    ConfigKey {
        name: k.name.clone(),
        config_type: ConfigType::parse(&k.r#type),
        default_value: k.default_value.clone(),
        required: k.required,
        importance: k.importance.clone(),
        documentation: k.documentation.clone(),
        group: k.group.clone(),
        order_in_group: k.order_in_group,
        width: k.width.clone(),
        display_name: k.display_name.clone(),
        dependents: k.dependents.clone(),
    }
}

pub fn descriptor_to_proto(d: &ConnectorDescriptor) -> pb::ConnectorDescriptor {
    pb::ConnectorDescriptor {
        class_name: d.class_name.clone(),
        aliases: d.aliases.clone(),
        r#type: connector_type_to_proto(d.connector_type) as i32,
        version: d.version.clone(),
        config_keys: d.config_keys.iter().map(config_key_to_proto).collect(),
    }
}

pub fn descriptor_from_proto(d: &pb::ConnectorDescriptor) -> Option<ConnectorDescriptor> {
    let connector_type = match pb::ConnectorType::try_from(d.r#type).ok()? {
        pb::ConnectorType::Source => ConnectorType::Source,
        pb::ConnectorType::Sink => ConnectorType::Sink,
        pb::ConnectorType::Unspecified => return None,
    };
    Some(ConnectorDescriptor {
        class_name: d.class_name.clone(),
        aliases: d.aliases.clone(),
        connector_type,
        version: d.version.clone(),
        config_keys: d.config_keys.iter().map(config_key_from_proto).collect(),
    })
}

pub fn config_value_to_proto(v: &ConfigValue) -> pb::ConfigValue {
    pb::ConfigValue {
        name: v.name.clone(),
        value: v.value.clone(),
        recommended_values: v.recommended_values.clone(),
        errors: v.errors.clone(),
        visible: v.visible,
    }
}

pub fn config_value_from_proto(v: &pb::ConfigValue) -> ConfigValue {
    ConfigValue {
        name: v.name.clone(),
        value: v.value.clone(),
        recommended_values: v.recommended_values.clone(),
        errors: v.errors.clone(),
        visible: v.visible,
    }
}

pub fn tp_to_proto(tp: &TopicPartition) -> pb::TopicPartition {
    pb::TopicPartition {
        topic: tp.topic.clone(),
        partition: tp.partition,
    }
}

pub fn tp_from_proto(tp: &pb::TopicPartition) -> TopicPartition {
    TopicPartition::new(tp.topic.clone(), tp.partition)
}

pub fn offsets_to_proto(o: &BTreeMap<TopicPartition, i64>) -> Vec<pb::TopicPartitionOffset> {
    o.iter()
        .map(|(tp, off)| pb::TopicPartitionOffset {
            topic: tp.topic.clone(),
            partition: tp.partition,
            offset: *off,
        })
        .collect()
}

pub fn offsets_from_proto(o: &[pb::TopicPartitionOffset]) -> BTreeMap<TopicPartition, i64> {
    o.iter()
        .map(|t| (TopicPartition::new(t.topic.clone(), t.partition), t.offset))
        .collect()
}

pub fn actions_to_proto(a: &SinkContextActions) -> pb::SinkContextActions {
    pb::SinkContextActions {
        seek: offsets_to_proto(&a.seek),
        pause: a.pause.iter().map(tp_to_proto).collect(),
        resume: a.resume.iter().map(tp_to_proto).collect(),
        request_commit: a.request_commit,
        retry_timeout_ms: a.retry_timeout_ms,
    }
}

pub fn actions_from_proto(a: Option<&pb::SinkContextActions>) -> SinkContextActions {
    let Some(a) = a else {
        return SinkContextActions::default();
    };
    SinkContextActions {
        seek: offsets_from_proto(&a.seek),
        pause: a.pause.iter().map(tp_from_proto).collect(),
        resume: a.resume.iter().map(tp_from_proto).collect(),
        request_commit: a.request_commit,
        retry_timeout_ms: a.retry_timeout_ms,
    }
}

pub fn metadata_to_proto(m: &RecordMetadata) -> pb::RecordMetadata {
    pb::RecordMetadata {
        topic: m.topic.clone(),
        partition: m.partition,
        offset: m.offset,
        timestamp: m.timestamp,
    }
}

pub fn metadata_from_proto(m: &pb::RecordMetadata) -> RecordMetadata {
    RecordMetadata {
        topic: m.topic.clone(),
        partition: m.partition,
        offset: m.offset,
        timestamp: m.timestamp,
    }
}

/// Request/response correlation for stream messages.
pub trait Tagged {
    fn request_id(&self) -> u64;
    fn set_request_id(&mut self, id: u64);
}

macro_rules! tagged {
    ($($t:ty),*) => {$(
        impl Tagged for $t {
            fn request_id(&self) -> u64 { self.request_id }
            fn set_request_id(&mut self, id: u64) { self.request_id = id; }
        }
    )*};
}
tagged!(
    pb::ConnectorRequest,
    pb::ConnectorResponse,
    pb::SinkTaskRequest,
    pb::SinkTaskResponse,
    pb::SourceTaskRequest,
    pb::SourceTaskResponse
);
