//! Records as the bridge exchanges them: keys, values and headers in the
//! `JsonConverter` envelope (`{"schema": ..., "payload": ...}`), source
//! partitions and offsets as plain JSON.

use std::collections::BTreeMap;

use franzoxide_config::ConfigMap;
use franzoxide_connect_data::json::{json_to_value, value_to_json};
use franzoxide_connect_data::{
    ConnectRecord, Headers, SchemaRef, TimestampType, TopicPartition, Value,
};
use franzoxide_converters::JsonConverter;
use franzoxide_plugin_sdk::{ConnectError, ConnectResult, SinkContextActions};
use serde_json::{Value as Json, json};

fn envelope() -> JsonConverter {
    JsonConverter::with_schemas(true)
}

fn data_error(e: impl std::fmt::Display) -> ConnectError {
    ConnectError::new(e.to_string()).with_class("org.apache.kafka.connect.errors.DataException")
}

/// A key, value or header in the envelope; JSON `null` for a null without schema.
fn to_envelope(schema: Option<&SchemaRef>, value: &Value) -> ConnectResult<Json> {
    if schema.is_none() && value.is_null() {
        return Ok(Json::Null);
    }
    envelope().to_json(schema, value).map_err(data_error)
}

fn from_envelope(json: Option<&Json>) -> ConnectResult<(Option<SchemaRef>, Value)> {
    match json {
        None | Some(Json::Null) => Ok((None, Value::Null)),
        Some(env) => {
            let sv = envelope().from_json(env).map_err(data_error)?;
            Ok((sv.schema, sv.value))
        }
    }
}

pub fn config_json(config: &ConfigMap) -> Json {
    Json::Object(
        config
            .iter()
            .map(|(k, v)| (k.clone(), Json::String(v.clone())))
            .collect(),
    )
}

pub fn config_from_json(json: &Json) -> ConfigMap {
    let mut config = ConfigMap::new();
    if let Some(o) = json.as_object() {
        for (k, v) in o {
            match v {
                Json::Null => {}
                Json::String(s) => config.insert(k.clone(), s.clone()),
                other => config.insert(k.clone(), other.to_string()),
            }
        }
    }
    config
}

pub fn partitions_json(partitions: &[TopicPartition]) -> Json {
    Json::Array(
        partitions
            .iter()
            .map(|tp| json!({ "topic": tp.topic, "partition": tp.partition }))
            .collect(),
    )
}

fn partition_from_json(j: &Json) -> Option<TopicPartition> {
    Some(TopicPartition::new(
        j.get("topic")?.as_str()?,
        j.get("partition")?.as_i64()? as i32,
    ))
}

fn partitions_from_json(j: Option<&Json>) -> Vec<TopicPartition> {
    j.and_then(Json::as_array)
        .map(|a| a.iter().filter_map(partition_from_json).collect())
        .unwrap_or_default()
}

pub fn offsets_json(offsets: &BTreeMap<TopicPartition, i64>) -> Json {
    Json::Array(
        offsets
            .iter()
            .map(|(tp, o)| json!({ "topic": tp.topic, "partition": tp.partition, "offset": o }))
            .collect(),
    )
}

pub fn offsets_from_json(json: &Json) -> BTreeMap<TopicPartition, i64> {
    json.as_array()
        .map(|a| {
            a.iter()
                .filter_map(|o| Some((partition_from_json(o)?, o.get("offset")?.as_i64()?)))
                .collect()
        })
        .unwrap_or_default()
}

/// Sink task context actions returned with a bridge answer.
pub fn actions_from_json(json: Option<&Json>) -> SinkContextActions {
    let Some(a) = json else {
        return SinkContextActions::default();
    };
    SinkContextActions {
        seek: offsets_from_json(a.get("seek").unwrap_or(&Json::Null)),
        pause: partitions_from_json(a.get("pause")),
        resume: partitions_from_json(a.get("resume")),
        request_commit: a
            .get("requestCommit")
            .and_then(Json::as_bool)
            .unwrap_or(false),
        retry_timeout_ms: a.get("timeoutMs").and_then(Json::as_i64),
    }
}

fn headers_json(headers: &Headers) -> ConnectResult<Json> {
    headers
        .iter()
        .map(|h| {
            Ok(json!({
                "key": h.key,
                "value": to_envelope(h.schema.as_ref(), &h.value)?,
            }))
        })
        .collect::<ConnectResult<Vec<_>>>()
        .map(Json::Array)
}

fn headers_from_json(json: Option<&Json>) -> ConnectResult<Headers> {
    let mut headers = Headers::new();
    for h in json.and_then(Json::as_array).into_iter().flatten() {
        let key = h.get("key").and_then(Json::as_str).unwrap_or_default();
        let (schema, value) = from_envelope(h.get("value"))?;
        headers.add(key, schema, value);
    }
    Ok(headers)
}

/// A record for `SinkTask.put`.
pub fn sink_record_json(r: &ConnectRecord) -> ConnectResult<Json> {
    let timestamp_type = match r.timestamp_type {
        TimestampType::CreateTime => "CreateTime",
        TimestampType::LogAppendTime => "LogAppendTime",
        TimestampType::NoTimestampType => "NoTimestampType",
    };
    Ok(json!({
        "topic": r.topic,
        "partition": r.kafka_partition.unwrap_or(0),
        "offset": r.kafka_offset,
        "timestamp": r.timestamp,
        "timestampType": timestamp_type,
        "key": to_envelope(r.key_schema.as_ref(), &r.key)?,
        "value": to_envelope(r.value_schema.as_ref(), &r.value)?,
        "headers": headers_json(&r.headers)?,
    }))
}

/// A source partition or offset sent to the bridge.
pub fn source_map_json(v: &Value) -> Json {
    value_to_json(v)
}

fn source_map(j: Option<&Json>) -> Option<Value> {
    match j {
        None | Some(Json::Null) => None,
        Some(j) => Some(json_to_value(j)),
    }
}

/// A record returned by `SourceTask.poll`.
pub fn source_record_from_json(j: &Json) -> ConnectResult<ConnectRecord> {
    let (key_schema, key) = from_envelope(j.get("key"))?;
    let (value_schema, value) = from_envelope(j.get("value"))?;
    Ok(ConnectRecord {
        topic: j
            .get("topic")
            .and_then(Json::as_str)
            .unwrap_or_default()
            .to_owned(),
        kafka_partition: j.get("partition").and_then(Json::as_i64).map(|p| p as i32),
        key_schema,
        key,
        value_schema,
        value,
        timestamp: j.get("timestamp").and_then(Json::as_i64),
        headers: headers_from_json(j.get("headers"))?,
        source_partition: source_map(j.get("sourcePartition")),
        source_offset: source_map(j.get("sourceOffset")),
        ..Default::default()
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use franzoxide_connect_data::{Schema, SchemaBuilder, Struct};

    #[test]
    fn round_trips_records() {
        let schema: SchemaRef = SchemaBuilder::struct_()
            .field("id", Schema::int64())
            .field("name", Schema::optional_string())
            .build();
        let mut s = Struct::new(schema.clone());
        s.put("id", 3_i64).unwrap();
        let mut r = ConnectRecord::new("orders", Value::Struct(s));
        r.value_schema = Some(schema);
        r.headers.add("h", Some(Schema::string()), Value::from("x"));
        let j = sink_record_json(&r).unwrap();
        assert_eq!(j["key"], Json::Null);
        assert_eq!(j["value"]["payload"], json!({"id": 3, "name": null}));

        let mut polled = j.clone();
        polled["sourcePartition"] = json!({"file": "a"});
        polled["sourceOffset"] = json!({"position": 7});
        let back = source_record_from_json(&polled).unwrap();
        assert_eq!(back.value, r.value);
        assert_eq!(back.headers.len(), 1);
        assert_eq!(
            back.source_offset,
            Some(Value::string_map([("position", Value::Int64(7))]))
        );
    }

    #[test]
    fn reads_actions() {
        let a = actions_from_json(Some(&json!({
            "seek": [{"topic": "t", "partition": 1, "offset": 5}],
            "pause": [{"topic": "t", "partition": 0}],
            "requestCommit": true,
            "timeoutMs": 100
        })));
        assert_eq!(a.seek[&TopicPartition::new("t", 1)], 5);
        assert_eq!(a.pause, vec![TopicPartition::new("t", 0)]);
        assert!(a.request_commit);
        assert_eq!(a.retry_timeout_ms, Some(100));
    }
}
