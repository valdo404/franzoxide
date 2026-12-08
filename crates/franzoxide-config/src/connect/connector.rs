//! Connector configurations of Kafka Connect: REST JSON and `.properties`
//! files, the flat `ConnectorConfig` keys (`connector.class`, `tasks.max`,
//! `topics`, `transforms.*`, `errors.*`, `*.converter`...), read into the
//! model and written back.

use std::collections::BTreeMap;
use std::path::Path;
use std::time::Duration;

use serde_json::Value as Json;

use crate::model::*;
use crate::{ConfigError, ConfigMap, Result, properties};

/// A connector definition as accepted by `POST /connectors` or standalone
/// files: a name plus its configuration.
#[derive(Debug, Clone, PartialEq)]
pub struct ConnectorDefinition {
    pub name: String,
    pub config: ConfigMap,
}

impl ConnectorDefinition {
    /// Parses `{"name": ..., "config": {...}}` or a bare config object that
    /// contains `name`. Non-string JSON values are stringified like Jackson.
    pub fn from_json(text: &str) -> Result<Self> {
        let json: Json = serde_json::from_str(text)?;
        Self::from_json_value(&json, None)
    }

    pub fn from_json_value(json: &Json, name_hint: Option<&str>) -> Result<Self> {
        let obj = json.as_object().ok_or_else(|| {
            ConfigError::Other("connector definition must be a JSON object".into())
        })?;
        let (name, cfg_obj) = match obj.get("config") {
            Some(Json::Object(cfg)) => (
                obj.get("name").and_then(Json::as_str).map(str::to_owned),
                cfg,
            ),
            Some(_) => return Err(ConfigError::Other("`config` must be a JSON object".into())),
            None => (None, obj),
        };
        let config = json_object_to_config(cfg_obj)?;
        let name = name
            .or_else(|| config.get("name").map(str::to_owned))
            .or_else(|| name_hint.map(str::to_owned))
            .ok_or_else(|| ConfigError::Missing("name".into()))?;
        let mut config = config;
        config.insert("name", name.clone());
        Ok(ConnectorDefinition { name, config })
    }

    /// Parses a `.properties` connector file (`connect-standalone` style).
    pub fn from_properties(text: &str) -> Result<Self> {
        let config = ConfigMap(properties::parse(text));
        let name = config.require("name")?.to_owned();
        Ok(ConnectorDefinition { name, config })
    }

    /// Loads a `.json` or `.properties` file.
    pub fn load(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        let text = std::fs::read_to_string(path).map_err(|source| ConfigError::Io {
            path: path.display().to_string(),
            source,
        })?;
        if path.extension().is_some_and(|e| e == "json") {
            Self::from_json(&text)
        } else {
            Self::from_properties(&text)
        }
    }
}

/// Converts a JSON object of config values to strings, as the Java REST layer
/// does (numbers and booleans are stringified, null values dropped).
pub fn json_object_to_config(obj: &serde_json::Map<String, Json>) -> Result<ConfigMap> {
    let mut out = ConfigMap::new();
    for (k, v) in obj {
        let s = match v {
            Json::Null => continue,
            Json::String(s) => s.clone(),
            Json::Bool(_) | Json::Number(_) => v.to_string(),
            Json::Array(_) | Json::Object(_) => {
                return Err(ConfigError::invalid(
                    k,
                    &v.to_string(),
                    "config values must be strings",
                ));
            }
        };
        out.insert(k.clone(), s);
    }
    Ok(out)
}

/// The model of a flat Kafka Connect connector configuration.
pub fn connector_config(raw: ConfigMap) -> Result<ConnectorConfig> {
    let name = raw.require("name")?.to_owned();
    if name.chars().any(|c| c.is_control()) || name.contains('/') {
        return Err(ConfigError::invalid(
            "name",
            &name,
            "connector name must not contain control characters or '/'",
        ));
    }
    let class = raw.require("connector.class")?.to_owned();
    let tasks_max = raw.get_i32("tasks.max", 1)?;
    if tasks_max < 1 {
        return Err(ConfigError::invalid(
            "tasks.max",
            &tasks_max.to_string(),
            "Value must be at least 1",
        ));
    }
    let tolerance = match raw
        .get_string_or("errors.tolerance", "none")
        .to_ascii_lowercase()
        .as_str()
    {
        "none" => ErrorTolerance::None,
        "all" => ErrorTolerance::All,
        other => {
            return Err(ConfigError::invalid(
                "errors.tolerance",
                other,
                "must be one of none, all",
            ));
        }
    };
    let retry_timeout = raw.get_i64("errors.retry.timeout", 0)?;
    let topics = raw.get_list("topics");
    let input = match (topics.is_empty(), raw.get_non_blank("topics.regex")) {
        (true, None) => None,
        (false, None) => Some(Input::Topics(topics)),
        (true, Some(re)) => Some(Input::Pattern(re.to_owned())),
        (false, Some(_)) => {
            return Err(ConfigError::Other(
                "topics and topics.regex are mutually exclusive options, but both are set.".into(),
            ));
        }
    };
    let converter = |which: &str| ConverterOverride {
        class: raw
            .get_non_blank(&format!("{which}.converter"))
            .map(Into::into),
        config: raw.with_prefix(&format!("{which}.converter.")),
    };
    let dead_letter = raw
        .get_non_blank("errors.deadletterqueue.topic.name")
        .map(|topic| -> Result<_> {
            Ok(DeadLetterQueue {
                topic: topic.to_owned(),
                replication: raw.get_i32("errors.deadletterqueue.topic.replication.factor", 3)?
                    as i16,
                context_headers: raw
                    .get_bool("errors.deadletterqueue.context.headers.enable", false)?,
            })
        })
        .transpose()?;
    let client_overrides = ["producer", "consumer", "admin"]
        .into_iter()
        .map(|r| (r.to_owned(), raw.with_prefix(&format!("{r}.override."))))
        .filter(|(_, m)| !m.0.is_empty())
        .collect();
    Ok(ConnectorConfig {
        name,
        class,
        tasks_max: tasks_max as u32,
        input,
        converters: ConnectorConverters {
            key: converter("key"),
            value: converter("value"),
            header: converter("header"),
        },
        transforms: parse_transforms(&raw)?,
        errors: ErrorPolicy {
            tolerance,
            retry_timeout: match retry_timeout {
                -1 => None,
                ms => Some(Duration::from_millis(ms.max(0) as u64)),
            },
            retry_delay_max: raw.get_duration_ms("errors.retry.delay.max.ms", 60_000)?,
            log: raw.get_bool("errors.log.enable", false)?,
            log_messages: raw.get_bool("errors.log.include.messages", false)?,
            dead_letter,
        },
        client_overrides,
        properties: raw,
    })
}

/// The flat Kafka Connect form of a connector: its properties, with the
/// settings of the model written over them. The worker stores connectors in
/// this form, and connector plugins receive it.
pub fn connector_properties(c: &ConnectorConfig) -> ConfigMap {
    let mut m = c.properties.clone();
    m.insert("name", c.name.clone());
    m.insert("connector.class", c.class.clone());
    m.insert("tasks.max", c.tasks_max.to_string());
    match &c.input {
        Some(Input::Topics(t)) => {
            m.insert("topics", t.join(","));
            m.remove("topics.regex");
        }
        Some(Input::Pattern(p)) => {
            m.insert("topics.regex", p.clone());
            m.remove("topics");
        }
        None => {}
    }
    for (which, conv) in [
        ("key", &c.converters.key),
        ("value", &c.converters.value),
        ("header", &c.converters.header),
    ] {
        if let Some(class) = &conv.class {
            m.insert(format!("{which}.converter"), class.clone());
        }
        for (k, v) in conv.config.iter() {
            m.insert(format!("{which}.converter.{k}"), v.clone());
        }
    }
    if !c.transforms.is_empty() {
        m.insert(
            "transforms",
            c.transforms
                .iter()
                .map(|t| t.alias.as_str())
                .collect::<Vec<_>>()
                .join(","),
        );
        let mut predicates = BTreeMap::new();
        for t in &c.transforms {
            let prefix = format!("transforms.{}.", t.alias);
            m.insert(format!("{prefix}type"), t.class.clone());
            for (k, v) in t.config.iter() {
                m.insert(format!("{prefix}{k}"), v.clone());
            }
            if let Some(p) = &t.predicate {
                m.insert(format!("{prefix}predicate"), p.alias.clone());
                m.insert(format!("{prefix}negate"), t.negate.to_string());
                predicates.insert(p.alias.clone(), p);
            }
        }
        if !predicates.is_empty() {
            m.insert(
                "predicates",
                predicates.keys().cloned().collect::<Vec<_>>().join(","),
            );
            for (alias, p) in predicates {
                let prefix = format!("predicates.{alias}.");
                m.insert(format!("{prefix}type"), p.class.clone());
                for (k, v) in p.config.iter() {
                    m.insert(format!("{prefix}{k}"), v.clone());
                }
            }
        }
    }
    let e = &c.errors;
    m.insert(
        "errors.tolerance",
        match e.tolerance {
            ErrorTolerance::None => "none",
            ErrorTolerance::All => "all",
        },
    );
    m.insert(
        "errors.retry.timeout",
        e.retry_timeout
            .map_or(-1, |d| d.as_millis() as i64)
            .to_string(),
    );
    m.insert(
        "errors.retry.delay.max.ms",
        e.retry_delay_max.as_millis().to_string(),
    );
    m.insert("errors.log.enable", e.log.to_string());
    m.insert("errors.log.include.messages", e.log_messages.to_string());
    if let Some(d) = &e.dead_letter {
        m.insert("errors.deadletterqueue.topic.name", d.topic.clone());
        m.insert(
            "errors.deadletterqueue.topic.replication.factor",
            d.replication.to_string(),
        );
        m.insert(
            "errors.deadletterqueue.context.headers.enable",
            d.context_headers.to_string(),
        );
    }
    for (role, overrides) in &c.client_overrides {
        for (k, v) in overrides.iter() {
            m.insert(format!("{role}.override.{k}"), v.clone());
        }
    }
    m
}

fn parse_transforms(raw: &ConfigMap) -> Result<Vec<TransformSpec>> {
    let mut predicates = std::collections::BTreeMap::new();
    for alias in raw.get_list("predicates") {
        let prefix = format!("predicates.{alias}.");
        let mut cfg = raw.with_prefix(&prefix);
        let class = cfg
            .remove("type")
            .ok_or_else(|| ConfigError::Missing(format!("{prefix}type")))?;
        predicates.insert(
            alias.clone(),
            PredicateSpec {
                alias,
                class,
                config: cfg,
            },
        );
    }
    let mut out = Vec::new();
    for alias in raw.get_list("transforms") {
        let prefix = format!("transforms.{alias}.");
        let mut cfg = raw.with_prefix(&prefix);
        let class = cfg
            .remove("type")
            .ok_or_else(|| ConfigError::Missing(format!("{prefix}type")))?;
        let predicate = match cfg.remove("predicate") {
            Some(p) if !p.trim().is_empty() => {
                Some(predicates.get(p.trim()).cloned().ok_or_else(|| {
                    ConfigError::invalid(
                        &format!("{prefix}predicate"),
                        &p,
                        "predicate is not declared in `predicates`",
                    )
                })?)
            }
            _ => None,
        };
        let negate = match cfg.remove("negate") {
            Some(n) => n.trim().eq_ignore_ascii_case("true"),
            None => false,
        };
        out.push(TransformSpec {
            alias,
            class,
            config: cfg,
            predicate,
            negate,
        });
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_rest_json_and_transforms() {
        let def = ConnectorDefinition::from_json(
            r#"{"name":"s3","config":{
                "connector.class":"io.confluent.connect.s3.S3SinkConnector",
                "tasks.max":2,
                "topics":"a,b",
                "flush.size":1000,
                "transforms":"route,mask",
                "transforms.route.type":"org.apache.kafka.connect.transforms.RegexRouter",
                "transforms.route.regex":"(.*)",
                "transforms.route.replacement":"$1-copy",
                "transforms.route.predicate":"isA",
                "transforms.route.negate":"true",
                "transforms.mask.type":"org.apache.kafka.connect.transforms.MaskField$Value",
                "transforms.mask.fields":"ssn",
                "predicates":"isA",
                "predicates.isA.type":"org.apache.kafka.connect.transforms.predicates.TopicNameMatches",
                "predicates.isA.pattern":"a"
            }}"#,
        )
        .unwrap();
        assert_eq!(def.name, "s3");
        assert_eq!(def.config.get("flush.size"), Some("1000"));
        let c = connector_config(def.config).unwrap();
        assert_eq!(c.tasks_max, 2);
        assert_eq!(c.topics(), ["a", "b"]);
        c.validate_sink().unwrap();
        assert_eq!(c.transforms.len(), 2);
        let route = &c.transforms[0];
        assert!(route.negate);
        assert_eq!(route.config.get("replacement"), Some("$1-copy"));
        assert_eq!(
            route.predicate.as_ref().unwrap().config.get("pattern"),
            Some("a")
        );
    }

    #[test]
    fn parses_standalone_properties() {
        let def = ConnectorDefinition::from_properties(
            "name=local-file-source\nconnector.class=FileStreamSource\ntasks.max=1\nfile=test.txt\ntopic=connect-test\n",
        )
        .unwrap();
        assert_eq!(def.name, "local-file-source");
        let c = connector_config(def.config).unwrap();
        assert_eq!(c.class, "FileStreamSource");
        assert!(c.validate_sink().is_err());
    }

    #[test]
    fn rejects_bad_values() {
        let cfg: ConfigMap = [("name", "x"), ("connector.class", "C"), ("tasks.max", "0")]
            .into_iter()
            .collect();
        assert!(connector_config(cfg).is_err());
    }

    #[test]
    fn round_trips_through_the_flat_form() {
        let def = ConnectorDefinition::from_json(
            r#"{"name":"s3","config":{
                "connector.class":"S3Sink","tasks.max":"3","topics.regex":"orders-.*",
                "value.converter":"org.apache.kafka.connect.json.JsonConverter",
                "value.converter.schemas.enable":"false",
                "transforms":"route","transforms.route.type":"RegexRouter",
                "transforms.route.regex":"(.*)","transforms.route.predicate":"isA",
                "predicates":"isA","predicates.isA.type":"TopicNameMatches",
                "predicates.isA.pattern":"a",
                "errors.tolerance":"all","errors.deadletterqueue.topic.name":"dlq",
                "consumer.override.max.poll.records":"10","s3.bucket.name":"b"
            }}"#,
        )
        .unwrap();
        let c = connector_config(def.config).unwrap();
        assert_eq!(c.input, Some(Input::Pattern("orders-.*".into())));
        assert_eq!(
            c.client_overrides("consumer").get("max.poll.records"),
            Some("10")
        );
        let back = connector_config(connector_properties(&c)).unwrap();
        assert_eq!(back, connector_config(connector_properties(&back)).unwrap());
        assert_eq!(back.transforms, c.transforms);
        assert_eq!(back.errors, c.errors);
        assert_eq!(back.converters, c.converters);
        assert_eq!(back.properties.get("s3.bucket.name"), Some("b"));
    }
}
