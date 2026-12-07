use std::path::Path;
use std::time::Duration;

use serde_json::Value as Json;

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

/// `errors.tolerance`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorTolerance {
    None,
    All,
}

/// One entry of `transforms`, with its predicate if any.
#[derive(Debug, Clone, PartialEq)]
pub struct TransformSpec {
    pub alias: String,
    pub class: String,
    /// `transforms.<alias>.*` with the prefix stripped (without `type`).
    pub config: ConfigMap,
    pub predicate: Option<PredicateSpec>,
    pub negate: bool,
}

/// A predicate declared in `predicates`.
#[derive(Debug, Clone, PartialEq)]
pub struct PredicateSpec {
    pub alias: String,
    pub class: String,
    pub config: ConfigMap,
}

/// Typed view over the common connector settings (`ConnectorConfig`,
/// `SinkConnectorConfig`, `SourceConnectorConfig`).
#[derive(Debug, Clone)]
pub struct ConnectorConfig {
    pub raw: ConfigMap,
    pub name: String,
    pub connector_class: String,
    pub tasks_max: u32,
    pub key_converter: Option<String>,
    pub value_converter: Option<String>,
    pub header_converter: Option<String>,
    pub transforms: Vec<TransformSpec>,
    pub errors_tolerance: ErrorTolerance,
    pub errors_retry_timeout: Option<Duration>,
    pub errors_retry_delay_max: Duration,
    pub errors_log_enable: bool,
    pub errors_log_include_messages: bool,
    pub dlq_topic: Option<String>,
    pub dlq_replication_factor: i16,
    pub dlq_context_headers_enable: bool,
    pub topics: Vec<String>,
    pub topics_regex: Option<String>,
}

impl ConnectorConfig {
    pub fn parse(raw: ConfigMap) -> Result<Self> {
        let name = raw.require("name")?.to_owned();
        if name.chars().any(|c| c.is_control()) || name.contains('/') {
            return Err(ConfigError::invalid(
                "name",
                &name,
                "connector name must not contain control characters or '/'",
            ));
        }
        let connector_class = raw.require("connector.class")?.to_owned();
        let tasks_max = raw.get_i32("tasks.max", 1)?;
        if tasks_max < 1 {
            return Err(ConfigError::invalid(
                "tasks.max",
                &tasks_max.to_string(),
                "Value must be at least 1",
            ));
        }
        let errors_tolerance = match raw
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
        let topics_regex = raw.get_non_blank("topics.regex").map(str::to_owned);
        let transforms = parse_transforms(&raw)?;
        Ok(ConnectorConfig {
            name,
            connector_class,
            tasks_max: tasks_max as u32,
            key_converter: raw.get_non_blank("key.converter").map(Into::into),
            value_converter: raw.get_non_blank("value.converter").map(Into::into),
            header_converter: raw.get_non_blank("header.converter").map(Into::into),
            transforms,
            errors_tolerance,
            errors_retry_timeout: match retry_timeout {
                -1 => None,
                ms => Some(Duration::from_millis(ms.max(0) as u64)),
            },
            errors_retry_delay_max: raw.get_duration_ms("errors.retry.delay.max.ms", 60_000)?,
            errors_log_enable: raw.get_bool("errors.log.enable", false)?,
            errors_log_include_messages: raw.get_bool("errors.log.include.messages", false)?,
            dlq_topic: raw
                .get_non_blank("errors.deadletterqueue.topic.name")
                .map(Into::into),
            dlq_replication_factor: raw
                .get_i32("errors.deadletterqueue.topic.replication.factor", 3)?
                as i16,
            dlq_context_headers_enable: raw
                .get_bool("errors.deadletterqueue.context.headers.enable", false)?,
            topics,
            topics_regex,
            raw,
        })
    }

    /// Validation rules specific to sink connectors.
    pub fn validate_sink(&self) -> Result<()> {
        match (self.topics.is_empty(), &self.topics_regex) {
            (true, None) => Err(ConfigError::Other(
                "Must configure one of topics or topics.regex".into(),
            )),
            (false, Some(_)) => Err(ConfigError::Other(
                "topics and topics.regex are mutually exclusive options, but both are set.".into(),
            )),
            _ => {
                if let Some(dlq) = &self.dlq_topic
                    && self.topics.iter().any(|t| t == dlq)
                {
                    return Err(ConfigError::invalid(
                        "errors.deadletterqueue.topic.name",
                        dlq,
                        "The DLQ topic cannot also be a topic to consume from",
                    ));
                }
                Ok(())
            }
        }
    }

    /// `<prefix>.override.*` client overrides (e.g. `consumer.override.`).
    pub fn client_overrides(&self, kind: &str) -> ConfigMap {
        self.raw.with_prefix(&format!("{kind}.override."))
    }

    /// Converter settings for `key` or `value` (`key.converter.*`).
    pub fn converter_config(&self, which: &str) -> ConfigMap {
        self.raw.with_prefix(&format!("{which}.converter."))
    }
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
        let c = ConnectorConfig::parse(def.config).unwrap();
        assert_eq!(c.tasks_max, 2);
        assert_eq!(c.topics, vec!["a", "b"]);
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
        let c = ConnectorConfig::parse(def.config).unwrap();
        assert_eq!(c.connector_class, "FileStreamSource");
        assert!(c.validate_sink().is_err());
    }

    #[test]
    fn rejects_bad_values() {
        let cfg: ConfigMap = [("name", "x"), ("connector.class", "C"), ("tasks.max", "0")]
            .into_iter()
            .collect();
        assert!(ConnectorConfig::parse(cfg).is_err());
    }
}
