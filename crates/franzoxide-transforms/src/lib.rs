//! Kafka Connect single message transforms (SMTs) and predicates.
//!
//! Transforms are created from their Java class names (or short aliases) so
//! that `transforms.*` configurations written for Kafka Connect work as-is.
//! The `$Key` / `$Value` variants select which part of the record is changed.

pub use franzoxide_datefmt as datefmt;
mod fields;
mod headers;
mod predicates;
mod routing;
mod timestamp;
mod util;

use franzoxide_config::{ConfigMap, PredicateSpec, TransformSpec};
use franzoxide_connect_data::ConnectRecord;
use thiserror::Error;

pub use predicates::{HasHeaderKey, RecordIsTombstone, TopicNameMatches};

/// Transform failure.
#[derive(Debug, Error, Clone, PartialEq)]
pub enum TransformError {
    #[error("{0}")]
    Data(String),
    #[error("configuration error: {0}")]
    Config(String),
}

impl From<franzoxide_datefmt::DateFormatError> for TransformError {
    fn from(e: franzoxide_datefmt::DateFormatError) -> Self {
        match e {
            franzoxide_datefmt::DateFormatError::Pattern(m) => TransformError::Config(m),
            franzoxide_datefmt::DateFormatError::Parse(m) => TransformError::Data(m),
        }
    }
}

impl From<franzoxide_connect_data::DataError> for TransformError {
    fn from(e: franzoxide_connect_data::DataError) -> Self {
        TransformError::Data(e.to_string())
    }
}

impl From<franzoxide_config::ConfigError> for TransformError {
    fn from(e: franzoxide_config::ConfigError) -> Self {
        TransformError::Config(e.to_string())
    }
}

pub type Result<T, E = TransformError> = std::result::Result<T, E>;

/// `org.apache.kafka.connect.transforms.Transformation`.
pub trait Transformation: Send + Sync {
    /// Returns the transformed record, or `None` to drop it.
    fn apply(&self, record: ConnectRecord) -> Result<Option<ConnectRecord>>;
}

/// `org.apache.kafka.connect.transforms.predicates.Predicate`.
pub trait Predicate: Send + Sync {
    fn test(&self, record: &ConnectRecord) -> bool;
}

/// Which part of the record a transform operates on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Side {
    Key,
    Value,
}

struct Step {
    alias: String,
    transform: Box<dyn Transformation>,
    predicate: Option<Box<dyn Predicate>>,
    negate: bool,
}

/// An ordered chain of transforms with their predicates (`TransformationChain`).
#[derive(Default)]
pub struct TransformChain {
    steps: Vec<Step>,
}

impl TransformChain {
    /// Builds the chain from parsed connector `transforms`.
    pub fn from_specs(specs: &[TransformSpec]) -> Result<Self> {
        let mut steps = Vec::with_capacity(specs.len());
        for spec in specs {
            let transform = create_transform(&spec.class, &spec.config)
                .map_err(|e| TransformError::Config(format!("transform `{}`: {e}", spec.alias)))?;
            let predicate = spec.predicate.as_ref().map(create_predicate).transpose()?;
            steps.push(Step {
                alias: spec.alias.clone(),
                transform,
                predicate,
                negate: spec.negate,
            });
        }
        Ok(TransformChain { steps })
    }

    pub fn is_empty(&self) -> bool {
        self.steps.is_empty()
    }

    /// Applies every step in order; `None` when a step drops the record.
    pub fn apply(&self, mut record: ConnectRecord) -> Result<Option<ConnectRecord>> {
        for step in &self.steps {
            if let Some(p) = &step.predicate
                && p.test(&record) == step.negate
            {
                continue;
            }
            match step.transform.apply(record).map_err(|e| match e {
                TransformError::Data(m) => {
                    TransformError::Data(format!("transform `{}` failed: {m}", step.alias))
                }
                other => other,
            })? {
                Some(r) => record = r,
                None => return Ok(None),
            }
        }
        Ok(Some(record))
    }
}

const PKG: &str = "org.apache.kafka.connect.transforms.";
const PRED_PKG: &str = "org.apache.kafka.connect.transforms.predicates.";

/// Known transform classes (without the `$Key`/`$Value` suffix).
pub const TRANSFORM_CLASSES: &[&str] = &[
    "Cast",
    "DropHeaders",
    "ExtractField",
    "Filter",
    "Flatten",
    "HeaderFrom",
    "HoistField",
    "InsertField",
    "InsertHeader",
    "MaskField",
    "RegexRouter",
    "ReplaceField",
    "SetSchemaMetadata",
    "TimestampConverter",
    "TimestampRouter",
    "ValueToKey",
];

fn split_class(class: &str) -> (&str, Option<Side>) {
    let short = class.strip_prefix(PKG).unwrap_or(class);
    match short.split_once('$') {
        Some((base, "Key")) => (base, Some(Side::Key)),
        Some((base, "Value")) => (base, Some(Side::Value)),
        Some((base, _)) => (base, None),
        None => (short, None),
    }
}

/// Whether a native implementation exists for this transform class.
pub fn is_supported(class: &str) -> bool {
    TRANSFORM_CLASSES.contains(&split_class(class).0)
}

/// Instantiates and configures a transform.
pub fn create_transform(class: &str, config: &ConfigMap) -> Result<Box<dyn Transformation>> {
    let (base, side) = split_class(class);
    let need_side = || {
        side.ok_or_else(|| {
            TransformError::Config(format!(
                "{class} must be used through its $Key or $Value variant"
            ))
        })
    };
    Ok(match base {
        "InsertField" => Box::new(fields::InsertField::new(need_side()?, config)?),
        "ReplaceField" => Box::new(fields::ReplaceField::new(need_side()?, config)?),
        "MaskField" => Box::new(fields::MaskField::new(need_side()?, config)?),
        "Cast" => Box::new(fields::Cast::new(need_side()?, config)?),
        "ExtractField" => Box::new(fields::ExtractField::new(need_side()?, config)?),
        "HoistField" => Box::new(fields::HoistField::new(need_side()?, config)?),
        "Flatten" => Box::new(fields::Flatten::new(need_side()?, config)?),
        "SetSchemaMetadata" => Box::new(fields::SetSchemaMetadata::new(need_side()?, config)?),
        "ValueToKey" => Box::new(fields::ValueToKey::new(config)?),
        "TimestampConverter" => Box::new(timestamp::TimestampConverter::new(need_side()?, config)?),
        "RegexRouter" => Box::new(routing::RegexRouter::new(config)?),
        "TimestampRouter" => Box::new(routing::TimestampRouter::new(config)?),
        "Filter" => Box::new(routing::Filter),
        "InsertHeader" => Box::new(headers::InsertHeader::new(config)?),
        "DropHeaders" => Box::new(headers::DropHeaders::new(config)?),
        "HeaderFrom" => Box::new(headers::HeaderFrom::new(need_side()?, config)?),
        _ => {
            return Err(TransformError::Config(format!(
                "Class {class} could not be found (no native implementation)"
            )));
        }
    })
}

/// Instantiates and configures a predicate.
pub fn create_predicate(spec: &PredicateSpec) -> Result<Box<dyn Predicate>> {
    let short = spec.class.strip_prefix(PRED_PKG).unwrap_or(&spec.class);
    Ok(match short {
        "TopicNameMatches" => Box::new(TopicNameMatches::new(&spec.config)?),
        "HasHeaderKey" => Box::new(HasHeaderKey::new(&spec.config)?),
        "RecordIsTombstone" => Box::new(RecordIsTombstone),
        other => {
            return Err(TransformError::Config(format!(
                "Predicate class {other} could not be found (no native implementation)"
            )));
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use franzoxide_config::ConnectorConfig;
    use franzoxide_connect_data::Value;

    #[test]
    fn chain_with_negated_predicate() {
        let cfg: ConfigMap = [
            ("name", "c"),
            ("connector.class", "X"),
            ("transforms", "route,drop"),
            (
                "transforms.route.type",
                "org.apache.kafka.connect.transforms.RegexRouter",
            ),
            ("transforms.route.regex", "orders-(.*)"),
            ("transforms.route.replacement", "o-$1"),
            (
                "transforms.drop.type",
                "org.apache.kafka.connect.transforms.Filter",
            ),
            ("transforms.drop.predicate", "tomb"),
            ("predicates", "tomb"),
            (
                "predicates.tomb.type",
                "org.apache.kafka.connect.transforms.predicates.RecordIsTombstone",
            ),
        ]
        .into_iter()
        .collect();
        let cc = ConnectorConfig::from_connect(cfg).unwrap();
        let chain = TransformChain::from_specs(&cc.transforms).unwrap();
        let out = chain
            .apply(ConnectRecord::new("orders-eu", Value::from("x")))
            .unwrap()
            .unwrap();
        assert_eq!(out.topic, "o-eu");
        assert!(
            chain
                .apply(ConnectRecord::new("orders-eu", Value::Null))
                .unwrap()
                .is_none()
        );
    }
}
