//! Built-in predicates.

use franzoxide_config::ConfigMap;
use franzoxide_connect_data::ConnectRecord;
use regex::Regex;

use crate::{Predicate, Result, TransformError};

/// `TopicNameMatches`: the whole topic name matches `pattern`.
pub struct TopicNameMatches {
    pattern: Regex,
}

impl TopicNameMatches {
    pub fn new(c: &ConfigMap) -> Result<Self> {
        let p = c.require("pattern")?;
        Ok(TopicNameMatches {
            pattern: Regex::new(&format!("^(?:{p})$"))
                .map_err(|e| TransformError::Config(format!("invalid pattern: {e}")))?,
        })
    }
}

impl Predicate for TopicNameMatches {
    fn test(&self, record: &ConnectRecord) -> bool {
        self.pattern.is_match(&record.topic)
    }
}

/// `HasHeaderKey`.
pub struct HasHeaderKey {
    name: String,
}

impl HasHeaderKey {
    pub fn new(c: &ConfigMap) -> Result<Self> {
        Ok(HasHeaderKey {
            name: c.require("name")?.to_owned(),
        })
    }
}

impl Predicate for HasHeaderKey {
    fn test(&self, record: &ConnectRecord) -> bool {
        record.headers.iter().any(|h| h.key == self.name)
    }
}

/// `RecordIsTombstone`.
pub struct RecordIsTombstone;

impl Predicate for RecordIsTombstone {
    fn test(&self, record: &ConnectRecord) -> bool {
        record.value.is_null()
    }
}
