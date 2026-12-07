//! RegexRouter, TimestampRouter and Filter.

use franzoxide_config::ConfigMap;
use franzoxide_connect_data::ConnectRecord;
use regex::Regex;

use crate::datefmt::JavaDateFormat;
use crate::util::required;
use crate::{Result, TransformError, Transformation};

/// Converts a Java replacement string (`$1`, `\$`) to the regex crate syntax.
pub fn java_replacement(r: &str) -> String {
    let mut out = String::new();
    let mut chars = r.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '\\' => {
                if let Some(n) = chars.next() {
                    if n == '$' {
                        out.push_str("$$");
                    } else {
                        out.push(n);
                    }
                }
            }
            '$' => {
                let mut digits = String::new();
                while let Some(d) = chars.peek().filter(|d| d.is_ascii_digit()) {
                    digits.push(*d);
                    chars.next();
                }
                if digits.is_empty() {
                    out.push_str("$$");
                } else {
                    out.push_str(&format!("${{{digits}}}"));
                }
            }
            other => out.push(other),
        }
    }
    out
}

/// `org.apache.kafka.connect.transforms.RegexRouter`: rewrites the topic when
/// the whole topic name matches `regex`.
pub struct RegexRouter {
    regex: Regex,
    replacement: String,
}

impl RegexRouter {
    pub fn new(c: &ConfigMap) -> Result<Self> {
        let pattern = required(c, "regex")?;
        let regex = Regex::new(&format!("^(?:{pattern})$"))
            .map_err(|e| TransformError::Config(format!("invalid regex: {e}")))?;
        Ok(RegexRouter {
            regex,
            replacement: java_replacement(c.get("replacement").unwrap_or_default()),
        })
    }
}

impl Transformation for RegexRouter {
    fn apply(&self, mut record: ConnectRecord) -> Result<Option<ConnectRecord>> {
        if self.regex.is_match(&record.topic) {
            record.topic = self
                .regex
                .replace(&record.topic, self.replacement.as_str())
                .into_owned();
        }
        Ok(Some(record))
    }
}

/// `org.apache.kafka.connect.transforms.TimestampRouter`.
pub struct TimestampRouter {
    topic_format: String,
    timestamp_format: JavaDateFormat,
}

impl TimestampRouter {
    pub fn new(c: &ConfigMap) -> Result<Self> {
        Ok(TimestampRouter {
            topic_format: c
                .get_string_or("topic.format", "${topic}-${timestamp}")
                .to_owned(),
            timestamp_format: JavaDateFormat::new(c.get_string_or("timestamp.format", "yyyyMMdd"))?,
        })
    }
}

impl Transformation for TimestampRouter {
    fn apply(&self, mut record: ConnectRecord) -> Result<Option<ConnectRecord>> {
        let ts = record.timestamp.ok_or_else(|| {
            TransformError::Data(format!("Timestamp missing on record: {:?}", record.topic))
        })?;
        let formatted = self.timestamp_format.format_millis(ts, &chrono::Utc);
        record.topic = self
            .topic_format
            .replace("${topic}", &record.topic)
            .replace("${timestamp}", &formatted);
        Ok(Some(record))
    }
}

/// `org.apache.kafka.connect.transforms.Filter`: drops every record (use with
/// a predicate).
pub struct Filter;

impl Transformation for Filter {
    fn apply(&self, _record: ConnectRecord) -> Result<Option<ConnectRecord>> {
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use franzoxide_connect_data::Value;

    #[test]
    fn routers() {
        let c: ConfigMap = [("regex", "(.*)-raw"), ("replacement", "$1-clean")]
            .into_iter()
            .collect();
        let r = RegexRouter::new(&c).unwrap();
        let out = r
            .apply(ConnectRecord::new("a-raw", Value::Null))
            .unwrap()
            .unwrap();
        assert_eq!(out.topic, "a-clean");
        let out = r
            .apply(ConnectRecord::new("a-raw2", Value::Null))
            .unwrap()
            .unwrap();
        assert_eq!(out.topic, "a-raw2");

        let t = TimestampRouter::new(&ConfigMap::new()).unwrap();
        let mut rec = ConnectRecord::new("logs", Value::Null);
        rec.timestamp = Some(1_700_000_000_000);
        assert_eq!(t.apply(rec).unwrap().unwrap().topic, "logs-20231114");
    }
}
