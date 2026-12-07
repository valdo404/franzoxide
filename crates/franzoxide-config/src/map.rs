use std::collections::BTreeMap;
use std::time::Duration;

use crate::{ConfigError, Result};

/// A string-to-string configuration map with `ConfigDef`-like typed getters.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(transparent)]
pub struct ConfigMap(pub BTreeMap<String, String>);

impl ConfigMap {
    pub fn new() -> Self {
        ConfigMap(BTreeMap::new())
    }

    pub fn get(&self, key: &str) -> Option<&str> {
        self.0.get(key).map(String::as_str)
    }

    pub fn contains(&self, key: &str) -> bool {
        self.0.contains_key(key)
    }

    pub fn insert(&mut self, key: impl Into<String>, value: impl Into<String>) {
        self.0.insert(key.into(), value.into());
    }

    pub fn remove(&mut self, key: &str) -> Option<String> {
        self.0.remove(key)
    }

    pub fn iter(&self) -> impl Iterator<Item = (&String, &String)> {
        self.0.iter()
    }

    /// Value trimmed, `None` if absent or blank.
    pub fn get_non_blank(&self, key: &str) -> Option<&str> {
        self.get(key).map(str::trim).filter(|s| !s.is_empty())
    }

    pub fn require(&self, key: &str) -> Result<&str> {
        self.get_non_blank(key)
            .ok_or_else(|| ConfigError::Missing(key.to_owned()))
    }

    pub fn get_string_or<'a>(&'a self, key: &str, default: &'a str) -> &'a str {
        self.get_non_blank(key).unwrap_or(default)
    }

    pub fn get_bool(&self, key: &str, default: bool) -> Result<bool> {
        match self.get_non_blank(key) {
            None => Ok(default),
            Some(v) if v.eq_ignore_ascii_case("true") => Ok(true),
            Some(v) if v.eq_ignore_ascii_case("false") => Ok(false),
            Some(v) => Err(ConfigError::invalid(
                key,
                v,
                "Expected value to be either true or false",
            )),
        }
    }

    pub fn get_i64(&self, key: &str, default: i64) -> Result<i64> {
        match self.get_non_blank(key) {
            None => Ok(default),
            Some(v) => v
                .parse()
                .map_err(|_| ConfigError::invalid(key, v, "Not a number of type LONG")),
        }
    }

    pub fn get_i32(&self, key: &str, default: i32) -> Result<i32> {
        match self.get_non_blank(key) {
            None => Ok(default),
            Some(v) => v
                .parse()
                .map_err(|_| ConfigError::invalid(key, v, "Not a number of type INT")),
        }
    }

    pub fn get_f64(&self, key: &str, default: f64) -> Result<f64> {
        match self.get_non_blank(key) {
            None => Ok(default),
            Some(v) => v
                .parse()
                .map_err(|_| ConfigError::invalid(key, v, "Not a number of type DOUBLE")),
        }
    }

    pub fn get_duration_ms(&self, key: &str, default_ms: i64) -> Result<Duration> {
        let ms = self.get_i64(key, default_ms)?;
        Ok(Duration::from_millis(ms.max(0) as u64))
    }

    /// Comma separated list, trimmed, empty entries dropped (`Type.LIST`).
    pub fn get_list(&self, key: &str) -> Vec<String> {
        self.get(key).map(split_list).unwrap_or_default()
    }

    /// Entries with the prefix, the prefix stripped (`originalsWithPrefix`).
    pub fn with_prefix(&self, prefix: &str) -> ConfigMap {
        ConfigMap(
            self.0
                .iter()
                .filter_map(|(k, v)| k.strip_prefix(prefix).map(|s| (s.to_owned(), v.clone())))
                .collect(),
        )
    }

    /// Merges `other` on top of `self`.
    pub fn merged(&self, other: &ConfigMap) -> ConfigMap {
        let mut m = self.clone();
        for (k, v) in other.iter() {
            m.0.insert(k.clone(), v.clone());
        }
        m
    }
}

impl From<BTreeMap<String, String>> for ConfigMap {
    fn from(m: BTreeMap<String, String>) -> Self {
        ConfigMap(m)
    }
}

impl<K: Into<String>, V: Into<String>> FromIterator<(K, V)> for ConfigMap {
    fn from_iter<T: IntoIterator<Item = (K, V)>>(iter: T) -> Self {
        ConfigMap(
            iter.into_iter()
                .map(|(k, v)| (k.into(), v.into()))
                .collect(),
        )
    }
}

/// Splits a Kafka `LIST` value.
pub fn split_list(v: &str) -> Vec<String> {
    v.split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn typed_getters() {
        let m: ConfigMap = [
            ("a", "TRUE"),
            ("n", "42"),
            ("l", " x, y ,,z "),
            ("p.x", "1"),
            ("bad", "nope"),
        ]
        .into_iter()
        .collect();
        assert!(m.get_bool("a", false).unwrap());
        assert_eq!(m.get_i64("n", 0).unwrap(), 42);
        assert_eq!(m.get_list("l"), vec!["x", "y", "z"]);
        assert_eq!(m.with_prefix("p.").get("x"), Some("1"));
        assert!(m.get_i32("bad", 0).is_err());
        assert!(m.require("missing").is_err());
    }
}
