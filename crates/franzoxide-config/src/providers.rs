//! Kafka config providers (KIP-297): `${provider:[path:]key}` placeholders.
//!
//! Supported provider classes (by full name or short alias):
//! * `org.apache.kafka.common.config.provider.FileConfigProvider` (`file`):
//!   `${file:/path/to/file.properties:key}`;
//! * `org.apache.kafka.common.config.provider.DirectoryConfigProvider` (`directory`):
//!   `${directory:/path/to/dir:file_name}`;
//! * `org.apache.kafka.common.config.provider.EnvVarConfigProvider` (`env`):
//!   `${env:VAR}` (or `${env::VAR}`).

use std::collections::BTreeMap;
use std::sync::LazyLock;

use regex::Regex;

use crate::{ConfigError, ConfigMap, Result, properties};

#[derive(Debug, Clone, PartialEq, Eq)]
enum ProviderKind {
    File,
    Directory,
    Env,
}

/// The configured providers (`config.providers` and `config.providers.<name>.class`).
#[derive(Debug, Clone, Default)]
pub struct ConfigProviders {
    providers: BTreeMap<String, ProviderKind>,
}

static PLACEHOLDER: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\$\{([^}]*?):(?:(.*?):)?([^}:]*?)\}").expect("regex"));

impl ConfigProviders {
    /// Reads the provider declarations from a worker config.
    pub fn from_worker_config(cfg: &ConfigMap) -> Result<Self> {
        let mut providers = BTreeMap::new();
        for name in cfg.get_list("config.providers") {
            let class_key = format!("config.providers.{name}.class");
            let class = cfg.require(&class_key)?;
            let kind = match class {
                "org.apache.kafka.common.config.provider.FileConfigProvider" | "file" => {
                    ProviderKind::File
                }
                "org.apache.kafka.common.config.provider.DirectoryConfigProvider" | "directory" => {
                    ProviderKind::Directory
                }
                "org.apache.kafka.common.config.provider.EnvVarConfigProvider" | "env" => {
                    ProviderKind::Env
                }
                other => {
                    return Err(ConfigError::invalid(
                        &class_key,
                        other,
                        "unsupported config provider class",
                    ));
                }
            };
            providers.insert(name, kind);
        }
        Ok(ConfigProviders { providers })
    }

    pub fn is_empty(&self) -> bool {
        self.providers.is_empty()
    }

    /// Resolves every placeholder in the values of `cfg`. Placeholders naming
    /// an unknown provider are left untouched, as Kafka does.
    pub fn resolve(&self, cfg: &ConfigMap) -> Result<ConfigMap> {
        if self.is_empty() {
            return Ok(cfg.clone());
        }
        let mut out = ConfigMap::new();
        for (k, v) in cfg.iter() {
            out.insert(k.clone(), self.resolve_value(v)?);
        }
        Ok(out)
    }

    fn resolve_value(&self, value: &str) -> Result<String> {
        let mut err = None;
        let resolved = PLACEHOLDER.replace_all(value, |caps: &regex::Captures<'_>| {
            let provider = &caps[1];
            let path = caps.get(2).map_or("", |m| m.as_str());
            let key = &caps[3];
            match self.providers.get(provider) {
                None => caps[0].to_owned(),
                Some(kind) => match lookup(kind, path, key) {
                    Ok(Some(v)) => v,
                    Ok(None) => caps[0].to_owned(),
                    Err(e) => {
                        err.get_or_insert(e);
                        String::new()
                    }
                },
            }
        });
        match err {
            Some(e) => Err(e),
            None => Ok(resolved.into_owned()),
        }
    }
}

fn lookup(kind: &ProviderKind, path: &str, key: &str) -> Result<Option<String>> {
    match kind {
        ProviderKind::Env => Ok(std::env::var(key).ok()),
        ProviderKind::File => {
            let text = std::fs::read_to_string(path).map_err(|source| ConfigError::Io {
                path: path.to_owned(),
                source,
            })?;
            Ok(properties::parse(&text).remove(key))
        }
        ProviderKind::Directory => {
            if key.contains('/') || key.contains("..") {
                return Ok(None);
            }
            let p = std::path::Path::new(path).join(key);
            match std::fs::read_to_string(&p) {
                Ok(s) => Ok(Some(s)),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
                Err(source) => Err(ConfigError::Io {
                    path: p.display().to_string(),
                    source,
                }),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolves_file_directory_and_env_placeholders() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("secrets.properties");
        std::fs::write(&file, "password=s3cr3t\n").unwrap();
        std::fs::write(dir.path().join("token"), "tok").unwrap();

        let worker: ConfigMap = [
            ("config.providers", "file,dir,env"),
            (
                "config.providers.file.class",
                "org.apache.kafka.common.config.provider.FileConfigProvider",
            ),
            (
                "config.providers.dir.class",
                "org.apache.kafka.common.config.provider.DirectoryConfigProvider",
            ),
            (
                "config.providers.env.class",
                "org.apache.kafka.common.config.provider.EnvVarConfigProvider",
            ),
        ]
        .into_iter()
        .collect();
        let providers = ConfigProviders::from_worker_config(&worker).unwrap();
        let cfg: ConfigMap = [
            (
                "a".to_owned(),
                format!("${{file:{}:password}}", file.display()),
            ),
            (
                "b".to_owned(),
                format!("x-${{dir:{}:token}}", dir.path().display()),
            ),
            ("c".to_owned(), "${env:PATH}".to_owned()),
            ("d".to_owned(), "${vault:secret/x:k}".to_owned()),
        ]
        .into_iter()
        .collect();
        let out = providers.resolve(&cfg).unwrap();
        assert_eq!(out.get("a"), Some("s3cr3t"));
        assert_eq!(out.get("b"), Some("x-tok"));
        assert_eq!(out.get("c").unwrap(), std::env::var("PATH").unwrap());
        assert_eq!(out.get("d"), Some("${vault:secret/x:k}"));
    }
}
