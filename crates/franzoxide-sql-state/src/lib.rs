//! A Franzoxide [`StateStore`] in a SQL database: the worker's internal
//! logs (connector configs, source offsets, statuses) and the coordination
//! of the group of workers live in PostgreSQL, MySQL (or MariaDB) or
//! SQLite, apart from the backbone that carries the records.
//!
//! PostgreSQL and MySQL are shared by the workers of a group; SQLite is a
//! file of one host, for a standalone worker or a single node.
//!
//! - Logs: one row per record in `<prefix>log_records`, numbered by a
//!   counter of `<prefix>logs` that serializes the writers of a log, so a
//!   reader never skips a record committed late. Writing a key deletes its
//!   older records, like a compacted topic.
//! - Group: one row per group and one per member, updated in transactions
//!   that lock the group row; the coordination follows Kafka's (rebalance
//!   rounds, generations, session timeout), with the hosts' clocks as time
//!   base: keep them synchronized (NTP).
//!
//! Settings (`[state.settings]`, or `franzoxide.state.*` in a Kafka Connect
//! file):
//!
//! | Setting | Default | |
//! |---|---|---|
//! | `url` | (required) | `postgres://…`, `mysql://…`, `sqlite://path?mode=rwc` |
//! | `table.prefix` | `franzoxide_` | prefix of the tables |
//! | `pool.max.connections` | `5` (`1` for SQLite) | connections of the pool |
//! | `poll.interval.ms` | `100` | how often a member waiting for a rebalance looks at the group |
//! | `initial.rebalance.delay.ms` | `1000` | lets workers starting together land in the first generation |

mod group;
mod log;

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use franzoxide_backbone::{
    BackboneError, BackboneResult, GroupClient, GroupSpec, LogSpec, StateStore, TopicLog,
};
use franzoxide_config::ConfigMap;
use sqlx::AnyPool;
use sqlx::any::AnyPoolOptions;

pub use group::SqlGroupClient;
pub use log::SqlLog;

const NAME: &str = "sql";

/// The SQL dialect of the database.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Dialect {
    Postgres,
    MySql,
    Sqlite,
}

impl Dialect {
    /// The dialect of a connection URL.
    pub fn of_url(url: &str) -> BackboneResult<Self> {
        let scheme = url.split(':').next().unwrap_or_default();
        match scheme.to_ascii_lowercase().as_str() {
            "postgres" | "postgresql" => Ok(Dialect::Postgres),
            "mysql" | "mariadb" => Ok(Dialect::MySql),
            "sqlite" => Ok(Dialect::Sqlite),
            other => Err(BackboneError::other(format!(
                "unsupported state store URL scheme {other}: postgres, mysql or sqlite"
            ))),
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            Dialect::Postgres => "postgres",
            Dialect::MySql => "mysql",
            Dialect::Sqlite => "sqlite",
        }
    }

    fn blob(self) -> &'static str {
        match self {
            Dialect::Postgres => "BYTEA",
            Dialect::MySql => "LONGBLOB",
            Dialect::Sqlite => "BLOB",
        }
    }

    /// Locks the rows a `SELECT` reads until the end of the transaction
    /// (SQLite locks the whole database on write instead).
    fn for_update(self) -> &'static str {
        match self {
            Dialect::Sqlite => "",
            _ => " FOR UPDATE",
        }
    }

    /// Rewrites `?` placeholders as `$1`, `$2`... for PostgreSQL.
    fn sql(self, query: &str) -> String {
        if self != Dialect::Postgres {
            return query.to_owned();
        }
        let mut out = String::with_capacity(query.len() + 8);
        let mut n = 0;
        for c in query.chars() {
            if c == '?' {
                n += 1;
                out.push('$');
                out.push_str(&n.to_string());
            } else {
                out.push(c);
            }
        }
        out
    }
}

/// Table names and SQL of one store.
#[derive(Debug)]
pub(crate) struct Schema {
    pub dialect: Dialect,
    pub logs: String,
    pub records: String,
    pub groups: String,
    pub members: String,
}

impl Schema {
    fn new(dialect: Dialect, prefix: &str) -> Self {
        Schema {
            dialect,
            logs: format!("{prefix}logs"),
            records: format!("{prefix}log_records"),
            groups: format!("{prefix}groups"),
            members: format!("{prefix}group_members"),
        }
    }

    /// A statement in the database's dialect.
    pub fn sql(&self, query: &str) -> String {
        self.dialect.sql(query)
    }

    fn ddl(&self) -> Vec<String> {
        let blob = self.dialect.blob();
        vec![
            format!(
                "CREATE TABLE IF NOT EXISTS {} (\
                 log_name VARCHAR(255) NOT NULL PRIMARY KEY, \
                 next_seq BIGINT NOT NULL)",
                self.logs
            ),
            format!(
                "CREATE TABLE IF NOT EXISTS {} (\
                 log_name VARCHAR(255) NOT NULL, \
                 seq BIGINT NOT NULL, \
                 record_key {blob} NOT NULL, \
                 record_value {blob}, \
                 PRIMARY KEY (log_name, seq))",
                self.records
            ),
            format!(
                "CREATE TABLE IF NOT EXISTS {} (\
                 group_id VARCHAR(255) NOT NULL PRIMARY KEY, \
                 generation BIGINT NOT NULL, \
                 rebalancing BIGINT NOT NULL, \
                 rebalance_started BIGINT NOT NULL, \
                 initial_round BIGINT NOT NULL, \
                 leader VARCHAR(255) NOT NULL, \
                 assigned_generation BIGINT NOT NULL)",
                self.groups
            ),
            format!(
                "CREATE TABLE IF NOT EXISTS {} (\
                 group_id VARCHAR(255) NOT NULL, \
                 member_id VARCHAR(255) NOT NULL, \
                 metadata {blob} NOT NULL, \
                 last_seen BIGINT NOT NULL, \
                 in_generation BIGINT NOT NULL, \
                 joining BIGINT NOT NULL, \
                 assignment {blob}, \
                 PRIMARY KEY (group_id, member_id))",
                self.members
            ),
        ]
    }
}

/// Settings of a [`SqlStateStore`].
#[derive(Debug, Clone)]
pub struct SqlStateSettings {
    pub url: String,
    pub table_prefix: String,
    pub max_connections: u32,
    pub poll_interval: Duration,
    pub initial_rebalance_delay: Duration,
}

impl SqlStateSettings {
    /// Reads `url`, `table.prefix`, `pool.max.connections`,
    /// `poll.interval.ms` and `initial.rebalance.delay.ms`.
    pub fn from_config(settings: &ConfigMap) -> BackboneResult<Self> {
        let url = settings
            .get("url")
            .filter(|u| !u.trim().is_empty())
            .ok_or_else(|| BackboneError::other("the SQL state store needs a url setting"))?
            .trim()
            .to_owned();
        let dialect = Dialect::of_url(&url)?;
        let number = |key: &str, default: u64| -> BackboneResult<u64> {
            match settings.get(key) {
                None => Ok(default),
                Some(v) => v
                    .trim()
                    .parse()
                    .map_err(|_| BackboneError::other(format!("invalid {key} {v}: not a number"))),
            }
        };
        let prefix = settings.get("table.prefix").unwrap_or("franzoxide_");
        if !prefix
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_')
        {
            return Err(BackboneError::other(format!(
                "invalid table.prefix {prefix}: letters, digits and _ only"
            )));
        }
        Ok(SqlStateSettings {
            url,
            table_prefix: prefix.to_owned(),
            max_connections: number(
                "pool.max.connections",
                if dialect == Dialect::Sqlite { 1 } else { 5 },
            )? as u32,
            poll_interval: Duration::from_millis(number("poll.interval.ms", 100)?),
            initial_rebalance_delay: Duration::from_millis(number(
                "initial.rebalance.delay.ms",
                1000,
            )?),
        })
    }
}

pub(crate) struct Shared {
    pub pool: AnyPool,
    pub schema: Schema,
    pub poll_interval: Duration,
    pub initial_rebalance_delay: Duration,
}

/// The state of a group of workers in a SQL database.
#[derive(Clone)]
pub struct SqlStateStore {
    shared: Arc<Shared>,
}

impl SqlStateStore {
    /// Connects and creates the tables if needed.
    pub async fn connect(settings: &SqlStateSettings) -> BackboneResult<Self> {
        sqlx::any::install_default_drivers();
        let dialect = Dialect::of_url(&settings.url)?;
        let pool = AnyPoolOptions::new()
            .max_connections(settings.max_connections.max(1))
            .connect(&settings.url)
            .await
            .map_err(|e| BackboneError::other(format!("cannot connect the state store: {e}")))?;
        let schema = Schema::new(dialect, &settings.table_prefix);
        for statement in schema.ddl() {
            // Workers starting together may race on the catalog: a second
            // attempt sees the table.
            if let Err(first) = sqlx::query(&statement).execute(&pool).await {
                tracing::debug!("retrying {statement}: {first}");
                tokio::time::sleep(Duration::from_millis(200)).await;
                sqlx::query(&statement)
                    .execute(&pool)
                    .await
                    .map_err(|e| BackboneError::other(format!("cannot create tables: {e}")))?;
            }
        }
        Ok(SqlStateStore {
            shared: Arc::new(Shared {
                pool,
                schema,
                poll_interval: settings.poll_interval,
                initial_rebalance_delay: settings.initial_rebalance_delay,
            }),
        })
    }

    /// Connects with the settings of `[state.settings]`.
    pub async fn from_config(settings: &ConfigMap) -> BackboneResult<Self> {
        Self::connect(&SqlStateSettings::from_config(settings)?).await
    }

    pub fn dialect(&self) -> Dialect {
        self.shared.schema.dialect
    }
}

pub(crate) fn sql_error(e: sqlx::Error) -> BackboneError {
    BackboneError::Other(format!("{NAME} state store: {e}"))
}

#[async_trait]
impl StateStore for SqlStateStore {
    fn name(&self) -> &'static str {
        self.shared.schema.dialect.name()
    }

    async fn create_log(&self, spec: &LogSpec) -> BackboneResult<()> {
        log::create(&self.shared, &spec.topic).await
    }

    async fn open_log(&self, spec: &LogSpec) -> BackboneResult<Arc<dyn TopicLog>> {
        self.create_log(spec).await?;
        Ok(Arc::new(SqlLog::new(self.shared.clone(), &spec.topic)))
    }

    fn group_member(&self, spec: &GroupSpec) -> BackboneResult<Box<dyn GroupClient>> {
        Ok(Box::new(SqlGroupClient::new(self.shared.clone(), spec)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn placeholders() {
        assert_eq!(
            Dialect::Postgres.sql("SELECT a FROM t WHERE b = ? AND c = ?"),
            "SELECT a FROM t WHERE b = $1 AND c = $2"
        );
        assert_eq!(Dialect::MySql.sql("b = ?"), "b = ?");
    }

    #[test]
    fn dialects_and_settings() {
        assert_eq!(
            Dialect::of_url("postgresql://db/x").unwrap(),
            Dialect::Postgres
        );
        assert_eq!(Dialect::of_url("mariadb://db/x").unwrap(), Dialect::MySql);
        assert!(Dialect::of_url("redis://x").is_err());
        let mut m = ConfigMap::new();
        assert!(SqlStateSettings::from_config(&m).is_err());
        m.insert("url", "sqlite::memory:");
        let s = SqlStateSettings::from_config(&m).unwrap();
        assert_eq!(s.max_connections, 1);
        assert_eq!(s.table_prefix, "franzoxide_");
        m.insert("table.prefix", "x; DROP");
        assert!(SqlStateSettings::from_config(&m).is_err());
    }
}
