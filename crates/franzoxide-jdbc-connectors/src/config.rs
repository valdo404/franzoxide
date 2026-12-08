//! Settings, with the keys of the Confluent JDBC connector.

use std::time::Duration;

use franzoxide_config::ConfigMap;
use franzoxide_plugin_sdk::{ConfigKey, ConfigType, ConnectError, ConnectResult};

use crate::dialect::Kind;

pub const URL: &str = "connection.url";
pub const USER: &str = "connection.user";
pub const PASSWORD: &str = "connection.password";
pub const ATTEMPTS: &str = "connection.attempts";
pub const BACKOFF: &str = "connection.backoff.ms";
pub const DIALECT: &str = "dialect.name";
pub const QUOTE: &str = "quote.sql.identifiers";

// Sink.
pub const INSERT_MODE: &str = "insert.mode";
pub const BATCH_SIZE: &str = "batch.size";
pub const DELETE_ENABLED: &str = "delete.enabled";
pub const TABLE_FORMAT: &str = "table.name.format";
pub const PK_MODE: &str = "pk.mode";
pub const PK_FIELDS: &str = "pk.fields";
pub const FIELDS_WHITELIST: &str = "fields.whitelist";
pub const FIELDS_INCLUDE: &str = "fields.include";
pub const AUTO_CREATE: &str = "auto.create";
pub const AUTO_EVOLVE: &str = "auto.evolve";

// Source.
pub const MODE: &str = "mode";
pub const INCREMENTING_COLUMN: &str = "incrementing.column.name";
pub const TIMESTAMP_COLUMN: &str = "timestamp.column.name";
pub const TABLE_WHITELIST: &str = "table.whitelist";
pub const TABLE_INCLUDE: &str = "table.include.list";
pub const QUERY: &str = "query";
pub const TOPIC_PREFIX: &str = "topic.prefix";
pub const POLL_INTERVAL: &str = "poll.interval.ms";
pub const BATCH_MAX_ROWS: &str = "batch.max.rows";
pub const TIMESTAMP_DELAY: &str = "timestamp.delay.interval.ms";
pub const TIMESTAMP_INITIAL: &str = "timestamp.initial";
/// Set by the connector on each task: its share of the tables.
pub const TASK_TABLES: &str = "tables";

pub(crate) fn err(e: impl std::fmt::Display) -> ConnectError {
    ConnectError::new(e.to_string()).with_class("org.apache.kafka.common.config.ConfigException")
}

/// The database connection.
#[derive(Debug, Clone)]
pub struct ConnectionConfig {
    pub kind: Kind,
    /// sqlx URL (`postgres://`, `mysql://`, `sqlite:`).
    pub url: String,
    pub user: Option<String>,
    pub password: Option<String>,
    pub attempts: u32,
    pub backoff: Duration,
    pub quote: bool,
}

/// `jdbc:postgresql://h:5432/db` → `postgres://h:5432/db`; sqlx URLs are
/// accepted as they are.
pub fn translate_url(url: &str) -> ConnectResult<(Kind, String)> {
    let url = url.trim();
    let rest = url.strip_prefix("jdbc:").unwrap_or(url);
    let pairs: [(&str, Kind, &str); 6] = [
        ("postgresql://", Kind::Postgres, "postgres://"),
        ("postgres://", Kind::Postgres, "postgres://"),
        ("mysql://", Kind::MySql, "mysql://"),
        ("mariadb://", Kind::MySql, "mysql://"),
        ("sqlite://", Kind::Sqlite, "sqlite://"),
        ("sqlite:", Kind::Sqlite, "sqlite:"),
    ];
    for (prefix, kind, to) in pairs {
        if let Some(tail) = rest.strip_prefix(prefix) {
            return Ok((kind, format!("{to}{tail}")));
        }
    }
    Err(err(format!(
        "unsupported {URL} {url}: PostgreSQL, MySQL / MariaDB and SQLite are supported"
    )))
}

impl ConnectionConfig {
    pub fn parse(config: &ConfigMap) -> ConnectResult<Self> {
        let (kind, url) = translate_url(config.require(URL).map_err(err)?)?;
        if let Some(d) = config.get_non_blank(DIALECT) {
            let expected = match kind {
                Kind::Postgres => "PostgreSqlDatabaseDialect",
                Kind::MySql => "MySqlDatabaseDialect",
                Kind::Sqlite => "SqliteDatabaseDialect",
            };
            if d != expected {
                return Err(err(format!("{DIALECT} {d} does not match {URL}")));
            }
        }
        let quote = match config
            .get_string_or(QUOTE, "ALWAYS")
            .to_ascii_uppercase()
            .as_str()
        {
            "ALWAYS" => true,
            "NEVER" => false,
            other => return Err(err(format!("invalid {QUOTE} {other} (ALWAYS, NEVER)"))),
        };
        Ok(ConnectionConfig {
            kind,
            url,
            user: config.get_non_blank(USER).map(str::to_owned),
            password: config.get_non_blank(PASSWORD).map(str::to_owned),
            attempts: config.get_i32(ATTEMPTS, 3).map_err(err)?.max(1) as u32,
            backoff: Duration::from_millis(
                config.get_i64(BACKOFF, 10_000).map_err(err)?.max(0) as u64
            ),
            quote,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InsertMode {
    Insert,
    Upsert,
    Update,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PkMode {
    None,
    Kafka,
    RecordKey,
    RecordValue,
}

#[derive(Debug, Clone)]
pub struct SinkConfig {
    pub connection: ConnectionConfig,
    pub insert_mode: InsertMode,
    pub batch_size: usize,
    pub delete_enabled: bool,
    pub table_format: String,
    pub pk_mode: PkMode,
    pub pk_fields: Vec<String>,
    pub fields: Vec<String>,
    pub auto_create: bool,
    pub auto_evolve: bool,
}

impl SinkConfig {
    pub fn parse(config: &ConfigMap) -> ConnectResult<Self> {
        let insert_mode = match config
            .get_string_or(INSERT_MODE, "insert")
            .to_ascii_lowercase()
            .as_str()
        {
            "insert" => InsertMode::Insert,
            "upsert" => InsertMode::Upsert,
            "update" => InsertMode::Update,
            other => return Err(err(format!("invalid {INSERT_MODE} {other}"))),
        };
        let pk_mode = match config
            .get_string_or(PK_MODE, "none")
            .to_ascii_lowercase()
            .as_str()
        {
            "none" => PkMode::None,
            "kafka" => PkMode::Kafka,
            "record_key" => PkMode::RecordKey,
            "record_value" => PkMode::RecordValue,
            other => return Err(err(format!("invalid {PK_MODE} {other}"))),
        };
        let delete_enabled = config.get_bool(DELETE_ENABLED, false).map_err(err)?;
        if delete_enabled && pk_mode != PkMode::RecordKey {
            return Err(err(format!(
                "{DELETE_ENABLED}=true needs {PK_MODE}=record_key"
            )));
        }
        if insert_mode != InsertMode::Insert && pk_mode == PkMode::None {
            return Err(err(format!(
                "{INSERT_MODE}={} needs a {PK_MODE}",
                config.get_string_or(INSERT_MODE, "")
            )));
        }
        let mut fields = config.get_list(FIELDS_INCLUDE);
        if fields.is_empty() {
            fields = config.get_list(FIELDS_WHITELIST);
        }
        Ok(SinkConfig {
            connection: ConnectionConfig::parse(config)?,
            insert_mode,
            batch_size: config.get_i32(BATCH_SIZE, 3000).map_err(err)?.max(1) as usize,
            delete_enabled,
            table_format: config.get_string_or(TABLE_FORMAT, "${topic}").to_owned(),
            pk_mode,
            pk_fields: config.get_list(PK_FIELDS),
            fields,
            auto_create: config.get_bool(AUTO_CREATE, false).map_err(err)?,
            auto_evolve: config.get_bool(AUTO_EVOLVE, false).map_err(err)?,
        })
    }

    pub fn table_for(&self, topic: &str) -> String {
        self.table_format.replace("${topic}", topic)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SourceMode {
    Bulk,
    Incrementing,
    Timestamp,
    TimestampIncrementing,
}

impl SourceMode {
    pub fn uses_incrementing(self) -> bool {
        matches!(
            self,
            SourceMode::Incrementing | SourceMode::TimestampIncrementing
        )
    }

    pub fn uses_timestamp(self) -> bool {
        matches!(
            self,
            SourceMode::Timestamp | SourceMode::TimestampIncrementing
        )
    }
}

#[derive(Debug, Clone)]
pub struct SourceConfig {
    pub connection: ConnectionConfig,
    pub mode: SourceMode,
    pub incrementing_column: Option<String>,
    pub timestamp_columns: Vec<String>,
    pub tables: Vec<String>,
    pub query: Option<String>,
    pub topic_prefix: String,
    pub poll_interval: Duration,
    pub batch_max_rows: usize,
    pub timestamp_delay: Duration,
    /// Epoch millis to start from without offsets (`-1`: now).
    pub timestamp_initial: Option<i64>,
}

impl SourceConfig {
    pub fn parse(config: &ConfigMap) -> ConnectResult<Self> {
        let mode = match config
            .require(MODE)
            .map_err(err)?
            .to_ascii_lowercase()
            .as_str()
        {
            "bulk" => SourceMode::Bulk,
            "incrementing" => SourceMode::Incrementing,
            "timestamp" => SourceMode::Timestamp,
            "timestamp+incrementing" => SourceMode::TimestampIncrementing,
            other => return Err(err(format!("invalid {MODE} {other}"))),
        };
        let incrementing_column = config.get_non_blank(INCREMENTING_COLUMN).map(str::to_owned);
        let timestamp_columns = config.get_list(TIMESTAMP_COLUMN);
        if mode.uses_incrementing() && incrementing_column.is_none() {
            return Err(err(format!("{MODE}={mode:?} needs {INCREMENTING_COLUMN}")));
        }
        if mode.uses_timestamp() && timestamp_columns.is_empty() {
            return Err(err(format!("{MODE}={mode:?} needs {TIMESTAMP_COLUMN}")));
        }
        let query = config.get_non_blank(QUERY).map(str::to_owned);
        let mut tables = config.get_list(TASK_TABLES);
        if tables.is_empty() {
            tables = config.get_list(TABLE_INCLUDE);
        }
        if tables.is_empty() {
            tables = config.get_list(TABLE_WHITELIST);
        }
        if query.is_some() && !tables.is_empty() && !config.contains(TASK_TABLES) {
            return Err(err(format!("{QUERY} and {TABLE_WHITELIST} are exclusive")));
        }
        if query.is_none() && tables.is_empty() {
            return Err(err(format!(
                "{TABLE_WHITELIST} (or {TABLE_INCLUDE}) or {QUERY} is required"
            )));
        }
        let initial = config.get_i64(TIMESTAMP_INITIAL, i64::MIN).map_err(err)?;
        Ok(SourceConfig {
            connection: ConnectionConfig::parse(config)?,
            mode,
            incrementing_column,
            timestamp_columns,
            tables,
            query,
            topic_prefix: config.get_string_or(TOPIC_PREFIX, "").to_owned(),
            poll_interval: Duration::from_millis(
                config.get_i64(POLL_INTERVAL, 5000).map_err(err)?.max(1) as u64,
            ),
            batch_max_rows: config.get_i32(BATCH_MAX_ROWS, 100).map_err(err)?.max(1) as usize,
            timestamp_delay: Duration::from_millis(
                config.get_i64(TIMESTAMP_DELAY, 0).map_err(err)?.max(0) as u64,
            ),
            timestamp_initial: match initial {
                i64::MIN => None,
                -1 => Some(chrono::Utc::now().timestamp_millis()),
                v => Some(v),
            },
        })
    }
}

fn connection_keys() -> Vec<ConfigKey> {
    use ConfigType::*;
    vec![
        ConfigKey::required(
            URL,
            String,
            "jdbc:postgresql://, jdbc:mysql://, jdbc:mariadb:// or jdbc:sqlite: URL.",
        ),
        ConfigKey::optional(USER, String, "", "Database user."),
        ConfigKey::optional(PASSWORD, Password, "", "Database password."),
        ConfigKey::optional(ATTEMPTS, Int, "3", "Connection attempts."),
        ConfigKey::optional(BACKOFF, Long, "10000", "Wait between connection attempts."),
        ConfigKey::optional(DIALECT, String, "", "Checked against the URL when set."),
        ConfigKey::optional(QUOTE, String, "ALWAYS", "ALWAYS or NEVER."),
    ]
}

pub fn sink_keys() -> Vec<ConfigKey> {
    use ConfigType::*;
    let mut keys = connection_keys();
    keys.extend([
        ConfigKey::optional(INSERT_MODE, String, "insert", "insert, upsert or update."),
        ConfigKey::optional(BATCH_SIZE, Int, "3000", "Rows per transaction."),
        ConfigKey::optional(
            DELETE_ENABLED,
            Boolean,
            "false",
            "Tombstones delete rows (pk.mode=record_key).",
        ),
        ConfigKey::optional(
            TABLE_FORMAT,
            String,
            "${topic}",
            "Table; ${topic} is replaced.",
        ),
        ConfigKey::optional(
            PK_MODE,
            String,
            "none",
            "none, kafka, record_key or record_value.",
        ),
        ConfigKey::optional(PK_FIELDS, List, "", "Primary key columns."),
        ConfigKey::optional(
            FIELDS_WHITELIST,
            List,
            "",
            "Value fields to write (all when empty).",
        ),
        ConfigKey::optional(AUTO_CREATE, Boolean, "false", "Create missing tables."),
        ConfigKey::optional(AUTO_EVOLVE, Boolean, "false", "Add missing columns."),
    ]);
    keys
}

pub fn source_keys() -> Vec<ConfigKey> {
    use ConfigType::*;
    let mut keys = connection_keys();
    keys.extend([
        ConfigKey::required(
            MODE,
            String,
            "bulk, incrementing, timestamp or timestamp+incrementing.",
        ),
        ConfigKey::optional(
            INCREMENTING_COLUMN,
            String,
            "",
            "Strictly increasing column.",
        ),
        ConfigKey::optional(
            TIMESTAMP_COLUMN,
            List,
            "",
            "Modification timestamp columns.",
        ),
        ConfigKey::optional(TABLE_WHITELIST, List, "", "Tables to copy."),
        ConfigKey::optional(QUERY, String, "", "Query to run instead of tables."),
        ConfigKey::optional(TOPIC_PREFIX, String, "", "Prefix of the topic names."),
        ConfigKey::optional(POLL_INTERVAL, Int, "5000", "Wait between polls of a table."),
        ConfigKey::optional(BATCH_MAX_ROWS, Int, "100", "Rows per poll and table."),
        ConfigKey::optional(
            TIMESTAMP_DELAY,
            Long,
            "0",
            "Delay before rows with a new timestamp are read.",
        ),
        ConfigKey::optional(
            TIMESTAMP_INITIAL,
            Long,
            "",
            "Start timestamp without offsets (epoch millis, -1 for now).",
        ),
    ]);
    keys
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn translates_jdbc_urls() {
        let t = |u| translate_url(u).unwrap();
        assert_eq!(
            t("jdbc:postgresql://db:5432/app?sslmode=disable"),
            (
                Kind::Postgres,
                "postgres://db:5432/app?sslmode=disable".into()
            )
        );
        assert_eq!(
            t("jdbc:mysql://db:3306/app"),
            (Kind::MySql, "mysql://db:3306/app".into())
        );
        assert_eq!(
            t("jdbc:mariadb://db/app"),
            (Kind::MySql, "mysql://db/app".into())
        );
        assert_eq!(
            t("jdbc:sqlite::memory:"),
            (Kind::Sqlite, "sqlite::memory:".into())
        );
        assert_eq!(
            t("postgres://db/app"),
            (Kind::Postgres, "postgres://db/app".into())
        );
        assert!(translate_url("jdbc:oracle:thin:@db:1521/x").is_err());
    }

    #[test]
    fn checks_sink_settings() {
        let mut m = ConfigMap::new();
        m.insert(URL, "jdbc:sqlite::memory:");
        m.insert(INSERT_MODE, "upsert");
        assert!(SinkConfig::parse(&m).is_err());
        m.insert(PK_MODE, "record_value");
        m.insert(PK_FIELDS, "id");
        let c = SinkConfig::parse(&m).unwrap();
        assert_eq!(c.insert_mode, InsertMode::Upsert);
        assert_eq!(c.table_for("orders"), "orders");
        m.insert(DELETE_ENABLED, "true");
        assert!(SinkConfig::parse(&m).is_err());
    }

    #[test]
    fn checks_source_settings() {
        let mut m = ConfigMap::new();
        m.insert(URL, "jdbc:sqlite::memory:");
        m.insert(MODE, "incrementing");
        m.insert(TABLE_WHITELIST, "orders,users");
        assert!(SourceConfig::parse(&m).is_err());
        m.insert(INCREMENTING_COLUMN, "id");
        let c = SourceConfig::parse(&m).unwrap();
        assert_eq!(c.tables, ["orders", "users"]);
        m.insert(QUERY, "SELECT 1");
        assert!(SourceConfig::parse(&m).is_err());
    }
}
