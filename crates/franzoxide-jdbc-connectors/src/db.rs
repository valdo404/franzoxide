//! Database access through sqlx: one pool per task, statements run in
//! transactions, table metadata, and rows decoded into typed values.

use std::str::FromStr;

use bigdecimal::BigDecimal;
use chrono::{DateTime, NaiveDate, NaiveDateTime, NaiveTime, Utc};
use franzoxide_plugin_sdk::{ConnectError, ConnectResult};
use sqlx::mysql::{MySql, MySqlConnectOptions, MySqlPool, MySqlPoolOptions, MySqlRow};
use sqlx::postgres::{PgConnectOptions, PgPool, PgPoolOptions, PgRow, Postgres};
use sqlx::sqlite::{Sqlite, SqliteConnectOptions, SqlitePool, SqlitePoolOptions, SqliteRow};
use sqlx::{Column as _, Row as _, TypeInfo as _};

use crate::config::ConnectionConfig;
use crate::dialect::Kind;

/// A typed SQL value; `None` is a NULL of that type.
#[derive(Debug, Clone, PartialEq)]
pub enum SqlValue {
    Bool(Option<bool>),
    I16(Option<i16>),
    I32(Option<i32>),
    I64(Option<i64>),
    F32(Option<f32>),
    F64(Option<f64>),
    Text(Option<String>),
    Bytes(Option<Vec<u8>>),
    Decimal(Option<BigDecimal>),
    Date(Option<NaiveDate>),
    Time(Option<NaiveTime>),
    Timestamp(Option<NaiveDateTime>),
    Json(Option<serde_json::Value>),
}

impl SqlValue {
    pub fn is_null(&self) -> bool {
        match self {
            SqlValue::Bool(v) => v.is_none(),
            SqlValue::I16(v) => v.is_none(),
            SqlValue::I32(v) => v.is_none(),
            SqlValue::I64(v) => v.is_none(),
            SqlValue::F32(v) => v.is_none(),
            SqlValue::F64(v) => v.is_none(),
            SqlValue::Text(v) => v.is_none(),
            SqlValue::Bytes(v) => v.is_none(),
            SqlValue::Decimal(v) => v.is_none(),
            SqlValue::Date(v) => v.is_none(),
            SqlValue::Time(v) => v.is_none(),
            SqlValue::Timestamp(v) => v.is_none(),
            SqlValue::Json(v) => v.is_none(),
        }
    }
}

/// A statement and its parameters.
#[derive(Debug, Clone)]
pub struct Statement {
    pub sql: String,
    pub params: Vec<SqlValue>,
}

/// A decoded row: column names and values. Columns of unsupported types
/// are left out.
#[derive(Debug, Clone)]
pub struct Row {
    pub columns: Vec<(String, SqlValue)>,
}

impl Row {
    pub fn get(&self, name: &str) -> Option<&SqlValue> {
        self.columns.iter().find(|(n, _)| n == name).map(|(_, v)| v)
    }
}

/// A column of an existing table.
#[derive(Debug, Clone, PartialEq)]
pub struct ColumnInfo {
    pub name: String,
    /// Scale of DECIMAL / NUMERIC columns, when declared.
    pub scale: Option<i32>,
}

#[derive(Clone)]
pub enum Db {
    Postgres(PgPool),
    MySql(MySqlPool),
    Sqlite(SqlitePool),
}

pub(crate) fn db_err(context: &str, e: sqlx::Error) -> ConnectError {
    let message = format!("{context}: {e}");
    match e {
        // Constraint violations, syntax and type errors: retrying does not help.
        sqlx::Error::Database(_) | sqlx::Error::ColumnDecode { .. } | sqlx::Error::Decode(_) => {
            ConnectError::new(message)
        }
        _ => ConnectError::retriable(message),
    }
}

macro_rules! binder {
    ($name:ident, $db:ty, |$q:ident, $d:ident| $decimal:expr) => {
        fn $name<'q>(
            mut q: sqlx::query::Query<'q, $db, <$db as sqlx::Database>::Arguments<'q>>,
            params: Vec<SqlValue>,
        ) -> sqlx::query::Query<'q, $db, <$db as sqlx::Database>::Arguments<'q>> {
            for p in params {
                q = match p {
                    SqlValue::Bool(v) => q.bind(v),
                    SqlValue::I16(v) => q.bind(v),
                    SqlValue::I32(v) => q.bind(v),
                    SqlValue::I64(v) => q.bind(v),
                    SqlValue::F32(v) => q.bind(v),
                    SqlValue::F64(v) => q.bind(v),
                    SqlValue::Text(v) => q.bind(v),
                    SqlValue::Bytes(v) => q.bind(v),
                    SqlValue::Date(v) => q.bind(v),
                    SqlValue::Time(v) => q.bind(v),
                    SqlValue::Timestamp(v) => q.bind(v),
                    SqlValue::Json(v) => q.bind(v),
                    SqlValue::Decimal($d) => {
                        let $q = q;
                        $decimal
                    }
                };
            }
            q
        }
    };
}

binder!(bind_pg, Postgres, |q, d| q.bind(d));
binder!(bind_my, MySql, |q, d| q.bind(d));
// SQLite has no decimal type: decimals are stored as text.
binder!(bind_lite, Sqlite, |q, d| q.bind(d.map(|d| d.to_string())));

macro_rules! in_transaction {
    ($pool:expr, $statements:expr, $bind:ident) => {{
        let mut tx = $pool.begin().await.map_err(|e| db_err("cannot begin", e))?;
        for Statement { sql, params } in $statements {
            $bind(sqlx::query(&sql), params)
                .execute(&mut *tx)
                .await
                .map_err(|e| db_err(&format!("statement failed: {sql}"), e))?;
        }
        tx.commit().await.map_err(|e| db_err("cannot commit", e))
    }};
}

macro_rules! fetch {
    ($pool:expr, $sql:expr, $params:expr, $bind:ident, $decode:ident) => {{
        let rows = $bind(sqlx::query($sql), $params)
            .fetch_all($pool)
            .await
            .map_err(|e| db_err(&format!("query failed: {}", $sql), e))?;
        rows.iter().map($decode).collect()
    }};
}

impl Db {
    /// Connects, with `connection.attempts` tries.
    pub async fn connect(config: &ConnectionConfig) -> ConnectResult<Db> {
        let mut attempt = 0;
        loop {
            attempt += 1;
            match Self::try_connect(config).await {
                Ok(db) => return Ok(db),
                Err(e) if attempt < config.attempts => {
                    tracing::warn!(attempt, "cannot connect to the database: {}", e.message);
                    tokio::time::sleep(config.backoff).await;
                }
                Err(e) => return Err(e),
            }
        }
    }

    async fn try_connect(config: &ConnectionConfig) -> ConnectResult<Db> {
        let parse_err = |e: sqlx::Error| {
            ConnectError::new(format!("invalid connection.url: {e}"))
                .with_class("org.apache.kafka.common.config.ConfigException")
        };
        let connect_err = |e: sqlx::Error| db_err("cannot connect to the database", e);
        Ok(match config.kind {
            Kind::Postgres => {
                let mut o = PgConnectOptions::from_str(&config.url).map_err(parse_err)?;
                if let Some(u) = &config.user {
                    o = o.username(u);
                }
                if let Some(p) = &config.password {
                    o = o.password(p);
                }
                Db::Postgres(
                    PgPoolOptions::new()
                        .max_connections(2)
                        .connect_with(o)
                        .await
                        .map_err(connect_err)?,
                )
            }
            Kind::MySql => {
                let mut o = MySqlConnectOptions::from_str(&config.url).map_err(parse_err)?;
                if let Some(u) = &config.user {
                    o = o.username(u);
                }
                if let Some(p) = &config.password {
                    o = o.password(p);
                }
                Db::MySql(
                    MySqlPoolOptions::new()
                        .max_connections(2)
                        .connect_with(o)
                        .await
                        .map_err(connect_err)?,
                )
            }
            Kind::Sqlite => {
                let o = SqliteConnectOptions::from_str(&config.url)
                    .map_err(parse_err)?
                    .create_if_missing(true);
                // One connection: an in-memory database lives in it.
                Db::Sqlite(
                    SqlitePoolOptions::new()
                        .max_connections(1)
                        .connect_with(o)
                        .await
                        .map_err(connect_err)?,
                )
            }
        })
    }

    pub fn kind(&self) -> Kind {
        match self {
            Db::Postgres(_) => Kind::Postgres,
            Db::MySql(_) => Kind::MySql,
            Db::Sqlite(_) => Kind::Sqlite,
        }
    }

    /// Runs the statements in one transaction.
    pub async fn execute(&self, statements: Vec<Statement>) -> ConnectResult<()> {
        match self {
            Db::Postgres(p) => in_transaction!(p, statements, bind_pg),
            Db::MySql(p) => in_transaction!(p, statements, bind_my),
            Db::Sqlite(p) => in_transaction!(p, statements, bind_lite),
        }
    }

    pub async fn query(&self, sql: &str, params: Vec<SqlValue>) -> ConnectResult<Vec<Row>> {
        match self {
            Db::Postgres(p) => fetch!(p, sql, params, bind_pg, decode_pg),
            Db::MySql(p) => fetch!(p, sql, params, bind_my, decode_my),
            Db::Sqlite(p) => fetch!(p, sql, params, bind_lite, decode_lite),
        }
    }

    /// The columns of a table, or `None` when it does not exist.
    pub async fn columns(&self, table: &str) -> ConnectResult<Option<Vec<ColumnInfo>>> {
        let (schema, name) = match table.rsplit_once('.') {
            Some((s, n)) => (Some(s.rsplit('.').next().unwrap_or(s).to_owned()), n),
            None => (None, table),
        };
        let name = Some(name.to_owned());
        let rows = match self {
            Db::Postgres(_) => {
                self.query(
                    "SELECT column_name::text AS name, numeric_scale::int4 AS scale \
                     FROM information_schema.columns \
                     WHERE table_schema = COALESCE($1, current_schema()) AND table_name = $2 \
                     ORDER BY ordinal_position",
                    vec![SqlValue::Text(schema), SqlValue::Text(name)],
                )
                .await?
            }
            Db::MySql(_) => {
                self.query(
                    "SELECT CAST(column_name AS CHAR) AS name, CAST(numeric_scale AS SIGNED) AS scale \
                     FROM information_schema.columns \
                     WHERE table_schema = COALESCE(?, DATABASE()) AND table_name = ? \
                     ORDER BY ordinal_position",
                    vec![SqlValue::Text(schema), SqlValue::Text(name)],
                )
                .await?
            }
            Db::Sqlite(_) => {
                self.query(
                    "SELECT name, NULL AS scale FROM pragma_table_info(?) ORDER BY cid",
                    vec![SqlValue::Text(name)],
                )
                .await?
            }
        };
        if rows.is_empty() {
            return Ok(None);
        }
        Ok(Some(
            rows.into_iter()
                .filter_map(|r| {
                    let name = match r.get("name")? {
                        SqlValue::Text(Some(n)) => n.clone(),
                        SqlValue::Bytes(Some(b)) => String::from_utf8_lossy(b).into_owned(),
                        _ => return None,
                    };
                    let scale = match r.get("scale") {
                        Some(SqlValue::I32(Some(s))) => Some(*s),
                        Some(SqlValue::I64(Some(s))) => Some(*s as i32),
                        _ => None,
                    };
                    Some(ColumnInfo { name, scale })
                })
                .collect(),
        ))
    }
}

fn warn_unsupported(column: &str, type_name: &str) {
    tracing::warn!(
        column,
        type_name,
        "column type not supported: the column is skipped"
    );
}

fn decode_pg(row: &PgRow) -> ConnectResult<Row> {
    let mut columns = Vec::new();
    for c in row.columns() {
        let i = c.ordinal();
        let ty = c.type_info().name().to_ascii_uppercase();
        let e = |e| db_err(&format!("cannot read column {}", c.name()), e);
        let v = match ty.as_str() {
            "BOOL" => SqlValue::Bool(row.try_get(i).map_err(e)?),
            "INT2" => SqlValue::I16(row.try_get(i).map_err(e)?),
            "INT4" => SqlValue::I32(row.try_get(i).map_err(e)?),
            "INT8" => SqlValue::I64(row.try_get(i).map_err(e)?),
            "OID" => SqlValue::I64(
                row.try_get::<Option<sqlx::postgres::types::Oid>, _>(i)
                    .map_err(e)?
                    .map(|o| o.0 as i64),
            ),
            "FLOAT4" => SqlValue::F32(row.try_get(i).map_err(e)?),
            "FLOAT8" => SqlValue::F64(row.try_get(i).map_err(e)?),
            "NUMERIC" => SqlValue::Decimal(row.try_get(i).map_err(e)?),
            "TEXT" | "VARCHAR" | "BPCHAR" | "NAME" | "CITEXT" => {
                SqlValue::Text(row.try_get(i).map_err(e)?)
            }
            "UUID" => SqlValue::Text(
                row.try_get::<Option<sqlx::types::Uuid>, _>(i)
                    .map_err(e)?
                    .map(|u| u.to_string()),
            ),
            "BYTEA" => SqlValue::Bytes(row.try_get(i).map_err(e)?),
            "DATE" => SqlValue::Date(row.try_get(i).map_err(e)?),
            "TIME" => SqlValue::Time(row.try_get(i).map_err(e)?),
            "TIMESTAMP" => SqlValue::Timestamp(row.try_get(i).map_err(e)?),
            "TIMESTAMPTZ" => SqlValue::Timestamp(
                row.try_get::<Option<DateTime<Utc>>, _>(i)
                    .map_err(e)?
                    .map(|t| t.naive_utc()),
            ),
            "JSON" | "JSONB" => SqlValue::Json(row.try_get(i).map_err(e)?),
            other => {
                warn_unsupported(c.name(), other);
                continue;
            }
        };
        columns.push((c.name().to_owned(), v));
    }
    Ok(Row { columns })
}

fn decode_my(row: &MySqlRow) -> ConnectResult<Row> {
    let mut columns = Vec::new();
    for c in row.columns() {
        let i = c.ordinal();
        let ty = c.type_info().name().to_ascii_uppercase();
        let e = |e| db_err(&format!("cannot read column {}", c.name()), e);
        let v = match ty.as_str() {
            "BOOLEAN" => SqlValue::Bool(row.try_get(i).map_err(e)?),
            "TINYINT" => SqlValue::I16(row.try_get::<Option<i8>, _>(i).map_err(e)?.map(i16::from)),
            "SMALLINT" => SqlValue::I16(row.try_get(i).map_err(e)?),
            "MEDIUMINT" | "INT" => SqlValue::I32(row.try_get(i).map_err(e)?),
            "BIGINT" => SqlValue::I64(row.try_get(i).map_err(e)?),
            "TINYINT UNSIGNED" => {
                SqlValue::I16(row.try_get::<Option<u8>, _>(i).map_err(e)?.map(i16::from))
            }
            "SMALLINT UNSIGNED" => {
                SqlValue::I32(row.try_get::<Option<u16>, _>(i).map_err(e)?.map(i32::from))
            }
            "MEDIUMINT UNSIGNED" | "INT UNSIGNED" => {
                SqlValue::I64(row.try_get::<Option<u32>, _>(i).map_err(e)?.map(i64::from))
            }
            "BIGINT UNSIGNED" => SqlValue::Decimal(
                row.try_get::<Option<u64>, _>(i)
                    .map_err(e)?
                    .map(BigDecimal::from),
            ),
            "YEAR" => SqlValue::I32(row.try_get::<Option<u16>, _>(i).map_err(e)?.map(i32::from)),
            "FLOAT" => SqlValue::F32(row.try_get(i).map_err(e)?),
            "DOUBLE" => SqlValue::F64(row.try_get(i).map_err(e)?),
            "DECIMAL" => SqlValue::Decimal(row.try_get(i).map_err(e)?),
            "VARCHAR" | "CHAR" | "TEXT" | "TINYTEXT" | "MEDIUMTEXT" | "LONGTEXT" | "ENUM"
            | "SET" => SqlValue::Text(row.try_get(i).map_err(e)?),
            "BLOB" | "TINYBLOB" | "MEDIUMBLOB" | "LONGBLOB" | "BINARY" | "VARBINARY" | "BIT" => {
                SqlValue::Bytes(row.try_get(i).map_err(e)?)
            }
            "DATE" => SqlValue::Date(row.try_get(i).map_err(e)?),
            "TIME" => SqlValue::Time(row.try_get(i).map_err(e)?),
            "DATETIME" => SqlValue::Timestamp(row.try_get(i).map_err(e)?),
            "TIMESTAMP" => SqlValue::Timestamp(
                row.try_get::<Option<DateTime<Utc>>, _>(i)
                    .map_err(e)?
                    .map(|t| t.naive_utc()),
            ),
            "JSON" => SqlValue::Json(row.try_get(i).map_err(e)?),
            other => {
                warn_unsupported(c.name(), other);
                continue;
            }
        };
        columns.push((c.name().to_owned(), v));
    }
    Ok(Row { columns })
}

fn decode_lite(row: &SqliteRow) -> ConnectResult<Row> {
    let mut columns = Vec::new();
    for c in row.columns() {
        let i = c.ordinal();
        let declared = c.type_info().name().to_ascii_uppercase();
        let e = |e| db_err(&format!("cannot read column {}", c.name()), e);
        // SQLite types follow the declared type's affinity.
        let v = if declared.contains("BOOL") {
            SqlValue::Bool(row.try_get(i).map_err(e)?)
        } else if declared.contains("INT") {
            SqlValue::I64(row.try_get(i).map_err(e)?)
        } else if declared.contains("DATETIME") || declared.contains("TIMESTAMP") {
            SqlValue::Timestamp(row.try_get(i).map_err(e)?)
        } else if declared == "DATE" {
            SqlValue::Date(row.try_get(i).map_err(e)?)
        } else if declared == "TIME" {
            SqlValue::Time(row.try_get(i).map_err(e)?)
        } else if declared.contains("CHAR")
            || declared.contains("CLOB")
            || declared.contains("TEXT")
        {
            SqlValue::Text(row.try_get(i).map_err(e)?)
        } else if declared.contains("BLOB") {
            SqlValue::Bytes(row.try_get(i).map_err(e)?)
        } else if declared.contains("REAL")
            || declared.contains("FLOA")
            || declared.contains("DOUB")
        {
            SqlValue::F64(row.try_get(i).map_err(e)?)
        } else if declared == "NULL" {
            // An expression without a declared type: its value decides.
            match row.try_get::<Option<i64>, _>(i) {
                Ok(v) => SqlValue::I64(v),
                Err(_) => match row.try_get::<Option<f64>, _>(i) {
                    Ok(v) => SqlValue::F64(v),
                    Err(_) => SqlValue::Text(row.try_get(i).map_err(e)?),
                },
            }
        } else {
            // NUMERIC and DECIMAL affinities: kept as text, exact.
            SqlValue::Text(
                row.try_get::<Option<String>, _>(i)
                    .or_else(|_| {
                        row.try_get::<Option<f64>, _>(i)
                            .map(|v| v.map(|f| f.to_string()))
                    })
                    .map_err(e)?,
            )
        };
        columns.push((c.name().to_owned(), v));
    }
    Ok(Row { columns })
}
