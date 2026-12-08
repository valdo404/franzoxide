//! JDBC source: copies tables (or a query) to Kafka, as the Confluent JDBC
//! source (`io.confluent.connect.jdbc.JdbcSourceConnector`), in `bulk`,
//! `incrementing`, `timestamp` or `timestamp+incrementing` mode.
//!
//! Offsets: partition `{"table": <name>}` (or `{"query": <query>}`), offset
//! `{"incrementing": n}`, `{"timestamp": millis, "timestamp_nanos": nanos}`
//! or both. A restarted task resumes after the last row written to Kafka.

use std::collections::HashMap;

use async_trait::async_trait;
use chrono::{DateTime, NaiveDateTime, Timelike};
use franzoxide_config::ConfigMap;
use franzoxide_connect_data::{ConnectRecord, SchemaBuilder, Struct, Value};
use franzoxide_plugin_sdk::*;
use tokio::time::Instant;

use crate::config::{SourceConfig, SourceMode, TASK_TABLES};
use crate::convert::{from_sql, integer};
use crate::db::{Db, Row, SqlValue};
use crate::dialect::Dialect;

pub const CLASS: &str = "io.confluent.connect.jdbc.JdbcSourceConnector";

pub const INCREMENTING_FIELD: &str = "incrementing";
pub const TIMESTAMP_FIELD: &str = "timestamp";
pub const TIMESTAMP_NANOS_FIELD: &str = "timestamp_nanos";

pub fn descriptor() -> ConnectorDescriptor {
    ConnectorDescriptor {
        class_name: CLASS.into(),
        aliases: vec!["JdbcSource".into()],
        connector_type: ConnectorType::Source,
        version: env!("CARGO_PKG_VERSION").into(),
        config_keys: crate::config::source_keys(),
    }
}

#[derive(Default)]
pub struct JdbcSourceConnector {
    config: ConfigMap,
    tables: Vec<String>,
    query: bool,
}

#[async_trait]
impl Connector for JdbcSourceConnector {
    async fn start(&mut self, _ctx: ConnectorContext, config: ConfigMap) -> ConnectResult<()> {
        let parsed = SourceConfig::parse(&config)?;
        self.tables = parsed.tables;
        self.query = parsed.query.is_some();
        self.config = config;
        Ok(())
    }

    /// The tables are spread over the tasks; a query runs in one task.
    async fn task_configs(&mut self, max_tasks: u32) -> ConnectResult<Vec<ConfigMap>> {
        if self.query {
            return Ok(vec![self.config.clone()]);
        }
        let n = (max_tasks.max(1) as usize).min(self.tables.len());
        Ok((0..n)
            .map(|i| {
                let mine: Vec<&str> = self
                    .tables
                    .iter()
                    .skip(i)
                    .step_by(n)
                    .map(String::as_str)
                    .collect();
                let mut c = self.config.clone();
                c.insert(TASK_TABLES, mine.join(","));
                c
            })
            .collect())
    }

    async fn stop(&mut self) -> ConnectResult<()> {
        Ok(())
    }
}

/// Position in a table.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Position {
    pub incrementing: Option<i64>,
    pub timestamp: Option<NaiveDateTime>,
}

impl Position {
    pub fn from_offset(offset: &Value) -> Position {
        let timestamp = offset
            .map_get(TIMESTAMP_FIELD)
            .and_then(Value::as_i64)
            .and_then(|ms| {
                let nanos = offset
                    .map_get(TIMESTAMP_NANOS_FIELD)
                    .and_then(Value::as_i64)
                    .unwrap_or((ms.rem_euclid(1000)) * 1_000_000);
                DateTime::from_timestamp(ms.div_euclid(1000), nanos as u32).map(|t| t.naive_utc())
            });
        Position {
            incrementing: offset.map_get(INCREMENTING_FIELD).and_then(Value::as_i64),
            timestamp,
        }
    }

    pub fn to_offset(&self) -> Value {
        let mut entries = Vec::new();
        if let Some(i) = self.incrementing {
            entries.push((INCREMENTING_FIELD, Value::Int64(i)));
        }
        if let Some(t) = self.timestamp {
            entries.push((
                TIMESTAMP_FIELD,
                Value::Int64(t.and_utc().timestamp_millis()),
            ));
            entries.push((TIMESTAMP_NANOS_FIELD, Value::Int64(t.nanosecond() as i64)));
        }
        Value::string_map(entries)
    }
}

struct Table {
    /// Table name, or the query.
    source: String,
    query: bool,
    partition: Value,
    topic: String,
    position: Position,
    next_poll: Instant,
    /// Declared scales of the decimal columns (table mode).
    scales: Option<HashMap<String, i32>>,
}

#[derive(Default)]
pub struct JdbcSourceTask {
    config: Option<SourceConfig>,
    db: Option<Db>,
    dialect: Option<Dialect>,
    tables: Vec<Table>,
}

impl JdbcSourceTask {
    /// The statement reading the next rows of a table, and its parameters.
    fn statement(&self, t: &Table) -> (String, Vec<SqlValue>) {
        let config = self.config.as_ref().expect("started");
        let d = self.dialect.as_ref().expect("started");
        let from = if t.query {
            format!("({}) AS franzoxide_query", t.source)
        } else {
            d.table(&t.source)
        };
        let base = format!("SELECT * FROM {from}");
        let ts = || {
            let cols: Vec<String> = config
                .timestamp_columns
                .iter()
                .map(|c| d.ident(c))
                .collect();
            if cols.len() == 1 {
                cols[0].clone()
            } else {
                format!("COALESCE({})", cols.join(", "))
            }
        };
        let end = || {
            SqlValue::Timestamp(Some(
                (chrono::Utc::now()
                    - chrono::Duration::from_std(config.timestamp_delay).unwrap_or_default())
                .naive_utc(),
            ))
        };
        let start_ts = || {
            t.position.timestamp.unwrap_or_else(|| {
                config
                    .timestamp_initial
                    .and_then(DateTime::from_timestamp_millis)
                    .unwrap_or_default()
                    .naive_utc()
            })
        };
        let limit = config.batch_max_rows;
        match config.mode {
            SourceMode::Bulk => (base, Vec::new()),
            SourceMode::Incrementing => {
                let inc = d.ident(config.incrementing_column.as_deref().expect("checked"));
                (
                    format!(
                        "{base} WHERE {inc} > {} ORDER BY {inc} ASC LIMIT {limit}",
                        d.placeholder(1)
                    ),
                    vec![SqlValue::I64(Some(t.position.incrementing.unwrap_or(-1)))],
                )
            }
            SourceMode::Timestamp => {
                let ts = ts();
                (
                    format!(
                        "{base} WHERE {ts} > {} AND {ts} < {} ORDER BY {ts} ASC",
                        d.placeholder(1),
                        d.placeholder(2)
                    ),
                    vec![SqlValue::Timestamp(Some(start_ts())), end()],
                )
            }
            SourceMode::TimestampIncrementing => {
                let ts = ts();
                let inc = d.ident(config.incrementing_column.as_deref().expect("checked"));
                let start = SqlValue::Timestamp(Some(start_ts()));
                (
                    format!(
                        "{base} WHERE {ts} < {p1} AND (({ts} = {p2} AND {inc} > {p3}) OR {ts} > {p4}) \
                         ORDER BY {ts} ASC, {inc} ASC LIMIT {limit}",
                        p1 = d.placeholder(1),
                        p2 = d.placeholder(2),
                        p3 = d.placeholder(3),
                        p4 = d.placeholder(4),
                    ),
                    vec![
                        end(),
                        start.clone(),
                        SqlValue::I64(Some(t.position.incrementing.unwrap_or(-1))),
                        start,
                    ],
                )
            }
        }
    }

    fn row_position(&self, row: &Row, previous: &Position) -> ConnectResult<Position> {
        let config = self.config.as_ref().expect("started");
        let mut p = previous.clone();
        if config.mode.uses_incrementing() {
            let col = config.incrementing_column.as_deref().expect("checked");
            p.incrementing = Some(row.get(col).and_then(integer).ok_or_else(|| {
                ConnectError::new(format!(
                    "incrementing column {col} is missing or not an integer"
                ))
            })?);
        }
        if config.mode.uses_timestamp() {
            p.timestamp = config
                .timestamp_columns
                .iter()
                .find_map(|c| match row.get(c) {
                    Some(SqlValue::Timestamp(Some(t))) => Some(*t),
                    Some(SqlValue::Date(Some(d))) => d.and_hms_opt(0, 0, 0),
                    _ => None,
                })
                .or(p.timestamp);
        }
        Ok(p)
    }
}

/// Last segment of a table name: the topic suffix and the schema name.
fn short_name(table: &str) -> &str {
    table.rsplit('.').next().unwrap_or(table)
}

#[async_trait]
impl SourceTask for JdbcSourceTask {
    async fn start(&mut self, ctx: SourceTaskContext, config: ConfigMap) -> ConnectResult<()> {
        let config = SourceConfig::parse(&config)?;
        let db = Db::connect(&config.connection).await?;
        self.dialect = Some(Dialect::new(db.kind(), config.connection.quote));
        let now = Instant::now();
        let sources: Vec<(String, bool)> = match &config.query {
            Some(q) => vec![(q.clone(), true)],
            None => config.tables.iter().map(|t| (t.clone(), false)).collect(),
        };
        self.tables = sources
            .into_iter()
            .map(|(source, query)| {
                let partition = Value::string_map([(
                    if query { "query" } else { "table" },
                    Value::String(source.clone()),
                )]);
                let position = ctx
                    .offset(&partition)
                    .map(|o| Position::from_offset(&o))
                    .unwrap_or_default();
                let topic = if query {
                    config.topic_prefix.clone()
                } else {
                    format!("{}{}", config.topic_prefix, short_name(&source))
                };
                Table {
                    source,
                    query,
                    partition,
                    topic,
                    position,
                    next_poll: now,
                    scales: None,
                }
            })
            .collect();
        tracing::info!(kind = ?db.kind(), mode = ?config.mode, tables = self.tables.len(), "JDBC source task started");
        self.db = Some(db);
        self.config = Some(config);
        Ok(())
    }

    async fn poll(&mut self, _max_records: u32) -> ConnectResult<Vec<ConnectRecord>> {
        let config = self
            .config
            .clone()
            .ok_or_else(|| ConnectError::new("task not started"))?;
        let Some(i) = (0..self.tables.len()).min_by_key(|&i| self.tables[i].next_poll) else {
            tokio::time::sleep(config.poll_interval).await;
            return Ok(Vec::new());
        };
        let due = self.tables[i].next_poll;
        if due > Instant::now() {
            // Short sleeps: the runtime can stop the task in between.
            tokio::time::sleep_until(due.min(Instant::now() + std::time::Duration::from_secs(1)))
                .await;
            return Ok(Vec::new());
        }
        let db = self.db.clone().expect("started");
        if !self.tables[i].query && self.tables[i].scales.is_none() {
            let columns = db
                .columns(&self.tables[i].source)
                .await?
                .unwrap_or_default();
            self.tables[i].scales = Some(
                columns
                    .into_iter()
                    .filter_map(|c| Some((c.name, c.scale?)))
                    .collect(),
            );
        }
        let (sql, params) = self.statement(&self.tables[i]);
        let rows = db.query(&sql, params).await?;
        let table = &self.tables[i];
        let full = config.mode != SourceMode::Bulk
            && config.mode != SourceMode::Timestamp
            && rows.len() >= config.batch_max_rows;

        let mut records = Vec::with_capacity(rows.len());
        let mut position = table.position.clone();
        let mut schema = None;
        for row in &rows {
            let cells = row
                .columns
                .iter()
                .map(|(name, v)| {
                    let scale = table.scales.as_ref().and_then(|s| s.get(name)).copied();
                    from_sql(v, scale).map(|(s, v)| (name.clone(), s, v))
                })
                .collect::<ConnectResult<Vec<_>>>()?;
            let schema = schema
                .get_or_insert_with(|| {
                    cells
                        .iter()
                        .fold(
                            SchemaBuilder::struct_().name(if table.query {
                                "QueryResult"
                            } else {
                                short_name(&table.source)
                            }),
                            |b, (n, s, _)| b.field(n.clone(), s.clone()),
                        )
                        .build()
                })
                .clone();
            let value = Struct::from_values(
                schema.clone(),
                cells.into_iter().map(|(_, _, v)| v).collect(),
            )
            .map_err(|e| ConnectError::new(e.to_string()))?;
            let mut record = ConnectRecord::new(table.topic.clone(), Value::Struct(value));
            record.value_schema = Some(schema);
            if config.mode != SourceMode::Bulk {
                position = self.row_position(row, &position)?;
                record.source_partition = Some(table.partition.clone());
                record.source_offset = Some(position.to_offset());
            }
            records.push(record);
        }
        let table = &mut self.tables[i];
        table.position = position;
        table.next_poll = if full {
            Instant::now()
        } else {
            Instant::now() + config.poll_interval
        };
        Ok(records)
    }

    async fn stop(&mut self) -> ConnectResult<()> {
        if let Some(db) = self.db.take() {
            match db {
                Db::Postgres(p) => p.close().await,
                Db::MySql(p) => p.close().await,
                Db::Sqlite(p) => p.close().await,
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn offsets_keep_nanos() {
        let p = Position {
            incrementing: Some(42),
            timestamp: DateTime::from_timestamp(1_700_000_000, 123_456_789).map(|t| t.naive_utc()),
        };
        let o = p.to_offset();
        assert_eq!(
            o.map_get("timestamp").and_then(Value::as_i64),
            Some(1_700_000_000_123)
        );
        assert_eq!(Position::from_offset(&o), p);
    }
}
