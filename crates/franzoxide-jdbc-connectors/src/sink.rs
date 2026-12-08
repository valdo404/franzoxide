//! JDBC sink: writes struct records to tables, with insert, upsert or
//! update statements, deletes on tombstones, and table creation and
//! evolution, as the Confluent JDBC sink
//! (`io.confluent.connect.jdbc.JdbcSinkConnector`).
//!
//! Each `put` runs in transactions of at most `batch.size` statements, and
//! returns once they are committed. With `insert.mode=upsert`, replays after
//! a failure rewrite the same rows.

use std::collections::{HashMap, HashSet};

use async_trait::async_trait;
use franzoxide_config::ConfigMap;
use franzoxide_connect_data::{ConnectRecord, Schema, SchemaRef, Value};
use franzoxide_plugin_sdk::*;

use crate::config::{InsertMode, PkMode, SinkConfig};
use crate::convert::to_sql;
use crate::db::{Db, Statement};
use crate::dialect::{Column, Dialect};

pub const CLASS: &str = "io.confluent.connect.jdbc.JdbcSinkConnector";

/// Column names of `pk.mode=kafka`.
pub const KAFKA_PK: [&str; 3] = ["__connect_topic", "__connect_partition", "__connect_offset"];

pub fn descriptor() -> ConnectorDescriptor {
    ConnectorDescriptor {
        class_name: CLASS.into(),
        aliases: vec!["JdbcSink".into()],
        connector_type: ConnectorType::Sink,
        version: env!("CARGO_PKG_VERSION").into(),
        config_keys: crate::config::sink_keys(),
    }
}

/// The columns and values of one record.
#[derive(Debug)]
pub struct Fields {
    pub keys: Vec<(String, SchemaRef, Value)>,
    pub values: Vec<(String, SchemaRef, Value)>,
}

fn fail(m: impl Into<String>) -> ConnectError {
    ConnectError::new(m.into())
}

fn struct_fields(
    what: &str,
    schema: Option<&SchemaRef>,
    value: &Value,
) -> ConnectResult<Vec<(String, SchemaRef, Value)>> {
    let (Some(schema), Value::Struct(s)) = (schema, value) else {
        return Err(fail(format!(
            "the JDBC sink needs {what}s that are structs with a schema (got {})",
            value.type_name()
        )));
    };
    Ok(schema
        .fields
        .iter()
        .zip(s.values())
        .map(|(f, v)| (f.name.clone(), f.schema.clone(), v.clone()))
        .collect())
}

/// Splits a record into key and value columns, by `pk.mode`.
pub fn fields(config: &SinkConfig, record: &ConnectRecord) -> ConnectResult<Fields> {
    let pick = |all: Vec<(String, SchemaRef, Value)>, names: &[String]| {
        names
            .iter()
            .map(|n| {
                all.iter()
                    .find(|(f, _, _)| f == n)
                    .cloned()
                    .ok_or_else(|| fail(format!("pk.fields: no field {n}")))
            })
            .collect::<ConnectResult<Vec<_>>>()
    };
    let mut values = if record.value.is_null() {
        Vec::new()
    } else {
        struct_fields("record value", record.value_schema.as_ref(), &record.value)?
    };
    if !config.fields.is_empty() {
        values.retain(|(n, _, _)| config.fields.contains(n));
    }
    let keys = match config.pk_mode {
        PkMode::None => Vec::new(),
        PkMode::Kafka => {
            let names: Vec<String> = if config.pk_fields.is_empty() {
                KAFKA_PK.iter().map(|s| s.to_string()).collect()
            } else if config.pk_fields.len() == 3 {
                config.pk_fields.clone()
            } else {
                return Err(fail(
                    "pk.mode=kafka needs three pk.fields (topic, partition, offset)",
                ));
            };
            vec![
                (
                    names[0].clone(),
                    Schema::string(),
                    Value::String(record.topic.clone()),
                ),
                (
                    names[1].clone(),
                    Schema::int32(),
                    Value::Int32(record.kafka_partition.unwrap_or_default()),
                ),
                (
                    names[2].clone(),
                    Schema::int64(),
                    Value::Int64(record.kafka_offset),
                ),
            ]
        }
        PkMode::RecordKey => match record.key_schema.as_ref() {
            Some(s) if s.is_struct() => {
                let all = struct_fields("record key", Some(s), &record.key)?;
                if config.pk_fields.is_empty() {
                    all
                } else {
                    pick(all, &config.pk_fields)?
                }
            }
            Some(s) => {
                let [name] = config.pk_fields.as_slice() else {
                    return Err(fail(
                        "pk.mode=record_key with a primitive key needs one pk.fields name",
                    ));
                };
                vec![(name.clone(), s.clone(), record.key.clone())]
            }
            None => return Err(fail("pk.mode=record_key needs records with a key schema")),
        },
        PkMode::RecordValue if config.pk_fields.is_empty() => values.clone(),
        PkMode::RecordValue => pick(values.clone(), &config.pk_fields)?,
    };
    // A key column is written once, from the key.
    values.retain(|(n, _, _)| !keys.iter().any(|(k, _, _)| k == n));
    Ok(Fields { keys, values })
}

#[derive(Default)]
pub struct JdbcSinkConnector {
    config: ConfigMap,
}

#[async_trait]
impl Connector for JdbcSinkConnector {
    async fn start(&mut self, _ctx: ConnectorContext, config: ConfigMap) -> ConnectResult<()> {
        SinkConfig::parse(&config)?;
        self.config = config;
        Ok(())
    }

    async fn task_configs(&mut self, max_tasks: u32) -> ConnectResult<Vec<ConfigMap>> {
        Ok(replicate_config(&self.config, max_tasks))
    }

    async fn stop(&mut self) -> ConnectResult<()> {
        Ok(())
    }
}

#[derive(Default)]
pub struct JdbcSinkTask {
    config: Option<SinkConfig>,
    db: Option<Db>,
    dialect: Option<Dialect>,
    /// Known columns of each table.
    tables: HashMap<String, HashSet<String>>,
}

impl JdbcSinkTask {
    /// Creates the table or adds the missing columns, as allowed.
    async fn ensure_table(&mut self, table: &str, fields: &Fields) -> ConnectResult<()> {
        let (Some(config), Some(db), Some(dialect)) = (&self.config, &self.db, &self.dialect)
        else {
            return Err(fail("task not started"));
        };
        let wanted = || {
            fields
                .keys
                .iter()
                .map(|(n, s, _)| Column {
                    name: n.clone(),
                    schema: s.clone(),
                    key: true,
                })
                .chain(fields.values.iter().map(|(n, s, _)| Column {
                    name: n.clone(),
                    schema: s.clone(),
                    key: false,
                }))
        };
        if let Some(known) = self.tables.get(table)
            && wanted().all(|c| known.contains(&c.name))
        {
            return Ok(());
        }
        let existing = db.columns(table).await?;
        let mut statements = Vec::new();
        let known: HashSet<String> = match existing {
            None if config.auto_create => {
                let columns: Vec<Column> = wanted().collect();
                statements.push(dialect.create_table(table, &columns)?);
                columns.into_iter().map(|c| c.name).collect()
            }
            None => {
                return Err(fail(format!(
                    "table {table} is missing and auto.create is disabled"
                )));
            }
            Some(columns) => {
                let mut known: HashSet<String> = columns.into_iter().map(|c| c.name).collect();
                for c in wanted() {
                    if known.contains(&c.name) {
                        continue;
                    }
                    if !config.auto_evolve {
                        return Err(fail(format!(
                            "table {table} has no column {} and auto.evolve is disabled",
                            c.name
                        )));
                    }
                    statements.push(dialect.add_column(table, &c)?);
                    known.insert(c.name);
                }
                known
            }
        };
        if !statements.is_empty() {
            tracing::info!(table, ?statements, "changing the table");
            db.execute(
                statements
                    .into_iter()
                    .map(|sql| Statement {
                        sql,
                        params: Vec::new(),
                    })
                    .collect(),
            )
            .await?;
        }
        self.tables.insert(table.to_owned(), known);
        Ok(())
    }

    fn statement(&self, table: &str, fields: Fields, delete: bool) -> ConnectResult<Statement> {
        let config = self.config.as_ref().expect("started");
        let dialect = self.dialect.as_ref().expect("started");
        let keys: Vec<&str> = fields.keys.iter().map(|(n, _, _)| n.as_str()).collect();
        let others: Vec<&str> = fields.values.iter().map(|(n, _, _)| n.as_str()).collect();
        let sql = |(_, s, v): &(String, SchemaRef, Value)| to_sql(s, v);
        let key_params = fields.keys.iter().map(sql);
        let value_params = fields.values.iter().map(sql);
        Ok(if delete {
            Statement {
                sql: dialect.delete(table, &keys),
                params: key_params.collect::<ConnectResult<_>>()?,
            }
        } else {
            match config.insert_mode {
                InsertMode::Insert => {
                    let all: Vec<&str> = keys.iter().chain(&others).copied().collect();
                    Statement {
                        sql: dialect.insert(table, &all),
                        params: key_params
                            .chain(value_params)
                            .collect::<ConnectResult<_>>()?,
                    }
                }
                InsertMode::Upsert => Statement {
                    sql: dialect.upsert(table, &keys, &others),
                    params: key_params
                        .chain(value_params)
                        .collect::<ConnectResult<_>>()?,
                },
                InsertMode::Update => Statement {
                    sql: dialect.update(table, &keys, &others),
                    params: value_params
                        .chain(key_params)
                        .collect::<ConnectResult<_>>()?,
                },
            }
        })
    }
}

#[async_trait]
impl SinkTask for JdbcSinkTask {
    async fn start(&mut self, _context: SinkTaskContext, config: ConfigMap) -> ConnectResult<()> {
        let config = SinkConfig::parse(&config)?;
        let db = Db::connect(&config.connection).await?;
        self.dialect = Some(Dialect::new(db.kind(), config.connection.quote));
        tracing::info!(kind = ?db.kind(), mode = ?config.insert_mode, "JDBC sink task started");
        self.db = Some(db);
        self.config = Some(config);
        self.tables.clear();
        Ok(())
    }

    async fn put(&mut self, records: Vec<ConnectRecord>) -> ConnectResult<()> {
        let Some(config) = self.config.clone() else {
            return Err(fail("task not started"));
        };
        let mut batch = Vec::new();
        for record in &records {
            let tombstone = record.value.is_null();
            if tombstone && !config.delete_enabled {
                continue;
            }
            let table = config.table_for(&record.topic);
            let fields = fields(&config, record)?;
            if !tombstone {
                self.ensure_table(&table, &fields).await?;
            }
            if !tombstone && config.insert_mode == InsertMode::Update && fields.values.is_empty() {
                continue;
            }
            batch.push(self.statement(&table, fields, tombstone)?);
            if batch.len() >= config.batch_size {
                let db = self.db.as_ref().expect("started");
                db.execute(std::mem::take(&mut batch)).await?;
            }
        }
        if !batch.is_empty() {
            self.db.as_ref().expect("started").execute(batch).await?;
        }
        Ok(())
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
