//! SQL of each database: identifiers, placeholders, column types, and the
//! insert, upsert, update and delete statements.

use franzoxide_connect_data::{Schema, SchemaType, logical};
use franzoxide_plugin_sdk::{ConnectError, ConnectResult};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Postgres,
    MySql,
    Sqlite,
}

/// A column of a sink table: its name and the Connect schema of its values.
#[derive(Debug, Clone)]
pub struct Column {
    pub name: String,
    pub schema: franzoxide_connect_data::SchemaRef,
    pub key: bool,
}

#[derive(Debug, Clone, Copy)]
pub struct Dialect {
    pub kind: Kind,
    pub quote: bool,
}

impl Dialect {
    pub fn new(kind: Kind, quote: bool) -> Self {
        Dialect { kind, quote }
    }

    pub fn ident(&self, name: &str) -> String {
        if !self.quote {
            return name.to_owned();
        }
        match self.kind {
            Kind::MySql => format!("`{}`", name.replace('`', "``")),
            _ => format!("\"{}\"", name.replace('"', "\"\"")),
        }
    }

    /// `schema.table` → `"schema"."table"`.
    pub fn table(&self, name: &str) -> String {
        name.split('.')
            .map(|p| self.ident(p))
            .collect::<Vec<_>>()
            .join(".")
    }

    /// Placeholder of the n-th parameter, from 1.
    pub fn placeholder(&self, n: usize) -> String {
        match self.kind {
            Kind::Postgres => format!("${n}"),
            _ => "?".to_owned(),
        }
    }

    fn placeholders(&self, from: usize, count: usize) -> Vec<String> {
        (from..from + count).map(|n| self.placeholder(n)).collect()
    }

    /// Column type for a Connect schema (`auto.create`, `auto.evolve`).
    pub fn sql_type(&self, schema: &Schema, key: bool) -> ConnectResult<String> {
        use Kind::*;
        let k = self.kind;
        if let Some(name) = logical::logical_name(schema) {
            return Ok(match (name, k) {
                // SQLite has no exact decimal type: the text keeps the digits.
                (logical::DECIMAL, Sqlite) => "TEXT".into(),
                // A declared scale lets the source read the column back as
                // a Decimal of the same scale.
                (logical::DECIMAL, MySql | Postgres) => {
                    let scale = logical::decimal_scale(schema).unwrap_or(0).clamp(0, 30);
                    format!("DECIMAL(65,{scale})")
                }
                (logical::DATE, _) => "DATE".into(),
                (logical::TIME, MySql) => "TIME(3)".into(),
                (logical::TIME, _) => "TIME".into(),
                (logical::TIMESTAMP, MySql) => "DATETIME(3)".into(),
                (logical::TIMESTAMP, Sqlite) => "DATETIME".into(),
                (logical::TIMESTAMP, Postgres) => "TIMESTAMP".into(),
                _ => unreachable!(),
            });
        }
        Ok(match (schema.schema_type, k) {
            (SchemaType::Int8, Postgres) => "SMALLINT".into(),
            (SchemaType::Int8, MySql) => "TINYINT".into(),
            (SchemaType::Int16, Postgres | MySql) => "SMALLINT".into(),
            (SchemaType::Int32, Postgres | MySql) => "INT".into(),
            (SchemaType::Int64, Postgres | MySql) => "BIGINT".into(),
            (
                SchemaType::Int8 | SchemaType::Int16 | SchemaType::Int32 | SchemaType::Int64,
                Sqlite,
            ) => "INTEGER".into(),
            (SchemaType::Float32, Postgres) => "REAL".into(),
            (SchemaType::Float32, MySql) => "FLOAT".into(),
            (SchemaType::Float64, Postgres) => "DOUBLE PRECISION".into(),
            (SchemaType::Float64, MySql) => "DOUBLE".into(),
            (SchemaType::Float32 | SchemaType::Float64, Sqlite) => "REAL".into(),
            (SchemaType::Boolean, Postgres | MySql) => "BOOLEAN".into(),
            (SchemaType::Boolean, Sqlite) => "INTEGER".into(),
            (SchemaType::String, MySql) if key => "VARCHAR(256)".into(),
            (SchemaType::String, _) => "TEXT".into(),
            (SchemaType::Bytes, Postgres) => "BYTEA".into(),
            (SchemaType::Bytes, MySql) if key => "VARBINARY(256)".into(),
            (SchemaType::Bytes, _) => "BLOB".into(),
            (SchemaType::Array | SchemaType::Map | SchemaType::Struct, Postgres) => "JSONB".into(),
            (SchemaType::Array | SchemaType::Map | SchemaType::Struct, MySql) => "JSON".into(),
            (SchemaType::Array | SchemaType::Map | SchemaType::Struct, Sqlite) => "TEXT".into(),
        })
    }

    fn column_def(&self, c: &Column) -> ConnectResult<String> {
        let nullable = !c.key && (c.schema.optional || c.schema.default_value.is_some());
        Ok(format!(
            "{} {}{}",
            self.ident(&c.name),
            self.sql_type(&c.schema, c.key)?,
            if nullable { " NULL" } else { " NOT NULL" }
        ))
    }

    pub fn create_table(&self, table: &str, columns: &[Column]) -> ConnectResult<String> {
        let mut defs = columns
            .iter()
            .map(|c| self.column_def(c))
            .collect::<ConnectResult<Vec<_>>>()?;
        let keys: Vec<_> = columns
            .iter()
            .filter(|c| c.key)
            .map(|c| self.ident(&c.name))
            .collect();
        if !keys.is_empty() {
            defs.push(format!("PRIMARY KEY({})", keys.join(", ")));
        }
        Ok(format!(
            "CREATE TABLE {} (\n  {}\n)",
            self.table(table),
            defs.join(",\n  ")
        ))
    }

    /// Added columns must be nullable (or have a default), as in Kafka
    /// Connect: existing rows get NULL.
    pub fn add_column(&self, table: &str, column: &Column) -> ConnectResult<String> {
        if !(column.schema.optional || column.schema.default_value.is_some()) {
            return Err(ConnectError::new(format!(
                "cannot add the required column {} to {table}: auto.evolve only adds optional columns",
                column.name
            )));
        }
        Ok(format!(
            "ALTER TABLE {} ADD {}",
            self.table(table),
            self.column_def(column)?
        ))
    }

    fn names(&self, columns: &[&str]) -> String {
        columns
            .iter()
            .map(|c| self.ident(c))
            .collect::<Vec<_>>()
            .join(", ")
    }

    pub fn insert(&self, table: &str, columns: &[&str]) -> String {
        format!(
            "INSERT INTO {} ({}) VALUES ({})",
            self.table(table),
            self.names(columns),
            self.placeholders(1, columns.len()).join(", ")
        )
    }

    /// Insert, or update the non key columns on a key conflict.
    pub fn upsert(&self, table: &str, keys: &[&str], others: &[&str]) -> String {
        let all: Vec<&str> = keys.iter().chain(others).copied().collect();
        let insert = self.insert(table, &all);
        match self.kind {
            Kind::Postgres | Kind::Sqlite => {
                let excluded = if self.kind == Kind::Postgres {
                    "EXCLUDED"
                } else {
                    "excluded"
                };
                let action = if others.is_empty() {
                    "DO NOTHING".to_owned()
                } else {
                    format!(
                        "DO UPDATE SET {}",
                        others
                            .iter()
                            .map(|c| format!("{0}={excluded}.{0}", self.ident(c)))
                            .collect::<Vec<_>>()
                            .join(", ")
                    )
                };
                format!("{insert} ON CONFLICT ({}) {action}", self.names(keys))
            }
            Kind::MySql => {
                // Without other columns, a no-op assignment keeps the row.
                let updates: Vec<_> = if others.is_empty() {
                    keys.iter()
                        .map(|c| format!("{0}={0}", self.ident(c)))
                        .collect()
                } else {
                    others
                        .iter()
                        .map(|c| format!("{0}=VALUES({0})", self.ident(c)))
                        .collect()
                };
                format!("{insert} ON DUPLICATE KEY UPDATE {}", updates.join(", "))
            }
        }
    }

    /// Parameters: the non key columns, then the keys.
    pub fn update(&self, table: &str, keys: &[&str], others: &[&str]) -> String {
        let set: Vec<_> = others
            .iter()
            .enumerate()
            .map(|(i, c)| format!("{}={}", self.ident(c), self.placeholder(i + 1)))
            .collect();
        format!(
            "UPDATE {} SET {} WHERE {}",
            self.table(table),
            set.join(", "),
            self.key_condition(keys, others.len() + 1)
        )
    }

    pub fn delete(&self, table: &str, keys: &[&str]) -> String {
        format!(
            "DELETE FROM {} WHERE {}",
            self.table(table),
            self.key_condition(keys, 1)
        )
    }

    fn key_condition(&self, keys: &[&str], from: usize) -> String {
        keys.iter()
            .enumerate()
            .map(|(i, c)| format!("{}={}", self.ident(c), self.placeholder(from + i)))
            .collect::<Vec<_>>()
            .join(" AND ")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use franzoxide_connect_data::Schema as S;

    #[test]
    fn writes_statements() {
        let pg = Dialect::new(Kind::Postgres, true);
        assert_eq!(
            pg.upsert("public.orders", &["id"], &["qty", "note"]),
            r#"INSERT INTO "public"."orders" ("id", "qty", "note") VALUES ($1, $2, $3) ON CONFLICT ("id") DO UPDATE SET "qty"=EXCLUDED."qty", "note"=EXCLUDED."note""#
        );
        assert_eq!(
            pg.update("orders", &["id"], &["qty"]),
            r#"UPDATE "orders" SET "qty"=$1 WHERE "id"=$2"#
        );
        let my = Dialect::new(Kind::MySql, true);
        assert_eq!(
            my.upsert("orders", &["id"], &["qty"]),
            "INSERT INTO `orders` (`id`, `qty`) VALUES (?, ?) ON DUPLICATE KEY UPDATE `qty`=VALUES(`qty`)"
        );
        let lite = Dialect::new(Kind::Sqlite, false);
        assert_eq!(
            lite.delete("orders", &["a", "b"]),
            "DELETE FROM orders WHERE a=? AND b=?"
        );
    }

    #[test]
    fn creates_tables() {
        let my = Dialect::new(Kind::MySql, true);
        let cols = vec![
            Column {
                name: "id".into(),
                schema: S::string(),
                key: true,
            },
            Column {
                name: "amount".into(),
                schema: logical::decimal_builder(2).optional().build(),
                key: false,
            },
            Column {
                name: "at".into(),
                schema: logical::timestamp_builder().build(),
                key: false,
            },
        ];
        assert_eq!(
            my.create_table("orders", &cols).unwrap(),
            "CREATE TABLE `orders` (\n  `id` VARCHAR(256) NOT NULL,\n  `amount` DECIMAL(65,2) NULL,\n  `at` DATETIME(3) NOT NULL,\n  PRIMARY KEY(`id`)\n)"
        );
        assert!(my.add_column("orders", &cols[2]).is_err());
        assert_eq!(
            my.add_column("orders", &cols[1]).unwrap(),
            "ALTER TABLE `orders` ADD `amount` DECIMAL(65,2) NULL"
        );
    }
}
