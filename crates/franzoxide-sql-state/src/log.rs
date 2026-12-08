//! Internal logs in a table: records numbered by a per-log counter.

use std::sync::Arc;

use async_trait::async_trait;
use franzoxide_backbone::{BackboneResult, LogPosition, LogRecord, TopicLog};
use sqlx::Row;

use crate::{Shared, sql_error};

/// Registers a log (its counter) if it does not exist.
pub(crate) async fn create(shared: &Shared, name: &str) -> BackboneResult<()> {
    let s = &shared.schema;
    let exists = |shared: &Shared| {
        let q = s.sql(&format!(
            "SELECT COUNT(*) FROM {} WHERE log_name = ?",
            s.logs
        ));
        let pool = shared.pool.clone();
        let name = name.to_owned();
        async move {
            sqlx::query(&q)
                .bind(name)
                .fetch_one(&pool)
                .await
                .and_then(|r| r.try_get::<i64, _>(0))
                .map(|n| n > 0)
                .map_err(sql_error)
        }
    };
    if exists(shared).await? {
        return Ok(());
    }
    let insert = s.sql(&format!(
        "INSERT INTO {} (log_name, next_seq) VALUES (?, 0)",
        s.logs
    ));
    if let Err(e) = sqlx::query(&insert)
        .bind(name.to_owned())
        .execute(&shared.pool)
        .await
    {
        // Created meanwhile by another worker.
        if !exists(shared).await? {
            return Err(sql_error(e));
        }
    }
    Ok(())
}

/// One internal log of a [`SqlStateStore`](crate::SqlStateStore). It has a
/// single partition, 0, whose offsets are the sequence numbers.
pub struct SqlLog {
    shared: Arc<Shared>,
    name: String,
}

impl SqlLog {
    pub(crate) fn new(shared: Arc<Shared>, name: &str) -> Self {
        SqlLog {
            shared,
            name: name.to_owned(),
        }
    }
}

#[async_trait]
impl TopicLog for SqlLog {
    fn topic(&self) -> &str {
        &self.name
    }

    async fn send(&self, key: Vec<u8>, value: Option<Vec<u8>>) -> BackboneResult<()> {
        let s = &self.shared.schema;
        let mut tx = self.shared.pool.begin().await.map_err(sql_error)?;
        // The counter row stays locked until the commit: writers of a log
        // commit in sequence order.
        sqlx::query(&s.sql(&format!(
            "UPDATE {} SET next_seq = next_seq + 1 WHERE log_name = ?",
            s.logs
        )))
        .bind(self.name.clone())
        .execute(&mut *tx)
        .await
        .map_err(sql_error)?;
        let seq = sqlx::query(&s.sql(&format!(
            "SELECT next_seq FROM {} WHERE log_name = ?",
            s.logs
        )))
        .bind(self.name.clone())
        .fetch_one(&mut *tx)
        .await
        .and_then(|r| r.try_get::<i64, _>(0))
        .map_err(sql_error)?
            - 1;
        sqlx::query(&s.sql(&format!(
            "INSERT INTO {} (log_name, seq, record_key, record_value) VALUES (?, ?, ?, ?)",
            s.records
        )))
        .bind(self.name.clone())
        .bind(seq)
        .bind(key.clone())
        .bind(value)
        .execute(&mut *tx)
        .await
        .map_err(sql_error)?;
        // Compaction: the latest record of a key is enough.
        sqlx::query(&s.sql(&format!(
            "DELETE FROM {} WHERE log_name = ? AND record_key = ? AND seq < ?",
            s.records
        )))
        .bind(self.name.clone())
        .bind(key)
        .bind(seq)
        .execute(&mut *tx)
        .await
        .map_err(sql_error)?;
        tx.commit().await.map_err(sql_error)
    }

    async fn read_to_end(&self, position: &mut LogPosition) -> BackboneResult<Vec<LogRecord>> {
        let s = &self.shared.schema;
        let from = position.get(&0).copied().unwrap_or(0);
        let rows = sqlx::query(&s.sql(&format!(
            "SELECT seq, record_key, record_value FROM {} \
             WHERE log_name = ? AND seq >= ? ORDER BY seq",
            s.records
        )))
        .bind(self.name.clone())
        .bind(from)
        .fetch_all(&self.shared.pool)
        .await
        .map_err(sql_error)?;
        let mut records = Vec::with_capacity(rows.len());
        for row in rows {
            let offset: i64 = row.try_get(0).map_err(sql_error)?;
            records.push(LogRecord {
                partition: 0,
                offset,
                key: Some(row.try_get(1).map_err(sql_error)?),
                value: row.try_get(2).map_err(sql_error)?,
            });
            position.insert(0, offset + 1);
        }
        Ok(records)
    }
}
