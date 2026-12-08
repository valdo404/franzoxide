//! Group coordination in tables, with the semantics of Kafka's coordinator
//! (and of the in-memory one): a join starts a rebalance, the generation
//! completes once every live member rejoined (or the rebalance timeout
//! expires), heartbeats report rebalances, and members silent for longer
//! than the session timeout are evicted.
//!
//! Every operation is a transaction that locks the group row, loads the
//! group, applies the change in memory and writes back what changed.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use bytes::Bytes;
use franzoxide_backbone::{GroupClient, GroupError, GroupResult, GroupSpec, JoinOutcome};
use sqlx::any::AnyRow;
use sqlx::{Any, Row, Transaction};

use crate::Shared;

#[derive(Debug, Clone, PartialEq)]
struct Group {
    generation: i64,
    rebalancing: bool,
    rebalance_started: i64,
    /// The rebalance started from an empty group (initial delay applies).
    initial: bool,
    leader: String,
    /// Generation whose assignments the leader sent, -1 if none.
    assigned_generation: i64,
}

impl Default for Group {
    fn default() -> Self {
        Group {
            generation: 0,
            rebalancing: false,
            rebalance_started: 0,
            initial: false,
            leader: String::new(),
            assigned_generation: -1,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
struct Member {
    metadata: Vec<u8>,
    last_seen: i64,
    in_generation: bool,
    joining: bool,
    assignment: Option<Vec<u8>>,
}

/// A group as loaded from the tables.
#[derive(Debug, Clone, PartialEq, Default)]
struct State {
    group: Group,
    members: BTreeMap<String, Member>,
}

/// Timeouts of the group, in milliseconds.
#[derive(Debug, Clone, Copy)]
struct Timeouts {
    session: i64,
    rebalance: i64,
    initial_delay: i64,
}

impl State {
    fn in_generation(&self, id: &str) -> bool {
        self.members.get(id).is_some_and(|m| m.in_generation)
    }

    fn joining(&self, id: &str) -> bool {
        self.members.get(id).is_some_and(|m| m.joining)
    }

    fn touch(&mut self, id: &str, now: i64) {
        if let Some(m) = self.members.get_mut(id) {
            m.last_seen = now;
        }
    }

    fn start_rebalance(&mut self, now: i64) {
        if !self.group.rebalancing {
            self.group.rebalancing = true;
            self.group.rebalance_started = now;
            self.group.initial = !self.members.values().any(|m| m.in_generation);
            for m in self.members.values_mut() {
                m.joining = false;
            }
        }
    }

    /// Evicts members silent for longer than the session timeout.
    fn expire(&mut self, now: i64, t: Timeouts) {
        let expired: Vec<String> = self
            .members
            .iter()
            .filter(|(_, m)| now - m.last_seen > t.session)
            .map(|(id, _)| id.clone())
            .collect();
        for id in expired {
            if let Some(m) = self.members.remove(&id)
                && m.in_generation
            {
                self.start_rebalance(now);
            }
        }
    }

    /// Completes the pending rebalance if possible.
    fn try_complete(&mut self, now: i64, t: Timeouts) -> bool {
        if !self.group.rebalancing || !self.members.values().any(|m| m.joining) {
            return false;
        }
        let elapsed = now - self.group.rebalance_started;
        let all_joined = self
            .members
            .values()
            .filter(|m| m.in_generation)
            .all(|m| m.joining)
            && (!self.group.initial || elapsed >= t.initial_delay);
        if !(all_joined || elapsed >= t.rebalance) {
            return false;
        }
        self.group.generation += 1;
        for m in self.members.values_mut() {
            m.in_generation = m.joining;
            m.joining = false;
            m.assignment = None;
        }
        self.group.leader = self
            .members
            .iter()
            .find(|(_, m)| m.in_generation)
            .map(|(id, _)| id.clone())
            .unwrap_or_default();
        self.group.rebalancing = false;
        self.group.assigned_generation = -1;
        true
    }
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as i64)
}

fn retriable(e: sqlx::Error) -> GroupError {
    GroupError::Retriable(format!("state store: {e}"))
}

/// One member of a group whose state lives in a
/// [`SqlStateStore`](crate::SqlStateStore).
pub struct SqlGroupClient {
    shared: Arc<Shared>,
    group_id: String,
    member_id: String,
    timeouts: Timeouts,
}

impl SqlGroupClient {
    pub(crate) fn new(shared: Arc<Shared>, spec: &GroupSpec) -> Self {
        let ms = |d: Duration| d.as_millis() as i64;
        let timeouts = Timeouts {
            session: ms(spec.session_timeout),
            rebalance: ms(spec.rebalance_timeout),
            initial_delay: ms(shared.initial_rebalance_delay.min(spec.rebalance_timeout)),
        };
        SqlGroupClient {
            shared,
            group_id: spec.group_id.clone(),
            member_id: String::new(),
            timeouts,
        }
    }

    pub fn member_id(&self) -> &str {
        &self.member_id
    }

    /// Creates the group row if needed.
    async fn ensure_group(&self) -> GroupResult<()> {
        let s = &self.shared.schema;
        let count = sqlx::query(&s.sql(&format!(
            "SELECT COUNT(*) FROM {} WHERE group_id = ?",
            s.groups
        )))
        .bind(self.group_id.clone())
        .fetch_one(&self.shared.pool)
        .await
        .and_then(|r| r.try_get::<i64, _>(0))
        .map_err(retriable)?;
        if count > 0 {
            return Ok(());
        }
        let g = Group::default();
        let inserted = sqlx::query(&s.sql(&format!(
            "INSERT INTO {} (group_id, generation, rebalancing, rebalance_started, \
             initial_round, leader, assigned_generation) VALUES (?, ?, ?, ?, ?, ?, ?)",
            s.groups
        )))
        .bind(self.group_id.clone())
        .bind(g.generation)
        .bind(g.rebalancing as i64)
        .bind(g.rebalance_started)
        .bind(g.initial as i64)
        .bind(g.leader)
        .bind(g.assigned_generation)
        .execute(&self.shared.pool)
        .await;
        if let Err(e) = inserted {
            // Another member created it meanwhile.
            tracing::debug!(group = %self.group_id, "group row not inserted: {e}");
        }
        Ok(())
    }

    /// Runs `f` on the group in a transaction that locks it, and writes
    /// back what `f` changed.
    async fn with_group<T>(&self, f: impl FnOnce(&mut State) -> T) -> GroupResult<T> {
        let s = &self.shared.schema;
        let mut tx = self.shared.pool.begin().await.map_err(retriable)?;
        let row = sqlx::query(&s.sql(&format!(
            "SELECT generation, rebalancing, rebalance_started, initial_round, leader, \
             assigned_generation FROM {} WHERE group_id = ?{}",
            s.groups,
            s.dialect.for_update()
        )))
        .bind(self.group_id.clone())
        .fetch_optional(&mut *tx)
        .await
        .map_err(retriable)?;
        let Some(row) = row else {
            drop(tx);
            self.ensure_group().await?;
            return Err(GroupError::Retriable("group created, retry".into()));
        };
        let group = Group {
            generation: row.try_get(0).map_err(retriable)?,
            rebalancing: row.try_get::<i64, _>(1).map_err(retriable)? != 0,
            rebalance_started: row.try_get(2).map_err(retriable)?,
            initial: row.try_get::<i64, _>(3).map_err(retriable)? != 0,
            leader: row.try_get(4).map_err(retriable)?,
            assigned_generation: row.try_get(5).map_err(retriable)?,
        };
        let rows = sqlx::query(&s.sql(&format!(
            "SELECT member_id, metadata, last_seen, in_generation, joining, assignment \
             FROM {} WHERE group_id = ?",
            s.members
        )))
        .bind(self.group_id.clone())
        .fetch_all(&mut *tx)
        .await
        .map_err(retriable)?;
        let members = rows
            .iter()
            .map(member)
            .collect::<Result<BTreeMap<_, _>, _>>()
            .map_err(retriable)?;
        let before = State { group, members };
        let mut after = before.clone();
        let out = f(&mut after);
        self.write(&mut tx, &before, &after)
            .await
            .map_err(retriable)?;
        tx.commit().await.map_err(retriable)?;
        Ok(out)
    }

    async fn write(
        &self,
        tx: &mut Transaction<'static, Any>,
        before: &State,
        after: &State,
    ) -> Result<(), sqlx::Error> {
        let s = &self.shared.schema;
        if before.group != after.group {
            let g = &after.group;
            sqlx::query(&s.sql(&format!(
                "UPDATE {} SET generation = ?, rebalancing = ?, rebalance_started = ?, \
                 initial_round = ?, leader = ?, assigned_generation = ? WHERE group_id = ?",
                s.groups
            )))
            .bind(g.generation)
            .bind(g.rebalancing as i64)
            .bind(g.rebalance_started)
            .bind(g.initial as i64)
            .bind(g.leader.clone())
            .bind(g.assigned_generation)
            .bind(self.group_id.clone())
            .execute(&mut **tx)
            .await?;
        }
        for id in before.members.keys() {
            if !after.members.contains_key(id) {
                sqlx::query(&s.sql(&format!(
                    "DELETE FROM {} WHERE group_id = ? AND member_id = ?",
                    s.members
                )))
                .bind(self.group_id.clone())
                .bind(id.clone())
                .execute(&mut **tx)
                .await?;
            }
        }
        for (id, m) in &after.members {
            let query = match before.members.get(id) {
                Some(old) if old == m => continue,
                Some(_) => format!(
                    "UPDATE {} SET metadata = ?, last_seen = ?, in_generation = ?, joining = ?, \
                     assignment = ? WHERE group_id = ? AND member_id = ?",
                    s.members
                ),
                None => format!(
                    "INSERT INTO {} (metadata, last_seen, in_generation, joining, assignment, \
                     group_id, member_id) VALUES (?, ?, ?, ?, ?, ?, ?)",
                    s.members
                ),
            };
            sqlx::query(&s.sql(&query))
                .bind(m.metadata.clone())
                .bind(m.last_seen)
                .bind(m.in_generation as i64)
                .bind(m.joining as i64)
                .bind(m.assignment.clone())
                .bind(self.group_id.clone())
                .bind(id.clone())
                .execute(&mut **tx)
                .await?;
        }
        Ok(())
    }

    /// Like [`with_group`](Self::with_group), retrying transient failures
    /// (a group row created by this call, a deadlock) a few times.
    async fn transact<T>(&self, f: impl Fn(&mut State) -> T) -> GroupResult<T> {
        let mut attempt = 0;
        loop {
            match self.with_group(&f).await {
                Err(GroupError::Retriable(e)) if attempt < 5 => {
                    attempt += 1;
                    tracing::debug!(group = %self.group_id, "retrying group operation: {e}");
                    tokio::time::sleep(self.shared.poll_interval).await;
                }
                other => return other,
            }
        }
    }
}

fn member(row: &AnyRow) -> Result<(String, Member), sqlx::Error> {
    Ok((
        row.try_get(0)?,
        Member {
            metadata: row.try_get(1)?,
            last_seen: row.try_get(2)?,
            in_generation: row.try_get::<i64, _>(3)? != 0,
            joining: row.try_get::<i64, _>(4)? != 0,
            assignment: row.try_get(5)?,
        },
    ))
}

enum Joined {
    Done(JoinOutcome),
    Evicted,
    Waiting,
}

enum Synced {
    Done(Bytes),
    Rebalance,
    Waiting,
}

#[async_trait]
impl GroupClient for SqlGroupClient {
    async fn join(&mut self, metadata: Bytes) -> GroupResult<JoinOutcome> {
        if self.member_id.is_empty() {
            self.member_id = format!("member-{}", uuid::Uuid::new_v4());
        }
        let me = self.member_id.clone();
        let metadata = metadata.to_vec();
        self.transact(|st| {
            let now = now_ms();
            st.start_rebalance(now);
            let m = st.members.entry(me.clone()).or_insert_with(|| Member {
                metadata: Vec::new(),
                last_seen: now,
                in_generation: false,
                joining: false,
                assignment: None,
            });
            m.metadata = metadata.clone();
            m.last_seen = now;
            m.joining = true;
        })
        .await?;
        let t = self.timeouts;
        loop {
            let joined = self
                .transact(|st| {
                    let now = now_ms();
                    st.touch(&me, now);
                    st.expire(now, t);
                    st.try_complete(now, t);
                    if !st.group.rebalancing && st.in_generation(&me) {
                        let leader = st.group.leader.clone();
                        return Joined::Done(JoinOutcome {
                            generation: st.group.generation as i32,
                            member_id: me.clone(),
                            members: if leader == me {
                                st.members
                                    .iter()
                                    .filter(|(_, m)| m.in_generation)
                                    .map(|(id, m)| (id.clone(), Bytes::from(m.metadata.clone())))
                                    .collect()
                            } else {
                                Vec::new()
                            },
                            leader_id: leader,
                        });
                    }
                    if !st.joining(&me) && (!st.group.rebalancing || !st.members.contains_key(&me))
                    {
                        return Joined::Evicted;
                    }
                    Joined::Waiting
                })
                .await?;
            match joined {
                Joined::Done(outcome) => return Ok(outcome),
                Joined::Evicted => {
                    self.member_id.clear();
                    return Err(GroupError::UnknownMember);
                }
                Joined::Waiting => tokio::time::sleep(self.shared.poll_interval).await,
            }
        }
    }

    async fn sync(
        &mut self,
        generation: i32,
        assignments: Vec<(String, Bytes)>,
    ) -> GroupResult<Bytes> {
        let me = self.member_id.clone();
        let generation = generation as i64;
        let assignments: BTreeMap<String, Vec<u8>> = assignments
            .into_iter()
            .map(|(id, a)| (id, a.to_vec()))
            .collect();
        let current = self
            .transact(|st| {
                st.touch(&me, now_ms());
                if st.group.rebalancing || st.group.generation != generation {
                    return false;
                }
                if st.group.leader == me {
                    for (id, m) in st.members.iter_mut() {
                        if m.in_generation {
                            m.assignment = Some(assignments.get(id).cloned().unwrap_or_default());
                        }
                    }
                    st.group.assigned_generation = generation;
                }
                true
            })
            .await?;
        if !current {
            return Err(GroupError::Rebalance);
        }
        loop {
            let synced = self
                .transact(|st| {
                    st.touch(&me, now_ms());
                    if st.group.rebalancing || st.group.generation != generation {
                        return Synced::Rebalance;
                    }
                    if st.group.assigned_generation == generation {
                        let mine = st
                            .members
                            .get(&me)
                            .and_then(|m| m.assignment.clone())
                            .unwrap_or_default();
                        return Synced::Done(Bytes::from(mine));
                    }
                    Synced::Waiting
                })
                .await?;
            match synced {
                Synced::Done(a) => return Ok(a),
                Synced::Rebalance => return Err(GroupError::Rebalance),
                Synced::Waiting => tokio::time::sleep(self.shared.poll_interval).await,
            }
        }
    }

    async fn heartbeat(&mut self, generation: i32) -> GroupResult<()> {
        let me = self.member_id.clone();
        let t = self.timeouts;
        let result = self
            .transact(|st| {
                let now = now_ms();
                st.touch(&me, now);
                st.expire(now, t);
                if !st.in_generation(&me) && !st.joining(&me) {
                    Err(GroupError::UnknownMember)
                } else if st.group.rebalancing || st.group.generation != generation as i64 {
                    Err(GroupError::Rebalance)
                } else {
                    Ok(())
                }
            })
            .await?;
        if matches!(result, Err(GroupError::UnknownMember)) {
            self.member_id.clear();
        }
        result
    }

    async fn leave(&mut self) -> GroupResult<()> {
        if self.member_id.is_empty() {
            return Ok(());
        }
        let me = self.member_id.clone();
        self.transact(|st| {
            if let Some(m) = st.members.remove(&me)
                && m.in_generation
                && st.members.values().any(|m| m.in_generation)
            {
                st.start_rebalance(now_ms());
            }
        })
        .await?;
        self.member_id.clear();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const T: Timeouts = Timeouts {
        session: 300,
        rebalance: 2000,
        initial_delay: 100,
    };

    fn join(st: &mut State, id: &str, now: i64) {
        st.start_rebalance(now);
        st.members.insert(
            id.to_owned(),
            Member {
                metadata: id.as_bytes().to_vec(),
                last_seen: now,
                in_generation: st.in_generation(id),
                joining: true,
                assignment: None,
            },
        );
    }

    #[test]
    fn first_generation_waits_for_the_initial_delay() {
        let mut st = State::default();
        join(&mut st, "a", 0);
        assert!(!st.try_complete(50, T));
        join(&mut st, "b", 60);
        assert!(st.try_complete(120, T));
        assert_eq!(st.group.generation, 1);
        assert_eq!(st.group.leader, "a");
        assert!(st.in_generation("a") && st.in_generation("b"));
    }

    #[test]
    fn rebalance_waits_for_every_member_or_the_timeout() {
        let mut st = State::default();
        join(&mut st, "a", 0);
        join(&mut st, "b", 0);
        assert!(st.try_complete(200, T));
        join(&mut st, "c", 1000);
        assert!(!st.try_complete(1001, T));
        join(&mut st, "a", 1002);
        assert!(!st.try_complete(1003, T));
        // b never rejoins: dropped at the rebalance timeout.
        st.touch("b", 2900);
        assert!(st.try_complete(3001, T));
        assert_eq!(st.group.generation, 2);
        assert!(!st.in_generation("b"));
    }

    #[test]
    fn silent_members_are_evicted() {
        let mut st = State::default();
        join(&mut st, "a", 0);
        join(&mut st, "b", 0);
        assert!(st.try_complete(200, T));
        st.touch("a", 450);
        st.expire(450, T);
        assert!(!st.members.contains_key("b"));
        assert!(st.group.rebalancing);
    }
}
