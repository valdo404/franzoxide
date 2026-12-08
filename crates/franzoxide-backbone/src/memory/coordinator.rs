//! In-memory group coordinator with the semantics of Kafka's: a join starts
//! a rebalance, the generation completes once every live member rejoined
//! (or the rebalance timeout expires), heartbeats report rebalances, and
//! members that stop heartbeating are evicted after the session timeout.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use tokio::sync::watch;
use tokio::time::Instant;

use crate::group::{GroupClient, GroupError, GroupResult, JoinOutcome};

#[derive(Default)]
struct State {
    generation: i32,
    /// Members of the current generation.
    members: BTreeMap<String, Bytes>,
    /// Members that joined the pending rebalance.
    joining: BTreeMap<String, Bytes>,
    rebalancing: bool,
    rebalance_started: Option<Instant>,
    /// The rebalance started from an empty group (initial delay applies).
    initial: bool,
    leader: String,
    assignments: Option<(i32, BTreeMap<String, Bytes>)>,
    last_seen: BTreeMap<String, Instant>,
    next_id: u64,
}

struct Shared {
    state: Mutex<State>,
    changed: watch::Sender<u64>,
    session_timeout: Duration,
    rebalance_timeout: Duration,
    initial_delay: Duration,
}

/// Like `group.initial.rebalance.delay.ms`: lets members starting together
/// land in the same first generation.
const INITIAL_REBALANCE_DELAY: Duration = Duration::from_millis(100);

/// A coordinator shared by the members of one group.
#[derive(Clone)]
pub struct MemoryCoordinator {
    shared: Arc<Shared>,
}

impl MemoryCoordinator {
    pub fn new(session_timeout: Duration, rebalance_timeout: Duration) -> Self {
        let (changed, _) = watch::channel(0);
        MemoryCoordinator {
            shared: Arc::new(Shared {
                state: Mutex::new(State::default()),
                changed,
                session_timeout,
                rebalance_timeout,
                initial_delay: INITIAL_REBALANCE_DELAY.min(rebalance_timeout),
            }),
        }
    }

    /// A new member client.
    pub fn client(&self) -> MemoryGroupClient {
        MemoryGroupClient {
            shared: self.shared.clone(),
            member_id: String::new(),
        }
    }

    pub fn generation(&self) -> i32 {
        self.shared.state.lock().unwrap().generation
    }
}

impl Shared {
    fn notify(&self) {
        self.changed.send_modify(|v| *v += 1);
    }

    /// Evicts members silent for longer than the session timeout.
    fn expire(&self, st: &mut State, now: Instant) {
        let expired: Vec<String> = st
            .last_seen
            .iter()
            .filter(|(_, t)| now.duration_since(**t) > self.session_timeout)
            .map(|(id, _)| id.clone())
            .collect();
        for id in expired {
            st.last_seen.remove(&id);
            st.joining.remove(&id);
            if st.members.remove(&id).is_some() {
                start_rebalance(st, now);
            }
        }
    }

    /// Completes the pending rebalance if possible.
    fn try_complete(&self, st: &mut State, now: Instant) -> bool {
        if !st.rebalancing || st.joining.is_empty() {
            return false;
        }
        let elapsed = st
            .rebalance_started
            .map_or(Duration::ZERO, |t| now.duration_since(t));
        let all_joined = st.members.keys().all(|m| st.joining.contains_key(m))
            && (!st.initial || elapsed >= self.initial_delay);
        let timed_out = elapsed >= self.rebalance_timeout;
        if !(all_joined || timed_out) {
            return false;
        }
        st.generation += 1;
        st.members = std::mem::take(&mut st.joining);
        st.leader = st.members.keys().next().cloned().unwrap_or_default();
        st.rebalancing = false;
        st.rebalance_started = None;
        st.assignments = None;
        true
    }
}

fn start_rebalance(st: &mut State, now: Instant) {
    if !st.rebalancing {
        st.rebalancing = true;
        st.rebalance_started = Some(now);
        st.initial = st.members.is_empty();
        st.joining.clear();
    }
}

/// One member of a [`MemoryCoordinator`] group.
pub struct MemoryGroupClient {
    shared: Arc<Shared>,
    member_id: String,
}

impl MemoryGroupClient {
    pub fn member_id(&self) -> &str {
        &self.member_id
    }

    /// Waits for a state change, with a short tick so timeouts are seen.
    async fn wait(&self, rx: &mut watch::Receiver<u64>) {
        let _ = tokio::time::timeout(Duration::from_millis(20), rx.changed()).await;
    }
}

#[async_trait]
impl GroupClient for MemoryGroupClient {
    async fn join(&mut self, metadata: Bytes) -> GroupResult<JoinOutcome> {
        let mut rx = self.shared.changed.subscribe();
        {
            let mut st = self.shared.state.lock().unwrap();
            let now = Instant::now();
            if self.member_id.is_empty() {
                st.next_id += 1;
                self.member_id = format!("member-{}-{}", st.next_id, uuid::Uuid::new_v4());
            }
            st.last_seen.insert(self.member_id.clone(), now);
            start_rebalance(&mut st, now);
            st.joining.insert(self.member_id.clone(), metadata);
        }
        self.shared.notify();
        loop {
            {
                let mut st = self.shared.state.lock().unwrap();
                let now = Instant::now();
                st.last_seen.insert(self.member_id.clone(), now);
                self.shared.expire(&mut st, now);
                let completed = self.shared.try_complete(&mut st, now);
                if !st.rebalancing && st.members.contains_key(&self.member_id) {
                    let outcome = JoinOutcome {
                        generation: st.generation,
                        member_id: self.member_id.clone(),
                        leader_id: st.leader.clone(),
                        members: if st.leader == self.member_id {
                            st.members
                                .iter()
                                .map(|(k, v)| (k.clone(), v.clone()))
                                .collect()
                        } else {
                            Vec::new()
                        },
                    };
                    drop(st);
                    if completed {
                        self.shared.notify();
                    }
                    return Ok(outcome);
                }
                if !st.rebalancing && !st.joining.contains_key(&self.member_id) {
                    // Evicted from a rebalance that completed without us.
                    drop(st);
                    self.member_id.clear();
                    return Err(GroupError::UnknownMember);
                }
            }
            self.wait(&mut rx).await;
        }
    }

    async fn sync(
        &mut self,
        generation: i32,
        assignments: Vec<(String, Bytes)>,
    ) -> GroupResult<Bytes> {
        let mut rx = self.shared.changed.subscribe();
        {
            let mut st = self.shared.state.lock().unwrap();
            if st.rebalancing || st.generation != generation {
                return Err(GroupError::Rebalance);
            }
            if st.leader == self.member_id {
                st.assignments = Some((generation, assignments.into_iter().collect()));
            }
        }
        self.shared.notify();
        loop {
            {
                let mut st = self.shared.state.lock().unwrap();
                let now = Instant::now();
                st.last_seen.insert(self.member_id.clone(), now);
                if st.rebalancing || st.generation != generation {
                    return Err(GroupError::Rebalance);
                }
                if let Some((g, a)) = &st.assignments
                    && *g == generation
                {
                    return Ok(a.get(&self.member_id).cloned().unwrap_or_default());
                }
            }
            self.wait(&mut rx).await;
        }
    }

    async fn heartbeat(&mut self, generation: i32) -> GroupResult<()> {
        let result = {
            let mut st = self.shared.state.lock().unwrap();
            let now = Instant::now();
            if st.last_seen.contains_key(&self.member_id) {
                st.last_seen.insert(self.member_id.clone(), now);
            }
            self.shared.expire(&mut st, now);
            if !st.members.contains_key(&self.member_id)
                && !st.joining.contains_key(&self.member_id)
            {
                Err(GroupError::UnknownMember)
            } else {
                st.last_seen.insert(self.member_id.clone(), now);
                if st.rebalancing || st.generation != generation {
                    Err(GroupError::Rebalance)
                } else {
                    Ok(())
                }
            }
        };
        if matches!(result, Err(GroupError::UnknownMember)) {
            self.member_id.clear();
        }
        self.shared.notify();
        result
    }

    async fn leave(&mut self) -> GroupResult<()> {
        {
            let mut st = self.shared.state.lock().unwrap();
            let now = Instant::now();
            st.last_seen.remove(&self.member_id);
            st.joining.remove(&self.member_id);
            if st.members.remove(&self.member_id).is_some() && !st.members.is_empty() {
                start_rebalance(&mut st, now);
            }
        }
        self.member_id.clear();
        self.shared.notify();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn coordinator() -> MemoryCoordinator {
        MemoryCoordinator::new(Duration::from_millis(300), Duration::from_secs(2))
    }

    #[tokio::test]
    async fn two_members_rebalance_and_sync() {
        let c = coordinator();
        let mut a = c.client();
        let ja = a.join(Bytes::from_static(b"a")).await.unwrap();
        assert!(ja.is_leader());
        assert_eq!(ja.generation, 1);
        a.sync(1, vec![(ja.member_id.clone(), Bytes::from_static(b"A1"))])
            .await
            .unwrap();
        a.heartbeat(1).await.unwrap();

        // A second member triggers a rebalance seen by the first heartbeat.
        let mut b = c.client();
        let jb = tokio::spawn(async move {
            let j = b.join(Bytes::from_static(b"b")).await.unwrap();
            let assignment = b.sync(j.generation, Vec::new()).await.unwrap();
            (j, assignment)
        });
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(matches!(a.heartbeat(1).await, Err(GroupError::Rebalance)));
        let ja = a.join(Bytes::from_static(b"a")).await.unwrap();
        assert_eq!(ja.generation, 2);
        assert_eq!(ja.members.len(), 2);
        let assignments = ja
            .members
            .iter()
            .map(|(id, md)| (id.clone(), md.clone()))
            .collect();
        let mine = a.sync(2, assignments).await.unwrap();
        assert_eq!(&mine[..], b"a");
        let (j, theirs) = jb.await.unwrap();
        assert_eq!(j.generation, 2);
        assert_eq!(&theirs[..], b"b");
    }

    #[tokio::test]
    async fn silent_member_is_evicted() {
        let c = coordinator();
        let mut a = c.client();
        let mut b = c.client();
        let (ja, jb) = tokio::join!(a.join(Bytes::new()), b.join(Bytes::new()));
        let g = ja.unwrap().generation;
        assert_eq!(jb.unwrap().generation, g);
        // b stops heartbeating; a notices a rebalance and gets a new
        // generation alone.
        tokio::time::sleep(Duration::from_millis(400)).await;
        assert!(matches!(a.heartbeat(g).await, Err(GroupError::Rebalance)));
        let j = a.join(Bytes::new()).await.unwrap();
        assert_eq!(j.members.len(), 1);
        assert!(matches!(
            b.heartbeat(g).await,
            Err(GroupError::UnknownMember)
        ));
    }

    #[tokio::test]
    async fn leave_triggers_rebalance() {
        let c = coordinator();
        let mut a = c.client();
        let mut b = c.client();
        let (ja, _) = tokio::join!(a.join(Bytes::new()), b.join(Bytes::new()));
        let g = ja.unwrap().generation;
        b.leave().await.unwrap();
        assert!(matches!(a.heartbeat(g).await, Err(GroupError::Rebalance)));
        assert_eq!(a.join(Bytes::new()).await.unwrap().members.len(), 1);
    }
}
