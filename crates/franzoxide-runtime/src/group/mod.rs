//! Worker group membership through a group coordinator (Kafka's, or an
//! in-memory one for tests and single-process clusters).

mod assignor;
mod kafka;
mod memory;
pub mod protocol;

use async_trait::async_trait;
use bytes::Bytes;

pub use assignor::assign;
pub use kafka::{KafkaGroupClient, KafkaGroupConfig};
pub use memory::MemoryCoordinator;

/// Errors of a group operation.
#[derive(Debug, thiserror::Error)]
pub enum GroupError {
    /// The generation is over: rejoin.
    #[error("rebalance in progress")]
    Rebalance,
    /// The coordinator forgot this member: rejoin with a fresh id.
    #[error("unknown member")]
    UnknownMember,
    /// Network or coordinator change: retry after a backoff.
    #[error("{0}")]
    Retriable(String),
    #[error("{0}")]
    Fatal(String),
}

pub type GroupResult<T> = Result<T, GroupError>;

/// Result of a join.
#[derive(Debug, Clone)]
pub struct JoinOutcome {
    pub generation: i32,
    pub member_id: String,
    pub leader_id: String,
    /// Members and their metadata (only filled for the leader).
    pub members: Vec<(String, Bytes)>,
}

impl JoinOutcome {
    pub fn is_leader(&self) -> bool {
        self.member_id == self.leader_id
    }
}

/// The group protocol as seen by a member.
#[async_trait]
pub trait GroupClient: Send {
    /// Joins the group (starting or joining a rebalance) and waits for the
    /// new generation.
    async fn join(&mut self, metadata: Bytes) -> GroupResult<JoinOutcome>;
    /// Sends the leader's assignments (empty for followers) and returns
    /// this member's assignment.
    async fn sync(
        &mut self,
        generation: i32,
        assignments: Vec<(String, Bytes)>,
    ) -> GroupResult<Bytes>;
    /// `Ok(())` while the generation is current.
    async fn heartbeat(&mut self, generation: i32) -> GroupResult<()>;
    async fn leave(&mut self) -> GroupResult<()>;
}
