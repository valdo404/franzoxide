//! Membership of the group of workers. The group itself comes from the
//! backbone ([`GroupClient`]); this module holds what the runtime puts in
//! it: the `ConnectProtocol` metadata and assignments, and the assignor.

mod assignor;
pub mod protocol;

pub use assignor::assign;
pub use franzoxide_backbone::{
    GroupClient, GroupError, GroupResult, JoinOutcome, MemoryCoordinator,
};
