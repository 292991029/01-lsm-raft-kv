use bytes::Bytes;
use thiserror::Error;

/// Cluster node identifier. Node IDs start at 1; 0 is reserved for `None`.
pub type NodeId = u64;

/// Reason why a transactional commit was deterministically aborted.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AbortReason {
    WriteWriteConflict { key: Bytes },
    ReadWriteConflict { key: Bytes },
    RangeConflict { start: Bytes, end: Bytes },
    StaleReadTimestamp { read_ts: u64, gc_floor: u64 },
    /// Invalid client input already present in a committed Raft entry.
    InvalidRequest,
}

/// Unified error type for `lsm-raft-core`.
#[derive(Clone, Debug, Error)]
pub enum KvError {
    #[error("I/O error: {0}")]
    Io(String),
    #[error("data corruption: {0}")]
    Corruption(String),
    #[error("invalid argument: {0}")]
    InvalidArgument(String),
    #[error("file already exists: {0}")]
    AlreadyExists(String),
    #[error("file not found: {0}")]
    NotFound(String),
    #[error("write stall: immutable memtable queue full")]
    WriteStall,
    #[error("transaction aborted: {0:?}")]
    TxnAborted(AbortReason),
    #[error("not leader; hint={hint:?}")]
    NotLeader { hint: Option<NodeId> },
}

pub type Result<T> = std::result::Result<T, KvError>;
