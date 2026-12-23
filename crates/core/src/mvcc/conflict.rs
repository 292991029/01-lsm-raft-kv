use std::collections::BTreeMap;

use bytes::Bytes;

use crate::env::FileSystem;
use crate::error::{AbortReason, KvError, Result};
use crate::storage::LsmReadView;

/// Transaction isolation level (`docs/spec.md` §6.1).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum IsolationLevel {
    /// Snapshot Isolation: First-Committer-Wins write-write conflict detection (default).
    #[default]
    SnapshotIsolation,
    /// Serializable Snapshot Isolation: additionally detects read-write and range conflicts.
    SerializableSnapshot,
}

/// Final result of attempting to commit a transaction.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TxnOutcome {
    Committed { commit_ts: u64 },
    Aborted(AbortReason),
}

/// Self-contained commit intent shared by standalone MVCC and Phase 4 Raft log replication.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TxnCommitPayload {
    pub client_id: u64,
    pub seq_id: u64,
    pub read_ts: u64,
    pub isolation: IsolationLevel,
    pub read_set_keys: Vec<Bytes>,
    pub read_set_ranges: Vec<(Bytes, Bytes)>,
    /// `Some(val)` for `Put`, `None` for `Delete` tombstone.
    pub write_set: BTreeMap<Bytes, Option<Bytes>>,
}

/// Pure, deterministic SI / SSI conflict validator inspecting raw `InternalKey`s (incl. tombstones).
///
/// Returns:
/// - `Err(KvError::InvalidArgument)` if `read_ts >= commit_ts`,
/// - `Ok(Err(AbortReason))` if the transaction must abort deterministically,
/// - `Ok(Ok(()))` if the transaction is safe to commit at `commit_ts`.
pub fn validate_txn_commit<F: FileSystem>(
    view: &LsmReadView<F>,
    payload: &TxnCommitPayload,
    commit_ts: u64,
    gc_floor: Option<u64>,
) -> Result<std::result::Result<(), AbortReason>> {
    if payload.read_ts >= commit_ts {
        return Err(KvError::InvalidArgument(format!(
            "transaction read_ts {} must be strictly less than commit_ts {}",
            payload.read_ts, commit_ts
        )));
    }

    if let Some(floor) = gc_floor
        && payload.read_ts < floor
    {
        return Ok(Err(AbortReason::StaleReadTimestamp {
            read_ts: payload.read_ts,
            gc_floor: floor,
        }));
    }

    // Write-Write conflict check (required for both SI and SSI).
    for key in payload.write_set.keys() {
        if let Some(latest) = view.get_latest_internal_key(key)?
            && latest.ts > payload.read_ts
        {
            return Ok(Err(AbortReason::WriteWriteConflict { key: key.clone() }));
        }
    }

    // Read-Write and Range (phantom) conflict checks (SSI only).
    if payload.isolation == IsolationLevel::SerializableSnapshot {
        for key in &payload.read_set_keys {
            if let Some(latest) = view.get_latest_internal_key(key)?
                && latest.ts > payload.read_ts
            {
                return Ok(Err(AbortReason::ReadWriteConflict { key: key.clone() }));
            }
        }
        for (start, end) in &payload.read_set_ranges {
            if view.has_raw_write_after(start, end, payload.read_ts)? {
                return Ok(Err(AbortReason::RangeConflict {
                    start: start.clone(),
                    end: end.clone(),
                }));
            }
        }
    }

    Ok(Ok(()))
}
