use std::collections::BTreeMap;

use lsm_raft_core::codec::crc32;
use lsm_raft_core::env::{DeterministicRng, FileSystem};
use lsm_raft_core::error::NodeId;
use lsm_raft_core::kv_node::KvNode;
use lsm_raft_core::mvcc::TxnOutcome;
use lsm_raft_core::raft::{RaftEntryType, Role};

/// Continuously asserts all 4 Raft safety invariants (`docs/spec.md` §7.3):
/// 1. Election Safety
/// 2. Leader Append-Only (including same-term tail truncation detection)
/// 3. Log Matching (including entry type & predecessor prefix equality)
/// 4. State Machine Safety (term, entry_type, data_crc32, and TxnOutcome)
#[derive(Default)]
pub struct RaftInvariantChecker {
    /// `term -> elected leader_id`.
    leaders_by_term: BTreeMap<u64, NodeId>,
    /// `leader_id -> (term, BTreeMap<index, (entry_term, entry_type, data_crc32)>)` for append-only checks.
    leader_logs: BTreeMap<NodeId, (u64, BTreeMap<u64, (u64, RaftEntryType, u32)>)>,
    /// `log_index -> (term, data_crc32)` across all applied state-machine entries.
    applied_history: BTreeMap<u64, (u64, u32)>,
    /// `log_index -> entry_type` across all applied state-machine entries.
    applied_types: BTreeMap<u64, RaftEntryType>,
    /// `log_index -> TxnOutcome` across all applied `TxnCommit` entries.
    applied_outcomes: BTreeMap<u64, TxnOutcome>,
}

impl RaftInvariantChecker {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn record_applied(&mut self, index: u64, term: u64, data_crc: u32) -> Result<(), String> {
        if let Some(&(prev_term, prev_crc)) = self.applied_history.get(&index)
            && (prev_term != term || prev_crc != data_crc)
        {
            return Err(format!(
                "StateMachineSafety violated at index {index}: previously ({prev_term}, {prev_crc:#x}), now ({term}, {data_crc:#x})"
            ));
        }
        self.applied_history.insert(index, (term, data_crc));
        Ok(())
    }

    pub fn record_applied_type(
        &mut self,
        index: u64,
        entry_type: RaftEntryType,
    ) -> Result<(), String> {
        if let Some(&prev_type) = self.applied_types.get(&index)
            && prev_type != entry_type
        {
            return Err(format!(
                "StateMachineSafety violated at index {index}: entry_type previously {prev_type:?}, now {entry_type:?}"
            ));
        }
        self.applied_types.insert(index, entry_type);
        Ok(())
    }

    pub fn record_applied_outcome(
        &mut self,
        index: u64,
        outcome: &TxnOutcome,
    ) -> Result<(), String> {
        if let Some(prev) = self.applied_outcomes.get(&index)
            && prev != outcome
        {
            return Err(format!(
                "StateMachineSafety violated at index {index}: TxnOutcome previously {prev:?}, now {outcome:?}"
            ));
        }
        self.applied_outcomes.insert(index, outcome.clone());
        Ok(())
    }

    pub fn check_nodes<F: FileSystem, R: DeterministicRng>(
        &mut self,
        nodes: &BTreeMap<NodeId, KvNode<F, R>>,
    ) -> Result<(), String> {
        // 1. Election Safety + 2. Leader Append-Only (including same-term tail truncation).
        for (&id, node) in nodes {
            if node.raft.role() == Role::Leader {
                let term = node.raft.term();
                if let Some(&prev_leader) = self.leaders_by_term.get(&term)
                    && prev_leader != id
                {
                    return Err(format!(
                        "ElectionSafety violated in term {term}: both node {prev_leader} and node {id} are Leader"
                    ));
                }
                self.leaders_by_term.insert(term, id);

                let entry = self
                    .leader_logs
                    .entry(id)
                    .or_insert_with(|| (term, BTreeMap::new()));
                if entry.0 != term {
                    *entry = (term, BTreeMap::new());
                }
                let log = node.raft.log();
                let snap_idx = log.snapshot_index;
                let last_idx = log.last_index();
                if let Some((&max_seen, _)) = entry.1.last_key_value()
                    && max_seen > snap_idx
                    && last_idx < max_seen
                {
                    return Err(format!(
                        "LeaderAppendOnly violated on node {id} term {term}: tail truncated from {max_seen} to {last_idx}"
                    ));
                }
                for e in log.all_entries() {
                    let crc = crc32(&e.data);
                    if let Some(&(prev_t, prev_ty, prev_c)) = entry.1.get(&e.index)
                        && (prev_t != e.term || prev_ty != e.entry_type || prev_c != crc)
                    {
                        return Err(format!(
                            "LeaderAppendOnly violated on node {id} term {term} index {}",
                            e.index
                        ));
                    }
                    entry.1.insert(e.index, (e.term, e.entry_type, crc));
                }
                // Verify no previously recorded non-compacted index vanished.
                for (&idx, _) in entry.1.range((snap_idx + 1)..) {
                    if log.entry_at(idx).is_none() {
                        return Err(format!(
                            "LeaderAppendOnly violated on node {id} term {term}: missing previously seen index {idx}"
                        ));
                    }
                }
            }
        }

        // 3. Log Matching across every pair of nodes holding overlapping entries (including prefix terms).
        let mut seen: BTreeMap<(u64, u64), (RaftEntryType, u32, Option<u64>)> = BTreeMap::new();
        for (&id, node) in nodes {
            let log = node.raft.log();
            for e in log.all_entries() {
                let crc = crc32(&e.data);
                let prev_term = if e.index > 0 {
                    log.term_at(e.index - 1)
                } else {
                    Some(0)
                };
                if let Some((prev_ty, prev_crc, seen_prev_term)) =
                    seen.get_mut(&(e.index, e.term))
                {
                    if *prev_ty != e.entry_type || *prev_crc != crc {
                        return Err(format!(
                            "LogMatching violated at (index={}, term={}) on node {id}",
                            e.index, e.term
                        ));
                    }
                    if let Some(pt) = prev_term {
                        if let Some(spt) = *seen_prev_term {
                            if spt != pt {
                                return Err(format!(
                                    "LogMatching prefix violated before (index={}, term={}) on node {id}: prev term {spt} != {pt}",
                                    e.index, e.term
                                ));
                            }
                        } else {
                            *seen_prev_term = Some(pt);
                        }
                    }
                } else {
                    seen.insert((e.index, e.term), (e.entry_type, crc, prev_term));
                }
            }
        }

        Ok(())
    }
}
