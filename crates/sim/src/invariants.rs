use std::collections::BTreeMap;

use lsm_raft_core::codec::crc32;
use lsm_raft_core::env::{DeterministicRng, FileSystem};
use lsm_raft_core::error::NodeId;
use lsm_raft_core::kv_node::KvNode;
use lsm_raft_core::raft::Role;

/// Continuously asserts all 4 Raft safety invariants (`docs/spec.md` §7.3):
/// 1. Election Safety
/// 2. Leader Append-Only
/// 3. Log Matching
/// 4. State Machine Safety
#[derive(Default)]
pub struct RaftInvariantChecker {
    /// `term -> elected leader_id`.
    leaders_by_term: BTreeMap<u64, NodeId>,
    /// `leader_id -> (term, Vec<(index, term, data_crc32)>)` for append-only checks.
    leader_logs: BTreeMap<NodeId, (u64, BTreeMap<u64, (u64, u32)>)>,
    /// `log_index -> (term, data_crc32)` across all applied state-machine entries.
    applied_history: BTreeMap<u64, (u64, u32)>,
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

    pub fn check_nodes<F: FileSystem, R: DeterministicRng>(
        &mut self,
        nodes: &BTreeMap<NodeId, KvNode<F, R>>,
    ) -> Result<(), String> {
        // 1. Election Safety + 2. Leader Append-Only.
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
                for e in node.raft.log().all_entries() {
                    let crc = crc32(&e.data);
                    if let Some(&(prev_t, prev_c)) = entry.1.get(&e.index)
                        && (prev_t != e.term || prev_c != crc)
                    {
                        return Err(format!(
                            "LeaderAppendOnly violated on node {id} term {term} index {}" ,
                            e.index
                        ));
                    }
                    entry.1.insert(e.index, (e.term, crc));
                }
            }
        }

        // 3. Log Matching across every pair of nodes holding overlapping in-memory entries.
        let mut seen: BTreeMap<(u64, u64), u32> = BTreeMap::new(); // (index, term) -> data_crc
        for (&id, node) in nodes {
            for e in node.raft.log().all_entries() {
                let crc = crc32(&e.data);
                if let Some(&prev_crc) = seen.get(&(e.index, e.term))
                    && prev_crc != crc
                {
                    return Err(format!(
                        "LogMatching violated at (index={}, term={}) on node {id}",
                        e.index, e.term
                    ));
                }
                seen.insert((e.index, e.term), crc);
            }
        }

        Ok(())
    }
}
