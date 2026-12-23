use crate::raft::types::RaftEntry;

/// Result of attempting to append entries from a Leader's `AppendEntriesReq`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AppendOutcome {
    Matched {
        match_index: u64,
        truncated_from: Option<u64>,
    },
    Conflict {
        conflict_term: u64,
        conflict_index: u64,
    },
}

/// In-memory view of the Raft log with snapshot-compacted prefix.
#[derive(Clone, Debug)]
pub struct RaftLog {
    pub snapshot_index: u64,
    pub snapshot_term: u64,
    /// Entries strictly after `snapshot_index`: `entries[i].index == snapshot_index + 1 + i`.
    entries: Vec<RaftEntry>,
    pub persisted_index: u64,
    pub committed_index: u64,
    pub applied_index: u64,
    pub truncate_suffix_from: Option<u64>,
}

impl RaftLog {
    pub fn new(snapshot_index: u64, snapshot_term: u64, entries: Vec<RaftEntry>) -> Self {
        let last = entries.last().map_or(snapshot_index, |e| e.index);
        Self {
            snapshot_index,
            snapshot_term,
            entries,
            persisted_index: last,
            committed_index: snapshot_index,
            applied_index: snapshot_index,
            truncate_suffix_from: None,
        }
    }

    pub fn last_index(&self) -> u64 {
        self.entries
            .last()
            .map_or(self.snapshot_index, |e| e.index)
    }

    pub fn last_term(&self) -> u64 {
        self.entries
            .last()
            .map_or(self.snapshot_term, |e| e.term)
    }

    pub fn term_at(&self, index: u64) -> Option<u64> {
        if index == 0 {
            return Some(0);
        }
        if index == self.snapshot_index {
            return Some(self.snapshot_term);
        }
        if index < self.snapshot_index {
            return None;
        }
        let offset = (index - self.snapshot_index - 1) as usize;
        self.entries.get(offset).map(|e| e.term)
    }

    pub fn entry_at(&self, index: u64) -> Option<&RaftEntry> {
        if index <= self.snapshot_index {
            return None;
        }
        let offset = (index - self.snapshot_index - 1) as usize;
        self.entries.get(offset)
    }

    pub fn all_entries(&self) -> &[RaftEntry] {
        &self.entries
    }

    pub fn is_up_to_date(&self, last_log_index: u64, last_log_term: u64) -> bool {
        let my_term = self.last_term();
        let my_idx = self.last_index();
        last_log_term > my_term || (last_log_term == my_term && last_log_index >= my_idx)
    }

    pub fn append_leader(&mut self, entry: RaftEntry) {
        debug_assert_eq!(entry.index, self.last_index() + 1);
        self.entries.push(entry);
    }

    /// Implements Raft §5.3 AppendEntries matching + fast term-based backtracking.
    pub fn maybe_append(
        &mut self,
        prev_index: u64,
        prev_term: u64,
        leader_commit: u64,
        incoming: &[RaftEntry],
    ) -> AppendOutcome {
        if prev_index < self.snapshot_index {
            // Leader is behind our snapshot; only consume entries strictly after snapshot_index.
            let mut filtered = Vec::new();
            for e in incoming {
                if e.index == self.snapshot_index && e.term != self.snapshot_term {
                    return AppendOutcome::Conflict {
                        conflict_term: 0,
                        conflict_index: self.snapshot_index + 1,
                    };
                }
                if e.index > self.snapshot_index {
                    filtered.push(e.clone());
                }
            }
            if filtered.is_empty() {
                if leader_commit > self.committed_index {
                    self.committed_index = leader_commit.min(self.snapshot_index);
                }
                return AppendOutcome::Matched {
                    match_index: self.snapshot_index,
                    truncated_from: None,
                };
            }
            return self.apply_matching_entries(self.snapshot_index, leader_commit, &filtered);
        }

        if prev_index > self.last_index() {
            return AppendOutcome::Conflict {
                conflict_term: 0,
                conflict_index: self.last_index() + 1,
            };
        }

        let Some(local_term) = self.term_at(prev_index) else {
            return AppendOutcome::Conflict {
                conflict_term: 0,
                conflict_index: self.snapshot_index + 1,
            };
        };

        if local_term != prev_term {
            // Find the first index carrying `local_term` so Leader can jump back an entire term.
            let mut first = prev_index;
            while first > self.snapshot_index + 1 && self.term_at(first - 1) == Some(local_term) {
                first -= 1;
            }
            return AppendOutcome::Conflict {
                conflict_term: local_term,
                conflict_index: first,
            };
        }

        self.apply_matching_entries(prev_index, leader_commit, incoming)
    }

    fn apply_matching_entries(
        &mut self,
        prev_index: u64,
        leader_commit: u64,
        incoming: &[RaftEntry],
    ) -> AppendOutcome {
        let mut truncated_from = None;
        for entry in incoming {
            if entry.index <= self.last_index() {
                if self.term_at(entry.index) != Some(entry.term) {
                    let cut = (entry.index - self.snapshot_index - 1) as usize;
                    self.entries.truncate(cut);
                    self.persisted_index = self.persisted_index.min(entry.index - 1);
                    self.truncate_suffix_from = Some(
                        self.truncate_suffix_from
                            .map_or(entry.index, |prev| prev.min(entry.index)),
                    );
                    truncated_from = self.truncate_suffix_from;
                    self.entries.push(entry.clone());
                }
            } else {
                self.entries.push(entry.clone());
            }
        }

        let match_index = prev_index + incoming.len() as u64;
        if leader_commit > self.committed_index {
            self.committed_index = leader_commit.min(match_index);
        }
        AppendOutcome::Matched {
            match_index,
            truncated_from,
        }
    }

    pub fn unpersisted_entries(&self) -> Vec<RaftEntry> {
        if self.last_index() <= self.persisted_index {
            return Vec::new();
        }
        let start_idx = (self.persisted_index + 1).max(self.snapshot_index + 1);
        let start = (start_idx - self.snapshot_index - 1) as usize;
        self.entries[start..].to_vec()
    }

    pub fn committed_entries_to_apply(&self) -> Vec<RaftEntry> {
        if self.committed_index <= self.applied_index {
            return Vec::new();
        }
        let start_idx = (self.applied_index + 1).max(self.snapshot_index + 1);
        let end_idx = self.committed_index.min(self.last_index());
        if start_idx > end_idx {
            return Vec::new();
        }
        let start = (start_idx - self.snapshot_index - 1) as usize;
        let end = (end_idx - self.snapshot_index) as usize;
        self.entries[start..end].to_vec()
    }

    pub fn slice_from(&self, start_index: u64, max_entries: usize) -> Vec<RaftEntry> {
        if start_index > self.last_index() || start_index <= self.snapshot_index {
            return Vec::new();
        }
        let start = (start_index - self.snapshot_index - 1) as usize;
        let end = (start + max_entries).min(self.entries.len());
        self.entries[start..end].to_vec()
    }

    pub fn first_index_of_term(&self, term: u64) -> Option<u64> {
        self.entries
            .iter()
            .find(|e| e.term == term)
            .map(|e| e.index)
    }

    pub fn last_index_of_term(&self, term: u64) -> Option<u64> {
        self.entries
            .iter()
            .rev()
            .find(|e| e.term == term)
            .map(|e| e.index)
    }

    /// Compacts log prefix up through `snapshot_index` (must be `<= applied_index`).
    pub fn compact_to(&mut self, snapshot_index: u64, snapshot_term: u64) {
        if snapshot_index <= self.snapshot_index {
            return;
        }
        let drop_count = (snapshot_index - self.snapshot_index) as usize;
        if drop_count >= self.entries.len() {
            self.entries.clear();
        } else {
            self.entries.drain(..drop_count);
        }
        self.snapshot_index = snapshot_index;
        self.snapshot_term = snapshot_term;
        self.persisted_index = self.persisted_index.max(snapshot_index);
        self.committed_index = self.committed_index.max(snapshot_index);
        self.applied_index = self.applied_index.max(snapshot_index);
    }

    /// Replaces the entire log state after installing a snapshot from Leader.
    pub fn install_snapshot(&mut self, snapshot_index: u64, snapshot_term: u64) {
        if snapshot_index <= self.snapshot_index {
            return;
        }
        // Keep any matching suffix strictly after `snapshot_index` if present, else reset.
        let keep = self.term_at(snapshot_index) == Some(snapshot_term);
        if keep {
            self.compact_to(snapshot_index, snapshot_term);
        } else {
            self.entries.clear();
            self.snapshot_index = snapshot_index;
            self.snapshot_term = snapshot_term;
            self.persisted_index = snapshot_index;
            self.committed_index = self.committed_index.max(snapshot_index);
            self.applied_index = snapshot_index;
            self.truncate_suffix_from = None;
        }
    }
}
