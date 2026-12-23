use std::collections::{BTreeMap, BTreeSet};

use bytes::Bytes;

use crate::codec::crc32;
use crate::env::DeterministicRng;
use crate::error::{KvError, NodeId, Result};
use crate::raft::log::{AppendOutcome, RaftLog};
use crate::raft::types::{
    HardState, RaftCommand, RaftEntry, RaftEntryType, RaftMessage, RaftMessagePayload, ReadCtx,
    ReadState, Ready, ReadyAck, Role, SnapshotChunk, SnapshotMeta, SnapshotPayload, validate_raft_txn,
};

/// Raft timing & batching configuration (`docs/spec.md` §7.2).
#[derive(Clone, Debug)]
pub struct RaftConfig {
    pub id: NodeId,
    pub peers: Vec<NodeId>,
    pub heartbeat_ticks: u64,
    pub election_timeout_min: u64,
    pub election_timeout_max: u64,
    pub max_entries_per_rpc: usize,
    pub snapshot_chunk_bytes: usize,
    pub snapshot_threshold_entries: u64,
}

impl RaftConfig {
    pub fn for_sim(id: NodeId, peers: Vec<NodeId>) -> Self {
        Self {
            id,
            peers,
            heartbeat_ticks: 3,
            election_timeout_min: 10,
            election_timeout_max: 20,
            max_entries_per_rpc: 32,
            snapshot_chunk_bytes: 4 * 1024,
            snapshot_threshold_entries: 40,
        }
    }

    pub fn quorum(&self) -> usize {
        self.peers.len() / 2 + 1
    }
}

struct PendingRead {
    ctx: ReadCtx,
    index: u64,
    acks: BTreeSet<NodeId>,
}

const MAX_SNAPSHOT_FILE_BYTES: u64 = 64 * 1024 * 1024;
const MAX_SNAPSHOT_TOTAL_BYTES: u64 = 256 * 1024 * 1024;
const MAX_SNAPSHOT_FILES: usize = 4096;

struct IncomingSnapshot {
    meta: SnapshotMeta,
    files: Vec<Vec<u8>>,
    /// Per-file sorted, non-overlapping half-open byte intervals received so far.
    received: Vec<Vec<(usize, usize)>>,
}

impl IncomingSnapshot {
    fn try_new(meta: SnapshotMeta) -> Option<Self> {
        if meta.files.len() > MAX_SNAPSHOT_FILES {
            return None;
        }
        let mut total_bytes = 0u64;
        for fm in &meta.files {
            if fm.file_size > MAX_SNAPSHOT_FILE_BYTES {
                return None;
            }
            total_bytes = total_bytes.checked_add(fm.file_size)?;
            if total_bytes > MAX_SNAPSHOT_TOTAL_BYTES {
                return None;
            }
        }
        let files = meta
            .files
            .iter()
            .map(|fm| vec![0u8; fm.file_size as usize])
            .collect();
        let received = meta.files.iter().map(|_| Vec::new()).collect();
        Some(Self {
            meta,
            files,
            received,
        })
    }

    fn mark_received(ranges: &mut Vec<(usize, usize)>, start: usize, end: usize) {
        if start >= end {
            return;
        }
        let pos = ranges.partition_point(|r| r.1 < start);
        let mut merged_start = start;
        let mut merged_end = end;
        let mut merge_end_idx = pos;
        while merge_end_idx < ranges.len() && ranges[merge_end_idx].0 <= merged_end {
            merged_start = merged_start.min(ranges[merge_end_idx].0);
            merged_end = merged_end.max(ranges[merge_end_idx].1);
            merge_end_idx += 1;
        }
        ranges.splice(pos..merge_end_idx, std::iter::once((merged_start, merged_end)));
    }

    fn is_complete(&self) -> bool {
        self.meta
            .files
            .iter()
            .zip(self.received.iter())
            .all(|(fm, ranges)| {
                let len = fm.file_size as usize;
                len == 0 || (ranges.len() == 1 && ranges[0] == (0, len))
            })
    }
}

/// Sans-I/O Raft consensus state machine implementing:
/// - Pre-Vote
/// - CheckQuorum + Follower lease vote rejection
/// - Leader initial No-op entry (blocking ReadIndex until current-term commit)
/// - Fast term-based log backtracking
/// - ReadIndex linearizable reads
/// - Chunked InstallSnapshot with CRC32 validation
pub struct RaftNode<R: DeterministicRng> {
    cfg: RaftConfig,
    rng: R,
    role: Role,
    current_term: u64,
    voted_for: NodeId,
    leader_id: NodeId,
    log: RaftLog,

    election_elapsed: u64,
    election_timeout: u64,
    heartbeat_elapsed: u64,
    /// True once Follower received a legitimate Leader AppendEntries/Heartbeat within this timeout.
    heard_from_leader: bool,

    votes_granted: BTreeSet<NodeId>,
    pre_votes_granted: BTreeSet<NodeId>,

    next_index: BTreeMap<NodeId, u64>,
    match_index: BTreeMap<NodeId, u64>,
    recent_active: BTreeSet<NodeId>,
    current_term_noop_index: u64,

    pending_reads: Vec<PendingRead>,
    waiting_noop_reads: Vec<ReadCtx>,
    ready_read_states: Vec<ReadState>,

    pending_snapshot_requests: BTreeSet<NodeId>,
    incoming_snapshot: Option<IncomingSnapshot>,
    ready_snapshot: Option<SnapshotPayload>,
    inflight_snapshot: BTreeSet<NodeId>,

    outbox: Vec<RaftMessage>,
    last_persisted_hs: HardState,
}

impl<R: DeterministicRng> RaftNode<R> {
    pub fn new(
        cfg: RaftConfig,
        rng: R,
        hard_state: HardState,
        log: RaftLog,
    ) -> Self {
        let mut node = Self {
            cfg,
            rng,
            role: Role::Follower,
            current_term: hard_state.current_term,
            voted_for: hard_state.voted_for,
            leader_id: 0,
            log,
            election_elapsed: 0,
            election_timeout: 10,
            heartbeat_elapsed: 0,
            heard_from_leader: false,
            votes_granted: BTreeSet::new(),
            pre_votes_granted: BTreeSet::new(),
            next_index: BTreeMap::new(),
            match_index: BTreeMap::new(),
            recent_active: BTreeSet::new(),
            current_term_noop_index: 0,
            pending_reads: Vec::new(),
            waiting_noop_reads: Vec::new(),
            ready_read_states: Vec::new(),
            pending_snapshot_requests: BTreeSet::new(),
            incoming_snapshot: None,
            ready_snapshot: None,
            inflight_snapshot: BTreeSet::new(),
            outbox: Vec::new(),
            last_persisted_hs: hard_state,
        };
        node.log.committed_index = node.log.committed_index.max(hard_state.commit_index).min(node.log.last_index().max(node.log.snapshot_index));
        node.reset_election_timeout();
        node
    }

    pub fn id(&self) -> NodeId {
        self.cfg.id
    }

    pub fn config(&self) -> &RaftConfig {
        &self.cfg
    }

    pub fn role(&self) -> Role {
        self.role
    }

    pub fn term(&self) -> u64 {
        self.current_term
    }

    pub fn voted_for(&self) -> NodeId {
        self.voted_for
    }

    pub fn leader_id(&self) -> NodeId {
        self.leader_id
    }

    pub fn hard_state(&self) -> HardState {
        HardState {
            current_term: self.current_term,
            voted_for: self.voted_for,
            commit_index: self.log.committed_index,
        }
    }

    pub fn log(&self) -> &RaftLog {
        &self.log
    }

    pub fn log_mut(&mut self) -> &mut RaftLog {
        &mut self.log
    }

    pub fn is_leader(&self) -> bool {
        self.role == Role::Leader
    }

    pub fn noop_committed(&self) -> bool {
        self.role == Role::Leader
            && self.current_term_noop_index > 0
            && self.log.committed_index >= self.current_term_noop_index
    }

    fn reset_election_timeout(&mut self) {
        self.election_elapsed = 0;
        self.election_timeout = self
            .rng
            .gen_range(self.cfg.election_timeout_min..self.cfg.election_timeout_max);
    }

    fn peers_other_than_self(&self) -> Vec<NodeId> {
        self.cfg
            .peers
            .iter()
            .copied()
            .filter(|&p| p != self.cfg.id)
            .collect()
    }

    pub fn tick(&mut self) {
        match self.role {
            Role::Leader => {
                self.heartbeat_elapsed += 1;
                if self.heartbeat_elapsed >= self.cfg.heartbeat_ticks {
                    self.heartbeat_elapsed = 0;
                    let pending_ctxs: Vec<ReadCtx> =
                        self.pending_reads.iter().map(|pr| pr.ctx).collect();
                    if pending_ctxs.is_empty() {
                        self.broadcast_heartbeat(0);
                    } else {
                        for ctx in pending_ctxs {
                            self.broadcast_heartbeat(ctx);
                        }
                    }
                    self.broadcast_append();
                }
                self.election_elapsed += 1;
                if self.election_elapsed >= self.cfg.election_timeout_min {
                    self.election_elapsed = 0;
                    // Allow retrying stalled snapshot transfers (e.g. follower crashed mid-transfer).
                    self.inflight_snapshot.clear();
                    // CheckQuorum: step down if we lost contact with a majority.
                    let active_count = self.recent_active.len() + 1; // +1 for self
                    self.recent_active.clear();
                    if active_count < self.cfg.quorum() {
                        self.become_follower(self.current_term, 0);
                    } else {
                        self.heard_from_leader = true;
                    }
                }
            }
            Role::Follower | Role::PreCandidate | Role::Candidate => {
                self.election_elapsed += 1;
                if self.election_elapsed >= self.election_timeout {
                    self.heard_from_leader = false;
                    self.start_pre_vote();
                }
            }
        }
    }

    fn become_follower(&mut self, term: u64, leader_id: NodeId) {
        if term > self.current_term {
            self.current_term = term;
            self.voted_for = 0;
        }
        self.role = Role::Follower;
        self.leader_id = leader_id;
        self.votes_granted.clear();
        self.pre_votes_granted.clear();
        self.pending_reads.clear();
        self.waiting_noop_reads.clear();
        self.pending_snapshot_requests.clear();
        self.inflight_snapshot.clear();
        self.current_term_noop_index = 0;
        self.heard_from_leader = leader_id != 0;
        self.reset_election_timeout();
    }

    fn start_pre_vote(&mut self) {
        // Single-node cluster fast path.
        if self.cfg.peers.len() == 1 {
            self.start_election();
            return;
        }
        self.role = Role::PreCandidate;
        self.leader_id = 0;
        self.pre_votes_granted.clear();
        self.pre_votes_granted.insert(self.cfg.id);
        self.reset_election_timeout();

        let next_term = self.current_term + 1;
        let last_log_index = self.log.last_index();
        let last_log_term = self.log.last_term();
        for peer in self.peers_other_than_self() {
            self.outbox.push(RaftMessage {
                from: self.cfg.id,
                to: peer,
                term: next_term,
                payload: RaftMessagePayload::PreVoteReq {
                    last_log_index,
                    last_log_term,
                },
            });
        }
    }

    fn start_election(&mut self) {
        self.current_term += 1;
        self.role = Role::Candidate;
        self.voted_for = self.cfg.id;
        self.leader_id = 0;
        self.votes_granted.clear();
        self.votes_granted.insert(self.cfg.id);
        self.reset_election_timeout();

        if self.votes_granted.len() >= self.cfg.quorum() {
            self.become_leader();
            return;
        }

        let last_log_index = self.log.last_index();
        let last_log_term = self.log.last_term();
        for peer in self.peers_other_than_self() {
            self.outbox.push(RaftMessage {
                from: self.cfg.id,
                to: peer,
                term: self.current_term,
                payload: RaftMessagePayload::VoteReq {
                    last_log_index,
                    last_log_term,
                },
            });
        }
    }

    fn become_leader(&mut self) {
        self.role = Role::Leader;
        self.leader_id = self.cfg.id;
        self.heartbeat_elapsed = 0;
        self.election_elapsed = 0;
        self.recent_active.clear();
        self.next_index.clear();
        self.match_index.clear();
        self.inflight_snapshot.clear();
        self.pending_snapshot_requests.clear();

        let next_idx = self.log.last_index() + 1;
        for peer in self.peers_other_than_self() {
            self.next_index.insert(peer, next_idx);
            self.match_index.insert(peer, 0);
        }

        // Raft §5.4.2 / §8: immediately append a current-term No-op entry.
        let noop = RaftEntry {
            index: self.log.last_index() + 1,
            term: self.current_term,
            entry_type: RaftEntryType::Noop,
            data: Bytes::new(),
        };
        self.current_term_noop_index = noop.index;
        self.heard_from_leader = true;
        self.log.append_leader(noop);
        self.maybe_advance_commit();
        self.broadcast_append();
    }

    pub fn propose(&mut self, cmd: RaftCommand) -> Result<u64> {
        if self.role != Role::Leader {
            return Err(KvError::NotLeader {
                hint: (self.leader_id != 0).then_some(self.leader_id),
            });
        }
        let idx = self.log.last_index() + 1;
        if let RaftCommand::TxnCommit(payload) = &cmd {
            validate_raft_txn(payload, idx)?;
        }
        let entry = RaftEntry {
            index: idx,
            term: self.current_term,
            entry_type: cmd.entry_type(),
            data: cmd.encode_data(),
        };
        self.log.append_leader(entry);
        self.maybe_advance_commit();
        self.broadcast_append();
        Ok(idx)
    }

    pub fn read_index(&mut self, ctx: ReadCtx) -> Result<()> {
        if ctx == 0 {
            return Err(KvError::InvalidArgument(
                "read_index ctx must be non-zero".into(),
            ));
        }
        if self.role != Role::Leader {
            return Err(KvError::NotLeader {
                hint: (self.leader_id != 0).then_some(self.leader_id),
            });
        }
        if !self.noop_committed() {
            self.waiting_noop_reads.push(ctx);
            return Ok(());
        }
        self.start_read_index(ctx);
        Ok(())
    }

    fn start_read_index(&mut self, ctx: ReadCtx) {
        let index = self.log.committed_index;
        if self.cfg.peers.len() == 1 {
            self.ready_read_states.push(ReadState { index, ctx });
            return;
        }
        let mut acks = BTreeSet::new();
        acks.insert(self.cfg.id);
        self.pending_reads.push(PendingRead { ctx, index, acks });
        self.broadcast_heartbeat(ctx);
    }

    fn broadcast_heartbeat(&mut self, ctx: ReadCtx) {
        let leader_commit = self.log.committed_index;
        for peer in self.peers_other_than_self() {
            self.outbox.push(RaftMessage {
                from: self.cfg.id,
                to: peer,
                term: self.current_term,
                payload: RaftMessagePayload::HeartbeatReq { leader_commit, ctx },
            });
        }
    }

    fn broadcast_append(&mut self) {
        for peer in self.peers_other_than_self() {
            self.send_append_to(peer);
        }
    }

    fn send_append_to(&mut self, peer: NodeId) {
        let next_idx = self
            .next_index
            .get(&peer)
            .copied()
            .unwrap_or(self.log.last_index() + 1);

        if next_idx <= self.log.snapshot_index {
            if !self.inflight_snapshot.contains(&peer) {
                self.pending_snapshot_requests.insert(peer);
            }
            return;
        }

        let prev_log_index = next_idx - 1;
        let Some(prev_log_term) = self.log.term_at(prev_log_index) else {
            if !self.inflight_snapshot.contains(&peer) {
                self.pending_snapshot_requests.insert(peer);
            }
            return;
        };

        let entries = self.log.slice_from(next_idx, self.cfg.max_entries_per_rpc);
        self.outbox.push(RaftMessage {
            from: self.cfg.id,
            to: peer,
            term: self.current_term,
            payload: RaftMessagePayload::AppendEntriesReq {
                prev_log_index,
                prev_log_term,
                leader_commit: self.log.committed_index,
                entries,
            },
        });
    }

    /// Returns peers requiring a snapshot export from the node's storage engine.
    pub fn take_snapshot_requests(&mut self) -> Vec<NodeId> {
        let reqs: Vec<NodeId> = self.pending_snapshot_requests.iter().copied().collect();
        self.pending_snapshot_requests.clear();
        reqs
    }

    /// Streams a snapshot to a lagging follower in `cfg.snapshot_chunk_bytes` chunks.
    pub fn supply_snapshot(&mut self, peer: NodeId, payload: SnapshotPayload) {
        if self.role != Role::Leader {
            return;
        }
        self.inflight_snapshot.insert(peer);
        let chunk_sz = self.cfg.snapshot_chunk_bytes.max(128);
        let snap_idx = payload.meta.snapshot_index;
        let snap_term = payload.meta.snapshot_term;

        if payload.file_bytes.is_empty() {
            self.outbox.push(RaftMessage {
                from: self.cfg.id,
                to: peer,
                term: self.current_term,
                payload: RaftMessagePayload::InstallSnapshotReq {
                    chunk: SnapshotChunk {
                        snapshot_index: snap_idx,
                        snapshot_term: snap_term,
                        meta: Some(payload.meta),
                        file_idx: 0,
                        offset: 0,
                        data: Bytes::new(),
                        done: true,
                    },
                },
            });
            return;
        }

        let total_files = payload.file_bytes.len();
        let mut first_chunk = true;
        for (file_idx, file_data) in payload.file_bytes.iter().enumerate() {
            let mut offset = 0usize;
            if file_data.is_empty() {
                let is_last = file_idx + 1 == total_files;
                self.outbox.push(RaftMessage {
                    from: self.cfg.id,
                    to: peer,
                    term: self.current_term,
                    payload: RaftMessagePayload::InstallSnapshotReq {
                        chunk: SnapshotChunk {
                            snapshot_index: snap_idx,
                            snapshot_term: snap_term,
                            meta: if first_chunk {
                                first_chunk = false;
                                Some(payload.meta.clone())
                            } else {
                                None
                            },
                            file_idx: file_idx as u32,
                            offset: 0,
                            data: Bytes::new(),
                            done: is_last,
                        },
                    },
                });
                continue;
            }
            while offset < file_data.len() {
                let end = (offset + chunk_sz).min(file_data.len());
                let is_last = file_idx + 1 == total_files && end == file_data.len();
                self.outbox.push(RaftMessage {
                    from: self.cfg.id,
                    to: peer,
                    term: self.current_term,
                    payload: RaftMessagePayload::InstallSnapshotReq {
                        chunk: SnapshotChunk {
                            snapshot_index: snap_idx,
                            snapshot_term: snap_term,
                            meta: if first_chunk {
                                first_chunk = false;
                                Some(payload.meta.clone())
                            } else {
                                None
                            },
                            file_idx: file_idx as u32,
                            offset: offset as u64,
                            data: file_data.slice(offset..end),
                            done: is_last,
                        },
                    },
                });
                offset = end;
            }
        }
    }

    pub fn step(&mut self, msg: RaftMessage) -> Result<()> {
        if !self.cfg.peers.contains(&msg.from) {
            return Ok(());
        }

        // Pre-Vote does NOT disrupt a healthy cluster's term or leader lease.
        if let RaftMessagePayload::PreVoteReq {
            last_log_index,
            last_log_term,
        } = msg.payload
        {
            let lease_active = self.heard_from_leader
                && self.election_elapsed < self.cfg.election_timeout_min;
            let granted = !lease_active
                && msg.term >= self.current_term
                && self.log.is_up_to_date(last_log_index, last_log_term);
            self.outbox.push(RaftMessage {
                from: self.cfg.id,
                to: msg.from,
                term: self.current_term,
                payload: RaftMessagePayload::PreVoteResp { granted },
            });
            return Ok(());
        }

        if let RaftMessagePayload::PreVoteResp { granted } = msg.payload {
            if self.role == Role::PreCandidate {
                if granted && msg.term <= self.current_term + 1 {
                    self.pre_votes_granted.insert(msg.from);
                    if self.pre_votes_granted.len() >= self.cfg.quorum() {
                        self.start_election();
                    }
                } else if !granted && msg.term > self.current_term {
                    // Peer is in a higher term; adopt it and step down to avoid livelock.
                    self.become_follower(msg.term, 0);
                }
            }
            return Ok(());
        }

        // CheckQuorum follower lease rejection for disruptive VoteReq.
        if let RaftMessagePayload::VoteReq {
            last_log_index,
            last_log_term,
        } = msg.payload
        {
            let lease_active = self.heard_from_leader
                && self.election_elapsed < self.cfg.election_timeout_min;
            if lease_active {
                self.outbox.push(RaftMessage {
                    from: self.cfg.id,
                    to: msg.from,
                    term: self.current_term,
                    payload: RaftMessagePayload::VoteResp { granted: false },
                });
                return Ok(());
            }

            if msg.term > self.current_term {
                self.become_follower(msg.term, 0);
            }
            let granted = msg.term == self.current_term
                && (self.voted_for == 0 || self.voted_for == msg.from)
                && self.log.is_up_to_date(last_log_index, last_log_term);
            if granted {
                self.voted_for = msg.from;
                self.reset_election_timeout();
            }
            self.outbox.push(RaftMessage {
                from: self.cfg.id,
                to: msg.from,
                term: self.current_term,
                payload: RaftMessagePayload::VoteResp { granted },
            });
            return Ok(());
        }

        // Standard Raft term rule for all other messages.
        if msg.term > self.current_term {
            let leader = match &msg.payload {
                RaftMessagePayload::AppendEntriesReq { .. }
                | RaftMessagePayload::HeartbeatReq { .. }
                | RaftMessagePayload::InstallSnapshotReq { .. } => msg.from,
                _ => 0,
            };
            self.become_follower(msg.term, leader);
        }

        if msg.term < self.current_term {
            // Reply so stale leaders immediately discover our higher term.
            match msg.payload {
                RaftMessagePayload::AppendEntriesReq { .. } => {
                    self.outbox.push(RaftMessage {
                        from: self.cfg.id,
                        to: msg.from,
                        term: self.current_term,
                        payload: RaftMessagePayload::AppendEntriesResp {
                            success: false,
                            match_index: 0,
                            conflict_term: 0,
                            conflict_index: 0,
                        },
                    });
                }
                RaftMessagePayload::InstallSnapshotReq { chunk } => {
                    self.outbox.push(RaftMessage {
                        from: self.cfg.id,
                        to: msg.from,
                        term: self.current_term,
                        payload: RaftMessagePayload::InstallSnapshotResp {
                            snapshot_index: chunk.snapshot_index,
                            success: false,
                        },
                    });
                }
                _ => {}
            }
            return Ok(());
        }

        match msg.payload {
            RaftMessagePayload::VoteResp { granted } => {
                if self.role == Role::Candidate && granted {
                    self.votes_granted.insert(msg.from);
                    if self.votes_granted.len() >= self.cfg.quorum() {
                        self.become_leader();
                    }
                }
            }
            RaftMessagePayload::AppendEntriesReq {
                prev_log_index,
                prev_log_term,
                leader_commit,
                entries,
            } => {
                self.become_follower(msg.term, msg.from);
                let resp = match self
                    .log
                    .maybe_append(prev_log_index, prev_log_term, leader_commit, &entries)
                {
                    AppendOutcome::Matched { match_index, .. } => {
                        RaftMessagePayload::AppendEntriesResp {
                            success: true,
                            match_index,
                            conflict_term: 0,
                            conflict_index: 0,
                        }
                    }
                    AppendOutcome::Conflict {
                        conflict_term,
                        conflict_index,
                    } => RaftMessagePayload::AppendEntriesResp {
                        success: false,
                        match_index: 0,
                        conflict_term,
                        conflict_index,
                    },
                };
                self.outbox.push(RaftMessage {
                    from: self.cfg.id,
                    to: msg.from,
                    term: self.current_term,
                    payload: resp,
                });
            }
            RaftMessagePayload::AppendEntriesResp {
                success,
                match_index,
                conflict_term,
                conflict_index,
            } => {
                if self.role != Role::Leader {
                    return Ok(());
                }
                self.recent_active.insert(msg.from);
                if success {
                    let prev_match = self.match_index.get(&msg.from).copied().unwrap_or(0);
                    if match_index > prev_match {
                        self.match_index.insert(msg.from, match_index);
                        self.next_index.insert(msg.from, match_index + 1);
                        self.maybe_advance_commit();
                    }
                    if self.log.last_index() >= self.next_index.get(&msg.from).copied().unwrap_or(1)
                    {
                        self.send_append_to(msg.from);
                    }
                } else {
                    // Fast term-based backtracking, clamped so stale rejections never regress below match_index + 1.
                    let floor = self
                        .match_index
                        .get(&msg.from)
                        .copied()
                        .unwrap_or(0)
                        .saturating_add(1);
                    let new_next = if conflict_term > 0 {
                        if let Some(last_of_term) = self.log.last_index_of_term(conflict_term) {
                            last_of_term + 1
                        } else {
                            conflict_index.max(1)
                        }
                    } else {
                        conflict_index.max(1)
                    }
                    .max(floor);
                    self.next_index.insert(msg.from, new_next);
                    self.send_append_to(msg.from);
                }
            }
            RaftMessagePayload::HeartbeatReq { leader_commit: _, ctx } => {
                // SAFETY: Never advance follower `commit_index` from an unverified HeartbeatReq
                // (its log entries may still hold conflicting uncommitted entries from an older term).
                // `commit_index` advances strictly via verified `AppendEntriesReq`.
                self.become_follower(msg.term, msg.from);
                self.outbox.push(RaftMessage {
                    from: self.cfg.id,
                    to: msg.from,
                    term: self.current_term,
                    payload: RaftMessagePayload::HeartbeatResp { ctx },
                });
            }
            RaftMessagePayload::HeartbeatResp { ctx } => {
                if self.role != Role::Leader {
                    return Ok(());
                }
                self.recent_active.insert(msg.from);
                if ctx != 0 {
                    let quorum = self.cfg.quorum();
                    let mut completed = Vec::new();
                    self.pending_reads.retain_mut(|pr| {
                        if pr.ctx == ctx {
                            pr.acks.insert(msg.from);
                            if pr.acks.len() >= quorum {
                                completed.push(ReadState {
                                    index: pr.index,
                                    ctx: pr.ctx,
                                });
                                return false;
                            }
                        }
                        true
                    });
                    self.ready_read_states.extend(completed);
                }
            }
            RaftMessagePayload::InstallSnapshotReq { chunk } => {
                self.become_follower(msg.term, msg.from);
                self.handle_snapshot_chunk(msg.from, chunk);
            }
            RaftMessagePayload::InstallSnapshotResp {
                snapshot_index,
                success,
            } => {
                if self.role != Role::Leader {
                    return Ok(());
                }
                self.recent_active.insert(msg.from);
                self.inflight_snapshot.remove(&msg.from);
                if success {
                    let prev_match = self.match_index.get(&msg.from).copied().unwrap_or(0);
                    if snapshot_index > prev_match {
                        self.match_index.insert(msg.from, snapshot_index);
                        self.next_index.insert(msg.from, snapshot_index + 1);
                        self.maybe_advance_commit();
                    }
                    self.send_append_to(msg.from);
                }
            }
            RaftMessagePayload::PreVoteReq { .. }
            | RaftMessagePayload::PreVoteResp { .. }
            | RaftMessagePayload::VoteReq { .. } => unreachable!(),
        }
        Ok(())
    }

    fn handle_snapshot_chunk(&mut self, from: NodeId, chunk: SnapshotChunk) {
        // Ignore stale snapshots already covered by our commit_index.
        if chunk.snapshot_index <= self.log.committed_index {
            self.outbox.push(RaftMessage {
                from: self.cfg.id,
                to: from,
                term: self.current_term,
                payload: RaftMessagePayload::InstallSnapshotResp {
                    snapshot_index: chunk.snapshot_index,
                    success: true,
                },
            });
            return;
        }

        // Also handle chunk arriving out-of-order relative to metadata chunk.
        if let Some(meta) = chunk.meta {
            if meta.snapshot_index != chunk.snapshot_index
                || meta.snapshot_term != chunk.snapshot_term
            {
                self.outbox.push(RaftMessage {
                    from: self.cfg.id,
                    to: from,
                    term: self.current_term,
                    payload: RaftMessagePayload::InstallSnapshotResp {
                        snapshot_index: chunk.snapshot_index,
                        success: false,
                    },
                });
                return;
            }
            let need_init = self
                .incoming_snapshot
                .as_ref()
                .is_none_or(|inc| {
                    inc.meta.snapshot_index != meta.snapshot_index
                        || inc.meta.snapshot_term != meta.snapshot_term
                });
            if need_init {
                let Some(inc) = IncomingSnapshot::try_new(meta) else {
                    self.outbox.push(RaftMessage {
                        from: self.cfg.id,
                        to: from,
                        term: self.current_term,
                        payload: RaftMessagePayload::InstallSnapshotResp {
                            snapshot_index: chunk.snapshot_index,
                            success: false,
                        },
                    });
                    return;
                };
                self.incoming_snapshot = Some(inc);
            }
        }

        let Some(inc) = self.incoming_snapshot.as_mut() else {
            // Chunk arrived before metadata (e.g. chunk 0 dropped or reordered); ask leader to retry.
            self.outbox.push(RaftMessage {
                from: self.cfg.id,
                to: from,
                term: self.current_term,
                payload: RaftMessagePayload::InstallSnapshotResp {
                    snapshot_index: chunk.snapshot_index,
                    success: false,
                },
            });
            return;
        };
        if inc.meta.snapshot_index != chunk.snapshot_index
            || inc.meta.snapshot_term != chunk.snapshot_term
        {
            self.outbox.push(RaftMessage {
                from: self.cfg.id,
                to: from,
                term: self.current_term,
                payload: RaftMessagePayload::InstallSnapshotResp {
                    snapshot_index: chunk.snapshot_index,
                    success: false,
                },
            });
            return;
        }

        let f_idx = chunk.file_idx as usize;
        let off = usize::try_from(chunk.offset).ok();
        let end = off.and_then(|o| o.checked_add(chunk.data.len()));
        let chunk_valid = if let (Some(off), Some(end), Some(buf), Some(ranges)) =
            (off, end, inc.files.get_mut(f_idx), inc.received.get_mut(f_idx))
        {
            if end <= buf.len() {
                buf[off..end].copy_from_slice(&chunk.data);
                IncomingSnapshot::mark_received(ranges, off, end);
                true
            } else {
                false
            }
        } else {
            false
        };
        if !chunk_valid {
            self.outbox.push(RaftMessage {
                from: self.cfg.id,
                to: from,
                term: self.current_term,
                payload: RaftMessagePayload::InstallSnapshotResp {
                    snapshot_index: chunk.snapshot_index,
                    success: false,
                },
            });
            return;
        }

        if !inc.is_complete() {
            return;
        }

        let finished = self.incoming_snapshot.take().unwrap();
        // Verify exact size and CRC32 for every snapshot file before handing to storage.
        let mut valid = finished.files.len() == finished.meta.files.len();
        if valid {
            for (data, fm) in finished.files.iter().zip(finished.meta.files.iter()) {
                if data.len() as u64 != fm.file_size || crc32(data) != fm.crc32 {
                    valid = false;
                    break;
                }
            }
        }
        if !valid {
            self.outbox.push(RaftMessage {
                from: self.cfg.id,
                to: from,
                term: self.current_term,
                payload: RaftMessagePayload::InstallSnapshotResp {
                    snapshot_index: chunk.snapshot_index,
                    success: false,
                },
            });
            return;
        }

        let file_bytes: Vec<Bytes> = finished.files.into_iter().map(Bytes::from).collect();
        self.ready_snapshot = Some(SnapshotPayload {
            meta: finished.meta,
            file_bytes,
        });
        self.outbox.push(RaftMessage {
            from: self.cfg.id,
            to: from,
            term: self.current_term,
            payload: RaftMessagePayload::InstallSnapshotResp {
                snapshot_index: chunk.snapshot_index,
                success: true,
            },
        });
    }

    fn maybe_advance_commit(&mut self) {
        if self.role != Role::Leader {
            return;
        }
        let mut matched = Vec::with_capacity(self.cfg.peers.len());
        matched.push(self.log.last_index());
        for peer in self.peers_other_than_self() {
            matched.push(self.match_index.get(&peer).copied().unwrap_or(0));
        }
        matched.sort_unstable_by(|a, b| b.cmp(a));
        let quorum_idx = matched[self.cfg.quorum() - 1];

        // Raft §5.4.2: only commit entries from the current term directly.
        if quorum_idx > self.log.committed_index
            && self.log.term_at(quorum_idx) == Some(self.current_term)
        {
            self.log.committed_index = quorum_idx;
            if self.noop_committed() && !self.waiting_noop_reads.is_empty() {
                let waiting = std::mem::take(&mut self.waiting_noop_reads);
                for ctx in waiting {
                    self.start_read_index(ctx);
                }
            }
        }
    }

    pub fn has_ready(&self) -> bool {
        self.hard_state() != self.last_persisted_hs
            || self.log.truncate_suffix_from.is_some()
            || !self.log.unpersisted_entries().is_empty()
            || self.ready_snapshot.is_some()
            || !self.log.committed_entries_to_apply().is_empty()
            || !self.outbox.is_empty()
            || !self.ready_read_states.is_empty()
    }

    pub fn ready(&mut self) -> Ready {
        let hs = self.hard_state();
        let hard_state = (hs != self.last_persisted_hs).then_some(hs);
        let truncate_suffix_from = self.log.truncate_suffix_from;
        let entries = self.log.unpersisted_entries();
        let snapshot = self.ready_snapshot.take();
        let committed_entries = self.log.committed_entries_to_apply();
        let messages = std::mem::take(&mut self.outbox);
        let read_states = std::mem::take(&mut self.ready_read_states);
        Ready {
            hard_state,
            truncate_suffix_from,
            entries,
            snapshot,
            committed_entries,
            messages,
            read_states,
        }
    }

    /// Drains pending outbound messages without taking snapshots or read states.
    pub fn take_messages(&mut self) -> Vec<RaftMessage> {
        std::mem::take(&mut self.outbox)
    }

    /// Restores ready outputs that were not yet delivered because processing failed before `advance()`.
    pub fn restore_ready(
        &mut self,
        snapshot: Option<SnapshotPayload>,
        mut messages: Vec<RaftMessage>,
        mut read_states: Vec<ReadState>,
    ) {
        if snapshot.is_some() && self.ready_snapshot.is_none() {
            self.ready_snapshot = snapshot;
        }
        if !messages.is_empty() {
            messages.append(&mut self.outbox);
            self.outbox = messages;
        }
        if !read_states.is_empty() {
            read_states.append(&mut self.ready_read_states);
            self.ready_read_states = read_states;
        }
    }

    pub fn advance(&mut self, ack: ReadyAck) {
        if let Some(hs) = ack.persisted_hard_state {
            self.last_persisted_hs = hs;
        }
        self.log.truncate_suffix_from = None;
        if ack.persisted_index > self.log.persisted_index {
            self.log.persisted_index = ack.persisted_index;
        }
        if ack.installed_snapshot_index > 0 {
            let term = self.log.snapshot_term;
            self.log.install_snapshot(ack.installed_snapshot_index, term);
        }
        if ack.applied_index > self.log.applied_index {
            self.log.applied_index = ack.applied_index;
        }
    }
}
