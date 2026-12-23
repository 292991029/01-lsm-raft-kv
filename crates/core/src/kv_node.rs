use std::sync::Arc;

use bytes::Bytes;

use crate::codec::{ValueKind, crc32, read_bytes, read_u8, read_u32_le, read_u64_le};
use crate::env::{DeterministicRng, FileSystem};
use crate::error::{AbortReason, KvError, NodeId, Result};
use crate::mvcc::{TxnCommitPayload, TxnOutcome, validate_txn_commit};
pub use crate::raft::types::{SYS_DEDUP_PREFIX, SYS_PREFIX};
use crate::raft::types::validate_raft_txn;
use crate::raft::{
    RaftCommand, RaftConfig, RaftEntryType, RaftLog, RaftMessage, RaftNode, RaftWal, ReadCtx,
    ReadState, ReadyAck, SnapshotFileMeta, SnapshotMeta, SnapshotPayload,
};
use crate::storage::{
    LsmCore, LsmOptions, LsmWriteBatch, RaftBatchMeta, WriteOp,
};

/// Per-step output emitted by [`KvNode::process_ready`].
#[derive(Clone, Debug, Default)]
pub struct NodeStepOutput {
    pub messages: Vec<RaftMessage>,
    /// A failed export is retried on the next append broadcast. Other RPCs still go out.
    pub snapshot_export_error: Option<KvError>,
    pub read_states: Vec<ReadState>,
    /// `(log_index, client_id, seq_id, outcome)` for every newly applied `TxnCommit`.
    pub applied_txns: Vec<(u64, u64, u64, TxnOutcome)>,
    /// `(log_index, entry_term, data_crc32)` for every entry applied (for `StateMachineSafety`).
    pub applied_log_fingerprints: Vec<(u64, u64, u32)>,
    /// `(log_index, entry_type)` paired with `applied_log_fingerprints`.
    pub applied_entry_types: Vec<(u64, RaftEntryType)>,
}

/// Complete single-node replicated KV state machine combining `RaftNode` + `RaftWal` + `LsmCore`.
pub struct KvNode<F: FileSystem, R: DeterministicRng> {
    fs: Arc<F>,
    pub raft: RaftNode<R>,
    raft_wal: RaftWal<F>,
    pub lsm: LsmCore<F, R>,
    pending_applied_txns: Vec<(u64, u64, u64, TxnOutcome)>,
    pending_applied_log_fingerprints: Vec<(u64, u64, u32)>,
    pending_applied_entry_types: Vec<(u64, RaftEntryType)>,
}

impl<F: FileSystem, R: DeterministicRng> KvNode<F, R> {
    pub fn open(
        fs: Arc<F>,
        raft_cfg: RaftConfig,
        lsm_opts: LsmOptions,
        raft_rng: R,
        lsm_rng: R,
    ) -> Result<Self> {
        let mode = lsm_opts.recovery_mode;
        let lsm = LsmCore::open(Arc::clone(&fs), lsm_rng, lsm_opts)?;
        let (mut raft_wal, mut rec) = RaftWal::open_or_create(&*fs, mode)?;
        let mut log = RaftLog::new(rec.snapshot_index, rec.snapshot_term, rec.entries);
        let lsm_idx = lsm.applied_index();
        let lsm_term = lsm.applied_term();
        if lsm_idx > log.snapshot_index && log.term_at(lsm_idx) != Some(lsm_term) {
            // Repair crash window between `lsm.install_snapshot_atomic` and `raft_wal.compact_and_rotate`.
            rec.hard_state.commit_index = rec.hard_state.commit_index.max(lsm_idx);
            raft_wal.compact_and_rotate(&*fs, rec.hard_state, lsm_idx, lsm_term, &[])?;
            log = RaftLog::new(lsm_idx, lsm_term, Vec::new());
        }
        log.applied_index = lsm_idx;
        log.committed_index = log
            .committed_index
            .max(rec.hard_state.commit_index)
            .max(lsm_idx)
            .min(log.last_index().max(log.snapshot_index));
        let raft = RaftNode::new(raft_cfg, raft_rng, rec.hard_state, log);
        Ok(Self {
            fs,
            raft,
            raft_wal,
            lsm,
            pending_applied_txns: Vec::new(),
            pending_applied_log_fingerprints: Vec::new(),
            pending_applied_entry_types: Vec::new(),
        })
    }

    pub fn id(&self) -> NodeId {
        self.raft.id()
    }

    pub fn is_leader(&self) -> bool {
        self.raft.is_leader()
    }

    pub fn tick(&mut self) {
        self.raft.tick();
    }

    pub fn step(&mut self, msg: RaftMessage) -> Result<()> {
        self.raft.step(msg)
    }

    pub fn propose(&mut self, cmd: RaftCommand) -> Result<u64> {
        self.raft.propose(cmd)
    }

    pub fn read_index(&mut self, ctx: ReadCtx) -> Result<()> {
        self.raft.read_index(ctx)
    }

    /// Reads user-visible key at snapshot `read_ts`.
    pub fn get_at(&self, key: &[u8], read_ts: u64) -> Result<Option<Bytes>> {
        if key.starts_with(SYS_PREFIX) {
            return Ok(None);
        }
        self.lsm.get_at(key, read_ts)
    }

    /// Range scan filtering out internal system keys (`\x00__sys_*`).
    pub fn scan_at(&self, start: &[u8], end: &[u8], read_ts: u64) -> Result<Vec<(Bytes, Bytes)>> {
        let rows = self.lsm.scan_at(start, end, read_ts)?;
        Ok(rows
            .into_iter()
            .filter(|(k, _)| !k.starts_with(SYS_PREFIX))
            .collect())
    }

    /// Drives one full Sans-I/O Ready/Advance cycle obeying the strict durability contract:
    /// 1. Persist `raft_wal` (abort BEFORE sending RPCs or advancing if `Err(Io)`!)
    /// 2. Atomically install any validated snapshot (fresh local `sst_id`s)
    /// 3. Deterministically apply `committed_entries` (pausing on `WriteStall` to flush first)
    /// 4. Auto-compact Raft log once past `snapshot_threshold_entries`
    /// 5. Fulfill pending leader snapshot exports (with SST pinning)
    /// 6. Call `raft.advance(ack)`
    pub fn process_ready(&mut self) -> Result<NodeStepOutput> {
        let mut out = NodeStepOutput::default();
        if !self.raft.has_ready() {
            out.snapshot_export_error = self.fulfill_snapshot_requests().err();
            out.messages = self.raft.take_messages();
            out.applied_txns = std::mem::take(&mut self.pending_applied_txns);
            out.applied_log_fingerprints =
                std::mem::take(&mut self.pending_applied_log_fingerprints);
            out.applied_entry_types = std::mem::take(&mut self.pending_applied_entry_types);
            return Ok(out);
        }

        let mut ready = self.raft.ready();

        // Step 0: If a previous I/O error poisoned `raft_wal`, rotate cleanly before persisting.
        let mut wal_already_persisted = false;
        if self.raft_wal.is_poisoned() {
            let log = self.raft.log();
            let rotate_res = self.raft_wal.compact_and_rotate(
                &*self.fs,
                self.raft.hard_state(),
                log.snapshot_index,
                log.snapshot_term,
                log.all_entries(),
            );
            if let Err(err) = rotate_res {
                self.raft
                    .restore_ready(ready.snapshot, ready.messages, ready.read_states);
                return Err(err);
            }
            wal_already_persisted = true;
        }

        // Step 1: Persist hard state, truncation, and new entries BEFORE sending messages.
        if !wal_already_persisted
            && let Err(err) = self.raft_wal.persist_ready(
                ready.truncate_suffix_from,
                ready.hard_state,
                &ready.entries,
            )
        {
            self.raft
                .restore_ready(ready.snapshot, ready.messages, ready.read_states);
            return Err(err);
        }
        let persisted_index = if wal_already_persisted {
            self.raft.log().last_index()
        } else {
            ready
                .entries
                .last()
                .map_or(self.raft.log().persisted_index, |e| e.index)
        };

        let mut installed_snapshot_index = 0u64;

        // Step 2: Install snapshot atomically if received.
        if let Some(snap) = ready.snapshot.take() {
            let meta = snap.meta.clone();
            let level_count = meta.level_count as usize;
            let mut level_files: Vec<Vec<Bytes>> = (0..level_count).map(|_| Vec::new()).collect();
            for (fm, bytes) in meta.files.iter().zip(snap.file_bytes.iter().cloned()) {
                let idx = fm.level as usize;
                if idx >= level_files.len() {
                    self.raft.advance(ReadyAck {
                        persisted_hard_state: ready.hard_state,
                        persisted_index,
                        applied_index: self.lsm.applied_index(),
                        installed_snapshot_index: 0,
                    });
                    self.raft
                        .restore_ready(None, ready.messages, ready.read_states);
                    return Err(KvError::Corruption(format!(
                        "snapshot file level {} >= level_count {}",
                        fm.level, meta.level_count
                    )));
                }
                level_files[idx].push(bytes);
            }
            let lsm_already_has_snap = self.lsm.applied_index() == meta.snapshot_index
                && self.lsm.applied_term() == meta.snapshot_term;
            if !lsm_already_has_snap
                && let Err(err) = self.lsm.install_snapshot_atomic(
                    meta.snapshot_index,
                    meta.snapshot_term,
                    meta.gc_floor,
                    level_files,
                )
            {
                self.raft.advance(ReadyAck {
                    persisted_hard_state: ready.hard_state,
                    persisted_index,
                    applied_index: self.lsm.applied_index(),
                    installed_snapshot_index: 0,
                });
                self.raft
                    .restore_ready(Some(snap), ready.messages, ready.read_states);
                return Err(err);
            }
            // Persist raft_wal rotation BEFORE mutating log prefix or removing old segments.
            let tail: Vec<_> = if self.raft.log().term_at(meta.snapshot_index)
                == Some(meta.snapshot_term)
            {
                self.raft
                    .log()
                    .all_entries()
                    .iter()
                    .filter(|e| e.index > meta.snapshot_index)
                    .cloned()
                    .collect()
            } else {
                Vec::new()
            };
            if let Err(err) = self.raft_wal.compact_and_rotate(
                &*self.fs,
                self.raft.hard_state(),
                meta.snapshot_index,
                meta.snapshot_term,
                &tail,
            ) {
                self.raft.advance(ReadyAck {
                    persisted_hard_state: ready.hard_state,
                    persisted_index,
                    applied_index: self.lsm.applied_index(),
                    installed_snapshot_index: 0,
                });
                self.raft
                    .restore_ready(Some(snap), ready.messages, ready.read_states);
                return Err(err);
            }
            self.raft
                .log_mut()
                .install_snapshot(meta.snapshot_index, meta.snapshot_term);
            installed_snapshot_index = meta.snapshot_index;
        }

        // Step 3: Deterministically apply committed entries.
        let mut applied_index = self.lsm.applied_index().max(installed_snapshot_index);
        for entry in ready.committed_entries {
            if entry.index <= self.lsm.applied_index() {
                applied_index = applied_index.max(entry.index);
                continue;
            }
            let fp_crc = crc32(&entry.data);
            let apply_res: Result<Option<(u64, u64, u64, TxnOutcome)>> = (|| {
                match entry.entry_type {
                    RaftEntryType::Noop => {
                        let batch = LsmWriteBatch {
                            commit_ts: entry.index,
                            raft_meta: Some(crate::storage::RaftBatchMeta {
                                applied_index: entry.index,
                                applied_term: entry.term,
                                gc_floor: self.lsm.gc_floor(),
                            }),
                            client_dedup: Vec::new(),
                            ops: Vec::new(),
                        };
                        self.apply_batch_with_backpressure(batch)?;
                        Ok(None)
                    }
                    RaftEntryType::AdvanceGcFloor => {
                        if let Some(RaftCommand::AdvanceGcFloor(new_floor)) =
                            RaftCommand::decode_data(entry.entry_type, &entry.data)?
                        {
                            let effective_floor = self.lsm.gc_floor().max(new_floor);
                            let batch = LsmWriteBatch {
                                commit_ts: entry.index,
                                raft_meta: Some(RaftBatchMeta {
                                    applied_index: entry.index,
                                    applied_term: entry.term,
                                    gc_floor: effective_floor,
                                }),
                                client_dedup: Vec::new(),
                                ops: Vec::new(),
                            };
                            self.apply_batch_with_backpressure(batch)?;
                        }
                        Ok(None)
                    }
                    RaftEntryType::TxnCommit => {
                        if let Some(RaftCommand::TxnCommit(payload)) =
                            RaftCommand::decode_data(entry.entry_type, &entry.data)?
                        {
                            let outcome =
                                self.apply_txn_commit(entry.index, entry.term, &payload)?;
                            Ok(Some((
                                entry.index,
                                payload.client_id,
                                payload.seq_id,
                                outcome,
                            )))
                        } else {
                            Ok(None)
                        }
                    }
                }
            })();
            let maybe_txn = match apply_res {
                Ok(t) => t,
                Err(err) => {
                    self.raft.advance(ReadyAck {
                        persisted_hard_state: ready.hard_state,
                        persisted_index,
                        applied_index,
                        installed_snapshot_index,
                    });
                    self.raft
                        .restore_ready(None, ready.messages, ready.read_states);
                    return Err(err);
                }
            };
            applied_index = entry.index;
            if let Some(txn) = maybe_txn {
                self.pending_applied_txns.push(txn);
            }
            self.pending_applied_log_fingerprints
                .push((entry.index, entry.term, fp_crc));
            self.pending_applied_entry_types
                .push((entry.index, entry.entry_type));
        }

        // Step 4: Advance Raft cursors BEFORE compaction checks.
        self.raft.advance(ReadyAck {
            persisted_hard_state: ready.hard_state,
            persisted_index,
            applied_index,
            installed_snapshot_index,
        });

        // Step 5: Automatic Raft log snapshot compaction once past threshold.
        let threshold = self.raft.config().snapshot_threshold_entries;
        if threshold > 0
            && self.lsm.applied_index()
                >= self.raft.log().snapshot_index.saturating_add(threshold)
            && let Err(err) = self.trigger_local_snapshot()
        {
            self.raft
                .restore_ready(None, ready.messages, ready.read_states);
            return Err(err);
        }

        // Step 6: Fulfill lagging follower snapshot requests (if leader).
        out.snapshot_export_error = self.fulfill_snapshot_requests().err();
        let mut msgs = ready.messages;
        msgs.extend(self.raft.take_messages());

        out.messages = msgs;
        out.read_states = ready.read_states;
        out.applied_txns = std::mem::take(&mut self.pending_applied_txns);
        out.applied_log_fingerprints = std::mem::take(&mut self.pending_applied_log_fingerprints);
        out.applied_entry_types = std::mem::take(&mut self.pending_applied_entry_types);
        Ok(out)
    }

    fn apply_txn_commit(
        &mut self,
        log_index: u64,
        log_term: u64,
        payload: &TxnCommitPayload,
    ) -> Result<TxnOutcome> {
        let dedup_key = dedup_key_for_client(payload.client_id);

        // Idempotency check persisted in LSM (survives crash & snapshot install).
        if payload.client_id != 0
            && let Some(prev_bytes) = self.lsm.get(&dedup_key)?
        {
            let (last_seq, last_outcome) = decode_dedup_value(&prev_bytes)?;
            if payload.seq_id == last_seq {
                let noop_batch = LsmWriteBatch {
                    commit_ts: log_index,
                    raft_meta: Some(RaftBatchMeta {
                        applied_index: log_index,
                        applied_term: log_term,
                        gc_floor: self.lsm.gc_floor(),
                    }),
                    client_dedup: Vec::new(),
                    ops: Vec::new(),
                };
                self.apply_batch_with_backpressure(noop_batch)?;
                return Ok(last_outcome);
            }
            if payload.seq_id < last_seq {
                let outcome = TxnOutcome::Aborted(AbortReason::StaleReadTimestamp {
                    read_ts: payload.read_ts,
                    gc_floor: self.lsm.gc_floor(),
                });
                let noop_batch = LsmWriteBatch {
                    commit_ts: log_index,
                    raft_meta: Some(RaftBatchMeta {
                        applied_index: log_index,
                        applied_term: log_term,
                        gc_floor: self.lsm.gc_floor(),
                    }),
                    client_dedup: Vec::new(),
                    ops: Vec::new(),
                };
                self.apply_batch_with_backpressure(noop_batch)?;
                return Ok(outcome);
            }
        }

        // Only deterministic input errors (timestamp, key, or batch size) may be consumed
        // as aborts on replay. Storage and decoding errors must stop apply.
        let validation = match validate_raft_txn(payload, log_index) {
            Ok(()) => {
                let view = self.lsm.snapshot_view();
                validate_txn_commit(&view, payload, log_index, Some(self.lsm.gc_floor()))?
            }
            Err(KvError::InvalidArgument(_)) => Err(AbortReason::InvalidRequest),
            Err(e) => return Err(e),
        };
        let mut ops = Vec::new();
        let outcome = match validation {
            Ok(()) => {
                for (k, v) in &payload.write_set {
                    match v {
                        Some(val) => ops.push(WriteOp {
                            kind: ValueKind::Put,
                            key: k.clone(),
                            value: val.clone(),
                        }),
                        None => ops.push(WriteOp {
                            kind: ValueKind::Delete,
                            key: k.clone(),
                            value: Bytes::new(),
                        }),
                    }
                }
                TxnOutcome::Committed {
                    commit_ts: log_index,
                }
            }
            Err(reason) => TxnOutcome::Aborted(reason),
        };

        if payload.client_id != 0 {
            ops.push(WriteOp {
                kind: ValueKind::Put,
                key: dedup_key,
                value: encode_dedup_value(payload.seq_id, &outcome),
            });
        }

        let batch = LsmWriteBatch {
            commit_ts: log_index,
            raft_meta: Some(RaftBatchMeta {
                applied_index: log_index,
                applied_term: log_term,
                gc_floor: self.lsm.gc_floor(),
            }),
            client_dedup: Vec::new(),
            ops,
        };
        self.apply_batch_with_backpressure(batch)?;
        Ok(outcome)
    }

    fn apply_batch_with_backpressure(&mut self, batch: LsmWriteBatch) -> Result<()> {
        loop {
            match self.lsm.apply_write_batch(batch.clone()) {
                Ok(()) => return Ok(()),
                Err(KvError::WriteStall) => {
                    self.lsm.flush_next_immutable()?;
                }
                Err(e) => return Err(e),
            }
        }
    }

    pub fn trigger_local_snapshot(&mut self) -> Result<()> {
        self.lsm.flush_all_memtables()?;
        let snap_idx = self.lsm.applied_index();
        let snap_term = self.lsm.applied_term();
        if snap_idx <= self.raft.log().snapshot_index {
            return Ok(());
        }
        // Persist latest metadata even when active/immutable memtables were empty
        // (e.g. only Noop / AdvanceGcFloor entries applied since last flush).
        self.lsm.persist_meta()?;
        let tail: Vec<_> = self
            .raft
            .log()
            .all_entries()
            .iter()
            .filter(|e| e.index > snap_idx)
            .cloned()
            .collect();
        self.raft_wal.compact_and_rotate(
            &*self.fs,
            self.raft.hard_state(),
            snap_idx,
            snap_term,
            &tail,
        )?;
        self.raft.log_mut().compact_to(snap_idx, snap_term);
        Ok(())
    }

    fn fulfill_snapshot_requests(&mut self) -> Result<()> {
        let reqs = self.raft.take_snapshot_requests();
        if reqs.is_empty() {
            return Ok(());
        }
        let (snap_idx, snap_term, gc_floor, level_sst_ids, pinned_ids) =
            self.lsm.export_snapshot_files()?;

        // Read the entire pinned layout before queuing any chunk. Always release the pins,
        // including on a read failure. Failed peers remain eligible for the next heartbeat.
        let files = self.read_snapshot_files(&level_sst_ids);
        let unpin = self.lsm.unpin_ssts(&pinned_ids);
        let (files_meta, file_bytes) = files?;
        unpin?;

        let payload = SnapshotPayload {
            meta: SnapshotMeta {
                snapshot_index: snap_idx,
                snapshot_term: snap_term,
                gc_floor,
                level_count: level_sst_ids.len() as u32,
                files: files_meta,
            },
            file_bytes,
        };
        for peer in reqs {
            self.raft.supply_snapshot(peer, payload.clone());
        }
        Ok(())
    }

    fn read_snapshot_files(
        &self,
        levels: &[Vec<u64>],
    ) -> Result<(Vec<SnapshotFileMeta>, Vec<Bytes>)> {
        let mut metadata = Vec::new();
        let mut contents = Vec::new();
        for (level, ids) in levels.iter().enumerate() {
            for &id in ids {
                let bytes = self.lsm.read_sst_bytes(id)?;
                metadata.push(SnapshotFileMeta {
                    level: u8::try_from(level).map_err(|_| {
                        KvError::InvalidArgument("snapshot level exceeds u8".into())
                    })?,
                    file_size: bytes.len() as u64,
                    crc32: crc32(&bytes),
                });
                contents.push(bytes);
            }
        }
        Ok((metadata, contents))
    }
}

fn dedup_key_for_client(client_id: u64) -> Bytes {
    let mut k = Vec::with_capacity(SYS_DEDUP_PREFIX.len() + 8);
    k.extend_from_slice(SYS_DEDUP_PREFIX);
    k.extend_from_slice(&client_id.to_be_bytes());
    Bytes::from(k)
}

fn encode_dedup_value(seq_id: u64, outcome: &TxnOutcome) -> Bytes {
    let mut buf = Vec::with_capacity(17);
    buf.extend_from_slice(&seq_id.to_le_bytes());
    match outcome {
        TxnOutcome::Committed { commit_ts } => {
            buf.push(1);
            buf.extend_from_slice(&commit_ts.to_le_bytes());
        }
        TxnOutcome::Aborted(reason) => {
            buf.push(2);
            let tag: u8 = match reason {
                AbortReason::WriteWriteConflict { .. } => 1,
                AbortReason::ReadWriteConflict { .. } => 2,
                AbortReason::RangeConflict { .. } => 3,
                AbortReason::StaleReadTimestamp { .. } => 4,
                AbortReason::InvalidRequest => 5,
            };
            buf.push(tag);
            match reason {
                AbortReason::WriteWriteConflict { key }
                | AbortReason::ReadWriteConflict { key } => {
                    buf.extend_from_slice(&(key.len() as u32).to_le_bytes());
                    buf.extend_from_slice(key);
                }
                AbortReason::RangeConflict { start, end } => {
                    buf.extend_from_slice(&(start.len() as u32).to_le_bytes());
                    buf.extend_from_slice(start);
                    // Preserve byte-for-byte legacy encoding when `end` is empty.
                    if !end.is_empty() {
                        buf.extend_from_slice(&(end.len() as u32).to_le_bytes());
                        buf.extend_from_slice(end);
                    }
                }
                AbortReason::StaleReadTimestamp { read_ts, gc_floor } => {
                    buf.extend_from_slice(&read_ts.to_le_bytes());
                    buf.extend_from_slice(&gc_floor.to_le_bytes());
                }
                AbortReason::InvalidRequest => {}
            }
        }
    }
    Bytes::from(buf)
}

fn decode_dedup_value(raw: &[u8]) -> Result<(u64, TxnOutcome)> {
    let mut c = 0;
    let seq_id = read_u64_le(raw, &mut c)?;
    let kind = read_u8(raw, &mut c)?;
    let outcome = match kind {
        1 => TxnOutcome::Committed {
            commit_ts: read_u64_le(raw, &mut c)?,
        },
        2 => {
            let tag = read_u8(raw, &mut c)?;
            let reason = match tag {
                1 => {
                    let len = read_u32_le(raw, &mut c)? as usize;
                    AbortReason::WriteWriteConflict {
                        key: Bytes::copy_from_slice(read_bytes(raw, &mut c, len)?),
                    }
                }
                2 => {
                    let len = read_u32_le(raw, &mut c)? as usize;
                    AbortReason::ReadWriteConflict {
                        key: Bytes::copy_from_slice(read_bytes(raw, &mut c, len)?),
                    }
                }
                3 => {
                    let len = read_u32_le(raw, &mut c)? as usize;
                    let start = Bytes::copy_from_slice(read_bytes(raw, &mut c, len)?);
                    let end = if c < raw.len() {
                        let end_len = read_u32_le(raw, &mut c)? as usize;
                        Bytes::copy_from_slice(read_bytes(raw, &mut c, end_len)?)
                    } else {
                        Bytes::new()
                    };
                    AbortReason::RangeConflict { start, end }
                }
                4 => AbortReason::StaleReadTimestamp {
                    read_ts: read_u64_le(raw, &mut c)?,
                    gc_floor: read_u64_le(raw, &mut c)?,
                },
                5 => AbortReason::InvalidRequest,
                other => {
                    return Err(KvError::Corruption(format!("invalid dedup abort tag: {other}")));
                }
            };
            TxnOutcome::Aborted(reason)
        }
        other => {
            return Err(KvError::Corruption(format!("invalid dedup outcome tag: {other}")));
        }
    };
    Ok((seq_id, outcome))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mvcc::IsolationLevel;
    use crate::raft::types::validate_raft_txn_with_limit;

    #[test]
    fn wal_preflight_matches_put_and_dedup_encoding_at_the_boundary() {
        // At a 128-byte limit this is the same boundary as a 64 MiB - 80 byte value.
        let key = Bytes::from("k");
        let value = Bytes::from(vec![1; 128 - 80]);
        let mut txn = TxnCommitPayload {
            client_id: 1,
            seq_id: 1,
            read_ts: 1,
            isolation: IsolationLevel::SnapshotIsolation,
            read_set_keys: vec![],
            read_set_ranges: vec![],
            write_set: [(key.clone(), Some(value.clone()))].into(),
        };
        let raft_data = RaftCommand::TxnCommit(txn.clone()).encode_data();
        let raft_len = 4 + (8 + 8 + 1 + 4) + raft_data.len();
        let batch = LsmWriteBatch {
            commit_ts: 2,
            raft_meta: Some(RaftBatchMeta {
                applied_index: 2,
                applied_term: 1,
                gc_floor: 0,
            }),
            client_dedup: vec![],
            ops: vec![
                WriteOp { kind: ValueKind::Put, key, value },
                WriteOp {
                    kind: ValueKind::Put,
                    key: dedup_key_for_client(txn.client_id),
                    value: encode_dedup_value(txn.seq_id, &TxnOutcome::Committed { commit_ts: 2 }),
                },
            ],
        };
        let lsm_len = batch.encode_payload().unwrap().len();
        assert_eq!((raft_len, lsm_len), (120, 146));
        for limit in [128, lsm_len - 1] {
            assert!(matches!(
                validate_raft_txn_with_limit(&txn, 2, limit),
                Err(KvError::InvalidArgument(msg)) if msg.contains("LsmWriteBatch")
            ));
        }
        validate_raft_txn_with_limit(&txn, 2, lsm_len).unwrap();
        txn.client_id = 0;
        validate_raft_txn_with_limit(&txn, 2, raft_len).unwrap();
        assert!(matches!(
            validate_raft_txn_with_limit(&txn, 2, raft_len - 1),
            Err(KvError::InvalidArgument(msg)) if msg.contains("RaftEntries")
        ));
    }

    #[test]
    fn legacy_dedup_records_retain_their_bytes() {
        // Fixed fixtures from the original encoding, independent of the current encoder.
        for suffix in [
            &[1, 2, 0, 0, 0, 0, 0, 0, 0][..], // commit_ts = 2
            &[2, 1, 1, 0, 0, 0, b'a'],       // write conflict
            &[2, 2, 1, 0, 0, 0, b'b'],       // read conflict
            &[2, 3, 1, 0, 0, 0, b'c'],       // range conflict
            &[2, 4, 1, 0, 0, 0, 0, 0, 0, 0, 3, 0, 0, 0, 0, 0, 0, 0], // stale read
        ] {
            let mut raw = 7u64.to_le_bytes().to_vec();
            raw.extend_from_slice(suffix);
            let (seq, outcome) = decode_dedup_value(&raw).unwrap();
            assert_eq!(seq, 7);
            assert_eq!(encode_dedup_value(seq, &outcome).as_ref(), raw.as_slice());
        }
    }

    #[test]
    fn range_conflict_end_round_trips_in_dedup_codec() {
        let outcome = TxnOutcome::Aborted(AbortReason::RangeConflict {
            start: Bytes::from_static(b"a"),
            end: Bytes::from_static(b"z"),
        });
        let encoded = encode_dedup_value(9, &outcome);
        let (seq, decoded) = decode_dedup_value(&encoded).unwrap();
        assert_eq!(seq, 9);
        assert_eq!(decoded, outcome);
    }
}
