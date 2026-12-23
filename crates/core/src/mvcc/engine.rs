use std::sync::Arc;

use bytes::Bytes;

use crate::codec::ValueKind;
use crate::env::{DeterministicRng, FileSystem};
use crate::error::{KvError, Result};
use crate::mvcc::conflict::{IsolationLevel, TxnOutcome, validate_txn_commit};
use crate::mvcc::txn::{ReadOnlyTxn, ReadWriteTxn};
use crate::mvcc::watermark::WatermarkTracker;
use crate::storage::{
    CompactionProgress, CompactionTask, FlushTask, LsmCore, LsmOptions, LsmWriteBatch, WriteOp,
};

/// Standalone MVCC transaction engine wrapping [`LsmCore`] and [`WatermarkTracker`].
pub struct MvccEngine<F: FileSystem, R: DeterministicRng> {
    lsm: LsmCore<F, R>,
    watermarks: WatermarkTracker,
}

impl<F: FileSystem, R: DeterministicRng> MvccEngine<F, R> {
    pub fn open(fs: Arc<F>, rng: R, options: LsmOptions) -> Result<Self> {
        let lsm = LsmCore::open(fs, rng, options)?;
        Ok(Self {
            lsm,
            watermarks: WatermarkTracker::new(),
        })
    }

    pub fn lsm(&self) -> &LsmCore<F, R> {
        &self.lsm
    }

    pub fn lsm_mut(&mut self) -> &mut LsmCore<F, R> {
        &mut self.lsm
    }

    pub fn current_ts(&self) -> u64 {
        self.lsm.current_ts()
    }

    pub fn watermark(&self) -> u64 {
        self.watermarks.watermark(self.lsm.current_ts())
    }

    pub fn active_snapshots(&self) -> usize {
        self.watermarks.active_count()
    }

    pub fn begin_ro_txn(&mut self) -> ReadOnlyTxn {
        let read_ts = self.lsm.current_ts();
        self.watermarks.acquire(read_ts);
        ReadOnlyTxn {
            read_ts,
            active: true,
        }
    }

    pub fn end_ro_txn(&mut self, mut txn: ReadOnlyTxn) {
        if txn.active {
            txn.active = false;
            self.watermarks.release(txn.read_ts);
        }
    }

    pub fn begin_rw_txn(&mut self, isolation: IsolationLevel) -> ReadWriteTxn {
        let read_ts = self.lsm.current_ts();
        self.watermarks.acquire(read_ts);
        ReadWriteTxn {
            read_ts,
            isolation,
            write_set: Default::default(),
            read_set_keys: Default::default(),
            read_set_ranges: Vec::new(),
            finished: false,
        }
    }

    pub fn abort_txn(&mut self, mut txn: ReadWriteTxn) {
        if !txn.finished {
            txn.finished = true;
            self.watermarks.release(txn.read_ts);
        }
    }

    /// Commits a read-write transaction atomically under SI / SSI conflict detection.
    ///
    /// On transient `WriteStall` or `Io` errors, the transaction remains open and its
    /// watermark stays pinned so the caller can flush/retry or explicitly abort it.
    pub fn commit_txn(&mut self, txn: &mut ReadWriteTxn) -> Result<TxnOutcome> {
        if txn.finished {
            return Err(KvError::InvalidArgument("transaction already finished".into()));
        }

        if txn.write_set.is_empty() {
            txn.finished = true;
            self.watermarks.release(txn.read_ts);
            return Ok(TxnOutcome::Committed {
                commit_ts: txn.read_ts,
            });
        }

        let commit_ts = self.lsm.next_ts();
        let payload = txn.to_commit_payload(0, 0);
        let view = self.lsm.snapshot_view();
        if let Err(reason) = validate_txn_commit(&view, &payload, commit_ts, None)? {
            txn.finished = true;
            self.watermarks.release(txn.read_ts);
            return Ok(TxnOutcome::Aborted(reason));
        }

        let ops = txn
            .write_set
            .iter()
            .map(|(k, v)| match v {
                Some(val) => WriteOp {
                    kind: ValueKind::Put,
                    key: k.clone(),
                    value: val.clone(),
                },
                None => WriteOp {
                    kind: ValueKind::Delete,
                    key: k.clone(),
                    value: Bytes::new(),
                },
            })
            .collect();

        let batch = LsmWriteBatch {
            commit_ts,
            raft_meta: None,
            client_dedup: Vec::new(),
            ops,
        };
        self.lsm.apply_write_batch(batch)?;

        txn.finished = true;
        self.watermarks.release(txn.read_ts);
        Ok(TxnOutcome::Committed { commit_ts })
    }

    // Watermark-aware storage maintenance pass-throughs.

    pub fn force_freeze_memtable(&mut self) -> Result<bool> {
        self.lsm.force_freeze_memtable()
    }

    pub fn plan_flush(&self) -> Option<FlushTask> {
        self.lsm.plan_flush()
    }

    pub fn step_flush(
        &mut self,
        task: &mut FlushTask,
        budget_entries: usize,
    ) -> Result<CompactionProgress> {
        self.lsm.step_flush(task, budget_entries)
    }

    pub fn flush_next_immutable(&mut self) -> Result<bool> {
        self.lsm.flush_next_immutable()
    }

    pub fn plan_compaction(&self) -> Result<Option<CompactionTask<F>>> {
        self.lsm.plan_compaction(self.watermark())
    }

    pub fn step_compaction(
        &mut self,
        task: &mut CompactionTask<F>,
        budget_entries: usize,
    ) -> Result<CompactionProgress> {
        self.lsm.step_compaction(task, budget_entries)
    }

    pub fn compact_once(&mut self) -> Result<bool> {
        self.lsm.compact_once(self.watermark())
    }

    pub fn compact_forced_once(&mut self) -> Result<bool> {
        self.lsm.compact_forced_once(self.watermark())
    }
}
