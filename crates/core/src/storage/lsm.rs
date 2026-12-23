use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;

use bytes::Bytes;

use crate::codec::{InternalKey, ValueKind, validate_user_key};
use crate::env::{DeterministicRng, FileSystem, ReadableFile};
use crate::error::{KvError, Result};
use crate::storage::cache::{BlockCache, BlockCacheStats};
use crate::storage::compaction::{
    CompactionTask, pick_compaction, pick_forced_compaction,
};
use crate::storage::manifest::{ManifestLog, ManifestRecord};
use crate::storage::memtable::MemTable;
use crate::storage::merge_iter::{ConcatIterator, MergeIterator, StorageIterator, UserIterator};
use crate::storage::sstable::{SsTable, SsTableBuilder};
use crate::storage::wal::{
    LsmWriteBatch, RecoveryMode, WalRecordType, WalWriter, WriteOp, decode_frames, parse_wal_id,
    wal_filename,
};

/// Configuration parameters for [`LsmCore`] (`docs/spec.md` §5.1).
#[derive(Clone, Debug)]
pub struct LsmOptions {
    pub memtable_size_bytes: usize,
    pub max_immutable_memtables: usize,
    pub target_block_size_bytes: usize,
    pub target_sst_size_bytes: usize,
    pub l0_compaction_trigger: usize,
    pub level_count: usize,
    pub l1_base_bytes: usize,
    pub level_multiplier: usize,
    pub block_cache_bytes: usize,
    pub sync_on_write: bool,
    pub recovery_mode: RecoveryMode,
}

impl Default for LsmOptions {
    fn default() -> Self {
        Self {
            memtable_size_bytes: 4 * 1024 * 1024,
            max_immutable_memtables: 4,
            target_block_size_bytes: 4096,
            target_sst_size_bytes: 4 * 1024 * 1024,
            l0_compaction_trigger: 4,
            level_count: 4,
            l1_base_bytes: 16 * 1024 * 1024,
            level_multiplier: 10,
            block_cache_bytes: 16 * 1024 * 1024,
            sync_on_write: true,
            recovery_mode: RecoveryMode::TolerateTailTear,
        }
    }
}

impl LsmOptions {
    /// Small-threshold preset tailored for deterministic simulation testing.
    pub fn for_sim() -> Self {
        Self {
            memtable_size_bytes: 8 * 1024,
            max_immutable_memtables: 4,
            target_block_size_bytes: 512,
            target_sst_size_bytes: 8 * 1024,
            l0_compaction_trigger: 4,
            level_count: 4,
            l1_base_bytes: 16 * 1024,
            level_multiplier: 10,
            block_cache_bytes: 16 * 1024,
            sync_on_write: true,
            recovery_mode: RecoveryMode::TolerateTailTear,
        }
    }
}

/// Step progress returned by explicit Flush / Compaction state machines.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CompactionProgress {
    InProgress,
    Done {
        input_ssts: usize,
        output_ssts: usize,
    },
}

#[derive(Clone, Copy, Debug)]
struct MemTableMetaSnapshot {
    applied_index: u64,
    applied_term: u64,
    max_ts: u64,
    gc_floor: u64,
}

/// Explicit steppable Flush task converting the oldest immutable MemTable into L0 SSTable(s).
pub struct FlushTask {
    mem_id: u64,
    meta: MemTableMetaSnapshot,
    iter: crate::storage::memtable::MemTableIterator,
    builder: Option<SsTableBuilder>,
    completed_sst_ids: Vec<u64>,
}

/// Tracks which WAL file IDs cover an in-memory MemTable (normally 1; >1 after an `EIO` rotation).
struct ImmEntry {
    mem: Arc<MemTable>,
    wal_ids: Vec<u64>,
    meta: MemTableMetaSnapshot,
}

/// Lightweight snapshot of current LSM state for lock-free concurrent reads.
pub struct LsmReadView<F: FileSystem> {
    active: Arc<MemTable>,
    immutable: Vec<Arc<MemTable>>,     // newest -> oldest
    l0: Vec<Arc<SsTable<F>>>,          // newest -> oldest
    levels: Vec<Vec<Arc<SsTable<F>>>>, // L1..Ln, each sorted & disjoint
}

impl<F: FileSystem> LsmReadView<F> {
    pub fn get_at(&self, user_key: &[u8], read_ts: u64) -> Result<Option<Bytes>> {
        if let Some((kind, val)) = self.active.get_at(user_key, read_ts) {
            return Ok(match kind {
                ValueKind::Put => Some(val),
                ValueKind::Delete => None,
            });
        }

        for imm in &self.immutable {
            if let Some((kind, val)) = imm.get_at(user_key, read_ts) {
                return Ok(match kind {
                    ValueKind::Put => Some(val),
                    ValueKind::Delete => None,
                });
            }
        }

        for sst in &self.l0 {
            if let Some((kind, val)) = sst.get_at(user_key, read_ts)? {
                return Ok(match kind {
                    ValueKind::Put => Some(val),
                    ValueKind::Delete => None,
                });
            }
        }

        for level in &self.levels {
            let idx = level.partition_point(|sst| sst.last_user_key() < user_key);
            if let Some(sst) = level.get(idx)
                && sst.first_user_key() <= user_key
                && let Some((kind, val)) = sst.get_at(user_key, read_ts)?
            {
                return Ok(match kind {
                    ValueKind::Put => Some(val),
                    ValueKind::Delete => None,
                });
            }
        }

        Ok(None)
    }

    /// Raw lookup returning the newest `InternalKey` (including tombstones) for `user_key`.
    pub fn get_latest_internal_key(&self, user_key: &[u8]) -> Result<Option<InternalKey>> {
        let mut best: Option<InternalKey> = self.active.get_latest_internal_key(user_key);
        if best.is_some() {
            return Ok(best);
        }
        for imm in &self.immutable {
            if let Some(k) = imm.get_latest_internal_key(user_key) {
                return Ok(Some(k));
            }
        }
        for sst in &self.l0 {
            if let Some(k) = sst.get_latest_internal_key(user_key)? {
                match &best {
                    None => best = Some(k),
                    Some(curr) if k < *curr => best = Some(k),
                    Some(_) => {}
                }
            }
        }
        if best.is_some() {
            return Ok(best);
        }
        for level in &self.levels {
            let idx = level.partition_point(|sst| sst.last_user_key() < user_key);
            if let Some(sst) = level.get(idx)
                && sst.first_user_key() <= user_key
                && let Some(k) = sst.get_latest_internal_key(user_key)?
            {
                return Ok(Some(k));
            }
        }
        Ok(None)
    }

    /// Raw range check returning `true` if ANY internal entry (including tombstones)
    /// inside `[start, end)` has `ts > after_ts`. Used exclusively by SSI conflict detection.
    pub fn has_raw_write_after(
        &self,
        start: &[u8],
        end: &[u8],
        after_ts: u64,
    ) -> Result<bool> {
        if start >= end {
            return Ok(false);
        }
        let mut iters: Vec<Box<dyn StorageIterator + '_>> = Vec::new();
        iters.push(Box::new(MemTable::iter_owned(Arc::clone(&self.active))));
        for imm in &self.immutable {
            iters.push(Box::new(MemTable::iter_owned(Arc::clone(imm))));
        }
        for sst in &self.l0 {
            if sst.last_user_key() < start || sst.first_user_key() >= end {
                continue;
            }
            iters.push(Box::new(SsTable::iter_owned(Arc::clone(sst))?));
        }
        for level in &self.levels {
            if !level.is_empty() {
                iters.push(Box::new(ConcatIterator::new(level.clone())?));
            }
        }

        let mut merge = MergeIterator::new(iters);
        merge.seek(&InternalKey::for_scan_start(Bytes::copy_from_slice(start)))?;
        while merge.is_valid() {
            let k = merge.key();
            if k.user_key.as_ref() >= end {
                break;
            }
            if k.ts > after_ts {
                return Ok(true);
            }
            merge.next()?;
        }
        Ok(false)
    }

    pub fn scan_at(
        &self,
        start: &[u8],
        end: &[u8],
        read_ts: u64,
    ) -> Result<Vec<(Bytes, Bytes)>> {
        if start >= end {
            return Ok(Vec::new());
        }
        let mut iters: Vec<Box<dyn StorageIterator + '_>> = Vec::new();
        iters.push(Box::new(MemTable::iter_owned(Arc::clone(&self.active))));
        for imm in &self.immutable {
            iters.push(Box::new(MemTable::iter_owned(Arc::clone(imm))));
        }
        for sst in &self.l0 {
            if sst.last_user_key() < start || sst.first_user_key() >= end {
                continue;
            }
            iters.push(Box::new(SsTable::iter_owned(Arc::clone(sst))?));
        }
        for level in &self.levels {
            if !level.is_empty() {
                iters.push(Box::new(ConcatIterator::new(level.clone())?));
            }
        }

        let merge = MergeIterator::new(iters);
        let mut user_iter =
            UserIterator::new(merge, read_ts, Some(start), Some(Bytes::copy_from_slice(end)))?;
        let mut out = Vec::new();
        while user_iter.is_valid() {
            out.push((
                Bytes::copy_from_slice(user_iter.key()),
                Bytes::copy_from_slice(user_iter.value()),
            ));
            user_iter.next()?;
        }
        Ok(out)
    }
}

#[derive(Clone, Debug)]
pub struct LsmStats {
    pub active_memtable_entries: usize,
    pub active_memtable_bytes: usize,
    pub active_wal_id: u64,
    pub immutable_memtable_count: usize,
    pub l0_sst_count: usize,
    pub l0_sst_ids: Vec<u64>,
    pub level_sst_counts: Vec<usize>,
    pub cache_stats: BlockCacheStats,
    pub next_ts: u64,
    pub applied_index: u64,
    pub applied_term: u64,
    pub gc_floor: u64,
}

/// Sans-I/O single-writer LSM-Tree storage engine core (Phase 2: WAL + MANIFEST + Compaction + Cache).
pub struct LsmCore<F: FileSystem, R: DeterministicRng> {
    fs: Arc<F>,
    rng: R,
    options: LsmOptions,
    manifest: ManifestLog<F>,
    block_cache: Arc<BlockCache>,
    active: Arc<MemTable>,
    active_wal: WalWriter<F>,
    active_wal_ids: Vec<u64>,
    immutable: VecDeque<ImmEntry>,    // front = oldest, back = newest
    l0: VecDeque<Arc<SsTable<F>>>,    // front = newest, back = oldest
    levels: Vec<Vec<Arc<SsTable<F>>>>, // L1..Ln (sorted & strictly disjoint)
    pinned_sst_ids: BTreeMap<u64, usize>,
    pending_delete_ssts: Vec<u64>,
    min_wal_id: u64,
    next_wal_id: u64,
    next_mem_id: u64,
    next_sst_id: u64,
    next_ts: u64,
    applied_index: u64,
    applied_term: u64,
    gc_floor: u64,
}

impl<F: FileSystem, R: DeterministicRng> LsmCore<F, R> {
    /// Opens or recovers an LSM database following the 5-step protocol in `docs/spec.md` §4.4.
    pub fn open(fs: Arc<F>, mut rng: R, options: LsmOptions) -> Result<Self> {
        let level_count = options.level_count.max(1);
        let extra_levels = level_count.saturating_sub(1);
        let block_cache = Arc::new(BlockCache::new(options.block_cache_bytes));

        // Step 1: Read CURRENT and replay MANIFEST.
        let (mut manifest, mstate, is_fresh) =
            ManifestLog::open_or_create(&*fs, level_count, options.recovery_mode)?;

        // Step 2: Open live SSTables referenced by MANIFEST.
        let mut live_sst_ids = BTreeSet::new();
        let mut l0 = VecDeque::with_capacity(mstate.l0_sst_ids.len());
        for &sst_id in &mstate.l0_sst_ids {
            live_sst_ids.insert(sst_id);
            let reader = fs.open_read(&sst_filename(sst_id))?;
            l0.push_back(Arc::new(SsTable::open_with_cache(
                sst_id,
                reader,
                Some(Arc::clone(&block_cache)),
            )?));
        }

        let mut levels: Vec<Vec<Arc<SsTable<F>>>> = (0..extra_levels).map(|_| Vec::new()).collect();
        for (idx, ids) in mstate.level_sst_ids.iter().enumerate() {
            let mut lvl_ssts = Vec::with_capacity(ids.len());
            for &sst_id in ids {
                live_sst_ids.insert(sst_id);
                let reader = fs.open_read(&sst_filename(sst_id))?;
                lvl_ssts.push(Arc::new(SsTable::open_with_cache(
                    sst_id,
                    reader,
                    Some(Arc::clone(&block_cache)),
                )?));
            }
            lvl_ssts.sort_by(|a, b| a.first_user_key().cmp(b.first_user_key()));
            levels[idx] = lvl_ssts;
        }

        // Step 3: Clean up orphan `.tmp`, unreferenced `.sst`, and obsolete WAL files.
        let mut wal_files_to_replay: Vec<(u64, String)> = Vec::new();
        let mut max_disk_wal_id = mstate.max_seen_wal_id;
        let mut removed_any = false;
        for name in fs.list_dir()? {
            if name.ends_with(".tmp") {
                let _ = fs.remove(&name);
                removed_any = true;
                continue;
            }
            if let Some(sst_id) = parse_sst_id(&name) {
                if !live_sst_ids.contains(&sst_id) {
                    let _ = fs.remove(&name);
                    removed_any = true;
                }
                continue;
            }
            if let Some(wal_id) = parse_wal_id(&name) {
                max_disk_wal_id = max_disk_wal_id.max(wal_id);
                if wal_id < mstate.min_wal_id {
                    let _ = fs.remove(&name);
                    removed_any = true;
                } else {
                    wal_files_to_replay.push((wal_id, name));
                }
            }
        }
        if removed_any {
            fs.sync_dir()?;
        }

        // Step 4: Replay WAL files with wal_id >= min_wal_id in ascending order.
        let mut active_mem = MemTable::new(1);
        let mut max_ts = mstate.max_ts;
        for sst in l0.iter().chain(levels.iter().flatten()) {
            max_ts = max_ts.max(sst.meta().max_ts);
        }
        let initial_max_ts = max_ts;
        let mut applied_index = mstate.applied_index;
        let mut applied_term = mstate.applied_term;
        let mut gc_floor = mstate.gc_floor;
        let mut replayed_wal_ids = Vec::new();
        let mut empty_wals_to_remove = Vec::new();

        wal_files_to_replay.sort_by_key(|(id, _)| *id);
        for (wal_id, name) in wal_files_to_replay {
            let reader = fs.open_read(&name)?;
            let len = reader.len()? as usize;
            let raw = reader.read_at(0, len)?;
            let decoded = decode_frames(&raw, options.recovery_mode)?;
            let mut has_data = false;
            for (rec_type, payload) in decoded.frames {
                if rec_type == WalRecordType::LsmWriteBatch as u8 {
                    let batch = LsmWriteBatch::decode_payload(&payload)?;
                    max_ts = max_ts.max(batch.commit_ts);
                    if let Some(meta) = batch.raft_meta
                        && meta.applied_index >= applied_index
                    {
                        applied_index = meta.applied_index;
                        applied_term = meta.applied_term;
                        gc_floor = gc_floor.max(meta.gc_floor);
                    }
                    for op in batch.ops {
                        has_data = true;
                        active_mem.insert(
                            InternalKey::new(op.key, batch.commit_ts, op.kind),
                            op.value,
                            &mut rng,
                        );
                    }
                }
            }
            if has_data {
                replayed_wal_ids.push(wal_id);
            } else if decoded.truncated_bytes > 0 || wal_id >= mstate.min_wal_id {
                empty_wals_to_remove.push(name);
            }
        }

        // Persist metadata advanced by empty-ops WALs (e.g. Noop / AdvanceGcFloor)
        // BEFORE unlinking those WAL files.
        let wal_advanced = applied_index > mstate.applied_index
            || applied_term > mstate.applied_term
            || gc_floor > mstate.gc_floor
            || max_ts > initial_max_ts;
        if !empty_wals_to_remove.is_empty() {
            if wal_advanced {
                manifest.append(&ManifestRecord::UpdateMeta {
                    applied_index,
                    applied_term,
                    max_ts,
                    gc_floor,
                    min_wal_id: mstate.min_wal_id,
                })?;
            }
            for name in empty_wals_to_remove {
                let _ = fs.remove(&name);
            }
            fs.sync_dir()?;
        }

        // Step 5: Open a brand-new WAL file for subsequent writes (never append to recovered tail).
        let new_wal_id = max_disk_wal_id.max(mstate.min_wal_id.saturating_sub(1)) + 1;
        let active_wal = WalWriter::create(&*fs, new_wal_id)?;
        manifest.append(&ManifestRecord::NewMemtable { new_wal_id })?;

        let mut active_wal_ids = replayed_wal_ids;
        active_wal_ids.push(new_wal_id);
        let min_wal_id = active_wal_ids.first().copied().unwrap_or(new_wal_id);
        let _ = is_fresh;

        Ok(Self {
            fs,
            rng,
            options,
            manifest,
            block_cache,
            active: Arc::new(active_mem),
            active_wal,
            active_wal_ids,
            immutable: VecDeque::new(),
            l0,
            levels,
            pinned_sst_ids: BTreeMap::new(),
            pending_delete_ssts: Vec::new(),
            min_wal_id,
            next_wal_id: new_wal_id + 1,
            next_mem_id: 2,
            next_sst_id: mstate.max_seen_sst_id + 1,
            next_ts: max_ts + 1,
            applied_index,
            applied_term,
            gc_floor,
        })
    }

    pub fn options(&self) -> &LsmOptions {
        &self.options
    }

    pub fn current_ts(&self) -> u64 {
        self.next_ts.saturating_sub(1)
    }

    pub fn next_ts(&self) -> u64 {
        self.next_ts
    }

    pub fn applied_index(&self) -> u64 {
        self.applied_index
    }

    pub fn applied_term(&self) -> u64 {
        self.applied_term
    }

    pub fn gc_floor(&self) -> u64 {
        self.gc_floor
    }

    pub fn cache_stats(&self) -> BlockCacheStats {
        self.block_cache.stats()
    }

    pub fn level_sst_counts(&self) -> Vec<usize> {
        let mut counts = Vec::with_capacity(1 + self.levels.len());
        counts.push(self.l0.len());
        for lvl in &self.levels {
            counts.push(lvl.len());
        }
        counts
    }

    pub fn level_sst_ranges(&self) -> Vec<Vec<(u64, Bytes, Bytes)>> {
        let mut out = Vec::with_capacity(1 + self.levels.len());
        out.push(
            self.l0
                .iter()
                .map(|s| {
                    (
                        s.id(),
                        Bytes::copy_from_slice(s.first_user_key()),
                        Bytes::copy_from_slice(s.last_user_key()),
                    )
                })
                .collect(),
        );
        for lvl in &self.levels {
            out.push(
                lvl.iter()
                    .map(|s| {
                        (
                            s.id(),
                            Bytes::copy_from_slice(s.first_user_key()),
                            Bytes::copy_from_slice(s.last_user_key()),
                        )
                    })
                    .collect(),
            );
        }
        out
    }

    pub fn live_sst_ids(&self) -> BTreeSet<u64> {
        let mut ids = BTreeSet::new();
        for s in &self.l0 {
            ids.insert(s.id());
        }
        for lvl in &self.levels {
            for s in lvl {
                ids.insert(s.id());
            }
        }
        ids
    }

    pub fn stats(&self) -> LsmStats {
        LsmStats {
            active_memtable_entries: self.active.len(),
            active_memtable_bytes: self.active.approx_size(),
            active_wal_id: self.active_wal.wal_id(),
            immutable_memtable_count: self.immutable.len(),
            l0_sst_count: self.l0.len(),
            l0_sst_ids: self.l0.iter().map(|s| s.id()).collect(),
            level_sst_counts: self.level_sst_counts(),
            cache_stats: self.block_cache.stats(),
            next_ts: self.next_ts,
            applied_index: self.applied_index,
            applied_term: self.applied_term,
            gc_floor: self.gc_floor,
        }
    }

    pub fn put(&mut self, key: impl Into<Bytes>, value: impl Into<Bytes>) -> Result<u64> {
        let ts = self.next_ts;
        self.put_with_ts(key, value, ts)?;
        Ok(ts)
    }

    pub fn delete(&mut self, key: impl Into<Bytes>) -> Result<u64> {
        let ts = self.next_ts;
        self.delete_with_ts(key, ts)?;
        Ok(ts)
    }

    pub fn put_with_ts(
        &mut self,
        key: impl Into<Bytes>,
        value: impl Into<Bytes>,
        ts: u64,
    ) -> Result<()> {
        let batch = LsmWriteBatch {
            commit_ts: ts,
            raft_meta: None,
            client_dedup: Vec::new(),
            ops: vec![WriteOp {
                kind: ValueKind::Put,
                key: key.into(),
                value: value.into(),
            }],
        };
        self.apply_write_batch(batch)
    }

    pub fn delete_with_ts(&mut self, key: impl Into<Bytes>, ts: u64) -> Result<()> {
        let batch = LsmWriteBatch {
            commit_ts: ts,
            raft_meta: None,
            client_dedup: Vec::new(),
            ops: vec![WriteOp {
                kind: ValueKind::Delete,
                key: key.into(),
                value: Bytes::new(),
            }],
        };
        self.apply_write_batch(batch)
    }

    /// Atomically persists a write batch to WAL first, then applies it to the active MemTable.
    ///
    /// On any WAL I/O error:
    /// - does NOT mutate the MemTable or timestamps,
    /// - rotates away from the poisoned WAL handle so future writes never append mid-file debris.
    pub fn apply_write_batch(&mut self, batch: LsmWriteBatch) -> Result<()> {
        for op in &batch.ops {
            validate_user_key(&op.key)?;
        }
        self.ensure_active_capacity()?;

        if self.active_wal.is_poisoned() {
            self.rotate_active_wal()?;
        }

        if let Err(err) = self
            .active_wal
            .append_batch(&batch, self.options.sync_on_write)
        {
            if self.active_wal.is_poisoned() {
                // Best-effort rotate away from poisoned handle.
                let _ = self.rotate_active_wal();
            }
            return Err(err);
        }

        if let Some(meta) = batch.raft_meta {
            self.applied_index = meta.applied_index;
            self.applied_term = meta.applied_term;
            self.gc_floor = self.gc_floor.max(meta.gc_floor);
        }
        self.next_ts = self.next_ts.max(batch.commit_ts.saturating_add(1));

        let mem = Arc::make_mut(&mut self.active);
        for op in batch.ops {
            mem.insert(
                InternalKey::new(op.key, batch.commit_ts, op.kind),
                op.value,
                &mut self.rng,
            );
        }
        Ok(())
    }

    fn append_manifest(&mut self, record: &ManifestRecord) -> Result<()> {
        if self.manifest.is_poisoned() {
            self.manifest.recover(&*self.fs)?;
        }
        self.manifest.append(record)
    }

    /// Durably persists current Raft/LSM metadata (`applied_index`, `applied_term`,
    /// `max_ts`, `gc_floor`, `min_wal_id`) into `MANIFEST` even when no memtable data
    /// needs to be flushed.
    pub fn persist_meta(&mut self) -> Result<()> {
        self.append_manifest(&ManifestRecord::UpdateMeta {
            applied_index: self.applied_index,
            applied_term: self.applied_term,
            max_ts: self.current_ts(),
            gc_floor: self.gc_floor,
            min_wal_id: self.min_wal_id,
        })
    }

    fn rotate_active_wal(&mut self) -> Result<()> {
        let new_wal_id = self.next_wal_id;
        let new_wal = WalWriter::create(&*self.fs, new_wal_id)?;
        self.append_manifest(&ManifestRecord::NewMemtable { new_wal_id })?;
        self.next_wal_id += 1;
        self.active_wal = new_wal;
        self.active_wal_ids.push(new_wal_id);
        Ok(())
    }

    fn ensure_active_capacity(&mut self) -> Result<()> {
        if self.active.approx_size() < self.options.memtable_size_bytes {
            return Ok(());
        }
        if self.immutable.len() >= self.options.max_immutable_memtables {
            return Err(KvError::WriteStall);
        }
        self.freeze_active_with_wal()?;
        Ok(())
    }

    /// Explicitly freezes the active memtable if non-empty and opens a new WAL segment.
    pub fn force_freeze_memtable(&mut self) -> Result<bool> {
        if self.active.is_empty() {
            return Ok(false);
        }
        if self.immutable.len() >= self.options.max_immutable_memtables {
            return Err(KvError::WriteStall);
        }
        self.freeze_active_with_wal()?;
        Ok(true)
    }

    fn freeze_active_with_wal(&mut self) -> Result<()> {
        // Create and record the new WAL BEFORE swapping the active MemTable.
        let new_wal_id = self.next_wal_id;
        let new_wal = WalWriter::create(&*self.fs, new_wal_id)?;
        self.append_manifest(&ManifestRecord::NewMemtable { new_wal_id })?;
        self.next_wal_id += 1;

        let new_mem = Arc::new(MemTable::new(self.next_mem_id));
        self.next_mem_id += 1;
        let old_mem = std::mem::replace(&mut self.active, new_mem);
        self.active_wal = new_wal;
        let old_wal_ids = std::mem::replace(&mut self.active_wal_ids, vec![new_wal_id]);
        self.immutable.push_back(ImmEntry {
            mem: old_mem,
            wal_ids: old_wal_ids,
            meta: MemTableMetaSnapshot {
                applied_index: self.applied_index,
                applied_term: self.applied_term,
                max_ts: self.current_ts(),
                gc_floor: self.gc_floor,
            },
        });
        Ok(())
    }

    /// Creates a steppable Flush task for the oldest immutable MemTable, if any.
    pub fn plan_flush(&self) -> Option<FlushTask> {
        let oldest = self.immutable.front()?;
        Some(FlushTask {
            mem_id: oldest.mem.id(),
            meta: oldest.meta,
            iter: MemTable::iter_owned(Arc::clone(&oldest.mem)),
            builder: None,
            completed_sst_ids: Vec::new(),
        })
    }

    /// Advances a Flush task using the strict 4-step atomic commit protocol:
    /// 1. Write SST `.tmp` + `sync_data`
    /// 2. `rename` to `.sst` + `sync_dir`
    /// 3. Append `ManifestRecord::AddL0` (all SST IDs atomically) + `sync_data`
    /// 4. Update in-memory state, delete covered old WALs + `sync_dir`
    pub fn step_flush(
        &mut self,
        task: &mut FlushTask,
        budget_entries: usize,
    ) -> Result<CompactionProgress> {
        let mut processed = 0usize;
        while task.iter.is_valid() && processed < budget_entries.max(1) {
            let next_key = task.iter.key();
            if let Some(builder) = &task.builder
                && builder.should_split(&next_key.user_key, self.options.target_sst_size_bytes)
            {
                let finished = task.builder.take().unwrap();
                let sst_id = self.write_sst_atomic(finished)?;
                task.completed_sst_ids.push(sst_id);
            }

            let builder = task
                .builder
                .get_or_insert_with(|| SsTableBuilder::new(self.options.target_block_size_bytes));
            builder.add(task.iter.key(), task.iter.value())?;
            task.iter.next()?;
            processed += 1;
        }

        if task.iter.is_valid() {
            return Ok(CompactionProgress::InProgress);
        }

        if let Some(finished) = task.builder.take()
            && !finished.is_empty()
        {
            let sst_id = self.write_sst_atomic(finished)?;
            task.completed_sst_ids.push(sst_id);
        }

        // Open all newly written SSTs before committing MANIFEST.
        let mut opened = Vec::with_capacity(task.completed_sst_ids.len());
        for &sst_id in &task.completed_sst_ids {
            let reader = self.fs.open_read(&sst_filename(sst_id))?;
            opened.push(Arc::new(SsTable::open_with_cache(
                sst_id,
                reader,
                Some(Arc::clone(&self.block_cache)),
            )?));
        }

        // Compute the new `min_wal_id` excluding the immutable entry being retired.
        let old_wal_ids = if let Some(front) = self.immutable.front()
            && front.mem.id() == task.mem_id
        {
            front.wal_ids.clone()
        } else {
            Vec::new()
        };
        let remaining_min = self
            .immutable
            .iter()
            .skip(if !old_wal_ids.is_empty() { 1 } else { 0 })
            .flat_map(|e| e.wal_ids.iter().copied())
            .chain(self.active_wal_ids.iter().copied())
            .min()
            .unwrap_or_else(|| self.active_wal.wal_id());
        let new_min_wal_id = self.min_wal_id.max(remaining_min);

        // Step 3: Commit MANIFEST atomically (all emitted L0 SST IDs in ONE record),
        // using the metadata snapshot captured when THIS immutable memtable was frozen.
        self.append_manifest(&ManifestRecord::AddL0 {
            sst_ids: task.completed_sst_ids.clone(),
            min_wal_id: new_min_wal_id,
            max_ts: task.meta.max_ts,
            applied_index: task.meta.applied_index,
            applied_term: task.meta.applied_term,
            gc_floor: task.meta.gc_floor,
        })?;

        // Step 4: Update in-memory state, then remove obsolete WAL files.
        for sst in opened.into_iter().rev() {
            self.l0.push_front(sst);
        }
        if !old_wal_ids.is_empty() {
            self.immutable.pop_front();
        }
        self.min_wal_id = new_min_wal_id;

        let mut deleted_any = false;
        for wid in old_wal_ids {
            if wid < new_min_wal_id {
                let _ = self.fs.remove(&wal_filename(wid));
                deleted_any = true;
            }
        }
        if deleted_any {
            self.fs.sync_dir()?;
        }

        Ok(CompactionProgress::Done {
            input_ssts: 0,
            output_ssts: task.completed_sst_ids.len(),
        })
    }

    pub fn flush_next_immutable(&mut self) -> Result<bool> {
        let Some(mut task) = self.plan_flush() else {
            return Ok(false);
        };
        loop {
            match self.step_flush(&mut task, usize::MAX)? {
                CompactionProgress::InProgress => {}
                CompactionProgress::Done { .. } => return Ok(true),
            }
        }
    }

    /// Selects a Leveled Compaction task using the caller-provided safe `gc_watermark`.
    pub fn plan_compaction(&self, gc_watermark: u64) -> Result<Option<CompactionTask<F>>> {
        let Some(plan) = pick_compaction(&self.l0, &self.levels, &self.options) else {
            return Ok(None);
        };
        Ok(Some(CompactionTask::from_plan(plan, gc_watermark)?))
    }

    /// Convenience helper using `self.current_ts()` (no active long-running snapshots).
    pub fn plan_compaction_latest(&self) -> Result<Option<CompactionTask<F>>> {
        self.plan_compaction(self.current_ts())
    }

    /// Forces one compaction step starting from L0 or the highest non-bottom occupied level.
    pub fn plan_forced_compaction(&self, gc_watermark: u64) -> Result<Option<CompactionTask<F>>> {
        let Some(plan) = pick_forced_compaction(&self.l0, &self.levels) else {
            return Ok(None);
        };
        Ok(Some(CompactionTask::from_plan(plan, gc_watermark)?))
    }

    /// Advances a Compaction task by up to `budget_entries` input entries.
    pub fn step_compaction(
        &mut self,
        task: &mut CompactionTask<F>,
        budget_entries: usize,
    ) -> Result<CompactionProgress> {
        let mut processed = 0usize;
        while task.has_next() && processed < budget_entries.max(1) {
            processed += 1;
            let Some((key, val)) = task.pop_next_kept()? else {
                continue;
            };
            if let Some(builder) = &task.builder
                && builder.should_split(&key.user_key, self.options.target_sst_size_bytes)
            {
                let finished = task.builder.take().unwrap();
                let sst_id = self.write_sst_atomic(finished)?;
                task.completed_sst_ids.push(sst_id);
            }
            let builder = task
                .builder
                .get_or_insert_with(|| SsTableBuilder::new(self.options.target_block_size_bytes));
            builder.add(&key, &val)?;
        }

        if task.has_next() {
            return Ok(CompactionProgress::InProgress);
        }

        if let Some(finished) = task.builder.take()
            && !finished.is_empty()
        {
            let sst_id = self.write_sst_atomic(finished)?;
            task.completed_sst_ids.push(sst_id);
        }

        let mut opened = Vec::with_capacity(task.completed_sst_ids.len());
        for &sst_id in &task.completed_sst_ids {
            let reader = self.fs.open_read(&sst_filename(sst_id))?;
            opened.push(Arc::new(SsTable::open_with_cache(
                sst_id,
                reader,
                Some(Arc::clone(&self.block_cache)),
            )?));
        }

        // Step 3: Append atomic Compaction record to MANIFEST.
        self.append_manifest(&ManifestRecord::Compaction {
            target_level: task.target_level as u8,
            input_sst_ids: task.input_sst_ids.clone(),
            output_sst_ids: task.completed_sst_ids.clone(),
        })?;

        // Step 4: Update in-memory levels (removing inputs, adding outputs sorted by key).
        let input_set: BTreeSet<u64> = task.input_sst_ids.iter().copied().collect();
        self.l0.retain(|s| !input_set.contains(&s.id()));
        for lvl in &mut self.levels {
            lvl.retain(|s| !input_set.contains(&s.id()));
        }
        let target_idx = task.target_level - 1;
        self.levels[target_idx].extend(opened);
        self.levels[target_idx].sort_by(|a, b| a.first_user_key().cmp(b.first_user_key()));

        // Delete obsolete input SSTs (deferring any pinned by an active snapshot export).
        self.pending_delete_ssts.extend(task.input_sst_ids.iter().copied());
        self.reap_unpinned_ssts()?;

        Ok(CompactionProgress::Done {
            input_ssts: task.input_sst_ids.len(),
            output_ssts: task.completed_sst_ids.len(),
        })
    }

    pub fn compact_once(&mut self, gc_watermark: u64) -> Result<bool> {
        let Some(mut task) = self.plan_compaction(gc_watermark)? else {
            return Ok(false);
        };
        loop {
            match self.step_compaction(&mut task, usize::MAX)? {
                CompactionProgress::InProgress => {}
                CompactionProgress::Done { .. } => return Ok(true),
            }
        }
    }

    pub fn compact_forced_once(&mut self, gc_watermark: u64) -> Result<bool> {
        let Some(mut task) = self.plan_forced_compaction(gc_watermark)? else {
            return Ok(false);
        };
        loop {
            match self.step_compaction(&mut task, usize::MAX)? {
                CompactionProgress::InProgress => {}
                CompactionProgress::Done { .. } => return Ok(true),
            }
        }
    }

    /// Pins SSTable IDs against deletion while a Raft snapshot export is streaming them.
    pub fn pin_ssts(&mut self, sst_ids: &[u64]) {
        for &id in sst_ids {
            *self.pinned_sst_ids.entry(id).or_insert(0) += 1;
        }
    }

    /// Unpins SSTable IDs and immediately reaps any deferred obsolete SST files.
    pub fn unpin_ssts(&mut self, sst_ids: &[u64]) -> Result<()> {
        for &id in sst_ids {
            if let Some(cnt) = self.pinned_sst_ids.get_mut(&id) {
                *cnt = cnt.saturating_sub(1);
                if *cnt == 0 {
                    self.pinned_sst_ids.remove(&id);
                }
            }
        }
        self.reap_unpinned_ssts()
    }

    fn reap_unpinned_ssts(&mut self) -> Result<()> {
        let mut keep = Vec::new();
        let mut removed_any = false;
        let to_check = std::mem::take(&mut self.pending_delete_ssts);
        for sst_id in to_check {
            if self.pinned_sst_ids.contains_key(&sst_id) {
                keep.push(sst_id);
            } else {
                let _ = self.fs.remove(&sst_filename(sst_id));
                removed_any = true;
            }
        }
        self.pending_delete_ssts = keep;
        if removed_any {
            self.fs.sync_dir()?;
        }
        Ok(())
    }

    fn write_sst_atomic(&mut self, builder: SsTableBuilder) -> Result<u64> {
        let sst_id = self.next_sst_id;
        self.next_sst_id += 1;
        let tmp_name = format!("{}.tmp", sst_filename(sst_id));
        let final_name = sst_filename(sst_id);
        let mut writer = self.fs.create_new(&tmp_name)?;
        builder.finish_to_file(&mut writer)?;
        drop(writer);
        self.fs.rename(&tmp_name, &final_name)?;
        self.fs.sync_dir()?;
        Ok(sst_id)
    }

    /// Flushes all active and immutable MemTables to L0 SSTables.
    pub fn flush_all_memtables(&mut self) -> Result<()> {
        while self.flush_next_immutable()? {}
        if self.force_freeze_memtable()? {
            while self.flush_next_immutable()? {}
        }
        Ok(())
    }

    /// Exports current live SSTable layout and pins every SST ID against concurrent deletion.
    /// Returns `(applied_index, applied_term, gc_floor, level_sst_ids, all_pinned_ids)`.
    pub fn export_snapshot_files(
        &mut self,
    ) -> Result<(u64, u64, u64, Vec<Vec<u64>>, Vec<u64>)> {
        self.flush_all_memtables()?;
        let mut level_sst_ids = Vec::with_capacity(1 + self.levels.len());
        let l0_ids: Vec<u64> = self.l0.iter().map(|s| s.id()).collect();
        let mut all_ids = l0_ids.clone();
        level_sst_ids.push(l0_ids);
        for lvl in &self.levels {
            let ids: Vec<u64> = lvl.iter().map(|s| s.id()).collect();
            all_ids.extend_from_slice(&ids);
            level_sst_ids.push(ids);
        }
        self.pin_ssts(&all_ids);
        Ok((
            self.applied_index,
            self.applied_term,
            self.gc_floor,
            level_sst_ids,
            all_ids,
        ))
    }

    /// Reads the complete raw byte content of a live (or pinned) SSTable file.
    pub fn read_sst_bytes(&self, sst_id: u64) -> Result<Bytes> {
        let reader = self.fs.open_read(&sst_filename(sst_id))?;
        let len = usize::try_from(reader.len()?)
            .map_err(|_| KvError::Corruption("sst file len overflows usize".into()))?;
        reader.read_at(0, len)
    }

    /// Atomically installs a received Raft snapshot into this LSM engine.
    ///
    /// Hard invariant (`docs/spec.md` §7.2): EVERY incoming SSTable is assigned a fresh
    /// local monotonically increasing `sst_id` (never reusing the leader's IDs), written
    /// to `.tmp` -> `sync_data` -> `rename` -> `sync_dir`, verified via `SsTable::open`,
    /// and swapped in via a single `ManifestRecord::InstallSnapshot`.
    pub fn install_snapshot_atomic(
        &mut self,
        snapshot_index: u64,
        snapshot_term: u64,
        gc_floor: u64,
        level_files: Vec<Vec<Bytes>>,
    ) -> Result<()> {
        let extra_levels = self.levels.len();
        if level_files.len() > 1 + extra_levels {
            return Err(KvError::Corruption(format!(
                "snapshot level_count {} exceeds local LSM level_count {}",
                level_files.len(),
                1 + extra_levels
            )));
        }
        let mut new_level_ids: Vec<Vec<u64>> = Vec::with_capacity(1 + extra_levels);
        let mut new_l0: VecDeque<Arc<SsTable<F>>> = VecDeque::new();
        let mut new_levels: Vec<Vec<Arc<SsTable<F>>>> =
            (0..extra_levels).map(|_| Vec::new()).collect();

        // Step 1 & 2: Write every SST under a fresh local ID and verify integrity.
        for (lvl_idx, files) in level_files.into_iter().enumerate() {
            let mut ids = Vec::with_capacity(files.len());
            for bytes in files {
                let local_id = self.next_sst_id;
                self.next_sst_id += 1;
                let final_name = sst_filename(local_id);
                let tmp_name = format!("{final_name}.tmp");
                let mut writer = self.fs.create_new(&tmp_name)?;
                use crate::env::WritableFile;
                writer.write_all(&bytes)?;
                writer.sync_data()?;
                drop(writer);
                self.fs.rename(&tmp_name, &final_name)?;
                self.fs.sync_dir()?;

                let reader = self.fs.open_read(&final_name)?;
                let sst = Arc::new(SsTable::open_with_cache(
                    local_id,
                    reader,
                    Some(Arc::clone(&self.block_cache)),
                )?);
                if lvl_idx == 0 {
                    new_l0.push_back(sst);
                } else if lvl_idx - 1 < new_levels.len() {
                    new_levels[lvl_idx - 1].push(sst);
                }
                ids.push(local_id);
            }
            if lvl_idx == 0 {
                new_level_ids.push(ids);
            } else if lvl_idx - 1 < extra_levels {
                new_levels[lvl_idx - 1].sort_by(|a, b| a.first_user_key().cmp(b.first_user_key()));
                new_level_ids.push(ids);
            }
        }
        while new_level_ids.len() < 1 + extra_levels {
            new_level_ids.push(Vec::new());
        }

        // Compute max_ts across newly installed SSTs.
        let mut new_max_ts = snapshot_index;
        for sst in new_l0.iter().chain(new_levels.iter().flatten()) {
            new_max_ts = new_max_ts.max(sst.meta().max_ts);
        }

        // Step 3: Create fresh WAL and atomically commit `InstallSnapshot` to MANIFEST.
        let new_wal_id = self.next_wal_id;
        let new_wal = WalWriter::create(&*self.fs, new_wal_id)?;
        self.next_wal_id += 1;

        self.append_manifest(&ManifestRecord::InstallSnapshot {
            snapshot_index,
            snapshot_term,
            gc_floor,
            levels: new_level_ids,
            new_wal_id,
            max_ts: new_max_ts.max(self.current_ts()),
            max_seen_sst_id: self.next_sst_id.saturating_sub(1),
            max_seen_wal_id: new_wal_id,
        })?;

        // Step 4: Swap in-memory state, then delete superseded SSTs and WALs.
        let old_sst_ids: Vec<u64> = self
            .l0
            .iter()
            .chain(self.levels.iter().flatten())
            .map(|s| s.id())
            .collect();
        let mut old_wal_ids = self.active_wal_ids.clone();
        for imm in &self.immutable {
            old_wal_ids.extend_from_slice(&imm.wal_ids);
        }

        self.active = Arc::new(MemTable::new(self.next_mem_id));
        self.next_mem_id += 1;
        self.immutable.clear();
        self.active_wal = new_wal;
        self.active_wal_ids = vec![new_wal_id];
        self.min_wal_id = new_wal_id;
        self.l0 = new_l0;
        self.levels = new_levels;
        self.applied_index = snapshot_index;
        self.applied_term = snapshot_term;
        self.gc_floor = gc_floor;
        self.next_ts = self.next_ts.max(new_max_ts.saturating_add(1));

        self.pending_delete_ssts.extend(old_sst_ids);
        self.reap_unpinned_ssts()?;

        let mut removed_wal = false;
        for wid in old_wal_ids {
            if wid < new_wal_id {
                let _ = self.fs.remove(&wal_filename(wid));
                removed_wal = true;
            }
        }
        if removed_wal {
            self.fs.sync_dir()?;
        }

        Ok(())
    }

    pub fn snapshot_view(&self) -> LsmReadView<F> {
        LsmReadView {
            active: Arc::clone(&self.active),
            immutable: self.immutable.iter().rev().map(|e| Arc::clone(&e.mem)).collect(),
            l0: self.l0.iter().cloned().collect(),
            levels: self.levels.clone(),
        }
    }

    pub fn get(&self, user_key: &[u8]) -> Result<Option<Bytes>> {
        self.get_at(user_key, u64::MAX)
    }

    pub fn get_at(&self, user_key: &[u8], read_ts: u64) -> Result<Option<Bytes>> {
        self.snapshot_view().get_at(user_key, read_ts)
    }

    pub fn get_latest_internal_key(&self, user_key: &[u8]) -> Result<Option<InternalKey>> {
        self.snapshot_view().get_latest_internal_key(user_key)
    }

    pub fn has_raw_write_after(
        &self,
        start: &[u8],
        end: &[u8],
        after_ts: u64,
    ) -> Result<bool> {
        self.snapshot_view()
            .has_raw_write_after(start, end, after_ts)
    }

    pub fn scan(&self, start: &[u8], end: &[u8]) -> Result<Vec<(Bytes, Bytes)>> {
        self.scan_at(start, end, u64::MAX)
    }

    pub fn scan_at(
        &self,
        start: &[u8],
        end: &[u8],
        read_ts: u64,
    ) -> Result<Vec<(Bytes, Bytes)>> {
        self.snapshot_view().scan_at(start, end, read_ts)
    }
}

pub fn sst_filename(sst_id: u64) -> String {
    format!("sst_{sst_id:06}.sst")
}

pub fn parse_sst_id(name: &str) -> Option<u64> {
    let rest = name.strip_prefix("sst_")?;
    let digits = rest.strip_suffix(".sst")?;
    digits.parse::<u64>().ok()
}
