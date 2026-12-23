use std::cmp::{Ordering, Reverse};
use std::collections::{BTreeSet, BinaryHeap, VecDeque};
use std::sync::Arc;

use bytes::Bytes;

use crate::codec::{InternalKey, ValueKind};
use crate::env::FileSystem;
use crate::error::Result;
use crate::storage::lsm::LsmOptions;
use crate::storage::merge_iter::StorageIterator;
use crate::storage::sstable::{SsTable, SsTableBuilder, SsTableIterator};

/// Describes a selected Leveled Compaction job.
pub struct CompactionPlan<F: FileSystem> {
    pub source_level: usize,
    pub target_level: usize,
    pub input_sst_ids: Vec<u64>,
    pub input_ssts: Vec<Arc<SsTable<F>>>,
    /// Key intervals `[first_user_key, last_user_key]` of every SST strictly below `target_level`.
    pub lower_level_ranges: Vec<(Bytes, Bytes)>,
}

fn overlaps(a_first: &[u8], a_last: &[u8], b_first: &[u8], b_last: &[u8]) -> bool {
    a_first <= b_last && b_first <= a_last
}

fn level_target_bytes(options: &LsmOptions, level: usize) -> u64 {
    let mut target = options.l1_base_bytes as u64;
    for _ in 1..level {
        target = target.saturating_mul(options.level_multiplier as u64);
    }
    target.max(1)
}

fn collect_lower_ranges<F: FileSystem>(
    levels: &[Vec<Arc<SsTable<F>>>],
    target_level: usize,
) -> Vec<(Bytes, Bytes)> {
    // `levels[0]` is L1, so levels strictly below `target_level` start at index `target_level`.
    let mut ranges = Vec::new();
    for lvl in levels.iter().skip(target_level) {
        for sst in lvl {
            ranges.push((
                Bytes::copy_from_slice(sst.first_user_key()),
                Bytes::copy_from_slice(sst.last_user_key()),
            ));
        }
    }
    ranges
}

/// Picks the next Leveled Compaction task according to `docs/spec.md` §5.4.
pub fn pick_compaction<F: FileSystem>(
    l0: &VecDeque<Arc<SsTable<F>>>,
    levels: &[Vec<Arc<SsTable<F>>>],
    options: &LsmOptions,
) -> Option<CompactionPlan<F>> {
    if levels.is_empty() {
        return None;
    }

    // Rule 1: L0 -> L1 when L0 reaches trigger count.
    if !l0.is_empty() && l0.len() >= options.l0_compaction_trigger.max(1) {
        let mut input_ssts: Vec<Arc<SsTable<F>>> = l0.iter().cloned().collect();
        let min_key = input_ssts
            .iter()
            .map(|s| s.first_user_key())
            .min()
            .unwrap()
            .to_vec();
        let max_key = input_ssts
            .iter()
            .map(|s| s.last_user_key())
            .max()
            .unwrap()
            .to_vec();

        for sst in &levels[0] {
            if overlaps(&min_key, &max_key, sst.first_user_key(), sst.last_user_key()) {
                input_ssts.push(Arc::clone(sst));
            }
        }
        let input_sst_ids = input_ssts.iter().map(|s| s.id()).collect();
        return Some(CompactionPlan {
            source_level: 0,
            target_level: 1,
            input_sst_ids,
            input_ssts,
            lower_level_ranges: collect_lower_ranges(levels, 1),
        });
    }

    // Rule 2: pick level Lk (1 <= k < level_count - 1) with highest score >= 1.0.
    let mut best: Option<(usize, u128)> = None; // (level_number, scaled_score)
    for lvl_idx in 0..levels.len().saturating_sub(1) {
        let level_num = lvl_idx + 1;
        let bytes: u64 = levels[lvl_idx].iter().map(|s| s.file_size()).sum();
        let target = level_target_bytes(options, level_num);
        if bytes >= target {
            let scaled_score = (bytes as u128) * 1_000_000 / (target as u128);
            match best {
                None => best = Some((level_num, scaled_score)),
                Some((_, best_score)) if scaled_score > best_score => {
                    best = Some((level_num, scaled_score));
                }
                _ => {}
            }
        }
    }

    let (source_level, _) = best?;
    let target_level = source_level + 1;
    let src_vec = &levels[source_level - 1];
    let dst_vec = &levels[target_level - 1];

    // Deterministically pick the SST with the smallest `sst_id` in the source level.
    let chosen = src_vec.iter().min_by_key(|s| s.id())?;
    let mut input_ssts = vec![Arc::clone(chosen)];
    for sst in dst_vec {
        if overlaps(
            chosen.first_user_key(),
            chosen.last_user_key(),
            sst.first_user_key(),
            sst.last_user_key(),
        ) {
            input_ssts.push(Arc::clone(sst));
        }
    }
    let input_sst_ids = input_ssts.iter().map(|s| s.id()).collect();
    Some(CompactionPlan {
        source_level,
        target_level,
        input_sst_ids,
        input_ssts,
        lower_level_ranges: collect_lower_ranges(levels, target_level),
    })
}

/// Builds a forced full-tree compaction plan merging all L0 SSTables into L1 (or Lk -> Lk+1)
/// regardless of trigger thresholds (useful for explicit space reclamation / tests).
pub fn pick_forced_compaction<F: FileSystem>(
    l0: &VecDeque<Arc<SsTable<F>>>,
    levels: &[Vec<Arc<SsTable<F>>>],
) -> Option<CompactionPlan<F>> {
    if levels.is_empty() {
        return None;
    }
    if !l0.is_empty() {
        let mut input_ssts: Vec<Arc<SsTable<F>>> = l0.iter().cloned().collect();
        let min_key = input_ssts.iter().map(|s| s.first_user_key()).min()?.to_vec();
        let max_key = input_ssts.iter().map(|s| s.last_user_key()).max()?.to_vec();
        for sst in &levels[0] {
            if overlaps(&min_key, &max_key, sst.first_user_key(), sst.last_user_key()) {
                input_ssts.push(Arc::clone(sst));
            }
        }
        let input_sst_ids = input_ssts.iter().map(|s| s.id()).collect();
        return Some(CompactionPlan {
            source_level: 0,
            target_level: 1,
            input_sst_ids,
            input_ssts,
            lower_level_ranges: collect_lower_ranges(levels, 1),
        });
    }

    for lvl_idx in 0..levels.len().saturating_sub(1) {
        if !levels[lvl_idx].is_empty() {
            let source_level = lvl_idx + 1;
            let target_level = source_level + 1;
            let mut seen = BTreeSet::new();
            let mut input_ssts = Vec::new();
            for s in &levels[lvl_idx] {
                if seen.insert(s.id()) {
                    input_ssts.push(Arc::clone(s));
                }
            }
            for s in &levels[lvl_idx + 1] {
                if seen.insert(s.id()) {
                    input_ssts.push(Arc::clone(s));
                }
            }
            let input_sst_ids = input_ssts.iter().map(|s| s.id()).collect();
            return Some(CompactionPlan {
                source_level,
                target_level,
                input_sst_ids,
                input_ssts,
                lower_level_ranges: collect_lower_ranges(levels, target_level),
            });
        }
    }
    None
}

struct CompHeapItem {
    key: InternalKey,
    idx: usize,
}

impl PartialEq for CompHeapItem {
    fn eq(&self, other: &Self) -> bool {
        self.key == other.key && self.idx == other.idx
    }
}

impl Eq for CompHeapItem {}

impl Ord for CompHeapItem {
    fn cmp(&self, other: &Self) -> Ordering {
        self.key
            .cmp(&other.key)
            .then_with(|| self.idx.cmp(&other.idx))
    }
}

impl PartialOrd for CompHeapItem {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// Steppable Leveled Compaction state machine enforcing MVCC watermark & tombstone safety.
pub struct CompactionTask<F: FileSystem> {
    pub(crate) target_level: usize,
    pub(crate) input_sst_ids: Vec<u64>,
    pub(crate) completed_sst_ids: Vec<u64>,
    pub(crate) builder: Option<SsTableBuilder>,
    iters: Vec<SsTableIterator<F>>,
    heap: BinaryHeap<Reverse<CompHeapItem>>,
    lower_level_ranges: Vec<(Bytes, Bytes)>,
    gc_watermark: u64,
    last_user_key: Option<Bytes>,
    kept_at_or_below_watermark: bool,
}

impl<F: FileSystem> CompactionTask<F> {
    pub fn from_plan(plan: CompactionPlan<F>, gc_watermark: u64) -> Result<Self> {
        let mut iters = Vec::with_capacity(plan.input_ssts.len());
        let mut heap = BinaryHeap::with_capacity(plan.input_ssts.len());
        for (idx, sst) in plan.input_ssts.into_iter().enumerate() {
            let iter = SsTable::iter_owned(sst)?;
            if iter.is_valid() {
                heap.push(Reverse(CompHeapItem {
                    key: iter.key().clone(),
                    idx,
                }));
            }
            iters.push(iter);
        }
        Ok(Self {
            target_level: plan.target_level,
            input_sst_ids: plan.input_sst_ids,
            completed_sst_ids: Vec::new(),
            builder: None,
            iters,
            heap,
            lower_level_ranges: plan.lower_level_ranges,
            gc_watermark,
            last_user_key: None,
            kept_at_or_below_watermark: false,
        })
    }

    pub fn has_next(&self) -> bool {
        !self.heap.is_empty()
    }

    /// Returns `true` if any SST strictly below `target_level` overlaps `user_key`.
    fn exists_in_lower_levels(&self, user_key: &[u8]) -> bool {
        self.lower_level_ranges
            .iter()
            .any(|(first, last)| first.as_ref() <= user_key && user_key <= last.as_ref())
    }

    /// Pops the next raw entry from the merge heap.
    ///
    /// Returns `Some((key, value))` if the entry must be KEPT in output SSTs,
    /// or `None` if it is safely garbage-collected (obsolete version or safe tombstone).
    pub(crate) fn pop_next_kept(&mut self) -> Result<Option<(InternalKey, Bytes)>> {
        let Some(Reverse(popped)) = self.heap.pop() else {
            return Ok(None);
        };

        let key = self.iters[popped.idx].key().clone();
        let val = Bytes::copy_from_slice(self.iters[popped.idx].value());

        self.iters[popped.idx].next()?;
        if self.iters[popped.idx].is_valid() {
            self.heap.push(Reverse(CompHeapItem {
                key: self.iters[popped.idx].key().clone(),
                idx: popped.idx,
            }));
        }

        // Reset per-key GC state on user_key boundary.
        let is_new_key = self
            .last_user_key
            .as_ref()
            .is_none_or(|prev| prev.as_ref() != key.user_key.as_ref());
        if is_new_key {
            self.last_user_key = Some(key.user_key.clone());
            self.kept_at_or_below_watermark = false;
        }

        // Rule 1: Always keep all versions strictly newer than `gc_watermark`.
        if key.ts > self.gc_watermark {
            return Ok(Some((key, val)));
        }

        // Rule 2: Among versions <= gc_watermark, keep only the newest one.
        if self.kept_at_or_below_watermark {
            return Ok(None);
        }
        self.kept_at_or_below_watermark = true;

        // Rule 3: Drop tombstone only when no lower level can contain an older version.
        if key.kind == ValueKind::Delete && !self.exists_in_lower_levels(&key.user_key) {
            return Ok(None);
        }

        Ok(Some((key, val)))
    }
}
