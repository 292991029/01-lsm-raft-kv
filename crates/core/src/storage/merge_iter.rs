use std::cmp::{Ordering, Reverse};
use std::collections::BinaryHeap;
use std::sync::Arc;

use bytes::Bytes;

use crate::codec::{InternalKey, ValueKind};
use crate::env::FileSystem;
use crate::error::Result;
use crate::storage::sstable::{SsTable, SsTableIterator};

/// Uniform internal iterator over MemTables, SSTables, and composed iterators.
pub trait StorageIterator {
    fn is_valid(&self) -> bool;
    fn key(&self) -> &InternalKey;
    fn value(&self) -> &[u8];
    fn next(&mut self) -> Result<()>;
    fn seek(&mut self, target: &InternalKey) -> Result<()>;
}

/// Concatenates non-overlapping, key-sorted SSTables belonging to the same L1+ level.
pub struct ConcatIterator<F: FileSystem> {
    sstables: Vec<Arc<SsTable<F>>>,
    current_idx: usize,
    current: Option<SsTableIterator<F>>,
}

impl<F: FileSystem> ConcatIterator<F> {
    pub fn new(sstables: Vec<Arc<SsTable<F>>>) -> Result<Self> {
        let current = if let Some(first) = sstables.first() {
            Some(SsTable::iter_owned(Arc::clone(first))?)
        } else {
            None
        };
        Ok(Self {
            sstables,
            current_idx: 0,
            current,
        })
    }
}

impl<F: FileSystem> StorageIterator for ConcatIterator<F> {
    fn is_valid(&self) -> bool {
        self.current.as_ref().is_some_and(StorageIterator::is_valid)
    }

    fn key(&self) -> &InternalKey {
        self.current
            .as_ref()
            .expect("ConcatIterator::key called when invalid")
            .key()
    }

    fn value(&self) -> &[u8] {
        self.current
            .as_ref()
            .expect("ConcatIterator::value called when invalid")
            .value()
    }

    fn next(&mut self) -> Result<()> {
        if let Some(iter) = self.current.as_mut() {
            iter.next()?;
            while !iter.is_valid() {
                if self.current_idx + 1 >= self.sstables.len() {
                    self.current = None;
                    return Ok(());
                }
                self.current_idx += 1;
                *iter = SsTable::iter_owned(Arc::clone(&self.sstables[self.current_idx]))?;
            }
        }
        Ok(())
    }

    fn seek(&mut self, target: &InternalKey) -> Result<()> {
        let idx = self
            .sstables
            .partition_point(|sst| sst.last_user_key() < target.user_key.as_ref());
        if idx >= self.sstables.len() {
            self.current_idx = self.sstables.len();
            self.current = None;
            return Ok(());
        }
        self.current_idx = idx;
        let mut iter = SsTable::iter_owned(Arc::clone(&self.sstables[idx]))?;
        iter.seek(target)?;
        if !iter.is_valid() && idx + 1 < self.sstables.len() {
            self.current_idx = idx + 1;
            iter = SsTable::iter_owned(Arc::clone(&self.sstables[idx + 1]))?;
        }
        self.current = if iter.is_valid() { Some(iter) } else { None };
        Ok(())
    }
}

struct HeapEntry {
    key: InternalKey,
    priority: usize,
}

impl PartialEq for HeapEntry {
    fn eq(&self, other: &Self) -> bool {
        self.key == other.key && self.priority == other.priority
    }
}

impl Eq for HeapEntry {}

impl Ord for HeapEntry {
    fn cmp(&self, other: &Self) -> Ordering {
        self.key
            .cmp(&other.key)
            .then_with(|| self.priority.cmp(&other.priority))
    }
}

impl PartialOrd for HeapEntry {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// Multi-way merge iterator ordered by `(InternalKey, iter_priority)`.
///
/// Lower `priority` index means newer source (Active MemTable < Immutable < L0 < L1..Ln).
pub struct MergeIterator<'a> {
    iters: Vec<Box<dyn StorageIterator + 'a>>,
    heap: BinaryHeap<Reverse<HeapEntry>>,
    current_priority: Option<usize>,
}

impl<'a> MergeIterator<'a> {
    pub fn new(iters: Vec<Box<dyn StorageIterator + 'a>>) -> Self {
        let mut heap = BinaryHeap::with_capacity(iters.len());
        for (priority, iter) in iters.iter().enumerate() {
            if iter.is_valid() {
                heap.push(Reverse(HeapEntry {
                    key: iter.key().clone(),
                    priority,
                }));
            }
        }
        let current_priority = heap.peek().map(|entry| entry.0.priority);
        Self {
            iters,
            heap,
            current_priority,
        }
    }

    pub fn is_valid(&self) -> bool {
        self.current_priority.is_some()
    }

    pub fn key(&self) -> &InternalKey {
        let p = self
            .current_priority
            .expect("MergeIterator::key called when invalid");
        self.iters[p].key()
    }

    pub fn value(&self) -> &[u8] {
        let p = self
            .current_priority
            .expect("MergeIterator::value called when invalid");
        self.iters[p].value()
    }

    pub fn next(&mut self) -> Result<()> {
        let Some(Reverse(popped)) = self.heap.pop() else {
            self.current_priority = None;
            return Ok(());
        };
        let iter = &mut self.iters[popped.priority];
        iter.next()?;
        if iter.is_valid() {
            self.heap.push(Reverse(HeapEntry {
                key: iter.key().clone(),
                priority: popped.priority,
            }));
        }
        self.current_priority = self.heap.peek().map(|entry| entry.0.priority);
        Ok(())
    }

    pub fn seek(&mut self, target: &InternalKey) -> Result<()> {
        self.heap.clear();
        for (priority, iter) in self.iters.iter_mut().enumerate() {
            iter.seek(target)?;
            if iter.is_valid() {
                self.heap.push(Reverse(HeapEntry {
                    key: iter.key().clone(),
                    priority,
                }));
            }
        }
        self.current_priority = self.heap.peek().map(|entry| entry.0.priority);
        Ok(())
    }
}

/// User-facing MVCC snapshot iterator over a [`MergeIterator`].
///
/// Skips versions with `ts > read_ts`, yields at most the newest visible `Put`
/// per `user_key`, and hides keys whose newest visible entry is a `Delete` tombstone.
pub struct UserIterator<'a> {
    inner: MergeIterator<'a>,
    read_ts: u64,
    end_key: Option<Bytes>,
    current_key: Bytes,
    current_value: Bytes,
    valid: bool,
}

impl<'a> UserIterator<'a> {
    pub fn new(
        inner: MergeIterator<'a>,
        read_ts: u64,
        start_key: Option<&[u8]>,
        end_key: Option<Bytes>,
    ) -> Result<Self> {
        let mut iter = Self {
            inner,
            read_ts,
            end_key,
            current_key: Bytes::new(),
            current_value: Bytes::new(),
            valid: false,
        };
        if let Some(start) = start_key {
            iter.inner
                .seek(&InternalKey::for_scan_start(Bytes::copy_from_slice(start)))?;
        }
        iter.advance_to_visible()?;
        Ok(iter)
    }

    pub fn is_valid(&self) -> bool {
        self.valid
    }

    pub fn key(&self) -> &[u8] {
        &self.current_key
    }

    pub fn value(&self) -> &[u8] {
        &self.current_value
    }

    pub fn next(&mut self) -> Result<()> {
        if !self.valid {
            return Ok(());
        }
        self.advance_to_visible()
    }

    fn advance_to_visible(&mut self) -> Result<()> {
        let mut last_seen_key: Option<Bytes> = if self.valid {
            Some(self.current_key.clone())
        } else {
            None
        };

        while self.inner.is_valid() {
            let entry_key = self.inner.key();
            if let Some(end) = &self.end_key
                && entry_key.user_key.as_ref() >= end.as_ref()
            {
                self.valid = false;
                return Ok(());
            }

            if last_seen_key
                .as_ref()
                .is_some_and(|seen| seen.as_ref() == entry_key.user_key.as_ref())
            {
                self.inner.next()?;
                continue;
            }

            if entry_key.ts > self.read_ts {
                self.inner.next()?;
                continue;
            }

            let user_key = entry_key.user_key.clone();
            let kind = entry_key.kind;
            let value = Bytes::copy_from_slice(self.inner.value());
            self.inner.next()?;
            last_seen_key = Some(user_key.clone());

            match kind {
                ValueKind::Put => {
                    self.current_key = user_key;
                    self.current_value = value;
                    self.valid = true;
                    return Ok(());
                }
                ValueKind::Delete => {
                    // Tombstone shadows all older versions of this user_key.
                    continue;
                }
            }
        }

        self.valid = false;
        Ok(())
    }
}
