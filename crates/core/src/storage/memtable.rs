use std::sync::Arc;

use bytes::Bytes;

use crate::codec::{InternalKey, ValueKind};
use crate::env::DeterministicRng;
use crate::error::Result;
use crate::storage::merge_iter::StorageIterator;
use crate::storage::skiplist::{NIL, SkipList};

/// In-memory sorted write table backed by a deterministic [`SkipList`].
#[derive(Clone, Debug)]
pub struct MemTable {
    id: u64,
    list: SkipList,
    approx_size: usize,
}

impl MemTable {
    pub fn new(id: u64) -> Self {
        Self {
            id,
            list: SkipList::new(),
            approx_size: 0,
        }
    }

    pub fn id(&self) -> u64 {
        self.id
    }

    pub fn len(&self) -> usize {
        self.list.len()
    }

    pub fn is_empty(&self) -> bool {
        self.list.is_empty()
    }

    pub fn approx_size(&self) -> usize {
        self.approx_size
    }

    pub fn insert(
        &mut self,
        key: InternalKey,
        value: Bytes,
        rng: &mut impl DeterministicRng,
    ) {
        self.approx_size += self.list.insert(key, value, rng);
    }

    /// Returns the newest entry for `user_key` with `ts <= read_ts` (may be a tombstone).
    pub fn get_at(&self, user_key: &[u8], read_ts: u64) -> Option<(ValueKind, Bytes)> {
        let lookup = InternalKey::for_lookup(Bytes::copy_from_slice(user_key), read_ts);
        let (found_key, found_val) = self.list.seek_ge(&lookup)?;
        if found_key.user_key.as_ref() == user_key {
            Some((found_key.kind, found_val.clone()))
        } else {
            None
        }
    }

    /// Raw lookup returning the newest `InternalKey` (including tombstones) for `user_key`.
    pub fn get_latest_internal_key(&self, user_key: &[u8]) -> Option<InternalKey> {
        let lookup = InternalKey::for_scan_start(Bytes::copy_from_slice(user_key));
        let (found_key, _) = self.list.seek_ge(&lookup)?;
        if found_key.user_key.as_ref() == user_key {
            Some(found_key.clone())
        } else {
            None
        }
    }

    pub fn iter_owned(mem: Arc<MemTable>) -> MemTableIterator {
        let idx = mem.list.first_index();
        MemTableIterator { mem, idx }
    }
}

/// Owned iterator over an immutable [`MemTable`] snapshot.
pub struct MemTableIterator {
    mem: Arc<MemTable>,
    idx: u32,
}

impl StorageIterator for MemTableIterator {
    fn is_valid(&self) -> bool {
        self.idx != NIL
    }

    fn key(&self) -> &InternalKey {
        self.mem.list.node_key(self.idx)
    }

    fn value(&self) -> &[u8] {
        self.mem.list.node_value(self.idx).as_ref()
    }

    fn next(&mut self) -> Result<()> {
        if self.idx != NIL {
            self.idx = self.mem.list.node_next(self.idx);
        }
        Ok(())
    }

    fn seek(&mut self, target: &InternalKey) -> Result<()> {
        self.idx = self.mem.list.find_ge_index(target);
        Ok(())
    }
}
