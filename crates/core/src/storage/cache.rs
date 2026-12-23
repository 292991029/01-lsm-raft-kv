use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use crate::storage::block::Block;

/// Cache lookup key uniquely identifying an on-disk SSTable Data Block.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct BlockCacheKey {
    pub sst_id: u64,
    pub block_offset: u64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct BlockCacheStats {
    pub hits: u64,
    pub misses: u64,
    pub evictions: u64,
    pub current_bytes: usize,
    pub entries: usize,
}

struct Slot {
    key: BlockCacheKey,
    block: Arc<Block>,
    size_bytes: usize,
    prev: Option<usize>,
    next: Option<usize>,
}

struct LruInner {
    capacity_bytes: usize,
    current_bytes: usize,
    map: BTreeMap<BlockCacheKey, usize>,
    slots: Vec<Option<Slot>>,
    free_list: Vec<usize>,
    head: Option<usize>, // most recently used
    tail: Option<usize>, // least recently used
    hits: u64,
    misses: u64,
    evictions: u64,
}

impl LruInner {
    fn new(capacity_bytes: usize) -> Self {
        Self {
            capacity_bytes,
            current_bytes: 0,
            map: BTreeMap::new(),
            slots: Vec::new(),
            free_list: Vec::new(),
            head: None,
            tail: None,
            hits: 0,
            misses: 0,
            evictions: 0,
        }
    }

    fn detach(&mut self, idx: usize) {
        let (prev, next) = {
            let slot = self.slots[idx].as_ref().expect("slot must exist");
            (slot.prev, slot.next)
        };
        match prev {
            Some(p) => self.slots[p].as_mut().unwrap().next = next,
            None => self.head = next,
        }
        match next {
            Some(n) => self.slots[n].as_mut().unwrap().prev = prev,
            None => self.tail = prev,
        }
        let slot = self.slots[idx].as_mut().unwrap();
        slot.prev = None;
        slot.next = None;
    }

    fn push_front(&mut self, idx: usize) {
        let old_head = self.head;
        let slot = self.slots[idx].as_mut().unwrap();
        slot.prev = None;
        slot.next = old_head;
        match old_head {
            Some(h) => self.slots[h].as_mut().unwrap().prev = Some(idx),
            None => self.tail = Some(idx),
        }
        self.head = Some(idx);
    }

    fn move_to_front(&mut self, idx: usize) {
        if self.head == Some(idx) {
            return;
        }
        self.detach(idx);
        self.push_front(idx);
    }

    fn evict_lru(&mut self) {
        let Some(tail_idx) = self.tail else {
            return;
        };
        self.detach(tail_idx);
        let slot = self.slots[tail_idx].take().expect("tail slot must exist");
        self.map.remove(&slot.key);
        self.current_bytes = self.current_bytes.saturating_sub(slot.size_bytes);
        self.free_list.push(tail_idx);
        self.evictions += 1;
    }

    fn get(&mut self, key: BlockCacheKey) -> Option<Arc<Block>> {
        let Some(&idx) = self.map.get(&key) else {
            self.misses += 1;
            return None;
        };
        self.hits += 1;
        self.move_to_front(idx);
        Some(Arc::clone(&self.slots[idx].as_ref().unwrap().block))
    }

    fn insert(&mut self, key: BlockCacheKey, block: Arc<Block>, size_bytes: usize) {
        if self.capacity_bytes == 0 || size_bytes > self.capacity_bytes {
            return;
        }

        if let Some(&existing_idx) = self.map.get(&key) {
            let old_size = self.slots[existing_idx].as_ref().unwrap().size_bytes;
            self.current_bytes = self.current_bytes.saturating_sub(old_size) + size_bytes;
            {
                let slot = self.slots[existing_idx].as_mut().unwrap();
                slot.block = block;
                slot.size_bytes = size_bytes;
            }
            self.move_to_front(existing_idx);
            while self.current_bytes > self.capacity_bytes {
                self.evict_lru();
            }
            return;
        }

        while self.current_bytes + size_bytes > self.capacity_bytes {
            if self.tail.is_none() {
                break;
            }
            self.evict_lru();
        }

        let new_slot = Slot {
            key,
            block,
            size_bytes,
            prev: None,
            next: None,
        };
        let idx = if let Some(free) = self.free_list.pop() {
            self.slots[free] = Some(new_slot);
            free
        } else {
            let next = self.slots.len();
            self.slots.push(Some(new_slot));
            next
        };
        self.map.insert(key, idx);
        self.current_bytes += size_bytes;
        self.push_front(idx);
    }
}

/// Safe, zero-`unsafe`, deterministic LRU Block Cache backed by `BTreeMap` + indexed list.
pub struct BlockCache {
    inner: Mutex<LruInner>,
}

impl BlockCache {
    pub fn new(capacity_bytes: usize) -> Self {
        Self {
            inner: Mutex::new(LruInner::new(capacity_bytes)),
        }
    }

    pub fn get(&self, key: BlockCacheKey) -> Option<Arc<Block>> {
        self.inner.lock().unwrap().get(key)
    }

    pub fn insert(&self, key: BlockCacheKey, block: Arc<Block>, size_bytes: usize) {
        self.inner.lock().unwrap().insert(key, block, size_bytes);
    }

    pub fn stats(&self) -> BlockCacheStats {
        let guard = self.inner.lock().unwrap();
        BlockCacheStats {
            hits: guard.hits,
            misses: guard.misses,
            evictions: guard.evictions,
            current_bytes: guard.current_bytes,
            entries: guard.map.len(),
        }
    }
}
