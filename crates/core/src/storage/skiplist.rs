use bytes::Bytes;

use crate::codec::InternalKey;
use crate::env::DeterministicRng;

pub const MAX_HEIGHT: usize = 12;
pub(crate) const NIL: u32 = u32::MAX;

#[derive(Clone, Debug)]
struct Node {
    key: InternalKey,
    value: Bytes,
    next: [u32; MAX_HEIGHT],
}

/// Safe, arena-indexed, single-writer deterministic SkipList.
///
/// Contains zero `unsafe` code and draws node tower heights exclusively from an
/// injected [`DeterministicRng`] with promotion probability `p = 0.25`.
#[derive(Clone, Debug)]
pub struct SkipList {
    nodes: Vec<Node>,
    head: [u32; MAX_HEIGHT],
    height: usize,
}

impl Default for SkipList {
    fn default() -> Self {
        Self::new()
    }
}

impl SkipList {
    pub fn new() -> Self {
        Self {
            nodes: Vec::new(),
            head: [NIL; MAX_HEIGHT],
            height: 1,
        }
    }

    pub fn len(&self) -> usize {
        self.nodes.len()
    }

    pub fn is_empty(&self) -> bool {
        self.nodes.is_empty()
    }

    /// Generates a tower height in `1..=MAX_HEIGHT` with geometric probability `p = 0.25`.
    fn random_height(rng: &mut impl DeterministicRng) -> usize {
        let mut h = 1;
        while h < MAX_HEIGHT && rng.gen_range(0..4) == 0 {
            h += 1;
        }
        h
    }

    /// Inserts `(key, value)` into the skiplist.
    ///
    /// If an identical `InternalKey` already exists, its value is replaced in place.
    /// Returns the estimated net increase in logical byte size.
    pub fn insert(
        &mut self,
        key: InternalKey,
        value: Bytes,
        rng: &mut impl DeterministicRng,
    ) -> usize {
        let mut update = [NIL; MAX_HEIGHT];
        let mut curr = NIL;

        for level in (0..self.height).rev() {
            loop {
                let next = if curr == NIL {
                    self.head[level]
                } else {
                    self.nodes[curr as usize].next[level]
                };
                if next == NIL {
                    break;
                }
                if self.nodes[next as usize].key < key {
                    curr = next;
                } else {
                    break;
                }
            }
            update[level] = curr;
        }

        let candidate = if update[0] == NIL {
            self.head[0]
        } else {
            self.nodes[update[0] as usize].next[0]
        };

        if candidate != NIL && self.nodes[candidate as usize].key == key {
            let old_len = self.nodes[candidate as usize].value.len();
            let new_len = value.len();
            self.nodes[candidate as usize].value = value;
            return new_len.saturating_sub(old_len);
        }

        let node_height = Self::random_height(rng);
        if node_height > self.height {
            self.height = node_height;
        }

        let new_idx = self.nodes.len() as u32;
        assert!(new_idx < NIL, "skiplist arena exceeded u32::MAX - 1 nodes");

        let mut next_links = [NIL; MAX_HEIGHT];
        for level in 0..node_height {
            let prev = update[level];
            if prev == NIL {
                next_links[level] = self.head[level];
                self.head[level] = new_idx;
            } else {
                next_links[level] = self.nodes[prev as usize].next[level];
                self.nodes[prev as usize].next[level] = new_idx;
            }
        }

        let added_bytes = key.encoded_len() + value.len();
        self.nodes.push(Node {
            key,
            value,
            next: next_links,
        });
        added_bytes
    }

    /// Returns the arena index of the first node whose key is `>= target`, or `NIL`.
    pub(crate) fn find_ge_index(&self, target: &InternalKey) -> u32 {
        let mut curr = NIL;
        for level in (0..self.height).rev() {
            loop {
                let next = if curr == NIL {
                    self.head[level]
                } else {
                    self.nodes[curr as usize].next[level]
                };
                if next == NIL {
                    break;
                }
                if self.nodes[next as usize].key < *target {
                    curr = next;
                } else {
                    break;
                }
            }
        }
        if curr == NIL {
            self.head[0]
        } else {
            self.nodes[curr as usize].next[0]
        }
    }

    pub(crate) fn first_index(&self) -> u32 {
        self.head[0]
    }

    pub(crate) fn node_key(&self, idx: u32) -> &InternalKey {
        &self.nodes[idx as usize].key
    }

    pub(crate) fn node_value(&self, idx: u32) -> &Bytes {
        &self.nodes[idx as usize].value
    }

    pub(crate) fn node_next(&self, idx: u32) -> u32 {
        self.nodes[idx as usize].next[0]
    }

    pub fn seek_ge(&self, target: &InternalKey) -> Option<(&InternalKey, &Bytes)> {
        let idx = self.find_ge_index(target);
        if idx == NIL {
            None
        } else {
            let n = &self.nodes[idx as usize];
            Some((&n.key, &n.value))
        }
    }

    pub fn iter(&self) -> SkipListIter<'_> {
        SkipListIter {
            list: self,
            idx: self.head[0],
        }
    }

    pub fn iter_from(&self, target: &InternalKey) -> SkipListIter<'_> {
        SkipListIter {
            list: self,
            idx: self.find_ge_index(target),
        }
    }
}

pub struct SkipListIter<'a> {
    list: &'a SkipList,
    idx: u32,
}

impl<'a> Iterator for SkipListIter<'a> {
    type Item = (&'a InternalKey, &'a Bytes);

    fn next(&mut self) -> Option<Self::Item> {
        if self.idx == NIL {
            return None;
        }
        let n = &self.list.nodes[self.idx as usize];
        self.idx = n.next[0];
        Some((&n.key, &n.value))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::env::SeededRng;

    #[test]
    fn skiplist_orders_and_seeks_deterministically() {
        let mut rng = SeededRng::from_seed_u64(7);
        let mut sl = SkipList::new();
        for i in (0..200u64).rev() {
            let k = format!("key-{i:04}");
            sl.insert(InternalKey::put(k.clone(), i), Bytes::from(k), &mut rng);
        }
        assert_eq!(sl.len(), 200);

        let all: Vec<_> = sl.iter().map(|(k, _)| k.user_key.clone()).collect();
        let mut sorted = all.clone();
        sorted.sort();
        assert_eq!(all, sorted);

        let (found_k, _) = sl.seek_ge(&InternalKey::for_lookup("key-0123", 500)).unwrap();
        assert_eq!(found_k.user_key.as_ref(), b"key-0123");
    }
}
