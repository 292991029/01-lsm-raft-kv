use std::cmp::Ordering;
use std::sync::Arc;

use bytes::Bytes;

use crate::codec::{
    InternalKey, ValueKind, common_prefix_len, crc32, read_bytes, read_u8, read_u16_le,
    read_u32_le, read_u64_le, validate_user_key,
};
use crate::error::{KvError, Result};
use crate::storage::merge_iter::StorageIterator;

/// Number of entries per restart point inside a Data Block (`docs/spec.md` §4.3.1).
pub const RESTART_INTERVAL: usize = 16;

/// Size of the fixed entry header: `shared(2) + unshared(2) + ts(8) + kind(1) + val_len(4)`.
const ENTRY_HEADER_LEN: usize = 2 + 2 + 8 + 1 + 4;

/// Builder for a prefix-compressed SSTable Data Block.
pub struct BlockBuilder {
    target_block_size: usize,
    data: Vec<u8>,
    restarts: Vec<u32>,
    prev_user_key: Vec<u8>,
    entry_count: usize,
    first_key: Option<InternalKey>,
    last_key: Option<InternalKey>,
}

impl BlockBuilder {
    pub fn new(target_block_size: usize) -> Self {
        Self {
            target_block_size,
            data: Vec::with_capacity(target_block_size),
            restarts: Vec::new(),
            prev_user_key: Vec::new(),
            entry_count: 0,
            first_key: None,
            last_key: None,
        }
    }

    pub fn is_empty(&self) -> bool {
        self.entry_count == 0
    }

    pub fn first_key(&self) -> Option<&InternalKey> {
        self.first_key.as_ref()
    }

    pub fn last_key(&self) -> Option<&InternalKey> {
        self.last_key.as_ref()
    }

    fn estimated_size(&self) -> usize {
        // data + restart offsets + num_restarts + block_crc32
        self.data.len() + self.restarts.len() * 4 + 4 + 4
    }

    /// Appends an entry if it fits in the target block size.
    ///
    /// Returns `Ok(false)` without mutating state when the block is already non-empty
    /// and adding this entry would exceed `target_block_size`. An empty block always
    /// accepts a single oversized KV entry.
    pub fn add(&mut self, key: &InternalKey, value: &[u8]) -> Result<bool> {
        validate_user_key(&key.user_key)?;
        if value.len() > u32::MAX as usize {
            return Err(KvError::InvalidArgument(
                "value length exceeds u32::MAX".into(),
            ));
        }

        let is_restart = self.entry_count % RESTART_INTERVAL == 0;
        let shared_len = if is_restart {
            0
        } else {
            common_prefix_len(&self.prev_user_key, &key.user_key)
        };
        let unshared_len = key.user_key.len() - shared_len;
        let extra_restart = if is_restart { 4 } else { 0 };
        let entry_bytes = ENTRY_HEADER_LEN + unshared_len + value.len();

        if !self.is_empty() && self.estimated_size() + entry_bytes + extra_restart > self.target_block_size {
            return Ok(false);
        }

        if is_restart {
            let offset = self.data.len();
            if offset > u32::MAX as usize {
                return Err(KvError::InvalidArgument("data block offset exceeds u32::MAX".into()));
            }
            self.restarts.push(offset as u32);
        }

        self.data.extend_from_slice(&(shared_len as u16).to_le_bytes());
        self.data.extend_from_slice(&(unshared_len as u16).to_le_bytes());
        self.data.extend_from_slice(&key.ts.to_le_bytes());
        self.data.push(key.kind as u8);
        self.data.extend_from_slice(&(value.len() as u32).to_le_bytes());
        self.data.extend_from_slice(&key.user_key[shared_len..]);
        self.data.extend_from_slice(value);

        self.prev_user_key.clear();
        self.prev_user_key.extend_from_slice(&key.user_key);

        if self.first_key.is_none() {
            self.first_key = Some(key.clone());
        }
        self.last_key = Some(key.clone());
        self.entry_count += 1;

        Ok(true)
    }

    /// Finalizes the block trailer and CRC32. Returns `(encoded_bytes, first_key, last_key)`.
    pub fn finish(mut self) -> Result<(Bytes, InternalKey, InternalKey)> {
        let first_key = self
            .first_key
            .ok_or_else(|| KvError::InvalidArgument("cannot finish empty data block".into()))?;
        let last_key = self
            .last_key
            .ok_or_else(|| KvError::InvalidArgument("cannot finish empty data block".into()))?;

        let num_restarts = self.restarts.len() as u32;
        for off in &self.restarts {
            self.data.extend_from_slice(&off.to_le_bytes());
        }
        self.data.extend_from_slice(&num_restarts.to_le_bytes());
        let checksum = crc32(&self.data);
        self.data.extend_from_slice(&checksum.to_le_bytes());
        Ok((Bytes::from(self.data), first_key, last_key))
    }
}

/// Decoded, CRC-verified SSTable Data Block.
#[derive(Clone, Debug)]
pub struct Block {
    raw: Bytes,
    data_end: usize,
    restarts: Vec<u32>,
}

impl Block {
    /// Decodes and validates a Data Block including its trailer offsets and CRC32.
    pub fn decode(raw: Bytes) -> Result<Self> {
        if raw.len() < 8 {
            return Err(KvError::Corruption("data block shorter than 8-byte trailer".into()));
        }
        let body_end = raw.len() - 4;
        let mut crc_cursor = body_end;
        let expected_crc = read_u32_le(&raw, &mut crc_cursor)?;
        let actual_crc = crc32(&raw[..body_end]);
        if expected_crc != actual_crc {
            return Err(KvError::Corruption(format!(
                "data block crc mismatch: expected {expected_crc:#x}, got {actual_crc:#x}"
            )));
        }

        let mut count_cursor = body_end - 4;
        let num_restarts = read_u32_le(&raw, &mut count_cursor)? as usize;
        if num_restarts == 0 {
            return Err(KvError::Corruption("data block has zero restart points".into()));
        }
        let restarts_bytes = num_restarts
            .checked_mul(4)
            .ok_or_else(|| KvError::Corruption("data block restart array overflow".into()))?;
        let data_end = (body_end - 4)
            .checked_sub(restarts_bytes)
            .ok_or_else(|| KvError::Corruption("data block restart array exceeds block".into()))?;

        let mut restarts = Vec::with_capacity(num_restarts);
        let mut cursor = data_end;
        let mut prev_off: Option<u32> = None;
        for _ in 0..num_restarts {
            let off = read_u32_le(&raw, &mut cursor)?;
            if off as usize >= data_end {
                return Err(KvError::Corruption("data block restart offset out of bounds".into()));
            }
            if let Some(prev) = prev_off
                && off <= prev
            {
                return Err(KvError::Corruption(
                    "data block restart offsets not strictly increasing".into(),
                ));
            }
            prev_off = Some(off);
            restarts.push(off);
        }

        Ok(Self {
            raw,
            data_end,
            restarts,
        })
    }

    fn decode_entry_at(
        &self,
        offset: usize,
        prev_user_key: &[u8],
    ) -> Result<(InternalKey, Bytes, usize)> {
        if offset >= self.data_end {
            return Err(KvError::Corruption("entry offset out of block bounds".into()));
        }
        let slice = &self.raw[..self.data_end];
        let mut cursor = offset;
        let shared_len = read_u16_le(slice, &mut cursor)? as usize;
        let unshared_len = read_u16_le(slice, &mut cursor)? as usize;
        let ts = read_u64_le(slice, &mut cursor)?;
        let kind = ValueKind::from_u8(read_u8(slice, &mut cursor)?)?;
        let val_len = read_u32_le(slice, &mut cursor)? as usize;
        let key_delta = read_bytes(slice, &mut cursor, unshared_len)?;
        let val_slice = read_bytes(slice, &mut cursor, val_len)?;

        if shared_len > prev_user_key.len() {
            return Err(KvError::Corruption(format!(
                "shared_len {shared_len} exceeds previous user_key length {}",
                prev_user_key.len()
            )));
        }

        let mut user_key = Vec::with_capacity(shared_len + unshared_len);
        user_key.extend_from_slice(&prev_user_key[..shared_len]);
        user_key.extend_from_slice(key_delta);

        // Slice zero-copy value directly out of `self.raw`.
        let val_start = cursor - val_len;
        let value = self.raw.slice(val_start..(val_start + val_slice.len()));

        Ok((InternalKey::new(Bytes::from(user_key), ts, kind), value, cursor))
    }

    pub fn iter_owned(block: Arc<Block>) -> Result<BlockIterator> {
        let mut iter = BlockIterator {
            block,
            next_offset: 0,
            current_key: InternalKey::put(Bytes::new(), 0),
            current_value: Bytes::new(),
            valid: false,
        };
        iter.seek_to_first()?;
        Ok(iter)
    }
}

/// Iterator over a decoded [`Block`] supporting binary search across restart points.
pub struct BlockIterator {
    block: Arc<Block>,
    next_offset: usize,
    current_key: InternalKey,
    current_value: Bytes,
    valid: bool,
}

impl BlockIterator {
    pub fn seek_to_first(&mut self) -> Result<()> {
        let first_off = self.block.restarts[0] as usize;
        let (key, val, next_off) = self.block.decode_entry_at(first_off, &[])?;
        self.current_key = key;
        self.current_value = val;
        self.next_offset = next_off;
        self.valid = true;
        Ok(())
    }

    pub fn value_bytes(&self) -> Bytes {
        self.current_value.clone()
    }
}

impl StorageIterator for BlockIterator {
    fn is_valid(&self) -> bool {
        self.valid
    }

    fn key(&self) -> &InternalKey {
        &self.current_key
    }

    fn value(&self) -> &[u8] {
        self.current_value.as_ref()
    }

    fn next(&mut self) -> Result<()> {
        if !self.valid {
            return Ok(());
        }
        if self.next_offset >= self.block.data_end {
            self.valid = false;
            return Ok(());
        }
        let (key, val, next_off) = self
            .block
            .decode_entry_at(self.next_offset, &self.current_key.user_key)?;
        self.current_key = key;
        self.current_value = val;
        self.next_offset = next_off;
        Ok(())
    }

    fn seek(&mut self, target: &InternalKey) -> Result<()> {
        // Binary search restart points to find the last restart whose key < target.
        let mut lo = 0usize;
        let mut hi = self.block.restarts.len();
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            let off = self.block.restarts[mid] as usize;
            let (mid_key, _, _) = self.block.decode_entry_at(off, &[])?;
            match mid_key.cmp(target) {
                Ordering::Less => lo = mid + 1,
                Ordering::Equal | Ordering::Greater => hi = mid,
            }
        }
        let start_restart = lo.saturating_sub(1);
        let start_off = self.block.restarts[start_restart] as usize;
        let (key, val, next_off) = self.block.decode_entry_at(start_off, &[])?;
        self.current_key = key;
        self.current_value = val;
        self.next_offset = next_off;
        self.valid = true;

        while self.valid && self.current_key < *target {
            self.next()?;
        }
        Ok(())
    }
}
