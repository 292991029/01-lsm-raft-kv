use std::sync::Arc;

use bytes::Bytes;

use crate::codec::{
    InternalKey, ValueKind, crc32, read_bytes, read_internal_key, read_u16_le, read_u32_le,
    read_u64_le, write_internal_key,
};
use crate::env::{FileSystem, ReadableFile, WritableFile};
use crate::error::{KvError, Result};
use crate::storage::block::{Block, BlockBuilder, BlockIterator};
use crate::storage::bloom::BloomFilter;
use crate::storage::cache::{BlockCache, BlockCacheKey};
use crate::storage::merge_iter::StorageIterator;

/// Fixed footer size in bytes (`docs/spec.md` §4.3.5).
pub const FOOTER_SIZE: usize = 52;
pub const SSTABLE_VERSION: u32 = 1;
/// ASCII `"LSMRAFT1"` encoded as little-endian `u64`.
pub const SSTABLE_MAGIC: u64 = 0x4C53_4D52_4146_5431;

/// Entry stored in the Index Block describing one Data Block.
#[derive(Clone, Debug)]
pub struct BlockIndexEntry {
    pub first_key: InternalKey,
    pub last_key: InternalKey,
    pub block_offset: u64,
    pub block_size: u32,
}

/// Self-describing SSTable metadata stored in the Meta Block.
#[derive(Clone, Debug)]
pub struct SsTableMeta {
    pub min_ts: u64,
    pub max_ts: u64,
    pub entry_count: u64,
    pub tombstone_count: u64,
    pub first_user_key: Bytes,
    pub last_user_key: Bytes,
}

impl SsTableMeta {
    fn encode(&self) -> Bytes {
        let mut buf = Vec::with_capacity(
            8 + 8 + 8 + 8 + 2 + self.first_user_key.len() + 2 + self.last_user_key.len() + 4,
        );
        buf.extend_from_slice(&self.min_ts.to_le_bytes());
        buf.extend_from_slice(&self.max_ts.to_le_bytes());
        buf.extend_from_slice(&self.entry_count.to_le_bytes());
        buf.extend_from_slice(&self.tombstone_count.to_le_bytes());
        buf.extend_from_slice(&(self.first_user_key.len() as u16).to_le_bytes());
        buf.extend_from_slice(&self.first_user_key);
        buf.extend_from_slice(&(self.last_user_key.len() as u16).to_le_bytes());
        buf.extend_from_slice(&self.last_user_key);
        let checksum = crc32(&buf);
        buf.extend_from_slice(&checksum.to_le_bytes());
        Bytes::from(buf)
    }

    fn decode(raw: &[u8]) -> Result<Self> {
        if raw.len() < 4 {
            return Err(KvError::Corruption("meta block truncated".into()));
        }
        let body_len = raw.len() - 4;
        let body = &raw[..body_len];
        let mut crc_cursor = body_len;
        let expected_crc = read_u32_le(raw, &mut crc_cursor)?;
        let actual_crc = crc32(body);
        if expected_crc != actual_crc {
            return Err(KvError::Corruption(format!(
                "meta block crc mismatch: expected {expected_crc:#x}, got {actual_crc:#x}"
            )));
        }

        let mut cursor = 0;
        let min_ts = read_u64_le(body, &mut cursor)?;
        let max_ts = read_u64_le(body, &mut cursor)?;
        let entry_count = read_u64_le(body, &mut cursor)?;
        let tombstone_count = read_u64_le(body, &mut cursor)?;
        let first_len = read_u16_le(body, &mut cursor)? as usize;
        let first_user_key = Bytes::copy_from_slice(read_bytes(body, &mut cursor, first_len)?);
        let last_len = read_u16_le(body, &mut cursor)? as usize;
        let last_user_key = Bytes::copy_from_slice(read_bytes(body, &mut cursor, last_len)?);
        if cursor != body.len() {
            return Err(KvError::Corruption(
                "meta block contains unexpected trailing bytes".into(),
            ));
        }

        Ok(Self {
            min_ts,
            max_ts,
            entry_count,
            tombstone_count,
            first_user_key,
            last_user_key,
        })
    }
}

fn encode_index_block(entries: &[BlockIndexEntry]) -> Result<Bytes> {
    let mut buf = Vec::new();
    for entry in entries {
        write_internal_key(&mut buf, &entry.first_key)?;
        write_internal_key(&mut buf, &entry.last_key)?;
        buf.extend_from_slice(&entry.block_offset.to_le_bytes());
        buf.extend_from_slice(&entry.block_size.to_le_bytes());
    }
    buf.extend_from_slice(&(entries.len() as u32).to_le_bytes());
    let checksum = crc32(&buf);
    buf.extend_from_slice(&checksum.to_le_bytes());
    Ok(Bytes::from(buf))
}

fn decode_index_block(raw: &[u8]) -> Result<Vec<BlockIndexEntry>> {
    if raw.len() < 8 {
        return Err(KvError::Corruption("index block truncated".into()));
    }
    let body_len = raw.len() - 4;
    let body = &raw[..body_len];
    let mut crc_cursor = body_len;
    let expected_crc = read_u32_le(raw, &mut crc_cursor)?;
    let actual_crc = crc32(body);
    if expected_crc != actual_crc {
        return Err(KvError::Corruption(format!(
            "index block crc mismatch: expected {expected_crc:#x}, got {actual_crc:#x}"
        )));
    }

    let mut count_cursor = body_len - 4;
    let entry_count = read_u32_le(body, &mut count_cursor)? as usize;
    let payload = &body[..body_len - 4];

    let mut cursor = 0;
    let mut entries = Vec::with_capacity(entry_count.min(1024));
    for _ in 0..entry_count {
        let first_key = read_internal_key(payload, &mut cursor)?;
        let last_key = read_internal_key(payload, &mut cursor)?;
        let block_offset = read_u64_le(payload, &mut cursor)?;
        let block_size = read_u32_le(payload, &mut cursor)?;
        entries.push(BlockIndexEntry {
            first_key,
            last_key,
            block_offset,
            block_size,
        });
    }
    if cursor != payload.len() {
        return Err(KvError::Corruption(
            "index block contains unexpected trailing bytes".into(),
        ));
    }
    Ok(entries)
}

#[derive(Clone, Copy, Debug)]
struct Footer {
    filter_offset: u64,
    filter_size: u32,
    index_offset: u64,
    index_size: u32,
    meta_offset: u64,
    meta_size: u32,
}

impl Footer {
    fn encode(&self) -> [u8; FOOTER_SIZE] {
        let mut buf = [0u8; FOOTER_SIZE];
        buf[0..8].copy_from_slice(&self.filter_offset.to_le_bytes());
        buf[8..12].copy_from_slice(&self.filter_size.to_le_bytes());
        buf[12..20].copy_from_slice(&self.index_offset.to_le_bytes());
        buf[20..24].copy_from_slice(&self.index_size.to_le_bytes());
        buf[24..32].copy_from_slice(&self.meta_offset.to_le_bytes());
        buf[32..36].copy_from_slice(&self.meta_size.to_le_bytes());
        buf[36..40].copy_from_slice(&SSTABLE_VERSION.to_le_bytes());
        buf[40..48].copy_from_slice(&SSTABLE_MAGIC.to_le_bytes());
        let checksum = crc32(&buf[..48]);
        buf[48..52].copy_from_slice(&checksum.to_le_bytes());
        buf
    }

    fn decode(raw: &[u8]) -> Result<Self> {
        if raw.len() != FOOTER_SIZE {
            return Err(KvError::Corruption("sstable footer has invalid size".into()));
        }
        let mut crc_cursor = 48;
        let expected_crc = read_u32_le(raw, &mut crc_cursor)?;
        let actual_crc = crc32(&raw[..48]);
        if expected_crc != actual_crc {
            return Err(KvError::Corruption(format!(
                "sstable footer crc mismatch: expected {expected_crc:#x}, got {actual_crc:#x}"
            )));
        }
        let mut cursor = 0;
        let filter_offset = read_u64_le(raw, &mut cursor)?;
        let filter_size = read_u32_le(raw, &mut cursor)?;
        let index_offset = read_u64_le(raw, &mut cursor)?;
        let index_size = read_u32_le(raw, &mut cursor)?;
        let meta_offset = read_u64_le(raw, &mut cursor)?;
        let meta_size = read_u32_le(raw, &mut cursor)?;
        let version = read_u32_le(raw, &mut cursor)?;
        let magic = read_u64_le(raw, &mut cursor)?;

        if magic != SSTABLE_MAGIC {
            return Err(KvError::Corruption(format!(
                "sstable bad magic: expected {SSTABLE_MAGIC:#x}, got {magic:#x}"
            )));
        }
        if version != SSTABLE_VERSION {
            return Err(KvError::Corruption(format!(
                "unsupported sstable version: {version}"
            )));
        }
        Ok(Self {
            filter_offset,
            filter_size,
            index_offset,
            index_size,
            meta_offset,
            meta_size,
        })
    }
}

/// Builder writing an immutable SSTable directly to a [`WritableFile`].
pub struct SsTableBuilder {
    target_block_size: usize,
    block_builder: BlockBuilder,
    data_buf: Vec<u8>,
    index_entries: Vec<BlockIndexEntry>,
    unique_user_keys: Vec<Bytes>,
    last_key: Option<InternalKey>,
    first_user_key: Option<Bytes>,
    last_user_key: Option<Bytes>,
    min_ts: u64,
    max_ts: u64,
    entry_count: u64,
    tombstone_count: u64,
}

impl SsTableBuilder {
    pub fn new(target_block_size: usize) -> Self {
        Self {
            target_block_size,
            block_builder: BlockBuilder::new(target_block_size),
            data_buf: Vec::new(),
            index_entries: Vec::new(),
            unique_user_keys: Vec::new(),
            last_key: None,
            first_user_key: None,
            last_user_key: None,
            min_ts: u64::MAX,
            max_ts: 0,
            entry_count: 0,
            tombstone_count: 0,
        }
    }

    pub fn is_empty(&self) -> bool {
        self.entry_count == 0
    }

    pub fn estimated_size(&self) -> usize {
        self.data_buf.len() + FOOTER_SIZE
    }

    /// Returns `true` ONLY when it is safe to cut a new SSTable before `next_user_key`.
    ///
    /// Hard invariant (`docs/spec.md` §5.4): never split inside a single `user_key`'s
    /// multi-version chain across two adjacent SSTables.
    pub fn should_split(&self, next_user_key: &[u8], target_sst_size: usize) -> bool {
        if self.entry_count == 0 || self.estimated_size() < target_sst_size {
            return false;
        }
        self.last_user_key
            .as_ref()
            .is_some_and(|prev| prev.as_ref() != next_user_key)
    }

    pub fn add(&mut self, key: &InternalKey, value: &[u8]) -> Result<()> {
        if let Some(prev) = &self.last_key
            && key <= prev
        {
            return Err(KvError::InvalidArgument(
                "SSTable keys must be strictly increasing under InternalKey order".into(),
            ));
        }

        if !self.block_builder.add(key, value)? {
            self.finish_current_block()?;
            let inserted = self.block_builder.add(key, value)?;
            assert!(inserted, "empty block must accept single entry");
        }

        if self
            .last_user_key
            .as_ref()
            .is_none_or(|prev| prev.as_ref() != key.user_key.as_ref())
        {
            self.unique_user_keys.push(key.user_key.clone());
            if self.first_user_key.is_none() {
                self.first_user_key = Some(key.user_key.clone());
            }
            self.last_user_key = Some(key.user_key.clone());
        }

        self.min_ts = self.min_ts.min(key.ts);
        self.max_ts = self.max_ts.max(key.ts);
        self.entry_count += 1;
        if key.kind == ValueKind::Delete {
            self.tombstone_count += 1;
        }
        self.last_key = Some(key.clone());
        Ok(())
    }

    fn finish_current_block(&mut self) -> Result<()> {
        if self.block_builder.is_empty() {
            return Ok(());
        }
        let finished =
            std::mem::replace(&mut self.block_builder, BlockBuilder::new(self.target_block_size));
        let (encoded, first_key, last_key) = finished.finish()?;
        let block_offset = self.data_buf.len() as u64;
        let block_size = encoded.len() as u32;
        self.data_buf.extend_from_slice(&encoded);
        self.index_entries.push(BlockIndexEntry {
            first_key,
            last_key,
            block_offset,
            block_size,
        });
        Ok(())
    }

    /// Writes all blocks, Bloom filter, index, meta, and 52-byte footer, then calls `sync_data()`.
    /// Refuses to write an empty SSTable.
    pub fn finish_to_file<W: WritableFile>(mut self, writer: &mut W) -> Result<(SsTableMeta, u64)> {
        if self.entry_count == 0 {
            return Err(KvError::InvalidArgument(
                "refusing to write empty SSTable".into(),
            ));
        }

        self.finish_current_block()?;

        let first_user_key = self.first_user_key.clone().unwrap();
        let last_user_key = self.last_user_key.clone().unwrap();
        let meta = SsTableMeta {
            min_ts: self.min_ts,
            max_ts: self.max_ts,
            entry_count: self.entry_count,
            tombstone_count: self.tombstone_count,
            first_user_key,
            last_user_key,
        };

        let key_refs: Vec<&[u8]> = self.unique_user_keys.iter().map(|b| b.as_ref()).collect();
        let filter_bytes = BloomFilter::build(&key_refs).encode();
        let index_bytes = encode_index_block(&self.index_entries)?;
        let meta_bytes = meta.encode();

        let filter_offset = self.data_buf.len() as u64;
        let filter_size = filter_bytes.len() as u32;
        let index_offset = filter_offset + filter_bytes.len() as u64;
        let index_size = index_bytes.len() as u32;
        let meta_offset = index_offset + index_bytes.len() as u64;
        let meta_size = meta_bytes.len() as u32;

        let footer = Footer {
            filter_offset,
            filter_size,
            index_offset,
            index_size,
            meta_offset,
            meta_size,
        };
        let footer_bytes = footer.encode();

        writer.write_all(&self.data_buf)?;
        writer.write_all(&filter_bytes)?;
        writer.write_all(&index_bytes)?;
        writer.write_all(&meta_bytes)?;
        writer.write_all(&footer_bytes)?;
        writer.sync_data()?;

        let total_size = meta_offset + meta_bytes.len() as u64 + FOOTER_SIZE as u64;
        Ok((meta, total_size))
    }
}

/// Immutable on-disk SSTable reader handle.
pub struct SsTable<F: FileSystem> {
    id: u64,
    file: F::Readable,
    file_size: u64,
    index: Vec<BlockIndexEntry>,
    filter: BloomFilter,
    meta: SsTableMeta,
    block_cache: Option<Arc<BlockCache>>,
}

impl<F: FileSystem> SsTable<F> {
    pub fn open(id: u64, file: F::Readable) -> Result<Self> {
        Self::open_with_cache(id, file, None)
    }

    pub fn open_with_cache(
        id: u64,
        file: F::Readable,
        block_cache: Option<Arc<BlockCache>>,
    ) -> Result<Self> {
        let file_size = file.len()?;
        if file_size < FOOTER_SIZE as u64 {
            return Err(KvError::Corruption(format!(
                "sstable {id} too small: {file_size} bytes"
            )));
        }
        let footer_raw = file.read_at(file_size - FOOTER_SIZE as u64, FOOTER_SIZE)?;
        let footer = Footer::decode(&footer_raw)?;

        let data_limit = file_size - FOOTER_SIZE as u64;
        Self::validate_range(footer.filter_offset, footer.filter_size, data_limit, "filter")?;
        Self::validate_range(footer.index_offset, footer.index_size, data_limit, "index")?;
        Self::validate_range(footer.meta_offset, footer.meta_size, data_limit, "meta")?;

        let filter_raw = file.read_at(footer.filter_offset, footer.filter_size as usize)?;
        let filter = BloomFilter::decode(&filter_raw)?;

        let index_raw = file.read_at(footer.index_offset, footer.index_size as usize)?;
        let index = decode_index_block(&index_raw)?;
        if index.is_empty() {
            return Err(KvError::Corruption(format!("sstable {id} has empty index block")));
        }

        let meta_raw = file.read_at(footer.meta_offset, footer.meta_size as usize)?;
        let meta = SsTableMeta::decode(&meta_raw)?;

        Ok(Self {
            id,
            file,
            file_size,
            index,
            filter,
            meta,
            block_cache,
        })
    }

    fn validate_range(offset: u64, size: u32, limit: u64, name: &str) -> Result<()> {
        let end = offset
            .checked_add(size as u64)
            .ok_or_else(|| KvError::Corruption(format!("sstable {name} offset overflow")))?;
        if end > limit {
            return Err(KvError::Corruption(format!(
                "sstable {name} range [{offset}, {end}) exceeds data limit {limit}"
            )));
        }
        Ok(())
    }

    pub fn id(&self) -> u64 {
        self.id
    }

    pub fn file_size(&self) -> u64 {
        self.file_size
    }

    pub fn meta(&self) -> &SsTableMeta {
        &self.meta
    }

    pub fn first_user_key(&self) -> &[u8] {
        &self.meta.first_user_key
    }

    pub fn last_user_key(&self) -> &[u8] {
        &self.meta.last_user_key
    }

    pub fn num_blocks(&self) -> usize {
        self.index.len()
    }

    pub fn may_contain_user_key(&self, user_key: &[u8]) -> bool {
        if user_key < self.meta.first_user_key.as_ref()
            || user_key > self.meta.last_user_key.as_ref()
        {
            return false;
        }
        self.filter.may_contain(user_key)
    }

    pub fn read_block(&self, block_idx: usize) -> Result<Arc<Block>> {
        let entry = self
            .index
            .get(block_idx)
            .ok_or_else(|| KvError::Corruption(format!("block index {block_idx} out of range")))?;
        let cache_key = BlockCacheKey {
            sst_id: self.id,
            block_offset: entry.block_offset,
        };
        if let Some(cache) = &self.block_cache
            && let Some(hit) = cache.get(cache_key)
        {
            return Ok(hit);
        }
        let raw = self.file.read_at(entry.block_offset, entry.block_size as usize)?;
        let block = Arc::new(Block::decode(raw)?);
        if let Some(cache) = &self.block_cache {
            cache.insert(cache_key, Arc::clone(&block), entry.block_size as usize);
        }
        Ok(block)
    }

    /// Returns the newest entry for `user_key` with `ts <= read_ts` (may be a tombstone).
    pub fn get_at(&self, user_key: &[u8], read_ts: u64) -> Result<Option<(ValueKind, Bytes)>> {
        if !self.may_contain_user_key(user_key) {
            return Ok(None);
        }
        let target = InternalKey::for_lookup(Bytes::copy_from_slice(user_key), read_ts);
        let block_idx = self.index.partition_point(|e| e.last_key < target);
        if block_idx >= self.index.len() {
            return Ok(None);
        }
        let block = self.read_block(block_idx)?;
        let mut iter = Block::iter_owned(block)?;
        iter.seek(&target)?;
        if iter.is_valid() && iter.key().user_key.as_ref() == user_key {
            return Ok(Some((iter.key().kind, iter.value_bytes())));
        }
        Ok(None)
    }

    /// Raw lookup returning the newest `InternalKey` (including tombstones) for `user_key`.
    pub fn get_latest_internal_key(&self, user_key: &[u8]) -> Result<Option<InternalKey>> {
        if !self.may_contain_user_key(user_key) {
            return Ok(None);
        }
        let target = InternalKey::for_scan_start(Bytes::copy_from_slice(user_key));
        let block_idx = self.index.partition_point(|e| e.last_key < target);
        if block_idx >= self.index.len() {
            return Ok(None);
        }
        let block = self.read_block(block_idx)?;
        let mut iter = Block::iter_owned(block)?;
        iter.seek(&target)?;
        if iter.is_valid() && iter.key().user_key.as_ref() == user_key {
            return Ok(Some(iter.key().clone()));
        }
        Ok(None)
    }

    pub fn iter_owned(table: Arc<Self>) -> Result<SsTableIterator<F>> {
        let block = table.read_block(0)?;
        let block_iter = Block::iter_owned(block)?;
        Ok(SsTableIterator {
            table,
            block_idx: 0,
            block_iter,
        })
    }
}

/// Forward iterator across all Data Blocks in an [`SsTable`].
pub struct SsTableIterator<F: FileSystem> {
    table: Arc<SsTable<F>>,
    block_idx: usize,
    block_iter: BlockIterator,
}

impl<F: FileSystem> StorageIterator for SsTableIterator<F> {
    fn is_valid(&self) -> bool {
        self.block_iter.is_valid()
    }

    fn key(&self) -> &InternalKey {
        self.block_iter.key()
    }

    fn value(&self) -> &[u8] {
        self.block_iter.value()
    }

    fn next(&mut self) -> Result<()> {
        if !self.block_iter.is_valid() {
            return Ok(());
        }
        self.block_iter.next()?;
        if !self.block_iter.is_valid() && self.block_idx + 1 < self.table.num_blocks() {
            self.block_idx += 1;
            let block = self.table.read_block(self.block_idx)?;
            self.block_iter = Block::iter_owned(block)?;
        }
        Ok(())
    }

    fn seek(&mut self, target: &InternalKey) -> Result<()> {
        let idx = self.table.index.partition_point(|e| e.last_key < *target);
        if idx >= self.table.num_blocks() {
            self.block_idx = self.table.num_blocks();
            // Advance current block_iter to invalid state by seeking past its end.
            self.block_iter.seek(target)?;
            return Ok(());
        }
        if idx != self.block_idx || !self.block_iter.is_valid() {
            self.block_idx = idx;
            let block = self.table.read_block(idx)?;
            self.block_iter = Block::iter_owned(block)?;
        }
        self.block_iter.seek(target)?;
        if !self.block_iter.is_valid() && self.block_idx + 1 < self.table.num_blocks() {
            self.block_idx += 1;
            let block = self.table.read_block(self.block_idx)?;
            self.block_iter = Block::iter_owned(block)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn footer_size_is_exact_52_bytes() {
        let footer = Footer {
            filter_offset: 100,
            filter_size: 20,
            index_offset: 120,
            index_size: 30,
            meta_offset: 150,
            meta_size: 40,
        };
        let encoded = footer.encode();
        assert_eq!(encoded.len(), 52);
        let decoded = Footer::decode(&encoded).unwrap();
        assert_eq!(decoded.meta_offset, 150);
        assert_eq!(decoded.filter_size, 20);
    }
}
