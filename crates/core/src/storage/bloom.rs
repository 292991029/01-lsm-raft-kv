use bytes::Bytes;

use crate::codec::{crc32, hash_pair, read_bytes, read_u8, read_u32_le};
use crate::error::{KvError, Result};

/// Default Bloom filter configuration from `docs/spec.md` §4.3.2 (~0.82% FPR).
pub const BITS_PER_KEY: usize = 10;
pub const HASH_FUNCS_K: u8 = 7;

/// Deterministic Bloom filter hashed exclusively over deduplicated `user_key`s.
#[derive(Clone, Debug)]
pub struct BloomFilter {
    bit_len: u32,
    bitmap: Vec<u8>,
    k: u8,
}

impl BloomFilter {
    /// Builds a Bloom filter from deduplicated `user_key` slices.
    pub fn build(unique_user_keys: &[&[u8]]) -> Self {
        if unique_user_keys.is_empty() {
            return Self {
                bit_len: 0,
                bitmap: Vec::new(),
                k: HASH_FUNCS_K,
            };
        }

        let bit_len_usize = (unique_user_keys.len().saturating_mul(BITS_PER_KEY)).max(64);
        assert!(
            bit_len_usize <= u32::MAX as usize,
            "bloom filter bit length exceeds u32::MAX"
        );
        let bit_len = bit_len_usize as u32;
        let byte_len = bit_len_usize.div_ceil(8);
        let mut bitmap = vec![0u8; byte_len];

        for key in unique_user_keys {
            let (h1, h2) = hash_pair(key);
            for i in 0..(HASH_FUNCS_K as u32) {
                let bit_pos = h1.wrapping_add(i.wrapping_mul(h2)) % bit_len;
                bitmap[(bit_pos / 8) as usize] |= 1 << (bit_pos % 8);
            }
        }

        Self {
            bit_len,
            bitmap,
            k: HASH_FUNCS_K,
        }
    }

    /// Checks whether `user_key` may exist in the SSTable.
    /// Returns `false` if `bit_len == 0` (guards against division by zero).
    pub fn may_contain(&self, user_key: &[u8]) -> bool {
        if self.bit_len == 0 {
            return false;
        }
        let (h1, h2) = hash_pair(user_key);
        for i in 0..(self.k as u32) {
            let bit_pos = h1.wrapping_add(i.wrapping_mul(h2)) % self.bit_len;
            if (self.bitmap[(bit_pos / 8) as usize] & (1 << (bit_pos % 8))) == 0 {
                return false;
            }
        }
        true
    }

    /// Encodes as: `bit_len: u32 | bitmap | k: u8 | filter_crc32: u32`.
    pub fn encode(&self) -> Bytes {
        let mut buf = Vec::with_capacity(4 + self.bitmap.len() + 1 + 4);
        buf.extend_from_slice(&self.bit_len.to_le_bytes());
        buf.extend_from_slice(&self.bitmap);
        buf.push(self.k);
        let checksum = crc32(&buf);
        buf.extend_from_slice(&checksum.to_le_bytes());
        Bytes::from(buf)
    }

    /// Decodes and CRC-validates a serialized Filter Block.
    pub fn decode(raw: &[u8]) -> Result<Self> {
        if raw.len() < 4 + 1 + 4 {
            return Err(KvError::Corruption("filter block truncated".into()));
        }
        let body_len = raw.len() - 4;
        let body = &raw[..body_len];
        let mut crc_cursor = body_len;
        let expected_crc = read_u32_le(raw, &mut crc_cursor)?;
        let actual_crc = crc32(body);
        if expected_crc != actual_crc {
            return Err(KvError::Corruption(format!(
                "filter block crc mismatch: expected {expected_crc:#x}, got {actual_crc:#x}"
            )));
        }

        let mut cursor = 0;
        let bit_len = read_u32_le(body, &mut cursor)?;
        let expected_bytes = (bit_len as usize).div_ceil(8);
        let bitmap = read_bytes(body, &mut cursor, expected_bytes)?.to_vec();
        let k = read_u8(body, &mut cursor)?;
        if cursor != body.len() {
            return Err(KvError::Corruption(
                "filter block contains unexpected trailing bytes".into(),
            ));
        }

        Ok(Self { bit_len, bitmap, k })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_bloom_does_not_divide_by_zero() {
        let bf = BloomFilter::build(&[]);
        assert!(!bf.may_contain(b"anything"));
        let decoded = BloomFilter::decode(&bf.encode()).unwrap();
        assert!(!decoded.may_contain(b"anything"));
    }

    #[test]
    fn bloom_detects_corruption() {
        let keys: Vec<&[u8]> = vec![b"alpha", b"beta", b"gamma"];
        let bf = BloomFilter::build(&keys);
        let mut raw = bf.encode().to_vec();
        raw[5] ^= 0x01;
        assert!(matches!(BloomFilter::decode(&raw), Err(KvError::Corruption(_))));
    }
}
