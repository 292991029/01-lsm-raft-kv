use std::cmp::Ordering;

use bytes::Bytes;

use crate::error::{KvError, Result};

/// Maximum allowed length for a user key (fits in `u16` inside SSTable Data Blocks).
pub const MAX_USER_KEY_LEN: usize = u16::MAX as usize;

/// Value tag encoded inside `InternalKey`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum ValueKind {
    Put = 1,
    Delete = 2,
}

impl ValueKind {
    pub fn from_u8(v: u8) -> Result<Self> {
        match v {
            1 => Ok(Self::Put),
            2 => Ok(Self::Delete),
            other => Err(KvError::Corruption(format!("invalid ValueKind byte: {other}"))),
        }
    }
}

/// Structured internal key ordered by:
/// 1. `user_key` ascending (lexicographic byte order)
/// 2. `ts` descending (newer versions first)
/// 3. `kind` descending (`Delete` before `Put` on equal `ts`)
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InternalKey {
    pub user_key: Bytes,
    pub ts: u64,
    pub kind: ValueKind,
}

impl InternalKey {
    pub fn new(user_key: Bytes, ts: u64, kind: ValueKind) -> Self {
        Self { user_key, ts, kind }
    }

    pub fn put(user_key: impl Into<Bytes>, ts: u64) -> Self {
        Self {
            user_key: user_key.into(),
            ts,
            kind: ValueKind::Put,
        }
    }

    pub fn delete(user_key: impl Into<Bytes>, ts: u64) -> Self {
        Self {
            user_key: user_key.into(),
            ts,
            kind: ValueKind::Delete,
        }
    }

    /// Key used when seeking the latest version of `user_key` visible at `read_ts`.
    /// Because `Delete(2)` sorts before `Put(1)` on equal `ts`, `seek_ge(for_lookup)`
    /// lands on the newest entry with `entry.ts <= read_ts`.
    pub fn for_lookup(user_key: impl Into<Bytes>, read_ts: u64) -> Self {
        Self {
            user_key: user_key.into(),
            ts: read_ts,
            kind: ValueKind::Delete,
        }
    }

    /// Key used to land on the very first (newest) internal entry for `user_key`.
    pub fn for_scan_start(user_key: impl Into<Bytes>) -> Self {
        Self {
            user_key: user_key.into(),
            ts: u64::MAX,
            kind: ValueKind::Delete,
        }
    }

    /// Approximate heap/encoding footprint in bytes.
    pub fn encoded_len(&self) -> usize {
        self.user_key.len() + 8 + 1
    }
}

impl Ord for InternalKey {
    fn cmp(&self, other: &Self) -> Ordering {
        self.user_key
            .cmp(&other.user_key)
            .then_with(|| other.ts.cmp(&self.ts))
            .then_with(|| (other.kind as u8).cmp(&(self.kind as u8)))
    }
}

impl PartialOrd for InternalKey {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// Validates that a user key does not exceed `MAX_USER_KEY_LEN`.
pub fn validate_user_key(user_key: &[u8]) -> Result<()> {
    if user_key.len() > MAX_USER_KEY_LEN {
        return Err(KvError::InvalidArgument(format!(
            "user key length {} exceeds maximum {}",
            user_key.len(),
            MAX_USER_KEY_LEN
        )));
    }
    Ok(())
}

/// Computes the byte length of the common prefix between two byte slices.
pub fn common_prefix_len(a: &[u8], b: &[u8]) -> usize {
    a.iter().zip(b.iter()).take_while(|(x, y)| x == y).count()
}

/// Deterministic MurmurHash3 (32-bit x86 variant).
pub fn murmur3_32(data: &[u8], seed: u32) -> u32 {
    const C1: u32 = 0xCC9E_2D51;
    const C2: u32 = 0x1B87_3593;

    let mut h1 = seed;
    let mut chunks = data.chunks_exact(4);
    for chunk in chunks.by_ref() {
        let mut k1 = u32::from_le_bytes([chunk[0], chunk[1], chunk[2], chunk[3]]);
        k1 = k1.wrapping_mul(C1).rotate_left(15).wrapping_mul(C2);
        h1 ^= k1;
        h1 = h1.rotate_left(13).wrapping_mul(5).wrapping_add(0xE654_6B64);
    }

    let rem = chunks.remainder();
    let mut k1 = 0u32;
    if rem.len() >= 3 {
        k1 ^= (rem[2] as u32) << 16;
    }
    if rem.len() >= 2 {
        k1 ^= (rem[1] as u32) << 8;
    }
    if !rem.is_empty() {
        k1 ^= rem[0] as u32;
        k1 = k1.wrapping_mul(C1).rotate_left(15).wrapping_mul(C2);
        h1 ^= k1;
    }

    h1 ^= data.len() as u32;
    h1 ^= h1 >> 16;
    h1 = h1.wrapping_mul(0x85EB_CA6B);
    h1 ^= h1 >> 13;
    h1 = h1.wrapping_mul(0xC2B2_AE35);
    h1 ^= h1 >> 16;
    h1
}

/// Returns a deterministic `(h1, h2)` hash pair for Kirsch-Mitzenmacher double hashing.
/// `h2` is guaranteed odd/non-zero for better probe distribution.
pub fn hash_pair(data: &[u8]) -> (u32, u32) {
    let h1 = murmur3_32(data, 0x9747_B28C);
    let h2 = murmur3_32(data, 0x1B87_3593) | 1;
    (h1, h2)
}

pub fn crc32(data: &[u8]) -> u32 {
    crc32fast::hash(data)
}

// Bounds-checked little-endian decoding helpers.

pub fn read_u8(slice: &[u8], cursor: &mut usize) -> Result<u8> {
    let b = slice
        .get(*cursor)
        .copied()
        .ok_or_else(|| KvError::Corruption("unexpected EOF reading u8".into()))?;
    *cursor += 1;
    Ok(b)
}

pub fn read_u16_le(slice: &[u8], cursor: &mut usize) -> Result<u16> {
    let end = cursor
        .checked_add(2)
        .ok_or_else(|| KvError::Corruption("cursor overflow reading u16".into()))?;
    let bytes = slice
        .get(*cursor..end)
        .ok_or_else(|| KvError::Corruption("unexpected EOF reading u16".into()))?;
    *cursor = end;
    Ok(u16::from_le_bytes([bytes[0], bytes[1]]))
}

pub fn read_u32_le(slice: &[u8], cursor: &mut usize) -> Result<u32> {
    let end = cursor
        .checked_add(4)
        .ok_or_else(|| KvError::Corruption("cursor overflow reading u32".into()))?;
    let bytes = slice
        .get(*cursor..end)
        .ok_or_else(|| KvError::Corruption("unexpected EOF reading u32".into()))?;
    *cursor = end;
    Ok(u32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]))
}

pub fn read_u64_le(slice: &[u8], cursor: &mut usize) -> Result<u64> {
    let end = cursor
        .checked_add(8)
        .ok_or_else(|| KvError::Corruption("cursor overflow reading u64".into()))?;
    let bytes = slice
        .get(*cursor..end)
        .ok_or_else(|| KvError::Corruption("unexpected EOF reading u64".into()))?;
    *cursor = end;
    Ok(u64::from_le_bytes([
        bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
    ]))
}

pub fn read_bytes<'a>(slice: &'a [u8], cursor: &mut usize, len: usize) -> Result<&'a [u8]> {
    let end = cursor
        .checked_add(len)
        .ok_or_else(|| KvError::Corruption("cursor overflow reading byte slice".into()))?;
    let bytes = slice
        .get(*cursor..end)
        .ok_or_else(|| KvError::Corruption("unexpected EOF reading byte slice".into()))?;
    *cursor = end;
    Ok(bytes)
}

pub fn read_internal_key(slice: &[u8], cursor: &mut usize) -> Result<InternalKey> {
    let key_len = read_u16_le(slice, cursor)? as usize;
    let user_key = Bytes::copy_from_slice(read_bytes(slice, cursor, key_len)?);
    let ts = read_u64_le(slice, cursor)?;
    let kind = ValueKind::from_u8(read_u8(slice, cursor)?)?;
    Ok(InternalKey { user_key, ts, kind })
}

pub fn write_internal_key(out: &mut Vec<u8>, key: &InternalKey) -> Result<()> {
    validate_user_key(&key.user_key)?;
    out.extend_from_slice(&(key.user_key.len() as u16).to_le_bytes());
    out.extend_from_slice(&key.user_key);
    out.extend_from_slice(&key.ts.to_le_bytes());
    out.push(key.kind as u8);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn internal_key_prefix_ordering() {
        let a_2 = InternalKey::put("a", 2);
        let a_1 = InternalKey::put("a", 1);
        let a_2_del = InternalKey::delete("a", 2);
        let ab_9 = InternalKey::put("ab", 9);
        let abc_0 = InternalKey::put("abc", 0);

        let mut keys = vec![abc_0.clone(), a_1.clone(), ab_9.clone(), a_2.clone(), a_2_del.clone()];
        keys.sort();
        assert_eq!(keys, vec![a_2_del, a_2, a_1, ab_9, abc_0]);
    }

    #[test]
    fn murmur3_is_deterministic_and_non_trivial() {
        let (h1, h2) = hash_pair(b"hello-lsm-raft");
        assert_eq!((h1, h2), hash_pair(b"hello-lsm-raft"));
        assert_ne!(h2 & 1, 0);
        assert_ne!(hash_pair(b"hello-lsm-raft"), hash_pair(b"hello-lsm-rafs"));
    }
}
