use bytes::Bytes;

use crate::codec::{
    ValueKind, crc32, read_bytes, read_u8, read_u32_le, read_u64_le, validate_user_key,
};
use crate::env::{FileSystem, WritableFile};
use crate::error::{KvError, Result};

/// Fixed WAL/MANIFEST frame header: `crc32(4) + len(4) + record_type(1)`.
pub const WAL_HEADER_LEN: usize = 9;
/// Maximum allowed single-frame payload size (64 MiB).
pub const MAX_WAL_PAYLOAD_LEN: usize = 64 * 1024 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum WalRecordType {
    LsmWriteBatch = 0x01,
    RaftEntries = 0x02,
    RaftHardState = 0x03,
    RaftTruncate = 0x04,
}

impl WalRecordType {
    pub fn from_u8(v: u8) -> Result<Self> {
        match v {
            0x01 => Ok(Self::LsmWriteBatch),
            0x02 => Ok(Self::RaftEntries),
            0x03 => Ok(Self::RaftHardState),
            0x04 => Ok(Self::RaftTruncate),
            other => Err(KvError::Corruption(format!(
                "invalid WAL record_type byte: {other:#x}"
            ))),
        }
    }
}

/// Controls how WAL / MANIFEST recovery handles CRC errors and trailing partial frames.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum RecoveryMode {
    /// Truncate incomplete or torn trailing records while still rejecting mid-log corruption.
    #[default]
    TolerateTailTear,
    /// Fail with `KvError::Corruption` on any CRC mismatch or truncation (including tail frame).
    Strict,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RaftBatchMeta {
    pub applied_index: u64,
    pub applied_term: u64,
    pub gc_floor: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClientDedupRecord {
    pub client_id: u64,
    pub seq_id: u64,
    pub outcome_code: u8,
    pub outcome_payload: Bytes,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WriteOp {
    pub kind: ValueKind,
    pub key: Bytes,
    pub value: Bytes,
}

/// Atomic LSM write batch persisted inside a single CRC32-framed WAL record.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LsmWriteBatch {
    pub commit_ts: u64,
    pub raft_meta: Option<RaftBatchMeta>,
    pub client_dedup: Vec<ClientDedupRecord>,
    pub ops: Vec<WriteOp>,
}

impl LsmWriteBatch {
    pub fn encode_payload(&self) -> Result<Vec<u8>> {
        let mut buf = Vec::new();
        buf.extend_from_slice(&self.commit_ts.to_le_bytes());
        match self.raft_meta {
            None => buf.push(0),
            Some(meta) => {
                buf.push(1);
                buf.extend_from_slice(&meta.applied_index.to_le_bytes());
                buf.extend_from_slice(&meta.applied_term.to_le_bytes());
                buf.extend_from_slice(&meta.gc_floor.to_le_bytes());
            }
        }
        let dedup_count = u32::try_from(self.client_dedup.len())
            .map_err(|_| KvError::InvalidArgument("client_dedup count overflows u32".into()))?;
        buf.extend_from_slice(&dedup_count.to_le_bytes());
        for d in &self.client_dedup {
            buf.extend_from_slice(&d.client_id.to_le_bytes());
            buf.extend_from_slice(&d.seq_id.to_le_bytes());
            buf.push(d.outcome_code);
            let p_len = u32::try_from(d.outcome_payload.len())
                .map_err(|_| KvError::InvalidArgument("dedup payload overflows u32".into()))?;
            buf.extend_from_slice(&p_len.to_le_bytes());
            buf.extend_from_slice(&d.outcome_payload);
        }

        let op_count = u32::try_from(self.ops.len())
            .map_err(|_| KvError::InvalidArgument("write batch op_count overflows u32".into()))?;
        buf.extend_from_slice(&op_count.to_le_bytes());
        for op in &self.ops {
            validate_user_key(&op.key)?;
            buf.push(op.kind as u8);
            buf.extend_from_slice(&(op.key.len() as u32).to_le_bytes());
            buf.extend_from_slice(&op.key);
            if op.kind == ValueKind::Delete {
                buf.extend_from_slice(&0u32.to_le_bytes());
            } else {
                let v_len = u32::try_from(op.value.len())
                    .map_err(|_| KvError::InvalidArgument("value length overflows u32".into()))?;
                buf.extend_from_slice(&v_len.to_le_bytes());
                buf.extend_from_slice(&op.value);
            }
        }

        if buf.len() > MAX_WAL_PAYLOAD_LEN {
            return Err(KvError::InvalidArgument(format!(
                "LsmWriteBatch payload {} exceeds max {}",
                buf.len(),
                MAX_WAL_PAYLOAD_LEN
            )));
        }
        Ok(buf)
    }

    pub fn decode_payload(raw: &[u8]) -> Result<Self> {
        let mut cursor = 0;
        let commit_ts = read_u64_le(raw, &mut cursor)?;
        let has_raft_meta = read_u8(raw, &mut cursor)?;
        let raft_meta = match has_raft_meta {
            0 => None,
            1 => {
                let applied_index = read_u64_le(raw, &mut cursor)?;
                let applied_term = read_u64_le(raw, &mut cursor)?;
                let gc_floor = read_u64_le(raw, &mut cursor)?;
                Some(RaftBatchMeta {
                    applied_index,
                    applied_term,
                    gc_floor,
                })
            }
            other => {
                return Err(KvError::Corruption(format!(
                    "invalid has_raft_meta flag: {other}"
                )));
            }
        };

        let dedup_count = read_u32_le(raw, &mut cursor)? as usize;
        let mut client_dedup = Vec::with_capacity(dedup_count.min(64));
        for _ in 0..dedup_count {
            let client_id = read_u64_le(raw, &mut cursor)?;
            let seq_id = read_u64_le(raw, &mut cursor)?;
            let outcome_code = read_u8(raw, &mut cursor)?;
            let p_len = read_u32_le(raw, &mut cursor)? as usize;
            let outcome_payload = Bytes::copy_from_slice(read_bytes(raw, &mut cursor, p_len)?);
            client_dedup.push(ClientDedupRecord {
                client_id,
                seq_id,
                outcome_code,
                outcome_payload,
            });
        }

        let op_count = read_u32_le(raw, &mut cursor)? as usize;
        let mut ops = Vec::with_capacity(op_count.min(64));
        for _ in 0..op_count {
            let kind = ValueKind::from_u8(read_u8(raw, &mut cursor)?)?;
            let key_len = read_u32_le(raw, &mut cursor)? as usize;
            let key = Bytes::copy_from_slice(read_bytes(raw, &mut cursor, key_len)?);
            validate_user_key(&key).map_err(|e| KvError::Corruption(e.to_string()))?;
            let val_len = read_u32_le(raw, &mut cursor)? as usize;
            let value = Bytes::copy_from_slice(read_bytes(raw, &mut cursor, val_len)?);
            ops.push(WriteOp { kind, key, value });
        }

        if cursor != raw.len() {
            return Err(KvError::Corruption(
                "LsmWriteBatch payload has unexpected trailing bytes".into(),
            ));
        }
        Ok(Self {
            commit_ts,
            raft_meta,
            client_dedup,
            ops,
        })
    }
}

/// Encodes a single CRC32-framed record shared by WAL and MANIFEST files:
/// `crc32: u32 (LE) | len: u32 (LE) | record_type: u8 | payload: [u8; len]`.
pub fn encode_frame(record_type: u8, payload: &[u8]) -> Result<Vec<u8>> {
    if payload.len() > MAX_WAL_PAYLOAD_LEN {
        return Err(KvError::InvalidArgument(format!(
            "frame payload {} exceeds max {}",
            payload.len(),
            MAX_WAL_PAYLOAD_LEN
        )));
    }
    let len = payload.len() as u32;
    let mut frame = Vec::with_capacity(WAL_HEADER_LEN + payload.len());
    frame.extend_from_slice(&0u32.to_le_bytes()); // placeholder for CRC32
    frame.extend_from_slice(&len.to_le_bytes());
    frame.push(record_type);
    frame.extend_from_slice(payload);
    let checksum = crc32(&frame[4..]);
    frame[0..4].copy_from_slice(&checksum.to_le_bytes());
    Ok(frame)
}

/// Output of decoding a sequence of WAL or MANIFEST frames.
#[derive(Clone, Debug)]
pub struct DecodedFrames {
    pub frames: Vec<(u8, Bytes)>,
    pub truncated_bytes: usize,
}

fn check_frame_at(raw: &[u8], offset: usize) -> Option<(u8, usize, usize)> {
    if offset + WAL_HEADER_LEN > raw.len() {
        return None;
    }
    let mut c = offset;
    let expected_crc = read_u32_le(raw, &mut c).ok()?;
    let len = read_u32_le(raw, &mut c).ok()? as usize;
    if len > MAX_WAL_PAYLOAD_LEN {
        return None;
    }
    let end = offset.checked_add(WAL_HEADER_LEN)?.checked_add(len)?;
    if end > raw.len() {
        return None;
    }
    let actual_crc = crc32(&raw[(offset + 4)..end]);
    if expected_crc != actual_crc {
        return None;
    }
    let record_type = raw[offset + 8];
    Some((record_type, offset + WAL_HEADER_LEN, end))
}

/// Decodes sequential CRC32-framed records according to [`RecoveryMode`].
pub fn decode_frames(raw: &[u8], mode: RecoveryMode) -> Result<DecodedFrames> {
    let mut frames = Vec::new();
    let mut offset = 0usize;

    while offset < raw.len() {
        let remaining = raw.len() - offset;
        if remaining < WAL_HEADER_LEN {
            return match mode {
                RecoveryMode::Strict => Err(KvError::Corruption(format!(
                    "truncated frame header at offset {offset} ({remaining} bytes left)"
                ))),
                RecoveryMode::TolerateTailTear => Ok(DecodedFrames {
                    frames,
                    truncated_bytes: remaining,
                }),
            };
        }

        let mut c = offset;
        let expected_crc = read_u32_le(raw, &mut c)?;
        let len = read_u32_le(raw, &mut c)? as usize;
        let record_type = read_u8(raw, &mut c)?;

        if len > MAX_WAL_PAYLOAD_LEN {
            return match mode {
                RecoveryMode::Strict => Err(KvError::Corruption(format!(
                    "frame length {len} exceeds limit at offset {offset}"
                ))),
                RecoveryMode::TolerateTailTear => Ok(DecodedFrames {
                    frames,
                    truncated_bytes: remaining,
                }),
            };
        }

        let end_opt = offset.checked_add(WAL_HEADER_LEN).and_then(|v| v.checked_add(len));
        let Some(end) = end_opt.filter(|&e| e <= raw.len()) else {
            return match mode {
                RecoveryMode::Strict => Err(KvError::Corruption(format!(
                    "truncated frame payload at offset {offset} (declared len={len}, remaining={})",
                    remaining.saturating_sub(WAL_HEADER_LEN)
                ))),
                RecoveryMode::TolerateTailTear => Ok(DecodedFrames {
                    frames,
                    truncated_bytes: remaining,
                }),
            };
        };

        let actual_crc = crc32(&raw[(offset + 4)..end]);
        if expected_crc != actual_crc {
            return match mode {
                RecoveryMode::Strict => Err(KvError::Corruption(format!(
                    "frame crc mismatch at offset {offset}: expected {expected_crc:#x}, got {actual_crc:#x}"
                ))),
                RecoveryMode::TolerateTailTear => {
                    // If a valid frame follows immediately at `end`, this is mid-log corruption,
                    // NOT a trailing torn write.
                    if end < raw.len() && check_frame_at(raw, end).is_some() {
                        return Err(KvError::Corruption(format!(
                            "mid-log frame crc mismatch at offset {offset}: expected {expected_crc:#x}, got {actual_crc:#x}"
                        )));
                    }
                    Ok(DecodedFrames {
                        frames,
                        truncated_bytes: remaining,
                    })
                }
            };
        }

        frames.push((record_type, Bytes::copy_from_slice(&raw[(offset + WAL_HEADER_LEN)..end])));
        offset = end;
    }

    Ok(DecodedFrames {
        frames,
        truncated_bytes: 0,
    })
}

/// Poison-aware WAL writer enforcing the handle-invalidation rule after `Err(KvError::Io)`.
pub struct WalWriter<F: FileSystem> {
    wal_id: u64,
    file: F::Writable,
    written_bytes: u64,
    poisoned: bool,
}

impl<F: FileSystem> WalWriter<F> {
    pub fn create(fs: &F, wal_id: u64) -> Result<Self> {
        let name = wal_filename(wal_id);
        let file = fs.create_new(&name)?;
        fs.sync_dir()?;
        Ok(Self {
            wal_id,
            file,
            written_bytes: 0,
            poisoned: false,
        })
    }

    pub fn wal_id(&self) -> u64 {
        self.wal_id
    }

    pub fn is_poisoned(&self) -> bool {
        self.poisoned
    }

    /// Appends a single `LsmWriteBatch` frame and optionally calls `sync_data()`.
    /// On any I/O error, rolls back the uncommitted tail (best-effort truncate) and marks
    /// this handle poisoned so callers must rotate to a new WAL.
    pub fn append_batch(&mut self, batch: &LsmWriteBatch, sync: bool) -> Result<()> {
        if self.poisoned {
            return Err(KvError::Io(format!(
                "WAL {} handle is poisoned after prior I/O error",
                self.wal_id
            )));
        }
        let payload = batch.encode_payload()?;
        let frame = encode_frame(WalRecordType::LsmWriteBatch as u8, &payload)?;
        let prev_len = self.written_bytes;
        if let Err(err) = self.file.write_all(&frame) {
            let _ = self.file.truncate(prev_len);
            self.poisoned = true;
            return Err(err);
        }
        if sync && let Err(err) = self.file.sync_data() {
            let _ = self.file.truncate(prev_len);
            let _ = self.file.sync_data();
            self.poisoned = true;
            return Err(err);
        }
        self.written_bytes = self.written_bytes.saturating_add(frame.len() as u64);
        Ok(())
    }

    pub fn sync_data(&mut self) -> Result<()> {
        if self.poisoned {
            return Err(KvError::Io(format!(
                "WAL {} handle is poisoned after prior I/O error",
                self.wal_id
            )));
        }
        if let Err(err) = self.file.sync_data() {
            self.poisoned = true;
            return Err(err);
        }
        Ok(())
    }
}

pub fn wal_filename(wal_id: u64) -> String {
    format!("wal_{wal_id:06}.log")
}

pub fn parse_wal_id(name: &str) -> Option<u64> {
    let rest = name.strip_prefix("wal_")?;
    let digits = rest.strip_suffix(".log")?;
    digits.parse::<u64>().ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn write_batch_roundtrip_and_tail_tear() {
        let b1 = LsmWriteBatch {
            commit_ts: 1,
            raft_meta: None,
            client_dedup: vec![],
            ops: vec![WriteOp {
                kind: ValueKind::Put,
                key: Bytes::from("alpha"),
                value: Bytes::from("value-1"),
            }],
        };
        let b2 = LsmWriteBatch {
            commit_ts: 2,
            raft_meta: Some(RaftBatchMeta {
                applied_index: 10,
                applied_term: 3,
                gc_floor: 5,
            }),
            client_dedup: vec![ClientDedupRecord {
                client_id: 7,
                seq_id: 42,
                outcome_code: 1,
                outcome_payload: Bytes::from_static(b"ok"),
            }],
            ops: vec![WriteOp {
                kind: ValueKind::Delete,
                key: Bytes::from("alpha"),
                value: Bytes::new(),
            }],
        };

        let mut raw = encode_frame(0x01, &b1.encode_payload().unwrap()).unwrap();
        let f2 = encode_frame(0x01, &b2.encode_payload().unwrap()).unwrap();
        raw.extend_from_slice(&f2);

        let decoded = decode_frames(&raw, RecoveryMode::Strict).unwrap();
        assert_eq!(decoded.frames.len(), 2);
        assert_eq!(LsmWriteBatch::decode_payload(&decoded.frames[0].1).unwrap(), b1);
        assert_eq!(LsmWriteBatch::decode_payload(&decoded.frames[1].1).unwrap(), b2);

        // Truncate tail by 3 bytes.
        let torn = &raw[..raw.len() - 3];
        let recovered = decode_frames(torn, RecoveryMode::TolerateTailTear).unwrap();
        assert_eq!(recovered.frames.len(), 1);
        assert_eq!(recovered.truncated_bytes, f2.len() - 3);
        assert!(matches!(
            decode_frames(torn, RecoveryMode::Strict),
            Err(KvError::Corruption(_))
        ));

        // Flip a byte in the FIRST frame (mid-log corruption).
        let mut mid_bad = raw.clone();
        mid_bad[10] ^= 0x01;
        assert!(matches!(
            decode_frames(&mid_bad, RecoveryMode::TolerateTailTear),
            Err(KvError::Corruption(_))
        ));
    }
}
