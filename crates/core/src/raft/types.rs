use std::collections::BTreeMap;

use bytes::Bytes;

use crate::codec::{read_bytes, read_u8, read_u32_le, read_u64_le, validate_user_key};
use crate::error::{KvError, NodeId, Result};
use crate::mvcc::{IsolationLevel, TxnCommitPayload};
use crate::storage::MAX_WAL_PAYLOAD_LEN;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Role {
    Follower,
    PreCandidate,
    Candidate,
    Leader,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct HardState {
    pub current_term: u64,
    /// `0` denotes `None`.
    pub voted_for: NodeId,
    pub commit_index: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum RaftEntryType {
    Noop = 1,
    TxnCommit = 2,
    AdvanceGcFloor = 3,
}

impl RaftEntryType {
    pub fn from_u8(v: u8) -> Result<Self> {
        match v {
            1 => Ok(Self::Noop),
            2 => Ok(Self::TxnCommit),
            3 => Ok(Self::AdvanceGcFloor),
            other => Err(KvError::Corruption(format!("invalid RaftEntryType: {other}"))),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RaftEntry {
    pub index: u64,
    pub term: u64,
    pub entry_type: RaftEntryType,
    pub data: Bytes,
}

/// Logical command proposed to the Raft state machine.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RaftCommand {
    TxnCommit(TxnCommitPayload),
    AdvanceGcFloor(u64),
}

pub const SYS_PREFIX: &[u8] = b"\x00__sys_";
pub const SYS_DEDUP_PREFIX: &[u8] = b"\x00__sys_dedup/";

/// Pure input checks shared by leaders before appending and replicas replaying older logs.
pub(crate) fn validate_raft_txn(payload: &TxnCommitPayload, log_index: u64) -> Result<()> {
    validate_raft_txn_with_limit(payload, log_index, MAX_WAL_PAYLOAD_LEN)
}

pub(crate) fn validate_raft_txn_with_limit(
    payload: &TxnCommitPayload,
    log_index: u64,
    max_payload: usize,
) -> Result<()> {
    if payload.read_ts >= log_index {
        return Err(KvError::InvalidArgument(format!(
            "transaction read_ts {} must be strictly less than commit_ts {}",
            payload.read_ts, log_index
        )));
    }

    // Count both payloads without encoding a second copy of the transaction. The frame
    // header is excluded. A single RaftEntries frame has a count, entry header,
    // three u64 transaction fields, isolation and three set counts.
    let mut raft_len: usize = 4 + (8 + 8 + 1 + 4) + (3 * 8 + 1 + 3 * 4);
    for key in &payload.read_set_keys {
        raft_len = raft_len.saturating_add(4).saturating_add(key.len());
    }
    for (start, end) in &payload.read_set_ranges {
        raft_len = raft_len
            .saturating_add(2 * 4)
            .saturating_add(start.len())
            .saturating_add(end.len());
    }

    // LsmWriteBatch: commit_ts, Raft metadata flag and fields, two counts.
    // Each operation stores kind, key length and value length (even for deletes).
    const OP_HEADER: usize = 1 + 4 + 4;
    let mut lsm_len: usize = 8 + 1 + 3 * 8 + 2 * 4;
    if payload.client_id != 0 {
        let dedup_key_len = SYS_DEDUP_PREFIX.len() + 8;
        let committed_len = 8 + 1 + 8; // seq_id, outcome tag, commit_ts
        lsm_len += OP_HEADER + dedup_key_len + committed_len;
    }
    for (key, value) in &payload.write_set {
        validate_user_key(key)?;
        if key.starts_with(SYS_PREFIX) {
            return Err(KvError::InvalidArgument(
                "user keys cannot use reserved \\x00__sys_ prefix".into(),
            ));
        }
        raft_len = raft_len.saturating_add(4 + key.len() + 1);
        lsm_len = lsm_len.saturating_add(OP_HEADER + key.len());
        if let Some(value) = value {
            raft_len = raft_len.saturating_add(4).saturating_add(value.len());
            lsm_len = lsm_len.saturating_add(value.len());
        }
    }
    for (record, len) in [("RaftEntries", raft_len), ("LsmWriteBatch", lsm_len)] {
        if len > max_payload {
            return Err(KvError::InvalidArgument(format!(
                "{record} payload {len} exceeds max {max_payload}"
            )));
        }
    }
    Ok(())
}

impl RaftCommand {
    pub fn entry_type(&self) -> RaftEntryType {
        match self {
            Self::TxnCommit(_) => RaftEntryType::TxnCommit,
            Self::AdvanceGcFloor(_) => RaftEntryType::AdvanceGcFloor,
        }
    }

    pub fn encode_data(&self) -> Bytes {
        let mut buf = Vec::new();
        match self {
            Self::TxnCommit(p) => {
                buf.extend_from_slice(&p.client_id.to_le_bytes());
                buf.extend_from_slice(&p.seq_id.to_le_bytes());
                buf.extend_from_slice(&p.read_ts.to_le_bytes());
                buf.push(match p.isolation {
                    IsolationLevel::SnapshotIsolation => 0,
                    IsolationLevel::SerializableSnapshot => 1,
                });
                buf.extend_from_slice(&(p.read_set_keys.len() as u32).to_le_bytes());
                for k in &p.read_set_keys {
                    write_len_bytes(&mut buf, k);
                }
                buf.extend_from_slice(&(p.read_set_ranges.len() as u32).to_le_bytes());
                for (s, e) in &p.read_set_ranges {
                    write_len_bytes(&mut buf, s);
                    write_len_bytes(&mut buf, e);
                }
                buf.extend_from_slice(&(p.write_set.len() as u32).to_le_bytes());
                for (k, v) in &p.write_set {
                    write_len_bytes(&mut buf, k);
                    match v {
                        None => buf.push(0),
                        Some(val) => {
                            buf.push(1);
                            write_len_bytes(&mut buf, val);
                        }
                    }
                }
            }
            Self::AdvanceGcFloor(ts) => {
                buf.extend_from_slice(&ts.to_le_bytes());
            }
        }
        Bytes::from(buf)
    }

    pub fn decode_data(entry_type: RaftEntryType, raw: &[u8]) -> Result<Option<Self>> {
        let mut c = 0;
        match entry_type {
            RaftEntryType::Noop => Ok(None),
            RaftEntryType::AdvanceGcFloor => {
                let ts = read_u64_le(raw, &mut c)?;
                if c != raw.len() {
                    return Err(KvError::Corruption("AdvanceGcFloor trailing bytes".into()));
                }
                Ok(Some(Self::AdvanceGcFloor(ts)))
            }
            RaftEntryType::TxnCommit => {
                let client_id = read_u64_le(raw, &mut c)?;
                let seq_id = read_u64_le(raw, &mut c)?;
                let read_ts = read_u64_le(raw, &mut c)?;
                let isolation = match read_u8(raw, &mut c)? {
                    0 => IsolationLevel::SnapshotIsolation,
                    1 => IsolationLevel::SerializableSnapshot,
                    other => {
                        return Err(KvError::Corruption(format!("invalid isolation tag: {other}")));
                    }
                };
                let rk_count = read_u32_le(raw, &mut c)? as usize;
                let mut read_set_keys = Vec::with_capacity(rk_count.min(64));
                for _ in 0..rk_count {
                    read_set_keys.push(read_len_bytes(raw, &mut c)?);
                }
                let rr_count = read_u32_le(raw, &mut c)? as usize;
                let mut read_set_ranges = Vec::with_capacity(rr_count.min(64));
                for _ in 0..rr_count {
                    let s = read_len_bytes(raw, &mut c)?;
                    let e = read_len_bytes(raw, &mut c)?;
                    read_set_ranges.push((s, e));
                }
                let w_count = read_u32_le(raw, &mut c)? as usize;
                let mut write_set = BTreeMap::new();
                for _ in 0..w_count {
                    let k = read_len_bytes(raw, &mut c)?;
                    let op = match read_u8(raw, &mut c)? {
                        0 => None,
                        1 => Some(read_len_bytes(raw, &mut c)?),
                        other => {
                            return Err(KvError::Corruption(format!("invalid write_set op: {other}")));
                        }
                    };
                    write_set.insert(k, op);
                }
                if c != raw.len() {
                    return Err(KvError::Corruption("TxnCommit trailing bytes".into()));
                }
                Ok(Some(Self::TxnCommit(TxnCommitPayload {
                    client_id,
                    seq_id,
                    read_ts,
                    isolation,
                    read_set_keys,
                    read_set_ranges,
                    write_set,
                })))
            }
        }
    }
}

pub type ReadCtx = u64;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReadState {
    pub index: u64,
    pub ctx: ReadCtx,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SnapshotFileMeta {
    pub level: u8,
    pub file_size: u64,
    pub crc32: u32,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SnapshotMeta {
    pub snapshot_index: u64,
    pub snapshot_term: u64,
    pub gc_floor: u64,
    pub level_count: u32,
    pub files: Vec<SnapshotFileMeta>,
}

/// Complete snapshot payload passed between Leader and Follower storage layers.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SnapshotPayload {
    pub meta: SnapshotMeta,
    pub file_bytes: Vec<Bytes>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SnapshotChunk {
    pub snapshot_index: u64,
    pub snapshot_term: u64,
    pub meta: Option<SnapshotMeta>,
    pub file_idx: u32,
    pub offset: u64,
    pub data: Bytes,
    pub done: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RaftMessage {
    pub from: NodeId,
    pub to: NodeId,
    pub term: u64,
    pub payload: RaftMessagePayload,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RaftMessagePayload {
    PreVoteReq {
        last_log_index: u64,
        last_log_term: u64,
    },
    PreVoteResp {
        granted: bool,
    },
    VoteReq {
        last_log_index: u64,
        last_log_term: u64,
    },
    VoteResp {
        granted: bool,
    },
    AppendEntriesReq {
        prev_log_index: u64,
        prev_log_term: u64,
        leader_commit: u64,
        entries: Vec<RaftEntry>,
    },
    AppendEntriesResp {
        success: bool,
        match_index: u64,
        conflict_term: u64,
        conflict_index: u64,
    },
    HeartbeatReq {
        leader_commit: u64,
        ctx: ReadCtx,
    },
    HeartbeatResp {
        ctx: ReadCtx,
    },
    InstallSnapshotReq {
        chunk: SnapshotChunk,
    },
    InstallSnapshotResp {
        snapshot_index: u64,
        success: bool,
    },
}

impl RaftMessage {
    /// Deterministic little-endian binary encoding shared by TCP transport.
    pub fn encode(&self) -> Vec<u8> {
        let mut buf = Vec::new();
        buf.extend_from_slice(&self.from.to_le_bytes());
        buf.extend_from_slice(&self.to.to_le_bytes());
        buf.extend_from_slice(&self.term.to_le_bytes());
        match &self.payload {
            RaftMessagePayload::PreVoteReq {
                last_log_index,
                last_log_term,
            } => {
                buf.push(1);
                buf.extend_from_slice(&last_log_index.to_le_bytes());
                buf.extend_from_slice(&last_log_term.to_le_bytes());
            }
            RaftMessagePayload::PreVoteResp { granted } => {
                buf.push(2);
                buf.push(u8::from(*granted));
            }
            RaftMessagePayload::VoteReq {
                last_log_index,
                last_log_term,
            } => {
                buf.push(3);
                buf.extend_from_slice(&last_log_index.to_le_bytes());
                buf.extend_from_slice(&last_log_term.to_le_bytes());
            }
            RaftMessagePayload::VoteResp { granted } => {
                buf.push(4);
                buf.push(u8::from(*granted));
            }
            RaftMessagePayload::AppendEntriesReq {
                prev_log_index,
                prev_log_term,
                leader_commit,
                entries,
            } => {
                buf.push(5);
                buf.extend_from_slice(&prev_log_index.to_le_bytes());
                buf.extend_from_slice(&prev_log_term.to_le_bytes());
                buf.extend_from_slice(&leader_commit.to_le_bytes());
                buf.extend_from_slice(&(entries.len() as u32).to_le_bytes());
                for e in entries {
                    buf.extend_from_slice(&e.index.to_le_bytes());
                    buf.extend_from_slice(&e.term.to_le_bytes());
                    buf.push(e.entry_type as u8);
                    write_len_bytes(&mut buf, &e.data);
                }
            }
            RaftMessagePayload::AppendEntriesResp {
                success,
                match_index,
                conflict_term,
                conflict_index,
            } => {
                buf.push(6);
                buf.push(u8::from(*success));
                buf.extend_from_slice(&match_index.to_le_bytes());
                buf.extend_from_slice(&conflict_term.to_le_bytes());
                buf.extend_from_slice(&conflict_index.to_le_bytes());
            }
            RaftMessagePayload::HeartbeatReq { leader_commit, ctx } => {
                buf.push(7);
                buf.extend_from_slice(&leader_commit.to_le_bytes());
                buf.extend_from_slice(&ctx.to_le_bytes());
            }
            RaftMessagePayload::HeartbeatResp { ctx } => {
                buf.push(8);
                buf.extend_from_slice(&ctx.to_le_bytes());
            }
            RaftMessagePayload::InstallSnapshotReq { chunk } => {
                buf.push(9);
                buf.extend_from_slice(&chunk.snapshot_index.to_le_bytes());
                buf.extend_from_slice(&chunk.snapshot_term.to_le_bytes());
                match &chunk.meta {
                    None => buf.push(0),
                    Some(m) => {
                        buf.push(1);
                        buf.extend_from_slice(&m.snapshot_index.to_le_bytes());
                        buf.extend_from_slice(&m.snapshot_term.to_le_bytes());
                        buf.extend_from_slice(&m.gc_floor.to_le_bytes());
                        buf.extend_from_slice(&m.level_count.to_le_bytes());
                        buf.extend_from_slice(&(m.files.len() as u32).to_le_bytes());
                        for fm in &m.files {
                            buf.push(fm.level);
                            buf.extend_from_slice(&fm.file_size.to_le_bytes());
                            buf.extend_from_slice(&fm.crc32.to_le_bytes());
                        }
                    }
                }
                buf.extend_from_slice(&chunk.file_idx.to_le_bytes());
                buf.extend_from_slice(&chunk.offset.to_le_bytes());
                write_len_bytes(&mut buf, &chunk.data);
                buf.push(u8::from(chunk.done));
            }
            RaftMessagePayload::InstallSnapshotResp {
                snapshot_index,
                success,
            } => {
                buf.push(10);
                buf.extend_from_slice(&snapshot_index.to_le_bytes());
                buf.push(u8::from(*success));
            }
        }
        buf
    }

    pub fn decode(raw: &[u8]) -> Result<Self> {
        let mut c = 0;
        let from = read_u64_le(raw, &mut c)?;
        let to = read_u64_le(raw, &mut c)?;
        let term = read_u64_le(raw, &mut c)?;
        let tag = read_u8(raw, &mut c)?;
        let payload = match tag {
            1 => RaftMessagePayload::PreVoteReq {
                last_log_index: read_u64_le(raw, &mut c)?,
                last_log_term: read_u64_le(raw, &mut c)?,
            },
            2 => RaftMessagePayload::PreVoteResp {
                granted: read_u8(raw, &mut c)? != 0,
            },
            3 => RaftMessagePayload::VoteReq {
                last_log_index: read_u64_le(raw, &mut c)?,
                last_log_term: read_u64_le(raw, &mut c)?,
            },
            4 => RaftMessagePayload::VoteResp {
                granted: read_u8(raw, &mut c)? != 0,
            },
            5 => {
                let prev_log_index = read_u64_le(raw, &mut c)?;
                let prev_log_term = read_u64_le(raw, &mut c)?;
                let leader_commit = read_u64_le(raw, &mut c)?;
                let count = read_u32_le(raw, &mut c)? as usize;
                let mut entries = Vec::with_capacity(count.min(128));
                for _ in 0..count {
                    let index = read_u64_le(raw, &mut c)?;
                    let e_term = read_u64_le(raw, &mut c)?;
                    let entry_type = RaftEntryType::from_u8(read_u8(raw, &mut c)?)?;
                    let data = read_len_bytes(raw, &mut c)?;
                    entries.push(RaftEntry {
                        index,
                        term: e_term,
                        entry_type,
                        data,
                    });
                }
                RaftMessagePayload::AppendEntriesReq {
                    prev_log_index,
                    prev_log_term,
                    leader_commit,
                    entries,
                }
            }
            6 => RaftMessagePayload::AppendEntriesResp {
                success: read_u8(raw, &mut c)? != 0,
                match_index: read_u64_le(raw, &mut c)?,
                conflict_term: read_u64_le(raw, &mut c)?,
                conflict_index: read_u64_le(raw, &mut c)?,
            },
            7 => RaftMessagePayload::HeartbeatReq {
                leader_commit: read_u64_le(raw, &mut c)?,
                ctx: read_u64_le(raw, &mut c)?,
            },
            8 => RaftMessagePayload::HeartbeatResp {
                ctx: read_u64_le(raw, &mut c)?,
            },
            9 => {
                let snapshot_index = read_u64_le(raw, &mut c)?;
                let snapshot_term = read_u64_le(raw, &mut c)?;
                let meta = match read_u8(raw, &mut c)? {
                    0 => None,
                    1 => {
                        let m_idx = read_u64_le(raw, &mut c)?;
                        let m_term = read_u64_le(raw, &mut c)?;
                        let gc_floor = read_u64_le(raw, &mut c)?;
                        let level_count = read_u32_le(raw, &mut c)?;
                        let f_count = read_u32_le(raw, &mut c)? as usize;
                        let mut files = Vec::with_capacity(f_count.min(64));
                        for _ in 0..f_count {
                            files.push(SnapshotFileMeta {
                                level: read_u8(raw, &mut c)?,
                                file_size: read_u64_le(raw, &mut c)?,
                                crc32: read_u32_le(raw, &mut c)?,
                            });
                        }
                        Some(SnapshotMeta {
                            snapshot_index: m_idx,
                            snapshot_term: m_term,
                            gc_floor,
                            level_count,
                            files,
                        })
                    }
                    other => {
                        return Err(KvError::Corruption(format!("invalid snapshot meta flag: {other}")));
                    }
                };
                let file_idx = read_u32_le(raw, &mut c)?;
                let offset = read_u64_le(raw, &mut c)?;
                let data = read_len_bytes(raw, &mut c)?;
                let done = read_u8(raw, &mut c)? != 0;
                RaftMessagePayload::InstallSnapshotReq {
                    chunk: SnapshotChunk {
                        snapshot_index,
                        snapshot_term,
                        meta,
                        file_idx,
                        offset,
                        data,
                        done,
                    },
                }
            }
            10 => RaftMessagePayload::InstallSnapshotResp {
                snapshot_index: read_u64_le(raw, &mut c)?,
                success: read_u8(raw, &mut c)? != 0,
            },
            other => {
                return Err(KvError::Corruption(format!("invalid RaftMessage tag: {other}")));
            }
        };
        if c != raw.len() {
            return Err(KvError::Corruption("RaftMessage trailing bytes".into()));
        }
        Ok(Self {
            from,
            to,
            term,
            payload,
        })
    }
}

/// Output produced by [`crate::raft::RaftNode::ready`].
#[derive(Clone, Debug, Default)]
pub struct Ready {
    pub hard_state: Option<HardState>,
    pub truncate_suffix_from: Option<u64>,
    pub entries: Vec<RaftEntry>,
    pub snapshot: Option<SnapshotPayload>,
    pub committed_entries: Vec<RaftEntry>,
    pub messages: Vec<RaftMessage>,
    pub read_states: Vec<ReadState>,
}

/// Acknowledgement returned to [`crate::raft::RaftNode::advance`].
#[derive(Clone, Copy, Debug, Default)]
pub struct ReadyAck {
    pub persisted_hard_state: Option<HardState>,
    pub persisted_index: u64,
    pub applied_index: u64,
    pub installed_snapshot_index: u64,
}

fn write_len_bytes(out: &mut Vec<u8>, data: &[u8]) {
    out.extend_from_slice(&(data.len() as u32).to_le_bytes());
    out.extend_from_slice(data);
}

fn read_len_bytes(raw: &[u8], cursor: &mut usize) -> Result<Bytes> {
    let len = read_u32_le(raw, cursor)? as usize;
    Ok(Bytes::copy_from_slice(read_bytes(raw, cursor, len)?))
}
