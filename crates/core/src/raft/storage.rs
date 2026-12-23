use bytes::Bytes;

use crate::codec::{read_bytes, read_u8, read_u32_le, read_u64_le};
use crate::env::{FileSystem, ReadableFile, WritableFile};
use crate::error::{KvError, Result};
use crate::raft::types::{HardState, RaftEntry, RaftEntryType};
use crate::storage::wal::{
    MAX_WAL_PAYLOAD_LEN, RecoveryMode, WalRecordType, decode_frames, encode_frame,
};

const TRUNCATE_SUFFIX: u8 = 1;
const COMPACT_PREFIX: u8 = 2;

#[derive(Clone, Debug)]
pub struct RecoveredRaftState {
    pub hard_state: HardState,
    pub snapshot_index: u64,
    pub snapshot_term: u64,
    pub entries: Vec<RaftEntry>,
}

/// Persistent CRC32-framed Raft WAL (`raft_wal_{seq:06}.log`).
///
/// Enforces atomic rotation on compaction: the new segment records latest `HardState`
/// and `CompactPrefixTo` and completes `sync_data` + `sync_dir` BEFORE old segments
/// are removed, preventing lost votes (Election Safety).
pub struct RaftWal<F: FileSystem> {
    seq: u64,
    file: F::Writable,
    poisoned: bool,
}

impl<F: FileSystem> RaftWal<F> {
    pub fn open_or_create(fs: &F, mode: RecoveryMode) -> Result<(Self, RecoveredRaftState)> {
        let mut segments: Vec<(u64, String)> = fs
            .list_dir()?
            .into_iter()
            .filter_map(|name| parse_raft_wal_seq(&name).map(|seq| (seq, name)))
            .collect();
        segments.sort_by_key(|(seq, _)| *seq);

        if segments.is_empty() {
            let seq = 1u64;
            let file = fs.create_new(&raft_wal_filename(seq))?;
            fs.sync_dir()?;
            return Ok((
                Self {
                    seq,
                    file,
                    poisoned: false,
                },
                RecoveredRaftState {
                    hard_state: HardState::default(),
                    snapshot_index: 0,
                    snapshot_term: 0,
                    entries: Vec::new(),
                },
            ));
        }

        let mut hard_state = HardState::default();
        let mut snapshot_index = 0u64;
        let mut snapshot_term = 0u64;
        let mut entries: Vec<RaftEntry> = Vec::new();
        let mut max_seq = 0u64;
        let mut had_tear = false;

        for (seq, name) in &segments {
            max_seq = max_seq.max(*seq);
            let reader = fs.open_read(name)?;
            let len = reader.len()? as usize;
            let raw = reader.read_at(0, len)?;
            let decoded = decode_frames(&raw, mode)?;
            if decoded.truncated_bytes > 0 {
                had_tear = true;
            }
            for (rec_type, payload) in decoded.frames {
                if rec_type == WalRecordType::RaftHardState as u8 {
                    hard_state = decode_hard_state(&payload)?;
                } else if rec_type == WalRecordType::RaftEntries as u8 {
                    for e in decode_entries(&payload)? {
                        if e.index <= snapshot_index {
                            continue;
                        }
                        if let Some(pos) = entries.iter().position(|x| x.index == e.index) {
                            entries.truncate(pos);
                        }
                        entries.push(e);
                    }
                } else if rec_type == WalRecordType::RaftTruncate as u8 {
                    let (kind, index, term) = decode_truncate(&payload)?;
                    if kind == TRUNCATE_SUFFIX {
                        entries.retain(|e| e.index < index);
                    } else if kind == COMPACT_PREFIX && index >= snapshot_index {
                        snapshot_index = index;
                        snapshot_term = term;
                        entries.retain(|e| e.index > snapshot_index);
                    }
                }
            }
        }

        // Rotate if tail tear occurred so subsequent appends never extend a damaged file.
        if had_tear {
            let new_seq = max_seq + 1;
            let mut file = fs.create_new(&raft_wal_filename(new_seq))?;
            write_full_state(&mut file, hard_state, snapshot_index, snapshot_term, &entries)?;
            file.sync_data()?;
            fs.sync_dir()?;
            for (_, old_name) in &segments {
                let _ = fs.remove(old_name);
            }
            fs.sync_dir()?;
            return Ok((
                Self {
                    seq: new_seq,
                    file,
                    poisoned: false,
                },
                RecoveredRaftState {
                    hard_state,
                    snapshot_index,
                    snapshot_term,
                    entries,
                },
            ));
        }

        let last_name = &segments.last().unwrap().1;
        let file = fs.open_append(last_name)?;
        Ok((
            Self {
                seq: max_seq,
                file,
                poisoned: false,
            },
            RecoveredRaftState {
                hard_state,
                snapshot_index,
                snapshot_term,
                entries,
            },
        ))
    }

    pub fn is_poisoned(&self) -> bool {
        self.poisoned
    }

    /// Persists truncate, hard state, and new entries atomically followed by `sync_data()`.
    /// On any I/O error, poisons this handle so callers must not send RPCs or `advance()`.
    pub fn persist_ready(
        &mut self,
        truncate_suffix_from: Option<u64>,
        hard_state: Option<HardState>,
        entries: &[RaftEntry],
    ) -> Result<()> {
        if self.poisoned {
            return Err(KvError::Io("raft_wal handle is poisoned".into()));
        }
        let mut buf = Vec::new();
        if let Some(idx) = truncate_suffix_from {
            buf.extend_from_slice(&encode_truncate(TRUNCATE_SUFFIX, idx, 0)?);
        }
        if let Some(hs) = hard_state {
            buf.extend_from_slice(&encode_hard_state(hs)?);
        }
        if !entries.is_empty() {
            for frame in encode_entries_chunked_with_limit(entries, MAX_WAL_PAYLOAD_LEN)? {
                buf.extend_from_slice(&frame);
            }
        }
        if buf.is_empty() {
            return Ok(());
        }
        if let Err(err) = self.file.write_all(&buf) {
            self.poisoned = true;
            return Err(err);
        }
        if let Err(err) = self.file.sync_data() {
            self.poisoned = true;
            return Err(err);
        }
        Ok(())
    }

    /// Rotates to a fresh segment carrying latest `HardState` + `CompactPrefixTo` + tail entries,
    /// syncs both file and directory, and ONLY THEN deletes old `raft_wal` segments.
    pub fn compact_and_rotate(
        &mut self,
        fs: &F,
        hard_state: HardState,
        snapshot_index: u64,
        snapshot_term: u64,
        tail_entries: &[RaftEntry],
    ) -> Result<()> {
        let dir_entries = fs.list_dir()?;
        let max_existing_seq = dir_entries
            .iter()
            .filter_map(|n| parse_raft_wal_seq(n))
            .max()
            .unwrap_or(self.seq);
        let new_seq = max_existing_seq.max(self.seq) + 1;
        let new_name = raft_wal_filename(new_seq);
        let tmp_name = format!("{new_name}.tmp");
        let _ = fs.remove(&tmp_name);
        let mut tmp_file = fs.create_new(&tmp_name)?;
        if let Err(err) = write_full_state(
            &mut tmp_file,
            hard_state,
            snapshot_index,
            snapshot_term,
            tail_entries,
        )
        .and_then(|()| tmp_file.sync_data())
        {
            drop(tmp_file);
            let _ = fs.remove(&tmp_name);
            return Err(err);
        }
        drop(tmp_file);
        fs.rename(&tmp_name, &new_name)?;
        fs.sync_dir()?;
        let new_file = fs.open_append(&new_name)?;

        let old_files: Vec<String> = dir_entries
            .into_iter()
            .filter(|n| parse_raft_wal_seq(n).is_some_and(|s| s < new_seq))
            .collect();

        self.seq = new_seq;
        self.file = new_file;
        self.poisoned = false;

        let mut removed_any = false;
        for old in old_files {
            let _ = fs.remove(&old);
            removed_any = true;
        }
        if removed_any {
            fs.sync_dir()?;
        }
        Ok(())
    }
}

fn write_full_state<W: WritableFile>(
    file: &mut W,
    hard_state: HardState,
    snapshot_index: u64,
    snapshot_term: u64,
    entries: &[RaftEntry],
) -> Result<()> {
    file.write_all(&encode_truncate(COMPACT_PREFIX, snapshot_index, snapshot_term)?)?;
    file.write_all(&encode_hard_state(hard_state)?)?;
    if !entries.is_empty() {
        for frame in encode_entries_chunked_with_limit(entries, MAX_WAL_PAYLOAD_LEN)? {
            file.write_all(&frame)?;
        }
    }
    Ok(())
}

fn encode_hard_state(hs: HardState) -> Result<Vec<u8>> {
    let mut payload = Vec::with_capacity(24);
    payload.extend_from_slice(&hs.current_term.to_le_bytes());
    payload.extend_from_slice(&hs.voted_for.to_le_bytes());
    payload.extend_from_slice(&hs.commit_index.to_le_bytes());
    encode_frame(WalRecordType::RaftHardState as u8, &payload)
}

fn decode_hard_state(raw: &[u8]) -> Result<HardState> {
    let mut c = 0;
    let current_term = read_u64_le(raw, &mut c)?;
    let voted_for = read_u64_le(raw, &mut c)?;
    let commit_index = read_u64_le(raw, &mut c)?;
    if c != raw.len() {
        return Err(KvError::Corruption("RaftHardState trailing bytes".into()));
    }
    Ok(HardState {
        current_term,
        voted_for,
        commit_index,
    })
}

/// Encodes `entries` across one or more `WalRecordType::RaftEntries` frames so that
/// no single frame payload exceeds `max_payload`.
pub fn encode_entries_chunked_with_limit(
    entries: &[RaftEntry],
    max_payload: usize,
) -> Result<Vec<Vec<u8>>> {
    const COUNT_HEADER_LEN: usize = 4;
    const ENTRY_HEADER_LEN: usize = 8 + 8 + 1 + 4;
    let mut frames = Vec::new();
    let mut chunk_start = 0usize;
    let mut chunk_payload_len = COUNT_HEADER_LEN;

    for (i, e) in entries.iter().enumerate() {
        let entry_len = ENTRY_HEADER_LEN.saturating_add(e.data.len());
        if COUNT_HEADER_LEN.saturating_add(entry_len) > max_payload {
            return Err(KvError::InvalidArgument(format!(
                "single RaftEntry at index {} ({} bytes) exceeds max WAL payload {}",
                e.index,
                COUNT_HEADER_LEN.saturating_add(entry_len),
                max_payload
            )));
        }
        if i > chunk_start && chunk_payload_len.saturating_add(entry_len) > max_payload {
            frames.push(encode_entries(&entries[chunk_start..i])?);
            chunk_start = i;
            chunk_payload_len = COUNT_HEADER_LEN;
        }
        chunk_payload_len = chunk_payload_len.saturating_add(entry_len);
    }
    if chunk_start < entries.len() {
        frames.push(encode_entries(&entries[chunk_start..])?);
    }
    Ok(frames)
}

fn encode_entries(entries: &[RaftEntry]) -> Result<Vec<u8>> {
    let mut payload = Vec::new();
    payload.extend_from_slice(&(entries.len() as u32).to_le_bytes());
    for e in entries {
        payload.extend_from_slice(&e.index.to_le_bytes());
        payload.extend_from_slice(&e.term.to_le_bytes());
        payload.push(e.entry_type as u8);
        payload.extend_from_slice(&(e.data.len() as u32).to_le_bytes());
        payload.extend_from_slice(&e.data);
    }
    encode_frame(WalRecordType::RaftEntries as u8, &payload)
}

fn decode_entries(raw: &[u8]) -> Result<Vec<RaftEntry>> {
    let mut c = 0;
    let count = read_u32_le(raw, &mut c)? as usize;
    let mut entries = Vec::with_capacity(count.min(128));
    for _ in 0..count {
        let index = read_u64_le(raw, &mut c)?;
        let term = read_u64_le(raw, &mut c)?;
        let entry_type = RaftEntryType::from_u8(read_u8(raw, &mut c)?)?;
        let d_len = read_u32_le(raw, &mut c)? as usize;
        let data = Bytes::copy_from_slice(read_bytes(raw, &mut c, d_len)?);
        entries.push(RaftEntry {
            index,
            term,
            entry_type,
            data,
        });
    }
    if c != raw.len() {
        return Err(KvError::Corruption("RaftEntries trailing bytes".into()));
    }
    Ok(entries)
}

fn encode_truncate(kind: u8, index: u64, term: u64) -> Result<Vec<u8>> {
    let mut payload = Vec::with_capacity(17);
    payload.push(kind);
    payload.extend_from_slice(&index.to_le_bytes());
    payload.extend_from_slice(&term.to_le_bytes());
    encode_frame(WalRecordType::RaftTruncate as u8, &payload)
}

fn decode_truncate(raw: &[u8]) -> Result<(u8, u64, u64)> {
    let mut c = 0;
    let kind = read_u8(raw, &mut c)?;
    let index = read_u64_le(raw, &mut c)?;
    let term = read_u64_le(raw, &mut c)?;
    if c != raw.len() {
        return Err(KvError::Corruption("RaftTruncate trailing bytes".into()));
    }
    Ok((kind, index, term))
}

pub fn raft_wal_filename(seq: u64) -> String {
    format!("raft_wal_{seq:06}.log")
}

pub fn parse_raft_wal_seq(name: &str) -> Option<u64> {
    let rest = name.strip_prefix("raft_wal_")?;
    let digits = rest.strip_suffix(".log")?;
    digits.parse::<u64>().ok()
}
