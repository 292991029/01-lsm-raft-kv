use crate::codec::{read_u8, read_u32_le, read_u64_le};
use crate::env::{FileSystem, ReadableFile, WritableFile};
use crate::error::{KvError, Result};
use crate::storage::wal::{RecoveryMode, decode_frames, encode_frame};

pub const CURRENT_FILE: &str = "CURRENT";
pub const CURRENT_TMP_FILE: &str = "CURRENT.tmp";

const REC_ADD_L0: u8 = 0x10;
const REC_COMPACTION: u8 = 0x11;
const REC_NEW_MEMTABLE: u8 = 0x12;
const REC_INSTALL_SNAPSHOT: u8 = 0x13;
const REC_UPDATE_META: u8 = 0x14;

/// Atomic version-edit records stored in `MANIFEST-{seq:06}` (`docs/spec.md` §4.4).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ManifestRecord {
    AddL0 {
        sst_ids: Vec<u64>,
        min_wal_id: u64,
        max_ts: u64,
        applied_index: u64,
        applied_term: u64,
        gc_floor: u64,
    },
    Compaction {
        target_level: u8,
        input_sst_ids: Vec<u64>,
        output_sst_ids: Vec<u64>,
    },
    NewMemtable {
        new_wal_id: u64,
    },
    InstallSnapshot {
        snapshot_index: u64,
        snapshot_term: u64,
        gc_floor: u64,
        levels: Vec<Vec<u64>>,
        new_wal_id: u64,
        max_ts: u64,
        max_seen_sst_id: u64,
        max_seen_wal_id: u64,
    },
    UpdateMeta {
        applied_index: u64,
        applied_term: u64,
        max_ts: u64,
        gc_floor: u64,
        min_wal_id: u64,
    },
}

impl ManifestRecord {
    pub fn encode_frame(&self) -> Result<Vec<u8>> {
        let mut buf = Vec::new();
        let rec_type = match self {
            Self::AddL0 {
                sst_ids,
                min_wal_id,
                max_ts,
                applied_index,
                applied_term,
                gc_floor,
            } => {
                write_u64_vec(&mut buf, sst_ids);
                buf.extend_from_slice(&min_wal_id.to_le_bytes());
                buf.extend_from_slice(&max_ts.to_le_bytes());
                buf.extend_from_slice(&applied_index.to_le_bytes());
                buf.extend_from_slice(&applied_term.to_le_bytes());
                buf.extend_from_slice(&gc_floor.to_le_bytes());
                REC_ADD_L0
            }
            Self::Compaction {
                target_level,
                input_sst_ids,
                output_sst_ids,
            } => {
                buf.push(*target_level);
                write_u64_vec(&mut buf, input_sst_ids);
                write_u64_vec(&mut buf, output_sst_ids);
                REC_COMPACTION
            }
            Self::NewMemtable { new_wal_id } => {
                buf.extend_from_slice(&new_wal_id.to_le_bytes());
                REC_NEW_MEMTABLE
            }
            Self::InstallSnapshot {
                snapshot_index,
                snapshot_term,
                gc_floor,
                levels,
                new_wal_id,
                max_ts,
                max_seen_sst_id,
                max_seen_wal_id,
            } => {
                buf.extend_from_slice(&snapshot_index.to_le_bytes());
                buf.extend_from_slice(&snapshot_term.to_le_bytes());
                buf.extend_from_slice(&gc_floor.to_le_bytes());
                buf.extend_from_slice(&(levels.len() as u32).to_le_bytes());
                for level in levels {
                    write_u64_vec(&mut buf, level);
                }
                buf.extend_from_slice(&new_wal_id.to_le_bytes());
                buf.extend_from_slice(&max_ts.to_le_bytes());
                buf.extend_from_slice(&max_seen_sst_id.to_le_bytes());
                buf.extend_from_slice(&max_seen_wal_id.to_le_bytes());
                REC_INSTALL_SNAPSHOT
            }
            Self::UpdateMeta {
                applied_index,
                applied_term,
                max_ts,
                gc_floor,
                min_wal_id,
            } => {
                buf.extend_from_slice(&applied_index.to_le_bytes());
                buf.extend_from_slice(&applied_term.to_le_bytes());
                buf.extend_from_slice(&max_ts.to_le_bytes());
                buf.extend_from_slice(&gc_floor.to_le_bytes());
                buf.extend_from_slice(&min_wal_id.to_le_bytes());
                REC_UPDATE_META
            }
        };
        encode_frame(rec_type, &buf)
    }

    pub fn decode(record_type: u8, payload: &[u8]) -> Result<Self> {
        let mut cursor = 0;
        let rec = match record_type {
            REC_ADD_L0 => {
                let sst_ids = read_u64_vec(payload, &mut cursor)?;
                let min_wal_id = read_u64_le(payload, &mut cursor)?;
                let max_ts = read_u64_le(payload, &mut cursor)?;
                let applied_index = read_u64_le(payload, &mut cursor)?;
                let applied_term = read_u64_le(payload, &mut cursor)?;
                let gc_floor = read_u64_le(payload, &mut cursor)?;
                Self::AddL0 {
                    sst_ids,
                    min_wal_id,
                    max_ts,
                    applied_index,
                    applied_term,
                    gc_floor,
                }
            }
            REC_COMPACTION => {
                let target_level = read_u8(payload, &mut cursor)?;
                let input_sst_ids = read_u64_vec(payload, &mut cursor)?;
                let output_sst_ids = read_u64_vec(payload, &mut cursor)?;
                Self::Compaction {
                    target_level,
                    input_sst_ids,
                    output_sst_ids,
                }
            }
            REC_NEW_MEMTABLE => {
                let new_wal_id = read_u64_le(payload, &mut cursor)?;
                Self::NewMemtable { new_wal_id }
            }
            REC_INSTALL_SNAPSHOT => {
                let snapshot_index = read_u64_le(payload, &mut cursor)?;
                let snapshot_term = read_u64_le(payload, &mut cursor)?;
                let gc_floor = read_u64_le(payload, &mut cursor)?;
                let level_count = read_u32_le(payload, &mut cursor)? as usize;
                let mut levels = Vec::with_capacity(level_count.min(64));
                for _ in 0..level_count {
                    levels.push(read_u64_vec(payload, &mut cursor)?);
                }
                let new_wal_id = read_u64_le(payload, &mut cursor)?;
                // Backward compatibility: older InstallSnapshot frames omit the trailing 24 bytes.
                let (max_ts, max_seen_sst_id, max_seen_wal_id) = if cursor == payload.len() {
                    (0, 0, new_wal_id)
                } else {
                    let max_ts = read_u64_le(payload, &mut cursor)?;
                    let max_seen_sst_id = read_u64_le(payload, &mut cursor)?;
                    let max_seen_wal_id = read_u64_le(payload, &mut cursor)?;
                    (max_ts, max_seen_sst_id, max_seen_wal_id)
                };
                Self::InstallSnapshot {
                    snapshot_index,
                    snapshot_term,
                    gc_floor,
                    levels,
                    new_wal_id,
                    max_ts,
                    max_seen_sst_id,
                    max_seen_wal_id,
                }
            }
            REC_UPDATE_META => {
                let applied_index = read_u64_le(payload, &mut cursor)?;
                let applied_term = read_u64_le(payload, &mut cursor)?;
                let max_ts = read_u64_le(payload, &mut cursor)?;
                let gc_floor = read_u64_le(payload, &mut cursor)?;
                let min_wal_id = read_u64_le(payload, &mut cursor)?;
                Self::UpdateMeta {
                    applied_index,
                    applied_term,
                    max_ts,
                    gc_floor,
                    min_wal_id,
                }
            }
            other => {
                return Err(KvError::Corruption(format!(
                    "unknown MANIFEST record_type: {other:#x}"
                )));
            }
        };
        if cursor != payload.len() {
            return Err(KvError::Corruption(
                "MANIFEST record contains unexpected trailing bytes".into(),
            ));
        }
        Ok(rec)
    }
}

fn write_u64_vec(out: &mut Vec<u8>, vals: &[u64]) {
    out.extend_from_slice(&(vals.len() as u32).to_le_bytes());
    for v in vals {
        out.extend_from_slice(&v.to_le_bytes());
    }
}

fn read_u64_vec(raw: &[u8], cursor: &mut usize) -> Result<Vec<u64>> {
    let count = read_u32_le(raw, cursor)? as usize;
    let mut vals = Vec::with_capacity(count.min(256));
    for _ in 0..count {
        vals.push(read_u64_le(raw, cursor)?);
    }
    Ok(vals)
}

/// Reconstructed LSM version state derived by replaying a `MANIFEST` log.
#[derive(Clone, Debug)]
pub struct ManifestState {
    pub l0_sst_ids: Vec<u64>,          // front = newest
    pub level_sst_ids: Vec<Vec<u64>>,  // L1..Ln
    pub min_wal_id: u64,
    pub max_seen_wal_id: u64,
    /// Maximum SST ID ever referenced in MANIFEST history (prevents ID reuse after deletion).
    pub max_seen_sst_id: u64,
    pub max_ts: u64,
    pub applied_index: u64,
    pub applied_term: u64,
    pub gc_floor: u64,
}

impl ManifestState {
    pub fn empty(level_count: usize) -> Self {
        let extra = level_count.saturating_sub(1);
        Self {
            l0_sst_ids: Vec::new(),
            level_sst_ids: (0..extra).map(|_| Vec::new()).collect(),
            min_wal_id: 1,
            max_seen_wal_id: 0,
            max_seen_sst_id: 0,
            max_ts: 0,
            applied_index: 0,
            applied_term: 0,
            gc_floor: 0,
        }
    }

    pub fn apply(&mut self, record: &ManifestRecord) -> Result<()> {
        match record {
            ManifestRecord::AddL0 {
                sst_ids,
                min_wal_id,
                max_ts,
                applied_index,
                applied_term,
                gc_floor,
            } => {
                // Incoming `sst_ids` are ordered oldest -> newest; prepend in reverse so newest is front.
                for &id in sst_ids.iter().rev() {
                    self.l0_sst_ids.insert(0, id);
                    self.max_seen_sst_id = self.max_seen_sst_id.max(id);
                }
                self.min_wal_id = self.min_wal_id.max(*min_wal_id);
                self.max_ts = self.max_ts.max(*max_ts);
                if *applied_index > self.applied_index {
                    self.applied_index = *applied_index;
                    self.applied_term = *applied_term;
                }
                self.gc_floor = self.gc_floor.max(*gc_floor);
            }
            ManifestRecord::Compaction {
                target_level,
                input_sst_ids,
                output_sst_ids,
            } => {
                let target_idx = usize::from(*target_level)
                    .checked_sub(1)
                    .ok_or_else(|| KvError::Corruption("compaction target_level cannot be 0".into()))?;
                if target_idx >= self.level_sst_ids.len() {
                    return Err(KvError::Corruption(format!(
                        "compaction target_level {target_level} exceeds configured levels"
                    )));
                }
                for &id in input_sst_ids {
                    self.max_seen_sst_id = self.max_seen_sst_id.max(id);
                    self.l0_sst_ids.retain(|&x| x != id);
                    for level in &mut self.level_sst_ids {
                        level.retain(|&x| x != id);
                    }
                }
                for &id in output_sst_ids {
                    self.max_seen_sst_id = self.max_seen_sst_id.max(id);
                    self.level_sst_ids[target_idx].push(id);
                }
            }
            ManifestRecord::NewMemtable { new_wal_id } => {
                self.max_seen_wal_id = self.max_seen_wal_id.max(*new_wal_id);
            }
            ManifestRecord::InstallSnapshot {
                snapshot_index,
                snapshot_term,
                gc_floor,
                levels,
                new_wal_id,
                max_ts,
                max_seen_sst_id,
                max_seen_wal_id,
            } => {
                self.l0_sst_ids = levels.first().cloned().unwrap_or_default();
                for &id in &self.l0_sst_ids {
                    self.max_seen_sst_id = self.max_seen_sst_id.max(id);
                }
                for (i, lvl) in self.level_sst_ids.iter_mut().enumerate() {
                    *lvl = levels.get(i + 1).cloned().unwrap_or_default();
                    for &id in lvl.iter() {
                        self.max_seen_sst_id = self.max_seen_sst_id.max(id);
                    }
                }
                self.min_wal_id = *new_wal_id;
                self.max_seen_wal_id = self
                    .max_seen_wal_id
                    .max(*new_wal_id)
                    .max(*max_seen_wal_id);
                self.max_seen_sst_id = self.max_seen_sst_id.max(*max_seen_sst_id);
                self.max_ts = self.max_ts.max(*max_ts);
                self.applied_index = *snapshot_index;
                self.applied_term = *snapshot_term;
                self.gc_floor = *gc_floor;
            }
            ManifestRecord::UpdateMeta {
                applied_index,
                applied_term,
                max_ts,
                gc_floor,
                min_wal_id,
            } => {
                if *applied_index > self.applied_index
                    || (*applied_index == self.applied_index && *applied_term > self.applied_term)
                {
                    self.applied_index = *applied_index;
                    self.applied_term = *applied_term;
                }
                self.max_ts = self.max_ts.max(*max_ts);
                self.gc_floor = self.gc_floor.max(*gc_floor);
                self.min_wal_id = self.min_wal_id.max(*min_wal_id);
            }
        }
        Ok(())
    }

    pub fn live_sst_ids(&self) -> Vec<u64> {
        let mut out = self.l0_sst_ids.clone();
        for level in &self.level_sst_ids {
            out.extend_from_slice(level);
        }
        out
    }

    fn to_snapshot_record(&self) -> ManifestRecord {
        let mut levels = Vec::with_capacity(1 + self.level_sst_ids.len());
        levels.push(self.l0_sst_ids.clone());
        levels.extend(self.level_sst_ids.iter().cloned());
        ManifestRecord::InstallSnapshot {
            snapshot_index: self.applied_index,
            snapshot_term: self.applied_term,
            gc_floor: self.gc_floor,
            levels,
            new_wal_id: self.min_wal_id,
            max_ts: self.max_ts,
            max_seen_sst_id: self.max_seen_sst_id,
            max_seen_wal_id: self.max_seen_wal_id,
        }
    }
}

pub fn manifest_filename(seq: u64) -> String {
    format!("MANIFEST-{seq:06}")
}

pub fn parse_manifest_seq(name: &str) -> Option<u64> {
    name.strip_prefix("MANIFEST-")?.parse::<u64>().ok()
}

/// Manages `CURRENT` and the append-only `MANIFEST-{seq:06}` log.
pub struct ManifestLog<F: FileSystem> {
    seq: u64,
    file: F::Writable,
    state: ManifestState,
    written_bytes: u64,
    poisoned: bool,
}

impl<F: FileSystem> ManifestLog<F> {
    /// Opens an existing `CURRENT` -> `MANIFEST` or initializes a fresh database.
    /// Returns `(manifest_log, recovered_state, is_fresh)`.
    pub fn open_or_create(
        fs: &F,
        level_count: usize,
        mode: RecoveryMode,
    ) -> Result<(Self, ManifestState, bool)> {
        let entries = fs.list_dir()?;
        let max_existing_seq = entries
            .iter()
            .filter_map(|n| parse_manifest_seq(n))
            .max()
            .unwrap_or(0);
        if !entries.iter().any(|n| n == CURRENT_FILE) {
            let seq = max_existing_seq + 1;
            let name = manifest_filename(seq);
            let mut file = fs.create_new(&name)?;
            file.sync_data()?;
            write_current_atomic(fs, &name)?;
            let state = ManifestState::empty(level_count);
            return Ok((
                Self {
                    seq,
                    file,
                    state: state.clone(),
                    written_bytes: 0,
                    poisoned: false,
                },
                state,
                true,
            ));
        }

        let current_reader = fs.open_read(CURRENT_FILE)?;
        let current_len = current_reader.len()? as usize;
        let current_bytes = current_reader.read_at(0, current_len)?;
        let manifest_name = std::str::from_utf8(&current_bytes)
            .map_err(|_| KvError::Corruption("CURRENT file is not valid UTF-8".into()))?
            .trim()
            .to_string();
        let seq = parse_manifest_seq(&manifest_name)
            .ok_or_else(|| KvError::Corruption(format!("invalid CURRENT target: {manifest_name:?}")))?;

        let reader = fs.open_read(&manifest_name)?;
        let len = reader.len()? as usize;
        let raw = reader.read_at(0, len)?;
        let decoded = decode_frames(&raw, mode)?;

        let mut state = ManifestState::empty(level_count);
        for (rec_type, payload) in decoded.frames {
            let rec = ManifestRecord::decode(rec_type, &payload)?;
            state.apply(&rec)?;
        }

        if decoded.truncated_bytes > 0 {
            // Rotate to a new MANIFEST file rather than appending onto a torn tail.
            let new_seq = max_existing_seq.max(seq) + 1;
            let new_name = manifest_filename(new_seq);
            let mut new_file = fs.create_new(&new_name)?;
            let snap_frame = state.to_snapshot_record().encode_frame()?;
            new_file.write_all(&snap_frame)?;
            new_file.sync_data()?;
            write_current_atomic(fs, &new_name)?;
            let _ = fs.remove(&manifest_name);
            fs.sync_dir()?;
            return Ok((
                Self {
                    seq: new_seq,
                    file: new_file,
                    state: state.clone(),
                    written_bytes: snap_frame.len() as u64,
                    poisoned: false,
                },
                state,
                false,
            ));
        }

        let file = fs.open_append(&manifest_name)?;
        Ok((
            Self {
                seq,
                file,
                state: state.clone(),
                written_bytes: raw.len() as u64,
                poisoned: false,
            },
            state,
            false,
        ))
    }

    pub fn seq(&self) -> u64 {
        self.seq
    }

    pub fn is_poisoned(&self) -> bool {
        self.poisoned
    }

    /// Rotates away from a poisoned manifest handle by writing a fresh snapshot manifest
    /// and atomically switching `CURRENT`.
    pub fn recover(&mut self, fs: &F) -> Result<()> {
        let entries = fs.list_dir()?;
        let max_existing_seq = entries
            .iter()
            .filter_map(|n| parse_manifest_seq(n))
            .max()
            .unwrap_or(self.seq);
        let new_seq = max_existing_seq.max(self.seq) + 1;
        let new_name = manifest_filename(new_seq);
        let mut new_file = fs.create_new(&new_name)?;
        let snap_frame = self.state.to_snapshot_record().encode_frame()?;
        new_file.write_all(&snap_frame)?;
        new_file.sync_data()?;
        write_current_atomic(fs, &new_name)?;

        self.seq = new_seq;
        self.file = new_file;
        self.written_bytes = snap_frame.len() as u64;
        self.poisoned = false;

        let mut removed_any = false;
        for name in entries {
            if parse_manifest_seq(&name).is_some_and(|s| s < new_seq) {
                let _ = fs.remove(&name);
                removed_any = true;
            }
        }
        if removed_any {
            fs.sync_dir()?;
        }
        Ok(())
    }

    pub fn append(&mut self, record: &ManifestRecord) -> Result<()> {
        if self.poisoned {
            return Err(KvError::Io("MANIFEST handle is poisoned after prior I/O error".into()));
        }
        let frame = record.encode_frame()?;
        let prev_len = self.written_bytes;
        if let Err(err) = self.file.write_all(&frame) {
            let _ = self.file.truncate(prev_len);
            self.poisoned = true;
            return Err(err);
        }
        if let Err(err) = self.file.sync_data() {
            let _ = self.file.truncate(prev_len);
            let _ = self.file.sync_data();
            self.poisoned = true;
            return Err(err);
        }
        self.written_bytes = self.written_bytes.saturating_add(frame.len() as u64);
        self.state.apply(record)?;
        Ok(())
    }
}

fn write_current_atomic<F: FileSystem>(fs: &F, manifest_name: &str) -> Result<()> {
    // Remove any stale temporary CURRENT file left by a prior crash.
    let _ = fs.remove(CURRENT_TMP_FILE);
    let mut tmp = fs.create_new(CURRENT_TMP_FILE)?;
    tmp.write_all(format!("{manifest_name}\n").as_bytes())?;
    tmp.sync_data()?;
    drop(tmp);
    fs.rename(CURRENT_TMP_FILE, CURRENT_FILE)?;
    fs.sync_dir()?;
    Ok(())
}
