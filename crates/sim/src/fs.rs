use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use lsm_raft_core::env::{DeterministicRng, FileSystem, ReadableFile, WritableFile};
use lsm_raft_core::error::{KvError, Result};

/// Fault probabilities applied by [`SimFs::simulate_crash`].
#[derive(Clone, Copy, Debug)]
pub struct CrashFaultConfig {
    /// Probability (0..=100) that unsynced file data leaves a torn prefix instead of vanishing cleanly.
    pub torn_write_prob_pct: u64,
    /// Probability (0..=100) that unsynced directory entry mutations roll back to the last `sync_dir()`.
    pub unsynced_dir_rollback_prob_pct: u64,
}

impl Default for CrashFaultConfig {
    fn default() -> Self {
        Self {
            torn_write_prob_pct: 40,
            unsynced_dir_rollback_prob_pct: 40,
        }
    }
}

/// In-memory file state separating volatile page cache (`dirty`) from persisted bytes (`durable`).
#[derive(Clone, Debug, Default)]
struct SimFileEntry {
    /// Bytes flushed to stable storage via `sync_data()`.
    durable: Vec<u8>,
    /// Current logical bytes including unsynced writes.
    dirty: Vec<u8>,
}

#[derive(Default)]
struct SimFsState {
    /// Directory snapshot as of the last `sync_dir()`.
    durable_files: BTreeMap<String, SimFileEntry>,
    /// Current visible directory view including unsynced create/rename/remove operations.
    dirty_files: BTreeMap<String, SimFileEntry>,
    /// Monotonic counter of `sync_dir()` barriers executed.
    dir_sync_count: u64,
    /// Monotonic counter of `sync_data()` barriers executed.
    file_sync_count: u64,
    /// One-shot EIO injection on next `write_all`. `Some(true)` writes a partial torn prefix first.
    next_write_eio: Option<bool>,
    /// One-shot EIO injection on next `sync_data`.
    next_sync_eio: bool,
}

/// Deterministic in-memory virtual filesystem supporting ALICE-style crash & EIO injection.
#[derive(Clone, Default)]
pub struct SimFs {
    state: Arc<Mutex<SimFsState>>,
}

impl SimFs {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn dir_sync_count(&self) -> u64 {
        self.state.lock().unwrap().dir_sync_count
    }

    pub fn file_sync_count(&self) -> u64 {
        self.state.lock().unwrap().file_sync_count
    }

    /// Returns a copy of a file's current bytes for byte-for-byte determinism assertions.
    pub fn file_bytes(&self, name: &str) -> Option<Vec<u8>> {
        self.state
            .lock()
            .unwrap()
            .dirty_files
            .get(name)
            .map(|f| f.dirty.clone())
    }

    /// Overwrites a file's bytes in both volatile and durable views (test setup helper).
    pub fn overwrite_file(&self, name: &str, bytes: Vec<u8>) -> Result<()> {
        let mut guard = self.state.lock().unwrap();
        let entry = SimFileEntry {
            durable: bytes.clone(),
            dirty: bytes,
        };
        guard.dirty_files.insert(name.to_string(), entry.clone());
        guard.durable_files.insert(name.to_string(), entry);
        Ok(())
    }

    /// Returns total logical size of all files in the directory.
    pub fn total_bytes(&self) -> usize {
        self.state
            .lock()
            .unwrap()
            .dirty_files
            .values()
            .map(|f| f.dirty.len())
            .sum()
    }

    /// Schedules a one-shot `Err(KvError::Io)` on the next `write_all()`.
    /// If `partial_write` is `true`, writes a half-frame prefix before failing to test handle poisoning.
    pub fn inject_next_write_eio(&self, partial_write: bool) {
        self.state.lock().unwrap().next_write_eio = Some(partial_write);
    }

    /// Schedules a one-shot `Err(KvError::Io)` on the next `sync_data()`.
    pub fn inject_next_sync_eio(&self) {
        self.state.lock().unwrap().next_sync_eio = true;
    }

    /// Injects a single-byte bit flip into both volatile and durable views of `name`
    /// to test CRC32 media-corruption detection.
    pub fn corrupt_byte(&self, name: &str, offset: usize) -> Result<()> {
        let mut guard = self.state.lock().unwrap();
        let entry = guard
            .dirty_files
            .get_mut(name)
            .ok_or_else(|| KvError::NotFound(name.to_string()))?;
        if offset >= entry.dirty.len() {
            return Err(KvError::InvalidArgument(format!(
                "corrupt_byte offset {offset} >= file len {}",
                entry.dirty.len()
            )));
        }
        entry.dirty[offset] ^= 0x01;
        if offset < entry.durable.len() {
            entry.durable[offset] ^= 0x01;
        }
        if let Some(d_entry) = guard.durable_files.get_mut(name) {
            if offset < d_entry.dirty.len() {
                d_entry.dirty[offset] ^= 0x01;
            }
            if offset < d_entry.durable.len() {
                d_entry.durable[offset] ^= 0x01;
            }
        }
        Ok(())
    }

    /// Drops all unsynced directory and file data changes cleanly.
    pub fn simulate_power_loss(&self) {
        let mut guard = self.state.lock().unwrap();
        let mut recovered = BTreeMap::new();
        for (name, entry) in &guard.durable_files {
            recovered.insert(
                name.clone(),
                SimFileEntry {
                    durable: entry.durable.clone(),
                    dirty: entry.durable.clone(),
                },
            );
        }
        guard.dirty_files = recovered;
    }

    /// Simulates an abrupt power loss with configurable torn writes and unsynced-dir rollbacks.
    pub fn simulate_crash(&self, rng: &mut impl DeterministicRng, cfg: &CrashFaultConfig) {
        let mut guard = self.state.lock().unwrap();
        let rollback_dir = rng.gen_range(0..100) < cfg.unsynced_dir_rollback_prob_pct;
        let base = if rollback_dir {
            guard.durable_files.clone()
        } else {
            guard.dirty_files.clone()
        };

        let mut recovered = BTreeMap::new();
        for (name, entry) in base {
            let mut bytes = entry.durable.clone();
            if entry.dirty.len() > entry.durable.len()
                && rng.gen_range(0..100) < cfg.torn_write_prob_pct
            {
                let unsynced = &entry.dirty[entry.durable.len()..];
                let keep = rng.gen_range(0..(unsynced.len() as u64 + 1)) as usize;
                bytes.extend_from_slice(&unsynced[..keep]);
                // Optionally corrupt the last 1..=8 bytes to simulate a torn sector write.
                if keep > 0 && rng.gen_range(0..2) == 0 {
                    let flip_count = keep.min(rng.gen_range(1..9) as usize);
                    let start = bytes.len() - flip_count;
                    for b in &mut bytes[start..] {
                        *b ^= 0xA5;
                    }
                }
            }
            recovered.insert(
                name,
                SimFileEntry {
                    durable: bytes.clone(),
                    dirty: bytes,
                },
            );
        }
        guard.dirty_files = recovered.clone();
        guard.durable_files = recovered;
        guard.next_write_eio = None;
        guard.next_sync_eio = false;
    }

    fn validate_name(name: &str) -> Result<()> {
        if name.is_empty()
            || name.contains('/')
            || name.contains('\\')
            || name == "."
            || name == ".."
        {
            return Err(KvError::InvalidArgument(format!(
                "invalid single-segment filename: {name:?}"
            )));
        }
        Ok(())
    }
}

pub struct SimWritableFile {
    fs: Arc<Mutex<SimFsState>>,
    name: String,
}

impl WritableFile for SimWritableFile {
    fn write_all(&mut self, data: &[u8]) -> Result<()> {
        let mut guard = self.fs.lock().unwrap();
        if let Some(partial) = guard.next_write_eio.take() {
            if partial && !data.is_empty() {
                let half = (data.len() / 2).max(1);
                if let Some(entry) = guard.dirty_files.get_mut(&self.name) {
                    entry.dirty.extend_from_slice(&data[..half]);
                }
            }
            return Err(KvError::Io(format!(
                "injected write EIO on {}",
                self.name
            )));
        }
        if let Some(entry) = guard.dirty_files.get_mut(&self.name) {
            entry.dirty.extend_from_slice(data);
        }
        Ok(())
    }

    fn sync_data(&mut self) -> Result<()> {
        let mut guard = self.fs.lock().unwrap();
        if guard.next_sync_eio {
            guard.next_sync_eio = false;
            return Err(KvError::Io(format!(
                "injected sync_data EIO on {}",
                self.name
            )));
        }
        let delta = {
            let entry = guard
                .dirty_files
                .get_mut(&self.name)
                .ok_or_else(|| KvError::NotFound(self.name.clone()))?;
            let old_len = entry.durable.len();
            if entry.dirty.len() >= old_len {
                let tail = entry.dirty[old_len..].to_vec();
                entry.durable.extend_from_slice(&tail);
                Ok((old_len, tail))
            } else {
                entry.durable = entry.dirty.clone();
                Err(entry.durable.clone())
            }
        };
        let fallback_bytes = match &delta {
            Ok((old_len, _)) => {
                if guard
                    .durable_files
                    .get(&self.name)
                    .is_some_and(|d| d.durable.len() != *old_len)
                {
                    Some(guard.dirty_files[&self.name].durable.clone())
                } else {
                    None
                }
            }
            Err(full) => Some(full.clone()),
        };
        if let Some(d_entry) = guard.durable_files.get_mut(&self.name) {
            match (delta, fallback_bytes) {
                (Ok((old_len, tail)), None) if d_entry.durable.len() == old_len => {
                    d_entry.durable.extend_from_slice(&tail);
                    if d_entry.dirty.len() == old_len {
                        d_entry.dirty.extend_from_slice(&tail);
                    } else {
                        d_entry.dirty = d_entry.durable.clone();
                    }
                }
                (_, Some(synced)) => {
                    d_entry.durable = synced.clone();
                    d_entry.dirty = synced;
                }
                _ => {}
            }
        }
        guard.file_sync_count += 1;
        Ok(())
    }

    fn truncate(&mut self, size: u64) -> Result<()> {
        let target = usize::try_from(size)
            .map_err(|_| KvError::InvalidArgument("truncate size overflows usize".into()))?;
        let mut guard = self.fs.lock().unwrap();
        if let Some(entry) = guard.dirty_files.get_mut(&self.name)
            && target < entry.dirty.len()
        {
            entry.dirty.truncate(target);
        }
        Ok(())
    }
}

pub struct SimReadableFile {
    snapshot: Bytes,
}

impl ReadableFile for SimReadableFile {
    fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        let start = usize::try_from(offset)
            .map_err(|_| KvError::Corruption("read offset overflows usize".into()))?;
        let end = start
            .checked_add(len)
            .ok_or_else(|| KvError::Corruption("read range overflows usize".into()))?;
        if end > self.snapshot.len() {
            return Err(KvError::Corruption(format!(
                "read range [{start}, {end}) exceeds file len {}",
                self.snapshot.len()
            )));
        }
        Ok(self.snapshot.slice(start..end))
    }

    fn len(&self) -> Result<u64> {
        Ok(self.snapshot.len() as u64)
    }
}

impl FileSystem for SimFs {
    type Writable = SimWritableFile;
    type Readable = SimReadableFile;

    fn open_append(&self, name: &str) -> Result<Self::Writable> {
        Self::validate_name(name)?;
        let mut guard = self.state.lock().unwrap();
        guard.dirty_files.entry(name.to_string()).or_default();
        Ok(SimWritableFile {
            fs: Arc::clone(&self.state),
            name: name.to_string(),
        })
    }

    fn create_new(&self, name: &str) -> Result<Self::Writable> {
        Self::validate_name(name)?;
        let mut guard = self.state.lock().unwrap();
        if guard.dirty_files.contains_key(name) {
            return Err(KvError::AlreadyExists(name.to_string()));
        }
        guard
            .dirty_files
            .insert(name.to_string(), SimFileEntry::default());
        Ok(SimWritableFile {
            fs: Arc::clone(&self.state),
            name: name.to_string(),
        })
    }

    fn open_read(&self, name: &str) -> Result<Self::Readable> {
        Self::validate_name(name)?;
        let guard = self.state.lock().unwrap();
        let entry = guard
            .dirty_files
            .get(name)
            .ok_or_else(|| KvError::NotFound(name.to_string()))?;
        Ok(SimReadableFile {
            snapshot: Bytes::from(entry.dirty.clone()),
        })
    }

    fn rename(&self, from: &str, to: &str) -> Result<()> {
        Self::validate_name(from)?;
        Self::validate_name(to)?;
        let mut guard = self.state.lock().unwrap();
        let entry = guard
            .dirty_files
            .remove(from)
            .ok_or_else(|| KvError::NotFound(from.to_string()))?;
        guard.dirty_files.insert(to.to_string(), entry);
        Ok(())
    }

    fn remove(&self, name: &str) -> Result<()> {
        Self::validate_name(name)?;
        let mut guard = self.state.lock().unwrap();
        guard
            .dirty_files
            .remove(name)
            .ok_or_else(|| KvError::NotFound(name.to_string()))?;
        Ok(())
    }

    fn list_dir(&self) -> Result<Vec<String>> {
        let guard = self.state.lock().unwrap();
        Ok(guard.dirty_files.keys().cloned().collect())
    }

    fn sync_dir(&self) -> Result<()> {
        let mut guard = self.state.lock().unwrap();
        let snapshot = guard.dirty_files.clone();
        guard.durable_files = snapshot;
        guard.dir_sync_count += 1;
        Ok(())
    }
}
