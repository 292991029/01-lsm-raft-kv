use std::collections::{BTreeMap, BTreeSet};

use bytes::Bytes;

use crate::codec::validate_user_key;
use crate::env::{DeterministicRng, FileSystem};
use crate::error::{KvError, Result};
use crate::mvcc::conflict::{IsolationLevel, TxnCommitPayload};
use crate::mvcc::engine::MvccEngine;

/// Non-borrowing read-only snapshot transaction handle registered in `WatermarkTracker`.
#[derive(Debug)]
pub struct ReadOnlyTxn {
    pub(crate) read_ts: u64,
    pub(crate) active: bool,
}

impl ReadOnlyTxn {
    pub fn read_ts(&self) -> u64 {
        self.read_ts
    }

    pub fn is_active(&self) -> bool {
        self.active
    }

    pub fn get<F: FileSystem, R: DeterministicRng>(
        &self,
        engine: &MvccEngine<F, R>,
        key: &[u8],
    ) -> Result<Option<Bytes>> {
        if !self.active {
            return Err(KvError::InvalidArgument("read-only transaction already closed".into()));
        }
        engine.lsm().get_at(key, self.read_ts)
    }

    pub fn scan<F: FileSystem, R: DeterministicRng>(
        &self,
        engine: &MvccEngine<F, R>,
        start: &[u8],
        end: &[u8],
    ) -> Result<Vec<(Bytes, Bytes)>> {
        if !self.active {
            return Err(KvError::InvalidArgument("read-only transaction already closed".into()));
        }
        engine.lsm().scan_at(start, end, self.read_ts)
    }
}

/// Non-borrowing read-write MVCC transaction handle supporting Read-Your-Own-Writes.
#[derive(Debug)]
pub struct ReadWriteTxn {
    pub(crate) read_ts: u64,
    pub(crate) isolation: IsolationLevel,
    pub(crate) write_set: BTreeMap<Bytes, Option<Bytes>>,
    pub(crate) read_set_keys: BTreeSet<Bytes>,
    pub(crate) read_set_ranges: Vec<(Bytes, Bytes)>,
    pub(crate) finished: bool,
}

impl ReadWriteTxn {
    pub fn read_ts(&self) -> u64 {
        self.read_ts
    }

    pub fn isolation(&self) -> IsolationLevel {
        self.isolation
    }

    pub fn is_finished(&self) -> bool {
        self.finished
    }

    pub fn write_set_len(&self) -> usize {
        self.write_set.len()
    }

    pub fn get<F: FileSystem, R: DeterministicRng>(
        &mut self,
        engine: &MvccEngine<F, R>,
        key: &[u8],
    ) -> Result<Option<Bytes>> {
        if self.finished {
            return Err(KvError::InvalidArgument("transaction already finished".into()));
        }
        if let Some(pending) = self.write_set.get(key) {
            return Ok(pending.clone());
        }
        if self.isolation == IsolationLevel::SerializableSnapshot {
            self.read_set_keys.insert(Bytes::copy_from_slice(key));
        }
        engine.lsm().get_at(key, self.read_ts)
    }

    pub fn scan<F: FileSystem, R: DeterministicRng>(
        &mut self,
        engine: &MvccEngine<F, R>,
        start: &[u8],
        end: &[u8],
    ) -> Result<Vec<(Bytes, Bytes)>> {
        if self.finished {
            return Err(KvError::InvalidArgument("transaction already finished".into()));
        }
        if start >= end {
            return Ok(Vec::new());
        }
        let start_b = Bytes::copy_from_slice(start);
        let end_b = Bytes::copy_from_slice(end);
        if self.isolation == IsolationLevel::SerializableSnapshot {
            self.read_set_ranges.push((start_b.clone(), end_b.clone()));
        }

        let mut merged: BTreeMap<Bytes, Bytes> = engine
            .lsm()
            .scan_at(start, end, self.read_ts)?
            .into_iter()
            .collect();

        // Overlay local buffered writes for Read-Your-Own-Writes on range scans.
        for (k, op) in self.write_set.range(start_b..end_b) {
            match op {
                Some(v) => {
                    merged.insert(k.clone(), v.clone());
                }
                None => {
                    merged.remove(k);
                }
            }
        }
        Ok(merged.into_iter().collect())
    }

    pub fn put(&mut self, key: impl Into<Bytes>, value: impl Into<Bytes>) -> Result<()> {
        if self.finished {
            return Err(KvError::InvalidArgument("transaction already finished".into()));
        }
        let key = key.into();
        validate_user_key(&key)?;
        self.write_set.insert(key, Some(value.into()));
        Ok(())
    }

    pub fn delete(&mut self, key: impl Into<Bytes>) -> Result<()> {
        if self.finished {
            return Err(KvError::InvalidArgument("transaction already finished".into()));
        }
        let key = key.into();
        validate_user_key(&key)?;
        self.write_set.insert(key, None);
        Ok(())
    }

    pub fn to_commit_payload(&self, client_id: u64, seq_id: u64) -> TxnCommitPayload {
        TxnCommitPayload {
            client_id,
            seq_id,
            read_ts: self.read_ts,
            isolation: self.isolation,
            read_set_keys: self.read_set_keys.iter().cloned().collect(),
            read_set_ranges: self.read_set_ranges.clone(),
            write_set: self.write_set.clone(),
        }
    }
}
