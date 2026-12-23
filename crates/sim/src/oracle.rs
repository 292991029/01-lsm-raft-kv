use std::collections::BTreeMap;

use bytes::Bytes;
use lsm_raft_core::codec::ValueKind;

/// In-memory reference model storing full MVCC history per `user_key`.
///
/// Used as an authoritative oracle against `LsmCore` during randomized DST runs.
#[derive(Clone, Debug, Default)]
pub struct ShadowOracle {
    history: BTreeMap<Bytes, Vec<(u64, ValueKind, Bytes)>>,
}

impl ShadowOracle {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn record_put(&mut self, key: impl Into<Bytes>, ts: u64, value: impl Into<Bytes>) {
        let key = key.into();
        let value = value.into();
        let versions = self.history.entry(key).or_default();
        versions.push((ts, ValueKind::Put, value));
        versions.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| (b.1 as u8).cmp(&(a.1 as u8))));
    }

    pub fn record_delete(&mut self, key: impl Into<Bytes>, ts: u64) {
        let key = key.into();
        let versions = self.history.entry(key).or_default();
        versions.push((ts, ValueKind::Delete, Bytes::new()));
        versions.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| (b.1 as u8).cmp(&(a.1 as u8))));
    }

    pub fn get_at(&self, key: &[u8], read_ts: u64) -> Option<Bytes> {
        let versions = self.history.get(key)?;
        for (ts, kind, val) in versions {
            if *ts <= read_ts {
                return match kind {
                    ValueKind::Put => Some(val.clone()),
                    ValueKind::Delete => None,
                };
            }
        }
        None
    }

    pub fn scan_at(&self, start: &[u8], end: &[u8], read_ts: u64) -> Vec<(Bytes, Bytes)> {
        if start >= end {
            return Vec::new();
        }
        let mut out = Vec::new();
        for (k, versions) in self
            .history
            .range(Bytes::copy_from_slice(start)..Bytes::copy_from_slice(end))
        {
            for (ts, kind, val) in versions {
                if *ts <= read_ts {
                    if *kind == ValueKind::Put {
                        out.push((k.clone(), val.clone()));
                    }
                    break;
                }
            }
        }
        out
    }

    pub fn keys(&self) -> Vec<Bytes> {
        self.history.keys().cloned().collect()
    }
}
