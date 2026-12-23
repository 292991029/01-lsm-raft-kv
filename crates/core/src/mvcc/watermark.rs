use std::collections::BTreeMap;

/// Tracks active MVCC snapshot `read_ts` reference counts to compute a safe GC watermark.
#[derive(Clone, Debug, Default)]
pub struct WatermarkTracker {
    active: BTreeMap<u64, usize>,
}

impl WatermarkTracker {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn acquire(&mut self, read_ts: u64) {
        *self.active.entry(read_ts).or_insert(0) += 1;
    }

    pub fn release(&mut self, read_ts: u64) {
        if let Some(cnt) = self.active.get_mut(&read_ts) {
            *cnt = cnt.saturating_sub(1);
            if *cnt == 0 {
                self.active.remove(&read_ts);
            }
        }
    }

    /// Returns the oldest active `read_ts`, or `fallback_committed_ts` if no snapshots are open.
    pub fn watermark(&self, fallback_committed_ts: u64) -> u64 {
        self.active
            .keys()
            .next()
            .copied()
            .unwrap_or(fallback_committed_ts)
    }

    pub fn active_count(&self) -> usize {
        self.active.values().sum()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn watermark_tracks_oldest_active_snapshot() {
        let mut wt = WatermarkTracker::new();
        assert_eq!(wt.watermark(100), 100);
        wt.acquire(20);
        wt.acquire(10);
        wt.acquire(10);
        assert_eq!(wt.active_count(), 3);
        assert_eq!(wt.watermark(100), 10);
        wt.release(10);
        assert_eq!(wt.watermark(100), 10);
        wt.release(10);
        assert_eq!(wt.watermark(100), 20);
        wt.release(20);
        assert_eq!(wt.active_count(), 0);
        assert_eq!(wt.watermark(100), 100);
    }
}
