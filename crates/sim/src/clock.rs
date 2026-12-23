use std::cell::Cell;

use lsm_raft_core::env::Clock;

/// Deterministic logical clock for single-threaded simulation.
#[derive(Clone, Debug, Default)]
pub struct SimClock {
    now_ms: Cell<u64>,
}

impl SimClock {
    pub fn new(initial_ms: u64) -> Self {
        Self {
            now_ms: Cell::new(initial_ms),
        }
    }

    pub fn advance_ms(&self, delta_ms: u64) {
        self.now_ms.set(self.now_ms.get().saturating_add(delta_ms));
    }

    pub fn set_ms(&self, ms: u64) {
        self.now_ms.set(ms);
    }
}

impl Clock for SimClock {
    fn now_ms(&self) -> u64 {
        self.now_ms.get()
    }
}
