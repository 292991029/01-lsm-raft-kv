use std::cmp::{Ordering, Reverse};
use std::collections::{BinaryHeap, VecDeque};

use crate::clock::SimClock;
use lsm_raft_core::env::Clock;

/// Maximum number of recent event trace lines kept for structured failure diagnostics.
pub const MAX_TRACE_EVENTS: usize = 200;

struct ScheduledEvent<E> {
    deliver_at_ms: u64,
    seq: u64,
    event: E,
}

impl<E> PartialEq for ScheduledEvent<E> {
    fn eq(&self, other: &Self) -> bool {
        self.deliver_at_ms == other.deliver_at_ms && self.seq == other.seq
    }
}

impl<E> Eq for ScheduledEvent<E> {}

impl<E> Ord for ScheduledEvent<E> {
    fn cmp(&self, other: &Self) -> Ordering {
        self.deliver_at_ms
            .cmp(&other.deliver_at_ms)
            .then_with(|| self.seq.cmp(&other.seq))
    }
}

impl<E> PartialOrd for ScheduledEvent<E> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// Single-threaded discrete-event simulation scheduler.
///
/// Total ordering is strictly keyed on `(deliver_at_ms, monotonic_seq)` so ties are
/// always broken identically across runs (`docs/spec.md` §8.1).
pub struct SimScheduler<E> {
    clock: SimClock,
    heap: BinaryHeap<Reverse<ScheduledEvent<E>>>,
    next_seq: u64,
    trace: VecDeque<String>,
}

impl<E> Default for SimScheduler<E> {
    fn default() -> Self {
        Self::new()
    }
}

impl<E> SimScheduler<E> {
    pub fn new() -> Self {
        Self {
            clock: SimClock::new(0),
            heap: BinaryHeap::new(),
            next_seq: 1,
            trace: VecDeque::with_capacity(MAX_TRACE_EVENTS),
        }
    }

    pub fn clock(&self) -> &SimClock {
        &self.clock
    }

    pub fn now_ms(&self) -> u64 {
        self.clock.now_ms()
    }

    pub fn is_empty(&self) -> bool {
        self.heap.is_empty()
    }

    pub fn clear(&mut self) {
        self.heap.clear();
    }

    pub fn schedule_at(&mut self, deliver_at_ms: u64, event: E) -> u64 {
        let seq = self.next_seq;
        self.next_seq += 1;
        self.heap.push(Reverse(ScheduledEvent {
            deliver_at_ms,
            seq,
            event,
        }));
        seq
    }

    pub fn schedule_after(&mut self, delay_ms: u64, event: E) -> u64 {
        let target = self.clock.now_ms().saturating_add(delay_ms);
        self.schedule_at(target, event)
    }

    pub fn pop_next(&mut self) -> Option<(u64, u64, E)> {
        let Reverse(item) = self.heap.pop()?;
        if item.deliver_at_ms > self.clock.now_ms() {
            self.clock.set_ms(item.deliver_at_ms);
        }
        Some((item.deliver_at_ms, item.seq, item.event))
    }

    pub fn record_trace(&mut self, entry: String) {
        if self.trace.len() >= MAX_TRACE_EVENTS {
            self.trace.pop_front();
        }
        self.trace.push_back(entry);
    }

    pub fn recent_trace(&self) -> Vec<String> {
        self.trace.iter().cloned().collect()
    }
}
