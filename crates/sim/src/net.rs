use std::collections::BTreeSet;

use lsm_raft_core::env::DeterministicRng;
use lsm_raft_core::error::NodeId;
use lsm_raft_core::raft::RaftMessage;

use crate::diagnostics::ChaosProfile;

/// Network fault injection configuration (`docs/spec.md` §8.2).
#[derive(Clone, Copy, Debug)]
pub struct NetFaultConfig {
    pub min_delay_ms: u64,
    pub max_delay_ms: u64,
    pub drop_prob_pct: u64,
    pub dup_prob_pct: u64,
}

impl NetFaultConfig {
    pub fn from_profile(profile: ChaosProfile) -> Self {
        match profile {
            ChaosProfile::Light => Self {
                min_delay_ms: 2,
                max_delay_ms: 10,
                drop_prob_pct: 1,
                dup_prob_pct: 1,
            },
            ChaosProfile::Medium => Self {
                min_delay_ms: 2,
                max_delay_ms: 25,
                drop_prob_pct: 5,
                dup_prob_pct: 5,
            },
            ChaosProfile::Brutal => Self {
                min_delay_ms: 1,
                max_delay_ms: 80,
                drop_prob_pct: 15,
                dup_prob_pct: 15,
            },
        }
    }

    pub fn clean() -> Self {
        Self {
            min_delay_ms: 2,
            max_delay_ms: 4,
            drop_prob_pct: 0,
            dup_prob_pct: 0,
        }
    }
}

/// Virtual network supporting symmetric and asymmetric/one-way partitions, drops, duplicates, and jitter.
#[derive(Clone, Debug, Default)]
pub struct SimNet {
    blocked_links: BTreeSet<(NodeId, NodeId)>,
    pub dropped_packets: u64,
    pub duplicated_packets: u64,
    pub delivered_packets: u64,
}

impl SimNet {
    pub fn new() -> Self {
        Self::default()
    }

    /// Blocks one-way delivery from `from` -> `to`.
    pub fn block_link(&mut self, from: NodeId, to: NodeId) {
        self.blocked_links.insert((from, to));
    }

    pub fn unblock_link(&mut self, from: NodeId, to: NodeId) {
        self.blocked_links.remove(&(from, to));
    }

    /// Creates a symmetric network partition between two node groups.
    pub fn partition_groups(&mut self, group_a: &[NodeId], group_b: &[NodeId]) {
        for &a in group_a {
            for &b in group_b {
                self.blocked_links.insert((a, b));
                self.blocked_links.insert((b, a));
            }
        }
    }

    pub fn heal_all(&mut self) {
        self.blocked_links.clear();
    }

    pub fn is_blocked(&self, from: NodeId, to: NodeId) -> bool {
        self.blocked_links.contains(&(from, to))
    }

    /// Computes delivery schedule `(delay_ms)`s for a single outgoing RPC (empty = dropped).
    pub fn route(
        &mut self,
        msg: &RaftMessage,
        cfg: &NetFaultConfig,
        rng: &mut impl DeterministicRng,
    ) -> Vec<u64> {
        if self.is_blocked(msg.from, msg.to) {
            self.dropped_packets += 1;
            return Vec::new();
        }
        if cfg.drop_prob_pct > 0 && rng.gen_range(0..100) < cfg.drop_prob_pct {
            self.dropped_packets += 1;
            return Vec::new();
        }

        let hi = cfg.max_delay_ms.max(cfg.min_delay_ms + 1);
        let delay = rng.gen_range(cfg.min_delay_ms..hi);
        let mut delays = vec![delay];
        if cfg.dup_prob_pct > 0 && rng.gen_range(0..100) < cfg.dup_prob_pct {
            let dup_delay = rng.gen_range(cfg.min_delay_ms..hi);
            delays.push(dup_delay);
            self.duplicated_packets += 1;
        }
        delays
    }
}
