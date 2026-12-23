use std::fmt;

use crate::fs::CrashFaultConfig;

/// Fault injection severity profile aligned with `docs/spec.md` §8.2.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ChaosProfile {
    Light,
    Medium,
    Brutal,
}

impl ChaosProfile {
    pub fn crash_config(self) -> CrashFaultConfig {
        match self {
            Self::Light => CrashFaultConfig {
                torn_write_prob_pct: 10,
                unsynced_dir_rollback_prob_pct: 10,
            },
            Self::Medium => CrashFaultConfig {
                torn_write_prob_pct: 40,
                unsynced_dir_rollback_prob_pct: 40,
            },
            Self::Brutal => CrashFaultConfig {
                torn_write_prob_pct: 70,
                unsynced_dir_rollback_prob_pct: 70,
            },
        }
    }

    /// Probability of injecting a transient `EIO` per 10,000 operations.
    pub fn eio_prob_per_10k(self) -> u64 {
        match self {
            Self::Light => 0,
            Self::Medium => 50,
            Self::Brutal => 200,
        }
    }
}

/// Structured DST failure diagnostic report (`docs/spec.md` §8.4).
#[derive(Clone, Debug)]
pub struct DstFailureReport {
    pub seed: u64,
    pub profile: ChaosProfile,
    pub scenario: &'static str,
    pub test_bin: &'static str,
    pub invariant: String,
    pub last_events: Vec<String>,
}

impl DstFailureReport {
    pub fn panic_with_report(&self) -> ! {
        panic!("{self}");
    }
}

impl fmt::Display for DstFailureReport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(f, "=== DST FAILURE ===")?;
        writeln!(f, "seed:        {}", self.seed)?;
        writeln!(f, "profile:     {:?}", self.profile)?;
        writeln!(f, "scenario:    {}", self.scenario)?;
        writeln!(f, "invariant:   {}", self.invariant)?;
        writeln!(
            f,
            "reproduce:   DST_SEED={} cargo test -p lsm-raft-sim --test {}",
            self.seed, self.test_bin
        )?;
        writeln!(f, "last_events: ({} entries)", self.last_events.len())?;
        for line in &self.last_events {
            writeln!(f, "  {line}")?;
        }
        Ok(())
    }
}

/// Reads optional `DST_SEED=<u64>` override for one-shot deterministic reproduction.
pub fn dst_seed_override() -> Option<u64> {
    std::env::var("DST_SEED")
        .ok()
        .map(|s| s.parse::<u64>().expect("invalid DST_SEED u64"))
}
