//! Shared Phase 4 driver for the integration test and raft-replay.
//! Workload operations are explicit; the scheduler, transport and disk simulator
//! run normally. Their observed results are compared, never injected on replay.
mod plan;
mod record;

use std::collections::BTreeMap;
use std::fmt::Write;

use bytes::Bytes;
use lsm_raft_core::raft::RaftCommand;

use crate::linearize::{CheckFailure, check_history};
use crate::{ChaosProfile, LinEvent, LinOpKind, LinOutcome, SimCluster};
use plan::Op;
pub use plan::{MAX_RECORD_BYTES, MAX_ROUNDS, Mode, Plan};
pub use record::{Recording, Verdict, replay};

impl Plan {
    pub fn execute(&self) -> (Recording, SimCluster) {
        self.execute_on(SimCluster::new(self.seed, self.nodes, ChaosProfile::Medium, 30))
    }

    fn execute_on(&self, mut c: SimCluster) -> (Recording, SimCluster) {
        let mut observations = String::new();
        let mut error = None;
        let mut read_rounds = BTreeMap::new();
        for (i, op) in self.ops.iter().enumerate() {
            let step = i + 1;
            writeln!(observations, "round {step} start={}", c.sched.now_ms()).unwrap();
            let tick = c.step_observed(60, |ms, seq, ev| {
                record::event(&mut observations, ms, seq, ev);
            });
            if matches!(op, Op::Get(_)) {
                read_rounds.insert(c.sched.now_ms(), step);
            }
            let result = match tick {
                Ok(()) => self.apply(&mut c, op).map_err(|e| ("operation", e)),
                Err(e) => Err(("schedule", e)),
            };
            match result {
                Ok(detail) => writeln!(observations, "issued {step} t={} {detail}", c.sched.now_ms()).unwrap(),
                Err((phase, e)) => {
                    error = Some(Verdict::Failure {
                        key: None,
                        signature: format!("{phase} {e}"),
                        detail: format!("round={step} t={} {e}", c.sched.now_ms()),
                    });
                }
            }
            record::state(&mut observations, &c);
            if error.is_some() {
                break;
            }
        }

        // Match the original Phase 4 boundary: no extra drain/election. Unfinished
        // writes are Unknown, not acknowledged. Unanswered reads impose no constraint.
        let verdict = if let Some(failure) = error {
            failure
        } else {
            c.net.heal_all();
            c.finalize_pending_as_unknown();
            classify(&c.history)
        };
        let reads = record::history(&mut observations, &c.history, &read_rounds);
        writeln!(observations, "end t={} {}", c.sched.now_ms(), verdict).unwrap();
        let recording = Recording { plan: self.clone(), observations, verdict, reads };
        (recording, c)
    }

    fn apply(&self, c: &mut SimCluster, op: &Op) -> Result<String, String> {
        match op {
            Op::Get(key) if matches!(self.mode, Mode::DemoLocal(_)) => {
                let Mode::DemoLocal(id) = self.mode else { unreachable!() };
                // Explicitly opted-in demo. Never rewrite a read value or affect
                // the normal ReadIndex path. Read the actual local applied state.
                let Some(node) = c.nodes.get(&id).filter(|_| !c.paused.contains(&id)) else {
                    return Ok(format!("demo-local N{id} unavailable"));
                };
                let index = node.lsm.applied_index();
                let now = c.sched.now_ms();
                let value = node.get_at(key.as_bytes(), index).map_err(|e| e.to_string())?;
                let detail = format!("demo-local N{id} applied={index} key={key} observed={value:?}");
                c.history.push(LinEvent {
                    key: Bytes::from(key.clone()), kind: LinOpKind::Get,
                    invoke_ms: now, return_ms: now, outcome: LinOutcome::Ok(value),
                });
                Ok(detail)
            }
            Op::Put(key, _) | Op::Delete(key) | Op::Get(key) => {
                let Some(leader) = c.leader_id() else { return Ok("skipped no-leader".into()) };
                let k = Bytes::from(key.clone());
                match op {
                    Op::Put(_, v) => c.try_submit_single_key_write(k, Some(Bytes::from(v.clone())))?,
                    Op::Delete(_) => c.try_submit_single_key_write(k, None)?,
                    Op::Get(_) => c.try_submit_linearizable_read(k)?,
                    _ => unreachable!(),
                }
                Ok(format!("submitted N{leader} {op}"))
            }
            Op::Partition(ms) => {
                c.inject_random_partition(*ms);
                Ok(format!("partition duration={ms}"))
            }
            Op::Crash(id, ms) => {
                let already = c.crashed.contains(id);
                c.crash_node(*id, Some(*ms));
                Ok(format!("crash N{id} duration={ms} already-down={already}"))
            }
            Op::Pause(id, ms) => {
                c.pause_node(*id, *ms);
                Ok(format!("pause N{id} duration={ms} active={}", c.paused.contains(id)))
            }
            Op::Compact => {
                let (id, done) = c.try_random_compaction()?;
                Ok(format!("compact N{id} done={done}"))
            }
            Op::Gc => {
                let Some(id) = c.leader_id() else { return Ok("gc no-leader".into()) };
                let node = c.nodes.get_mut(&id).unwrap();
                let floor = node.lsm.applied_index().saturating_sub(15);
                if floor <= node.lsm.gc_floor() {
                    return Ok(format!("gc N{id} unchanged"));
                }
                let index = node.propose(RaftCommand::AdvanceGcFloor(floor)).map_err(|e| e.to_string())?;
                Ok(format!("gc N{id} floor={floor} index={index}"))
            }
        }
    }
}

fn classify(history: &[LinEvent]) -> Verdict {
    match check_history(history) {
        Ok(()) => Verdict::Passed,
        Err(CheckFailure::Inconclusive(detail)) => Verdict::Inconclusive(detail),
        Err(CheckFailure::Violation { key, message }) => {
            // Include all data and answers for the offending key. A reducer
            // cannot replace the observed stale read with an unrelated failure.
            let mut signature = format!("linearizability {key:?}");
            for op in history.iter().filter(|e| e.key == key) {
                write!(signature, " {:?}={:?}", op.kind, op.outcome).unwrap();
            }
            Verdict::Failure { key: Some(key), signature, detail: message }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unexpected_storage_error_stops_at_first_bad_event_and_requires_exact_replay() {
        let plan = Plan::generate(125, 5, 22, Mode::Normal).unwrap();
        let fail = |sync: bool| {
            let cluster = SimCluster::new(125, 5, ChaosProfile::Medium, 30);
            for fs in cluster.filesystems.values() {
                if sync {
                    fs.inject_next_sync_eio();
                } else {
                    fs.inject_next_write_eio(true);
                }
            }
            plan.execute_on(cluster).0
        };
        let failed = fail(true);
        let source = failed.source();
        assert!(source.contains("FAIL schedule"));
        assert!(source.contains("injected sync_data EIO"));
        assert!(!source.contains("round 22 start="));
        assert!(failed == fail(true));
        assert!(!failed.same_failure(&fail(false)));
        // This test-only external fault was not included in the plan. Replaying
        // the normal seed alone must report divergence, never certify failure.
        assert!(replay(&source).is_err());
    }
}
