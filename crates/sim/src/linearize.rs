use std::collections::{BTreeMap, BTreeSet};

use bytes::Bytes;

const MAX_SEARCH_STEPS: usize = 50_000;

struct SearchBudgetExceeded;

/// Single-key operation kind recorded for Porcupine-style linearizability verification.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LinOpKind {
    Get,
    Put(Bytes),
    Delete,
}

/// Three-state operation outcome (`docs/spec.md` §8.3).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LinOutcome {
    /// Confirmed completed. For `Get`, carries the observed value (`None` = absent).
    Ok(Option<Bytes>),
    /// Confirmed not committed (e.g. `TxnAborted`, `NotLeader`).
    DefiniteFail,
    /// Network partition / crash / timeout left commit status indeterminate.
    /// The checker allows unknown writes to take effect at any time >= `invoke_ms` or not at all.
    Unknown,
}

#[derive(Clone, Debug)]
pub struct LinEvent {
    pub key: Bytes,
    pub kind: LinOpKind,
    pub invoke_ms: u64,
    pub return_ms: u64,
    pub outcome: LinOutcome,
}

/// Verifies linearizability of a single-key history by decomposing per key (Porcupine-style).
/// Returns an error for both a proven violation and an inconclusive, budget-limited search.
pub fn check_linearizability(history: &[LinEvent]) -> Result<(), String> {
    check_history(history).map_err(|e| match e {
        CheckFailure::Violation { message, .. } | CheckFailure::Inconclusive(message) => message,
    })
}

/// A replay reducer must never accept a budget timeout in place of a counterexample.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CheckFailure {
    Violation { key: Bytes, message: String },
    Inconclusive(String),
}

pub fn check_history(history: &[LinEvent]) -> Result<(), CheckFailure> {
    let mut by_key: BTreeMap<Bytes, Vec<LinEvent>> = BTreeMap::new();
    for ev in history {
        if matches!(ev.outcome, LinOutcome::DefiniteFail) {
            continue;
        }
        // Unknown reads can be ignored (they yield no observable constraint).
        if matches!(ev.kind, LinOpKind::Get) && matches!(ev.outcome, LinOutcome::Unknown) {
            continue;
        }
        by_key.entry(ev.key.clone()).or_default().push(ev.clone());
    }

    for (key, mut ops) in by_key {
        ops.sort_by_key(|o| (o.invoke_ms, o.return_ms));
        check_single_key(&key, &ops)?;
    }
    Ok(())
}

fn check_single_key(key: &Bytes, ops: &[LinEvent]) -> Result<(), CheckFailure> {
    if ops.is_empty() {
        return Ok(());
    }
    let n = ops.len();
    let effective_return: Vec<u64> = ops
        .iter()
        .map(|o| {
            if matches!(o.outcome, LinOutcome::Unknown) {
                u64::MAX
            } else {
                o.return_ms
            }
        })
        .collect();

    // Memoize failed prefixes and bound the number of recursive search steps per key.
    let mut visited: BTreeSet<(Vec<bool>, Option<Bytes>)> = BTreeSet::new();
    let mut used = vec![false; n];
    let mut steps = 0usize;

    match search(
        ops,
        &effective_return,
        &mut used,
        None,
        &mut visited,
        &mut steps,
    ) {
        Ok(true) => Ok(()),
        Ok(false) => Err(CheckFailure::Violation {
            key: key.clone(),
            message: format!(
                "Linearizability violated: no valid linearization for {n} ops ({steps} steps) on key {:?}",
                String::from_utf8_lossy(key)
            ),
        }),
        Err(SearchBudgetExceeded) => Err(CheckFailure::Inconclusive(format!(
            "Linearizability inconclusive: search budget of {MAX_SEARCH_STEPS} steps exhausted for {n} ops on key {:?}",
            String::from_utf8_lossy(key)
        ))),
    }
}

fn search(
    ops: &[LinEvent],
    eff_ret: &[u64],
    used: &mut [bool],
    state: Option<Bytes>,
    visited: &mut BTreeSet<(Vec<bool>, Option<Bytes>)>,
    steps: &mut usize,
) -> Result<bool, SearchBudgetExceeded> {
    if *steps >= MAX_SEARCH_STEPS {
        return Err(SearchBudgetExceeded);
    }
    *steps += 1;

    // Check if every definite (non-Unknown) operation has been scheduled.
    let mut min_ret = u64::MAX;
    let mut any_definite_left = false;
    for i in 0..ops.len() {
        if !used[i] && !matches!(ops[i].outcome, LinOutcome::Unknown) {
            any_definite_left = true;
            if eff_ret[i] < min_ret {
                min_ret = eff_ret[i];
            }
        }
    }
    if !any_definite_left {
        return Ok(true);
    }

    let memo_key = (used.to_vec(), state.clone());
    if visited.contains(&memo_key) {
        return Ok(false);
    }

    for i in 0..ops.len() {
        if used[i] {
            continue;
        }
        // Real-time order pruning: next op must be invocable on or before the earliest pending return.
        if ops[i].invoke_ms > min_ret {
            continue;
        }

        let next_state = match &ops[i].kind {
            LinOpKind::Get => {
                let LinOutcome::Ok(ref observed) = ops[i].outcome else {
                    continue;
                };
                if observed != &state {
                    continue;
                }
                state.clone()
            }
            LinOpKind::Put(val) => Some(val.clone()),
            LinOpKind::Delete => None,
        };

        used[i] = true;
        if search(ops, eff_ret, used, next_state, visited, steps)? {
            return Ok(true);
        }
        used[i] = false;
    }

    visited.insert(memo_key);
    Ok(false)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exhausted_budget_never_certifies_a_stale_read() {
        let write = LinEvent {
            key: Bytes::from("x"),
            kind: LinOpKind::Put(Bytes::from("1")),
            invoke_ms: 0,
            return_ms: 1,
            outcome: LinOutcome::Ok(None),
        };
        let mut history = vec![write; 13];
        history.push(LinEvent {
            key: Bytes::from("x"),
            kind: LinOpKind::Get,
            invoke_ms: 2,
            return_ms: 3,
            outcome: LinOutcome::Ok(None),
        });
        let exhausted = check_linearizability(&history).unwrap_err();
        assert!(exhausted.contains("inconclusive"), "{exhausted}");
        assert!(exhausted.contains("50000"));
        assert!(matches!(check_history(&history), Err(CheckFailure::Inconclusive(_))));

        // With one fewer write the same contradiction is provable within the budget.
        history.remove(0);
        let violation = check_linearizability(&history).unwrap_err();
        assert!(violation.contains("violated"), "{violation}");
    }

    #[test]
    fn detects_stale_read_after_completed_write() {
        let history = vec![
            LinEvent {
                key: Bytes::from("x"),
                kind: LinOpKind::Put(Bytes::from("1")),
                invoke_ms: 0,
                return_ms: 10,
                outcome: LinOutcome::Ok(None),
            },
            LinEvent {
                key: Bytes::from("x"),
                kind: LinOpKind::Get,
                invoke_ms: 11,
                return_ms: 20,
                outcome: LinOutcome::Ok(None), // stale read after Put finished!
            },
        ];
        assert!(check_linearizability(&history).is_err());
    }

    #[test]
    fn unknown_write_may_be_observed_or_ignored() {
        let history = vec![
            LinEvent {
                key: Bytes::from("x"),
                kind: LinOpKind::Put(Bytes::from("1")),
                invoke_ms: 0,
                return_ms: 5,
                outcome: LinOutcome::Unknown,
            },
            LinEvent {
                key: Bytes::from("x"),
                kind: LinOpKind::Get,
                invoke_ms: 6,
                return_ms: 10,
                outcome: LinOutcome::Ok(Some(Bytes::from("1"))),
            },
        ];
        assert!(check_linearizability(&history).is_ok());
    }
}
