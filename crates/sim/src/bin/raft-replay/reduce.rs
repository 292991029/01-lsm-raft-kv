use super::case::{Action, Case};
use super::runner::{Trace, Witness, run};

#[derive(Default, Debug)]
pub struct Stats {
    pub trials: usize,
    pub invalid: usize,
    pub accepted: usize,
}

#[derive(Debug)]
pub struct Run {
    pub tag: &'static str,
    pub case: Case,
    pub trace: Trace,
    pub original_steps: Vec<usize>,
}

#[derive(Debug)]
pub struct Report {
    pub runs: Vec<Run>,
    pub stats: Stats,
}

fn repeat(case: &Case) -> Result<Trace, String> {
    let first = run(case)?;
    if first != run(case)? {
        return Err("相同输入的两次轨迹不一致".into());
    }
    Ok(first)
}

fn control(case: &Case) -> Result<Trace, String> {
    let trace = repeat(&case.safe())?;
    if trace.witness.is_some() {
        return Err("ReadIndex 对照组也出现异常".into());
    }
    Ok(trace)
}

impl Stats {
    fn reproduces(&mut self, case: &Case, target: &Witness) -> Result<bool, String> {
        if self.trials >= 512 {
            return Err("已达 512 个候选的上限，未完成缩减认证".into());
        }
        self.trials += 1;
        match run(case) {
            Err(_) => self.invalid += 1,
            Ok(first) if first.witness.as_ref() == Some(target) => {
                if run(case).as_ref() != Ok(&first) || (target.local && control(case).is_err()) {
                    self.invalid += 1;
                } else {
                    self.accepted += 1;
                    return Ok(true);
                }
            }
            Ok(_) => {}
        }
        Ok(false)
    }
}

/// Shared delta debugging for synchronous commands and asynchronous Phase 4 rounds.
/// At granularity n every one-step deletion is checked.
pub fn minimize(
    mut kept: Vec<usize>,
    mut accepts: impl FnMut(&[usize]) -> Result<bool, String>,
) -> Result<Vec<usize>, String> {
    let mut parts = 2;
    while kept.len() >= 2 {
        let size = kept.len().div_ceil(parts);
        let mut progress = false;
        for start in (0..kept.len()).step_by(size) {
            let mut remaining = kept.clone();
            remaining.drain(start..(start + size).min(kept.len()));
            if accepts(&remaining)? {
                kept = remaining;
                parts = parts.saturating_sub(1).max(2);
                progress = true;
                break;
            }
        }
        if !progress {
            if size == 1 {
                break;
            }
            parts = (parts * 2).min(kept.len());
        }
    }
    Ok(kept)
}

pub fn analyze(case: &Case, shrink: bool) -> Result<Report, String> {
    let trace = repeat(case)?;
    let original_steps: Vec<usize> = (1..=case.actions.len()).collect();
    let mut report = Report {
        runs: vec![Run { tag: "original", case: case.clone(), trace, original_steps }],
        stats: Stats::default(),
    };
    if !shrink {
        return Ok(report);
    }
    let target = report.runs[0].trace.witness.clone()
        .ok_or("原始用例通过了校验，没有可缩减的读异常")?;
    let healthy = target.local.then(|| control(case)).transpose()?;
    let mut kept = report.runs[0].original_steps.clone();
    loop {
        kept = minimize(kept, |ids| report.stats.reproduces(&subset(case, ids), &target))?;
        // A restart or a heal cannot stand alone. Try removing both ends together.
        let Some(smaller) = remove_fault_pair(case, &kept, &target, &mut report.stats)? else {
            break;
        };
        kept = smaller;
    }
    let reduced = subset(case, &kept);
    let trace = repeat(&reduced)?;
    if trace.witness.as_ref() != Some(&target) {
        return Err("缩减结果的读异常发生了变化".into());
    }
    report.runs.push(Run {
        tag: "reduced", case: reduced.clone(), trace, original_steps: kept.clone(),
    });
    if let Some(trace) = healthy {
        report.runs.push(Run {
            tag: "control", case: case.safe(), trace,
            original_steps: report.runs[0].original_steps.clone(),
        });
        report.runs.push(Run {
            tag: "reduced-control", case: reduced.safe(), trace: control(&reduced)?,
            original_steps: kept,
        });
    }
    Ok(report)
}

fn remove_fault_pair(
    case: &Case,
    kept: &[usize],
    target: &Witness,
    stats: &mut Stats,
) -> Result<Option<Vec<usize>>, String> {
    for (i, &first) in kept.iter().enumerate() {
        let end = match case.actions[first - 1] {
            Action::Crash(id) => Action::Restart(id),
            Action::Isolate(_) => Action::Heal,
            _ => continue,
        };
        if let Some(&last) = kept[i + 1..].iter().find(|&&j| case.actions[j - 1] == end) {
            let candidate = kept.iter().copied().filter(|&j| j != first && j != last).collect::<Vec<_>>();
            if stats.reproduces(&subset(case, &candidate), target)? {
                return Ok(Some(candidate));
            }
        }
    }
    Ok(None)
}

fn subset(case: &Case, kept: &[usize]) -> Case {
    Case {
        actions: kept.iter().map(|&i| case.actions[i - 1].clone()).collect(),
        ..case.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::case::{Action, DEMO};

    #[test]
    fn demo_is_reproducible_and_no_single_remaining_action_can_be_deleted() {
        let case = Case::parse(DEMO).unwrap();
        let report = analyze(&case, true).unwrap();
        assert_eq!(report.runs.len(), 4);
        let [original, reduced, control, reduced_control] = &report.runs[..] else { unreachable!() };
        let target = original.trace.witness.as_ref().unwrap();
        assert_eq!(target.expected.as_deref(), Some("2"));
        assert_eq!(target.observed.as_deref(), Some("8"));
        assert_eq!(target.split, Some(1));
        assert_eq!(reduced.trace.witness.as_ref(), Some(target));
        assert!(control.trace.witness.is_none() && reduced_control.trace.witness.is_none());
        assert!(reduced.case.actions.len() < case.actions.len());
        assert_eq!(reduced.original_steps, vec![1, 8, 10, 12]);
        assert!(report.stats.invalid > 0);
        for i in 0..reduced.case.actions.len() {
            let mut candidate = reduced.case.clone();
            candidate.actions.remove(i);
            assert!(!Stats::default().reproduces(&candidate, target).unwrap());
        }
        for item in &report.runs {
            assert_eq!(item.trace, run(&Case::parse(&item.case.source()).unwrap()).unwrap());
        }
    }

    #[test]
    fn rejects_different_values_invalid_steps_and_healthy_cases() {
        let mut case = Case::parse(DEMO).unwrap();
        let target = run(&case).unwrap().witness.unwrap();
        case.actions[0] = Action::Put("stock".into(), "9".into());
        let mut stats = Stats::default();
        assert!(!stats.reproduces(&case, &target).unwrap());
        assert!(analyze(&case.safe(), true).is_err());
        case.actions = vec![Action::Restart(1)];
        assert!(!stats.reproduces(&case, &target).unwrap());
        assert_eq!(stats.invalid, 1);
        assert_eq!(stats.accepted, 0);
    }
}
