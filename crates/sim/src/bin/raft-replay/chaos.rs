use std::path::Path;

use lsm_raft_sim::chaos::{Mode, Plan, Recording, Verdict, replay};

use super::{new_output, reduce::minimize};

pub fn capture(args: &[String], out: Option<String>) -> Result<u8, String> {
    let [seed, nodes, rounds, mode @ ..] = args else {
        return Err("capture 需要种子、节点数和轮数".into());
    };
    let mode = match mode {
        [] => Mode::Normal,
        [flag, id] if flag == "--demo-local" => Mode::DemoLocal(id.parse().map_err(|_| "节点无效")?),
        _ => return Err("演示直读参数应为 --demo-local 节点号".into()),
    };
    let plan = Plan::generate(
        seed.parse().map_err(|_| "种子无效")?,
        nodes.parse().map_err(|_| "节点数无效")?,
        rounds.parse().map_err(|_| "轮数无效")?,
        mode,
    )?;
    let dir = out.ok_or("capture 需要 --out 新目录")?;
    let record = plan.execute().0;
    let path = new_output(&dir)?;
    save(path, "original", &record)?;
    display(&record);
    if let Mode::DemoLocal(_) = mode {
        let reference = plan.normal().execute().0;
        save(path, "control", &reference)?;
        display(&reference);
    }
    Ok(status(&record))
}

fn save(dir: &Path, name: &str, recording: &Recording) -> Result<(), String> {
    let path = dir.join(format!("{name}.raft"));
    recording.write_new(&path).map_err(|e| e.to_string())?;
    println!("记录 {}", path.display());
    Ok(())
}

fn display(record: &Recording) {
    let label = match record.plan.mode() {
        Mode::Normal => "正常 ReadIndex 路径",
        Mode::DemoLocal(_) => "演示故障 · 明确启用了副本直读",
    };
    println!(
        "{label} · seed={} nodes={} rounds={} mode={}\n{}",
        record.plan.seed(), record.plan.nodes(), record.plan.rounds(),
        record.plan.mode(), record.verdict
    );
}

fn status(record: &Recording) -> u8 {
    match record.verdict {
        Verdict::Passed => 0,
        Verdict::Failure { .. } => 1,
        Verdict::Inconclusive(_) => 2,
    }
}

fn verified_control(record: &Recording) -> Result<Option<Recording>, String> {
    if record.plan.mode() == Mode::Normal {
        return Ok(None);
    }
    let plan = record.plan.normal();
    let reference = plan.execute().0;
    if reference.verdict != Verdict::Passed || reference != plan.execute().0 {
        return Err("正常 ReadIndex 对照未能稳定通过".into());
    }
    if record.control_round(&reference).is_none() {
        return Err("正常对照缺少同一轮已完成且与此前确认值一致的读取".into());
    }
    Ok(Some(reference))
}

pub fn execute(command: &str, source: &str, out: Option<String>) -> Result<u8, String> {
    let original = replay(source)?;
    println!("显式操作、实际调度、节点状态、客户端历史和判定完全匹配。");
    display(&original);
    let mut files = vec![("original", &original)];
    let reduced;
    let control;
    let reduced_control;
    if command != "run" {
        if !matches!(original.verdict, Verdict::Failure { .. }) {
            return Err("只接受已证实的失败，正常通过或未判定记录无法用于此操作".into());
        }
        if original.plan.execute().0 != original {
            return Err("两次仿真结果不同".into());
        }
        control = verified_control(&original)?;
        if let Some(reference) = &control {
            println!("相同工作负载的 ReadIndex 对照通过，第 {} 轮读取了已确认值。",
                original.control_round(reference).unwrap());
            files.push(("control", reference));
        }
        if command == "shrink" {
            let mut trials = 0;
            let indices = minimize((1..=original.plan.rounds()).collect(), |ids| {
                trials += 1;
                if trials > 512 {
                    return Err("超过 512 个候选，未完成缩减".into());
                }
                let plan = original.plan.subset(ids)?;
                let candidate = plan.execute().0;
                Ok(original.same_failure(&candidate)
                    && candidate == plan.execute().0
                    && verified_control(&candidate).is_ok())
            })?;
            reduced = original.plan.subset(&indices)?.execute().0;
            if !original.same_failure(&reduced) || reduced != reduced.plan.execute().0 {
                return Err("缩减结果未稳定保留同一异常".into());
            }
            files.push(("reduced", &reduced));
            reduced_control = verified_control(&reduced)?;
            if let Some(reference) = &reduced_control {
                files.push(("reduced-control", reference));
            }
            println!("尝试 {trials} 个候选 · 保留 {}/{} 轮 · 原轮次 {indices:?}",
                indices.len(), original.plan.rounds());
        }
    }
    if let Some(dir) = out {
        let path = new_output(&dir)?;
        for (tag, record) in files {
            save(path, tag, record)?;
        }
    }
    Ok(if command == "run" { status(&original) } else { 0 })
}
