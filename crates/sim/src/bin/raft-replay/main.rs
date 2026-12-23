mod case;
mod chaos;
mod reduce;
mod report;
mod runner;

use std::env;
use std::fs::{self, File};
use std::io::Read;
use std::path::Path;
use std::process::ExitCode;

use case::{Case, DEMO};
use reduce::analyze;
use lsm_raft_sim::chaos::MAX_RECORD_BYTES;

const HELP: &str = "raft-replay demo [--out 新目录]
raft-replay run 用例.raft [--out 新目录]
raft-replay shrink 用例.raft [--out 新目录]
raft-replay capture 种子 节点数 轮数 [--demo-local 节点号] --out 新目录
raft-replay verify 混沌记录.raft [--out 新目录]

demo 运行隔离副本直读演示。capture 录制实际 Phase 4 操作与调度。
run 重放，shrink 自动缩减并复核，verify 只接受精确复现的混沌测试失败。
run 和 capture 的退出码为 0（通过）、1（证实失败）、2（无效或未判定）。";

fn new_output(dir: &str) -> Result<&Path, String> {
    let path = Path::new(dir);
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).map_err(|e| e.to_string())?;
    }
    fs::create_dir(path).map_err(|e| format!("请指定新的输出目录 {dir}，{e}"))?;
    Ok(path)
}

fn cli(mut args: Vec<String>) -> Result<u8, String> {
    let out = if args.len() >= 2 && args[args.len() - 2] == "--out" {
        let dir = args.pop();
        args.pop();
        dir
    } else {
        None
    };
    let (case, shrink) = match args.as_slice() {
        [] => { println!("{HELP}"); return Ok(0); }
        [mode] if mode == "--help" || mode == "-h" => { println!("{HELP}"); return Ok(0); }
        [mode] if mode == "demo" => (Case::parse(DEMO)?, true),
        [mode, cfg @ ..] if mode == "capture" => return chaos::capture(cfg, out),
        [mode, path] if matches!(mode.as_str(), "run" | "shrink" | "verify") => {
            let mut source = String::new();
            let file = File::open(path).map_err(|e| format!("{path} {e}"))?;
            file.take(MAX_RECORD_BYTES as u64 + 1)
                .read_to_string(&mut source).map_err(|e| e.to_string())?;
            if mode == "verify" || source.trim_start_matches('\u{feff}').starts_with("raft-chaos ") {
                return chaos::execute(mode, &source, out);
            }
            if source.len() > 65536 {
                return Err("用例文件上限为 64 KiB".into());
            }
            (Case::parse(&source)?, mode == "shrink")
        }
        _ => return Err(HELP.into()),
    };
    let report = analyze(&case, shrink)?;
    println!("seed={} · {} 节点 · 每条输出轨迹均已重复验证", case.seed, case.nodes);
    for item in &report.runs {
        let n = item.case.actions.len();
        let status = if let Some(w) = &item.trace.witness {
            let via = if w.local { "演示直读" } else { "ReadIndex" };
            format!("证实读异常 · {via} N{} {} 应为 {}，实读 {}",
                w.reader, w.key, runner::shown(w.expected.as_ref()), runner::shown(w.observed.as_ref()))
        } else {
            "通过".to_owned()
        };
        println!("{} · {n} 步 · {status}", item.tag);
    }
    if shrink {
        println!("尝试 {} 个候选，舍弃 {} 个无效或未判定场景，保留原步骤 {:?}",
            report.stats.trials, report.stats.invalid, report.runs[1].original_steps);
    }
    if let Some(dir) = out {
        let path = new_output(&dir)?;
        for item in &report.runs {
            fs::write(path.join(format!("{}.raft", item.tag)), item.case.source())
                .map_err(|e| e.to_string())?;
        }
        let html = path.join("replay.html");
        fs::write(&html, report::render(&report)).map_err(|e| e.to_string())?;
        println!("离线重放 {}", html.display());
    }
    Ok(u8::from(!shrink && report.runs[0].trace.witness.is_some()))
}

fn main() -> ExitCode {
    match cli(env::args().skip(1).collect()) {
        Ok(code) => ExitCode::from(code),
        Err(e) => {
            eprintln!("未生成已验证结果。{e}");
            ExitCode::from(2)
        }
    }
}
