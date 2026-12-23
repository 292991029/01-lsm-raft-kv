use std::fmt::{self, Write};

use lsm_raft_core::env::{DeterministicRng, SeededRng};

pub const MAX_ROUNDS: usize = 512;
pub const MAX_RECORD_BYTES: usize = 16 * 1024 * 1024;
const HEADER: &str = "raft-chaos 1";
const CONFIG: &str = "profile medium step-ms 60 snapshot 30";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
    Normal,
    DemoLocal(u64),
}

impl fmt::Display for Mode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Normal => write!(f, "normal"),
            Self::DemoLocal(id) => write!(f, "demo-local {id}"),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Op {
    Put(String, String),
    Delete(String),
    Get(String),
    Partition(u64),
    Crash(u64, u64),
    Pause(u64, u64),
    Compact,
    Gc,
}

impl fmt::Display for Op {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Put(k, v) => write!(f, "put {k} {v}"),
            Self::Delete(k) => write!(f, "delete {k}"),
            Self::Get(k) => write!(f, "get {k}"),
            Self::Partition(ms) => write!(f, "partition {ms}"),
            Self::Crash(id, ms) => write!(f, "crash {id} {ms}"),
            Self::Pause(id, ms) => write!(f, "pause {id} {ms}"),
            Self::Compact => write!(f, "compact"),
            Self::Gc => write!(f, "gc"),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Plan {
    pub(super) seed: u64,
    pub(super) nodes: usize,
    pub(super) mode: Mode,
    pub(super) ops: Vec<Op>,
}

impl Plan {
    pub fn seed(&self) -> u64 { self.seed }
    pub fn nodes(&self) -> usize { self.nodes }
    pub fn mode(&self) -> Mode { self.mode }
    pub fn rounds(&self) -> usize { self.ops.len() }

    fn validate(nodes: usize, rounds: usize, mode: Mode) -> Result<(), String> {
        if !matches!(nodes, 3 | 5) || !(1..=MAX_ROUNDS).contains(&rounds) {
            return Err(format!("节点数必须是 3 或 5，轮数范围为 1 到 {MAX_ROUNDS}"));
        }
        if let Mode::DemoLocal(id) = mode && !(1..=nodes as u64).contains(&id) {
            return Err("演示节点超出集群范围".into());
        }
        Ok(())
    }

    /// These are the Phase 4 workload draws. SimCluster owns a separate RNG
    /// for scheduling, partitions, compaction targets and disk faults.
    pub fn generate(seed: u64, nodes: usize, rounds: usize, mode: Mode) -> Result<Self, String> {
        Self::validate(nodes, rounds, mode)?;
        let mut rng = SeededRng::from_seed_u64(seed.wrapping_add(0xDEAD_BEEF));
        let mut ops = Vec::with_capacity(rounds);
        for step in 0..rounds {
            let op = match rng.gen_range(0..100) {
                0..=44 => {
                    let k = format!("k-{:02}", rng.gen_range(0..12));
                    if rng.gen_range(0..5) == 0 {
                        Op::Delete(k)
                    } else {
                        Op::Put(k, format!("v-{seed}-{step}"))
                    }
                }
                45..=67 => Op::Get(format!("k-{:02}", rng.gen_range(0..12))),
                68..=77 => Op::Partition(rng.gen_range(150..450)),
                78..=85 => Op::Crash(1 + rng.gen_range(0..nodes as u64), rng.gen_range(120..400)),
                86..=91 => Op::Pause(1 + rng.gen_range(0..nodes as u64), rng.gen_range(80..250)),
                92..=95 => Op::Compact,
                _ => Op::Gc,
            };
            ops.push(op);
        }
        Ok(Self { seed, nodes, mode, ops })
    }

    pub fn normal(&self) -> Self {
        Self { mode: Mode::Normal, ..self.clone() }
    }

    pub fn subset(&self, indices: &[usize]) -> Result<Self, String> {
        if indices.is_empty() || indices.windows(2).any(|p| p[0] >= p[1])
            || indices[0] == 0 || indices[indices.len() - 1] > self.rounds()
        {
            return Err("操作子序列为空或顺序无效".into());
        }
        Ok(Self {
            seed: self.seed, nodes: self.nodes, mode: self.mode,
            ops: indices.iter().map(|i| self.ops[*i - 1].clone()).collect(),
        })
    }

    pub(super) fn source(&self) -> String {
        let mut s = format!(
            "{HEADER}\nseed {}\nnodes {}\n{CONFIG}\nmode {}\nrounds {}\n",
            self.seed, self.nodes, self.mode, self.rounds()
        );
        for op in &self.ops {
            writeln!(s, "op {op}").unwrap();
        }
        s.push_str("-- observed --\n");
        s
    }

    /// Only the explicit script is executable. Never use the recorded outcome
    /// or recorded schedule as an instruction to the simulation.
    pub(super) fn parse(source: &str) -> Result<Self, String> {
        if source.len() > MAX_RECORD_BYTES {
            return Err("记录超过 16 MiB".into());
        }
        let mut lines = source.lines();
        let number = |s: &str| s.parse::<u64>().map_err(|_| "期望无符号整数");
        if lines.next() != Some(HEADER) {
            return Err("只支持 raft-chaos 1".into());
        }
        let seed = number(lines.next().and_then(|s| s.strip_prefix("seed ")).ok_or("缺少 seed")?)?;
        let nodes = lines.next().and_then(|s| s.strip_prefix("nodes "))
            .and_then(|s| s.parse::<usize>().ok()).ok_or("节点数无效")?;
        if lines.next() != Some(CONFIG) {
            return Err("仿真参数与此版重放器不兼容".into());
        }
        let mode = match lines.next() {
            Some("mode normal") => Mode::Normal,
            Some(s) => Mode::DemoLocal(number(s.strip_prefix("mode demo-local ").ok_or("模式无效")?)?),
            None => return Err("缺少模式".into()),
        };
        let rounds = lines.next().and_then(|s| s.strip_prefix("rounds "))
            .and_then(|s| s.parse::<usize>().ok()).ok_or("轮数无效")?;
        Self::validate(nodes, rounds, mode)?;
        let bounded = |s: &str, max: u64| {
            let n = number(s)?;
            if (1..=max).contains(&n) { Ok(n) } else { Err("数值超出范围") }
        };
        let token = |s: &str| {
            if s.len() <= 64 && s.bytes().all(|b| b.is_ascii_alphanumeric() || b"_-./".contains(&b)) {
                Ok(s.to_owned())
            } else {
                Err("键值格式无效")
            }
        };
        let mut ops = Vec::with_capacity(rounds);
        for i in 0..rounds {
            let command = lines.next().ok_or("操作序列被截断")?;
            let tokens = command.split_whitespace().take(5).collect::<Vec<_>>();
            let op = match tokens.as_slice() {
                ["op", "put", k, v] => Op::Put(token(k)?, token(v)?),
                ["op", "delete", k] => Op::Delete(token(k)?),
                ["op", "get", k] => Op::Get(token(k)?),
                ["op", "partition", ms] => Op::Partition(bounded(ms, 450)?),
                ["op", "crash", id, ms] => Op::Crash(bounded(id, nodes as u64)?, bounded(ms, 400)?),
                ["op", "pause", id, ms] => Op::Pause(bounded(id, nodes as u64)?, bounded(ms, 250)?),
                ["op", "compact"] => Op::Compact,
                ["op", "gc"] => Op::Gc,
                _ => return Err(format!("第 {} 轮操作无效", i + 1)),
            };
            ops.push(op);
        }
        if lines.next() != Some("-- observed --") {
            return Err("缺少仿真观测段".into());
        }
        Ok(Self { seed, nodes, mode, ops })
    }
}
