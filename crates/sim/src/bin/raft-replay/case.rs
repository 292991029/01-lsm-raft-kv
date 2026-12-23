use std::fmt::{self, Write};

pub const DEMO: &str = include_str!("../../../../../examples/replica-gap.raft");

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Action {
    Put(String, String),
    Delete(String),
    Get(String),
    Probe(u64, String),
    Wait(u64),
    Isolate(u64),
    Heal,
    Crash(u64),
    Restart(u64),
}

impl fmt::Display for Action {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Put(k, v) => write!(f, "put {k} {v}"),
            Self::Delete(k) => write!(f, "delete {k}"),
            Self::Get(k) => write!(f, "get {k}"),
            Self::Probe(n, k) => write!(f, "probe {n} {k}"),
            Self::Wait(ms) => write!(f, "wait {ms}"),
            Self::Isolate(n) => write!(f, "isolate {n}"),
            Self::Heal => write!(f, "heal"),
            Self::Crash(n) => write!(f, "crash {n}"),
            Self::Restart(n) => write!(f, "restart {n}"),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Case {
    pub seed: u64,
    pub nodes: usize,
    pub local_demo: bool,
    pub actions: Vec<Action>,
}

impl Case {
    pub fn parse(source: &str) -> Result<Self, String> {
        let mut lines = source.trim_start_matches('\u{feff}').lines().enumerate().filter_map(|(i, s)| {
            let line = s.split('#').next()?.trim();
            (!line.is_empty()).then_some((i + 1, line))
        });
        let mut header = |name: &str| -> Result<&str, String> {
            lines.next()
                .and_then(|(_, s)| s.strip_prefix(name))
                .map(str::trim)
                .ok_or_else(|| format!("用例头需要 {name}"))
        };
        if header("raft-case ")? != "1" {
            return Err("只支持 raft-case 1".into());
        }
        let seed = header("seed ")?.parse().map_err(|_| "seed 必须是 u64")?;
        let nodes = match header("nodes ")? {
            "3" => 3,
            "5" => 5,
            _ => return Err("nodes 只支持 3 或 5".into()),
        };
        let local_demo = match header("mode ")? {
            "local-demo" => true,
            "safe" => false,
            _ => return Err("mode 必须为 safe 或 local-demo".into()),
        };
        let mut actions = Vec::new();
        for (i, line) in lines {
            let token = |s: &str| {
                if s.len() <= 64 && s.bytes().all(|b| b.is_ascii_alphanumeric() || b"_-./".contains(&b)) {
                    Ok(s.to_owned())
                } else {
                    Err(format!("第 {i} 行的键或值不符合格式"))
                }
            };
            let number = |s: &str, limit: u64| s.parse::<u64>().ok()
                .filter(|v| (1..=limit).contains(v))
                .ok_or_else(|| format!("第 {i} 行的数字必须在 1 到 {limit} 之间"));
            let id = |s: &str| number(s, nodes as u64);
            actions.push(match line.split_whitespace().collect::<Vec<_>>().as_slice() {
                ["put", k, v] => Action::Put(token(k)?, token(v)?),
                ["delete", k] => Action::Delete(token(k)?),
                ["get", k] => Action::Get(token(k)?),
                ["probe", n, k] => Action::Probe(id(n)?, token(k)?),
                ["wait", ms] => Action::Wait(number(ms, 3000)?),
                ["isolate", n] => Action::Isolate(id(n)?),
                ["heal"] => Action::Heal,
                ["crash", n] => Action::Crash(id(n)?),
                ["restart", n] => Action::Restart(id(n)?),
                _ => return Err(format!("第 {i} 行不是有效操作")),
            });
            if actions.len() > 64 {
                return Err("用例最多支持 64 步".into());
            }
        }
        if actions.is_empty() {
            return Err("用例至少需要一步".into());
        }
        Ok(Self { seed, nodes, local_demo, actions })
    }

    pub fn source(&self) -> String {
        let mode = if self.local_demo { "local-demo" } else { "safe" };
        let mut s = format!("raft-case 1\nseed {}\nnodes {}\nmode {mode}\n", self.seed, self.nodes);
        for action in &self.actions {
            writeln!(s, "{action}").unwrap();
        }
        s
    }

    pub fn safe(&self) -> Self {
        Self { local_demo: false, ..self.clone() }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn case_round_trip_and_bounded_syntax() {
        let case = Case::parse(DEMO).unwrap();
        assert_eq!(Case::parse(&case.source()).unwrap(), case);
        let header = "raft-case 1\nseed 1\nnodes 3\nmode safe\n";
        for line in ["", "probe 4 k", "wait 0", "wait 3001", "drop", "put k </script>"] {
            assert!(Case::parse(&format!("{header}{line}")).is_err());
        }
        assert!(Case::parse(&format!("{header}{}", "heal\n".repeat(65))).is_err());
        assert!(Case::parse(&DEMO.replace("local-demo", "unexpected")).is_err());
    }
}
