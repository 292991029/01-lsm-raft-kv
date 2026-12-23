use std::collections::BTreeMap;

use bytes::Bytes;
use lsm_raft_sim::linearize::{CheckFailure, check_history};
use lsm_raft_sim::{ChaosProfile, LinEvent, LinOpKind, LinOutcome, NetFaultConfig, SimCluster};

use super::case::{Action, Case};

type Rows = BTreeMap<String, String>;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Replica {
    pub id: u64,
    pub role: String,
    pub term: u64,
    pub last: u64,
    pub committed: u64,
    pub applied: u64,
    pub snapshot: u64,
    pub rows: Rows,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Frame {
    pub time: u64,
    pub action: String,
    pub detail: String,
    pub split: Option<u64>,
    pub dropped: u64,
    pub delivered: u64,
    pub nodes: Vec<Replica>,
    pub key: Option<String>,
    pub failed: bool,
}

/// Keep the exact read and fault context, not just "some test failed".
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Witness {
    pub key: String,
    pub reader: u64,
    pub local: bool,
    pub split: Option<u64>,
    pub expected: Option<String>,
    pub observed: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Trace {
    pub frames: Vec<Frame>,
    pub witness: Option<Witness>,
}

struct Runner {
    cluster: SimCluster,
    split: Option<u64>,
    acknowledged: Rows,
    trace: Trace,
}

fn text(bytes: &Bytes) -> Result<String, String> {
    std::str::from_utf8(bytes).map(str::to_owned).map_err(|_| "读取到了非 UTF-8 数据".into())
}

pub fn shown(value: Option<&String>) -> &str {
    value.map_or("∅", String::as_str)
}

impl Runner {
    fn capture(&mut self, action: &str, detail: String, key: Option<&str>, failed: bool) -> Result<(), String> {
        let mut nodes = Vec::new();
        let c = &self.cluster;
        for &id in &c.node_ids {
            let Some(node) = c.nodes.get(&id) else {
                nodes.push(Replica {
                    id, role: "Offline".into(), term: 0, last: 0, committed: 0,
                    applied: 0, snapshot: 0, rows: Rows::new(),
                });
                continue;
            };
            let mut rows = Rows::new();
            // Case tokens are restricted to ASCII. Exclude the persistent system keys.
            for (k, v) in node.scan_at(b"", &[0xff], u64::MAX).map_err(|e| e.to_string())? {
                rows.insert(text(&k)?, text(&v)?);
            }
            let log = node.raft.log();
            nodes.push(Replica {
                id, role: format!("{:?}", node.raft.role()), term: node.raft.term(),
                last: log.last_index(), committed: log.committed_index,
                applied: node.lsm.applied_index(), snapshot: log.snapshot_index, rows,
            });
        }
        self.trace.frames.push(Frame {
            time: c.sched.now_ms(), action: action.into(), detail, split: self.split,
            dropped: c.net.dropped_packets, delivered: c.net.delivered_packets,
            nodes, key: key.map(str::to_owned), failed,
        });
        Ok(())
    }

    fn restart(&mut self, id: u64) -> Result<(), String> {
        if !self.cluster.crashed.contains(&id) {
            return Err(format!("N{id} 未宕机"));
        }
        let now = self.cluster.sched.now_ms();
        self.cluster.restart_node(id, now, now)
    }

    // Synchronous operations make the acknowledged-value oracle independent of Raft.
    // A timed-out or aborted operation makes this candidate invalid for reduction.
    fn client_op(&mut self, op: &Action, key: &str, local_demo: bool) -> Result<(), String> {
        let c = &mut self.cluster;
        let start = c.history.len();
        let key_bytes = Bytes::copy_from_slice(key.as_bytes());
        let leader = c.leader_id().ok_or("没有可用主节点")?;
        let mut reader = leader;
        let mut local = false;
        match op {
            Action::Put(_, val) => c.try_submit_single_key_write(key_bytes, Some(Bytes::from(val.clone())))?,
            Action::Delete(_) => c.try_submit_single_key_write(key_bytes, None)?,
            Action::Get(_) => c.try_submit_linearizable_read(key_bytes)?,
            Action::Probe(id, _) => {
                let node = c.nodes.get(id).ok_or("被探测节点已宕机")?;
                if local_demo {
                    // The only intentionally unsafe operation. Read the actual replica's
                    // applied state and record its real answer, without modifying Raft.
                    local = true;
                    reader = *id;
                    let now = c.sched.now_ms();
                    let answer = node.get_at(&key_bytes, node.lsm.applied_index())
                        .map_err(|e| e.to_string())?;
                    c.history.push(LinEvent {
                        key: key_bytes, kind: LinOpKind::Get, invoke_ms: now,
                        return_ms: now, outcome: LinOutcome::Ok(answer),
                    });
                } else {
                    c.try_submit_linearizable_read(key_bytes)?;
                }
            }
            _ => unreachable!(),
        };
        c.step_for_ms(120)?;
        let [event] = &c.history[start..] else {
            return Err("请求在 120 ms 内未得到唯一确定答复".into());
        };
        let LinOutcome::Ok(value) = &event.outcome else {
            return Err("请求中止或结果未知".into());
        };
        if event.key.as_ref() != key.as_bytes() {
            return Err("响应与请求键不匹配".into());
        }
        let mut failed = false;
        let detail = match op {
            Action::Put(_, v) => {
                self.acknowledged.insert(key.into(), v.clone());
                format!("主节点 N{leader} 已确认写入 {key} = {v}。")
            }
            Action::Delete(_) => {
                self.acknowledged.remove(key);
                format!("主节点 N{leader} 已确认删除 {key}。")
            }
            _ => {
                let expected = self.acknowledged.get(key).cloned();
                let observed = value.as_ref().map(text).transpose()?;
                let via = if local { "演示直读" } else { "ReadIndex" };
                let detail = format!(
                    "{via} · N{reader} 读取 {key} 得到 {}，最近确认值为 {}。",
                    shown(observed.as_ref()), shown(expected.as_ref())
                );
                failed = expected != observed;
                if failed && self.trace.witness.is_none() {
                    // Compare only the first offending prefix. Unrelated failures or
                    // inconclusive searches cannot serve as a witness.
                    match check_history(&c.history) {
                        Err(CheckFailure::Violation { key: k, .. }) if k == event.key => {}
                        other => return Err(format!("该读数未获线性一致性校验器证实 {other:?}")),
                    }
                    self.trace.witness = Some(Witness {
                        key: key.into(), reader, local, split: self.split, expected, observed,
                    });
                }
                detail
            }
        };
        self.capture(&op.to_string(), detail, Some(key), failed)
    }

    fn step(&mut self, op: &Action, local_demo: bool) -> Result<(), String> {
        let detail = match op {
            Action::Put(k, _) | Action::Delete(k) | Action::Get(k) | Action::Probe(_, k) => {
                return self.client_op(op, k, local_demo);
            }
            Action::Wait(ms) => {
                self.cluster.step_for_ms(*ms)?;
                format!("推进仿真时钟 {ms} ms，处理选举、心跳和消息。")
            }
            Action::Crash(id) => {
                if self.cluster.crashed.contains(id) {
                    return Err(format!("N{id} 已宕机"));
                }
                self.cluster.crash_node(*id, None);
                format!("N{id} 宕机，模拟磁盘执行掉电恢复规则。")
            }
            Action::Restart(id) => {
                self.restart(*id)?;
                format!("N{id} 从模拟磁盘重启，等待日志追赶。")
            }
            Action::Isolate(id) => {
                if self.split.is_some() || !self.cluster.nodes.contains_key(id) {
                    return Err("只能隔离在线节点，且不能嵌套分区".into());
                }
                let peers: Vec<_> = self.cluster.node_ids.iter().copied().filter(|n| n != id).collect();
                self.cluster.net.partition_groups(&[*id], &peers);
                self.split = Some(*id);
                format!("切断 N{id} 与其他节点之间的新消息，已在途的消息仍可到达。")
            }
            Action::Heal => {
                self.split.take().ok_or("没有可恢复的分区")?;
                self.cluster.net.heal_all();
                "网络重新连通，副本仍需等待后续消息才能追平。".into()
            }
        };
        self.capture(&op.to_string(), detail, None, false)
    }
}

pub fn run(case: &Case) -> Result<Trace, String> {
    if case.actions.is_empty() {
        return Err("空场景不能用于校验".into());
    }
    let mut runner = Runner {
        cluster: SimCluster::new(case.seed, case.nodes, ChaosProfile::Light, 12),
        split: None, acknowledged: Rows::new(),
        trace: Trace { frames: Vec::new(), witness: None },
    };
    runner.cluster.net_cfg = NetFaultConfig::clean();
    runner.cluster.step_for_ms(500)?;
    let leader = runner.cluster.leader_id().ok_or("初始化未选出主节点")?;
    runner.capture("初始化", format!("集群完成首次选举，N{leader} 当选主节点。"), None, false)?;
    for (i, action) in case.actions.iter().enumerate() {
        runner.step(action, case.local_demo)
            .map_err(|e| format!("第 {} 步「{action}」未判定，{e}", i + 1))?;
    }
    // Always close the run with a separate, non-removable recovery checkpoint.
    runner.cluster.net.heal_all();
    runner.split = None;
    for id in runner.cluster.crashed.clone() {
        runner.restart(id)?;
    }
    runner.cluster.step_for_ms(1000)?;
    runner.capture("恢复核对", "恢复所有节点与网络，等待 1,000 ms。各副本的应用索引和完整用户数据已一致。".into(), None, false)?;
    let nodes = &runner.trace.frames.last().unwrap().nodes;
    if nodes.iter().any(|n| n.role == "Offline" || n.applied != nodes[0].applied
        || n.applied != n.committed || n.rows != runner.acknowledged)
    {
        return Err("恢复后副本未追平或用户数据与已确认写入不符，无法完成核对".into());
    }
    match (check_history(&runner.cluster.history), &runner.trace.witness) {
        (Ok(()), None) => {}
        (Err(CheckFailure::Violation { key, .. }), Some(w)) if key.as_ref() == w.key.as_bytes() => {}
        (status, _) => return Err(format!("完整历史没有得到相同判定 {status:?}")),
    }
    Ok(runner.trace)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn five_nodes_expose_a_real_stale_value_after_delete() {
        let mut case = Case::parse("raft-case 1\nseed 8\nnodes 5\nmode local-demo\nput k old").unwrap();
        let initial = run(&case).unwrap();
        let follower = initial.frames[1].nodes.iter()
            .find(|n| n.role == "Follower").unwrap().id;
        case.actions.extend([
            Action::Isolate(follower), Action::Delete("k".into()),
            Action::Probe(follower, "k".into()),
        ]);
        let trace = run(&case).unwrap();
        let w = trace.witness.unwrap();
        assert_eq!(w.expected, None);
        assert_eq!(w.observed.as_deref(), Some("old"));
        assert!(trace.frames.last().unwrap().nodes.iter().all(|n| n.rows.is_empty()));
        assert!(run(&case.safe()).unwrap().witness.is_none());
    }

    #[test]
    fn immediate_durability_error_is_not_a_successful_operation() {
        let mut cluster = SimCluster::new(303, 3, ChaosProfile::Light, 12);
        cluster.net_cfg = NetFaultConfig::clean();
        cluster.step_for_ms(500).unwrap();
        let leader = cluster.leader_id().unwrap();
        cluster.filesystems[&leader].inject_next_write_eio(false);
        let result = cluster.try_submit_single_key_write(Bytes::from("k"), Some(Bytes::from("v")));
        assert!(result.unwrap_err().contains("process_ready"));
        assert!(cluster.history.is_empty());
    }
}
