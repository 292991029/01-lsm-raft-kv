use std::collections::BTreeMap;
use std::fmt::{self, Write};
use std::fs::{self, File};
use std::io::{self, Write as IoWrite};
use std::path::{Path, PathBuf};

use bytes::Bytes;
use lsm_raft_core::codec::crc32;

use super::{MAX_RECORD_BYTES, Mode, Plan};
use crate::cluster::ClusterEvent;
use crate::{LinEvent, LinOpKind, LinOutcome, SimCluster};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Verdict {
    Passed,
    Failure { key: Option<Bytes>, signature: String, detail: String },
    Inconclusive(String),
}

impl fmt::Display for Verdict {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Passed => write!(f, "PASS"),
            Self::Failure { signature, detail, .. } => write!(f, "FAIL {signature} | {detail}"),
            Self::Inconclusive(s) => write!(f, "INCONCLUSIVE {s}"),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Recording {
    pub plan: Plan,
    pub verdict: Verdict,
    pub(super) observations: String,
    pub(super) reads: BTreeMap<usize, ReadEvidence>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct ReadEvidence {
    key: Bytes,
    prior: Option<Bytes>,
    observed: Option<Bytes>,
}

impl Recording {
    /// A passing history may simply lack an answer. For local-read demos,
    /// demand that the same request completed in the ReadIndex control.
    pub fn control_round(&self, reference: &Recording) -> Option<usize> {
        let Verdict::Failure { key: Some(key), .. } = &self.verdict else { return None };
        if self.plan.mode == Mode::Normal || reference.plan != self.plan.normal()
            || reference.verdict != Verdict::Passed
        {
            return None;
        }
        self.reads.iter().find_map(|(&step, r)| {
            let normal = reference.reads.get(&step)?;
            (key == &r.key && r.prior != r.observed && normal.key == r.key
                && normal.prior == r.prior && normal.observed == r.prior).then_some(step)
        })
    }

    pub fn source(&self) -> String {
        let mut s = self.plan.source();
        s.push_str(&self.observations);
        s
    }

    pub fn same_failure(&self, other: &Recording) -> bool {
        self.plan.mode == other.plan.mode && self.plan.seed == other.plan.seed
            && self.plan.nodes == other.plan.nodes
            && matches!(
                (&self.verdict, &other.verdict),
                (Verdict::Failure { signature: a, .. }, Verdict::Failure { signature: b, .. }) if a == b
            )
    }

    pub fn write_new(&self, path: &Path) -> io::Result<()> {
        let bytes = self.source();
        if bytes.len() > MAX_RECORD_BYTES {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "记录超过重放上限"));
        }
        let mut file = File::create_new(path)?;
        file.write_all(bytes.as_bytes())?;
        file.sync_all()
    }

    /// Save before the integration test panics. Concurrent runs never overwrite evidence.
    pub fn export_unique(&self, dir: &Path) -> io::Result<PathBuf> {
        fs::create_dir_all(dir)?;
        let mode = match self.plan.mode {
            Mode::Normal => "normal".to_owned(),
            Mode::DemoLocal(id) => format!("demo-local-{id}"),
        };
        let prefix = format!("seed-{}-n{}-r{}-{mode}", self.plan.seed, self.plan.nodes, self.plan.rounds());
        for counter in 0..1000 {
            let path = dir.join(format!("{prefix}-{counter:03}.raft"));
            match self.write_new(&path) {
                Ok(()) => return Ok(path),
                Err(e) if e.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(e) => return Err(e),
            }
        }
        Err(io::Error::new(io::ErrorKind::AlreadyExists, "导出目录同名记录过多"))
    }
}

/// Replay requires exact agreement including the event where execution stopped.
/// A matching seed, a similarly worded exception or a different proof is insufficient.
pub fn replay(source: &str) -> Result<Recording, String> {
    if source.len() > MAX_RECORD_BYTES {
        return Err("记录超过 16 MiB".into());
    }
    let cleaned = source.trim_start_matches('\u{feff}').replace("\r\n", "\n");
    let plan = Plan::parse(&cleaned)?;
    let actual = plan.execute().0;
    let rendered = actual.source();
    if rendered != cleaned {
        let line = rendered.split_inclusive('\n').zip(cleaned.split_inclusive('\n'))
            .take_while(|(a, b)| a == b).count() + 1;
        return Err(format!("重放记录在第 {line} 行不一致，未确认相同结果"));
    }
    Ok(actual)
}

pub(super) fn event(log: &mut String, ms: u64, seq: u64, event: &ClusterEvent) {
    write!(log, "event {ms} {seq} ").unwrap();
    match event {
        ClusterEvent::Tick(id) => writeln!(log, "tick {id}"),
        ClusterEvent::NetDeliver(msg) => {
            // Wire tag follows the three u64 envelope fields. Use a compact
            // fingerprint rather than duplicating whole snapshot payloads.
            let bytes = msg.encode();
            writeln!(log, "rpc {}>{} term={} tag={} crc={:08x}",
                msg.from, msg.to, msg.term, bytes[24], crc32(&bytes))
        }
        ClusterEvent::RestartNode(id) => writeln!(log, "restart {id}"),
        ClusterEvent::ResumeNode(id) => writeln!(log, "resume {id}"),
        ClusterEvent::HealPartition => writeln!(log, "heal"),
    }.unwrap();
}

pub(super) fn state(log: &mut String, c: &SimCluster) {
    write!(log, "state t={} delivered={} dropped={} dup={} blocked=",
        c.sched.now_ms(), c.net.delivered_packets, c.net.dropped_packets, c.net.duplicated_packets).unwrap();
    for &a in &c.node_ids {
        for &b in &c.node_ids {
            if c.net.is_blocked(a, b) { write!(log, "{a}>{b},").unwrap(); }
        }
    }
    for &id in &c.node_ids {
        if let Some(node) = c.nodes.get(&id) {
            let raft = &node.raft;
            let pause = if c.paused.contains(&id) { "+paused" } else { "" };
            write!(log, " N{id}={:?}{pause}/{}/{}/{}/{}/{}", raft.role(), raft.term(),
                raft.log().last_index(), raft.log().committed_index,
                node.lsm.applied_index(), raft.log().snapshot_index).unwrap();
        } else {
            write!(log, " N{id}=down").unwrap();
        }
    }
    log.push('\n');
}

pub(super) fn history(
    log: &mut String,
    history: &[LinEvent],
    rounds: &BTreeMap<u64, usize>,
) -> BTreeMap<usize, ReadEvidence> {
    let mut reads = BTreeMap::new();
    for ev in history {
        writeln!(log, "client {} {} {:?} {:?} {:?}", ev.invoke_ms, ev.return_ms,
            ev.key, ev.kind, ev.outcome).unwrap();
        if let (LinOpKind::Get, LinOutcome::Ok(value), Some(&step)) =
            (&ev.kind, &ev.outcome, rounds.get(&ev.invoke_ms))
        {
            let prior = history.iter().rev().find(|w| {
                w.return_ms < ev.invoke_ms && w.key == ev.key
                    && !matches!(w.kind, LinOpKind::Get) && matches!(w.outcome, LinOutcome::Ok(_))
            }).and_then(|w| match &w.kind {
                LinOpKind::Put(v) => Some(v.clone()),
                _ => None,
            });
            reads.insert(step, ReadEvidence { key: ev.key.clone(), prior, observed: value.clone() });
        }
    }
    reads
}
