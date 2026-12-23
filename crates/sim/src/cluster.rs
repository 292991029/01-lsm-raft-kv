use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use bytes::Bytes;
use lsm_raft_core::env::{DeterministicRng, FileSystem, SeededRng};
use lsm_raft_core::error::NodeId;
use lsm_raft_core::kv_node::KvNode;
use lsm_raft_core::mvcc::{IsolationLevel, TxnCommitPayload, TxnOutcome};
use lsm_raft_core::raft::{RaftCommand, RaftConfig, RaftMessage, ReadCtx};
use lsm_raft_core::storage::{CompactionProgress, LsmOptions};

use crate::diagnostics::ChaosProfile;
use crate::fs::SimFs;
use crate::invariants::RaftInvariantChecker;
use crate::linearize::{LinEvent, LinOpKind, LinOutcome};
use crate::net::{NetFaultConfig, SimNet};
use crate::scheduler::SimScheduler;

#[derive(Clone, Debug)]
pub enum ClusterEvent {
    Tick(NodeId),
    NetDeliver(RaftMessage),
    RestartNode(NodeId),
    ResumeNode(NodeId),
    HealPartition,
}

struct PendingClientWrite {
    key: Bytes,
    kind: LinOpKind,
    invoke_ms: u64,
}

struct PendingClientRead {
    node_id: NodeId,
    key: Bytes,
    invoke_ms: u64,
    confirmed_index: Option<u64>,
}

/// Deterministic multi-node Raft + MVCC + LSM cluster harness.
pub struct SimCluster {
    pub seed: u64,
    pub profile: ChaosProfile,
    pub node_ids: Vec<NodeId>,
    pub filesystems: BTreeMap<NodeId, Arc<SimFs>>,
    pub nodes: BTreeMap<NodeId, KvNode<SimFs, SeededRng>>,
    pub crashed: BTreeSet<NodeId>,
    pub paused: BTreeSet<NodeId>,
    pub net: SimNet,
    pub net_cfg: NetFaultConfig,
    pub sched: SimScheduler<ClusterEvent>,
    pub invariants: RaftInvariantChecker,
    pub history: Vec<LinEvent>,
    rng: SeededRng,
    raft_base_cfg: RaftConfig,
    lsm_opts: LsmOptions,
    next_client_seq: u64,
    next_read_ctx: ReadCtx,
    pending_writes: BTreeMap<(u64, u64), PendingClientWrite>,
    pending_reads: BTreeMap<ReadCtx, PendingClientRead>,
    pub total_committed: u64,
    pub total_aborted: u64,
    pub total_crashes: u64,
    pub total_reads_ok: u64,
    pub total_partitions: u64,
}

impl SimCluster {
    pub fn new(
        seed: u64,
        node_count: usize,
        profile: ChaosProfile,
        snapshot_threshold: u64,
    ) -> Self {
        assert!(node_count >= 1);
        let node_ids: Vec<NodeId> = (1..=(node_count as u64)).collect();
        let mut filesystems = BTreeMap::new();
        let mut nodes = BTreeMap::new();
        let mut lsm_opts = LsmOptions::for_sim();
        lsm_opts.memtable_size_bytes = 2 * 1024;
        lsm_opts.target_sst_size_bytes = 2 * 1024;
        lsm_opts.l0_compaction_trigger = 3;
        lsm_opts.l1_base_bytes = 4 * 1024;

        let mut raft_base_cfg = RaftConfig::for_sim(1, node_ids.clone());
        raft_base_cfg.snapshot_threshold_entries = snapshot_threshold;

        for &id in &node_ids {
            let fs = Arc::new(SimFs::new());
            let mut rcfg = raft_base_cfg.clone();
            rcfg.id = id;
            let node = KvNode::open(
                Arc::clone(&fs),
                rcfg,
                lsm_opts.clone(),
                SeededRng::from_seed_u64(seed.wrapping_mul(31).wrapping_add(id)),
                SeededRng::from_seed_u64(seed.wrapping_mul(97).wrapping_add(id)),
            )
            .expect("node open failed");
            filesystems.insert(id, fs);
            nodes.insert(id, node);
        }

        let mut sched = SimScheduler::new();
        for &id in &node_ids {
            sched.schedule_at(10, ClusterEvent::Tick(id));
        }

        Self {
            seed,
            profile,
            node_ids,
            filesystems,
            nodes,
            crashed: BTreeSet::new(),
            paused: BTreeSet::new(),
            net: SimNet::new(),
            net_cfg: NetFaultConfig::from_profile(profile),
            sched,
            invariants: RaftInvariantChecker::new(),
            history: Vec::new(),
            rng: SeededRng::from_seed_u64(seed.wrapping_add(0xABCD_1234)),
            raft_base_cfg,
            lsm_opts,
            next_client_seq: 1,
            next_read_ctx: 1,
            pending_writes: BTreeMap::new(),
            pending_reads: BTreeMap::new(),
            total_committed: 0,
            total_aborted: 0,
            total_crashes: 0,
            total_reads_ok: 0,
            total_partitions: 0,
        }
    }

    pub fn leader_id(&self) -> Option<NodeId> {
        self.nodes
            .iter()
            .filter(|(id, n)| {
                !self.crashed.contains(id) && !self.paused.contains(id) && n.is_leader()
            })
            .max_by_key(|(_, n)| n.raft.term())
            .map(|(id, _)| *id)
    }

    pub fn step_for_ms(&mut self, duration_ms: u64) -> Result<(), String> {
        self.step_observed(duration_ms, |_, _, _| {})
    }

    /// Observe the real event order without popping, rescheduling or sampling extra events.
    pub(crate) fn step_observed(
        &mut self,
        duration_ms: u64,
        mut observe: impl FnMut(u64, u64, &ClusterEvent),
    ) -> Result<(), String> {
        let deadline = self.sched.now_ms().saturating_add(duration_ms);
        while let Some((now_ms, seq, ev)) = self.sched.pop_next() {
            observe(now_ms, seq, &ev);
            match ev {
                ClusterEvent::Tick(id) => {
                    if !self.crashed.contains(&id) {
                        self.sched.schedule_at(now_ms + 10, ClusterEvent::Tick(id));
                        if !self.paused.contains(&id)
                            && let Some(node) = self.nodes.get_mut(&id)
                        {
                            node.tick();
                            self.drive_node_ready(id, now_ms)?;
                        }
                    }
                }
                ClusterEvent::NetDeliver(msg) => {
                    let to = msg.to;
                    if !self.crashed.contains(&to)
                        && !self.paused.contains(&to)
                        && let Some(node) = self.nodes.get_mut(&to)
                    {
                        self.net.delivered_packets += 1;
                        node.step(msg).map_err(|e| format!("node {to} step error: {e}"))?;
                        self.drive_node_ready(to, now_ms)?;
                    }
                }
                ClusterEvent::RestartNode(id) => {
                    self.restart_node(id, now_ms, seq)?;
                }
                ClusterEvent::ResumeNode(id) => {
                    self.paused.remove(&id);
                    self.sched.record_trace(format!("t={now_ms} seq={seq} RESUME node={id}"));
                }
                ClusterEvent::HealPartition => {
                    self.net.heal_all();
                    self.sched.record_trace(format!("t={now_ms} seq={seq} HEAL_PARTITION"));
                }
            }
            self.invariants.check_nodes(&self.nodes)?;
            if now_ms >= deadline {
                break;
            }
        }
        Ok(())
    }

    fn drive_node_ready(&mut self, id: NodeId, now_ms: u64) -> Result<(), String> {
        let out = {
            let Some(node) = self.nodes.get_mut(&id) else {
                return Ok(());
            };
            match node.process_ready() {
                Ok(o) => o,
                Err(e) => return Err(format!("node {id} process_ready error: {e:?}")),
            }
        };

        if let Some(err) = out.snapshot_export_error {
            self.sched
                .record_trace(format!("t={now_ms} SNAPSHOT_EXPORT_FAILED node={id} {err}"));
        }

        for (idx, term, crc) in out.applied_log_fingerprints {
            self.invariants.record_applied(idx, term, crc)?;
        }
        for (idx, entry_type) in out.applied_entry_types {
            self.invariants.record_applied_type(idx, entry_type)?;
        }

        for (log_idx, client_id, seq_id, outcome) in out.applied_txns {
            self.invariants.record_applied_outcome(log_idx, &outcome)?;
            match outcome {
                TxnOutcome::Committed { .. } => self.total_committed += 1,
                TxnOutcome::Aborted(_) => self.total_aborted += 1,
            }
            if let Some(pending) = self.pending_writes.remove(&(client_id, seq_id)) {
                let lin_out = match outcome {
                    TxnOutcome::Committed { .. } => LinOutcome::Ok(None),
                    TxnOutcome::Aborted(_) => LinOutcome::DefiniteFail,
                };
                self.history.push(LinEvent {
                    key: pending.key,
                    kind: pending.kind,
                    invoke_ms: pending.invoke_ms,
                    return_ms: now_ms,
                    outcome: lin_out,
                });
            }
        }

        for rs in out.read_states {
            if let Some(pending) = self.pending_reads.get_mut(&rs.ctx) {
                pending.confirmed_index = Some(rs.index);
            }
        }
        let ready_ctxs: Vec<(ReadCtx, NodeId, u64)> = self
            .pending_reads
            .iter()
            .filter_map(|(&ctx, pending)| {
                let idx = pending.confirmed_index?;
                let node = self.nodes.get(&pending.node_id)?;
                (node.lsm.applied_index() >= idx).then_some((ctx, pending.node_id, idx))
            })
            .collect();
        for (ctx, node_id, idx) in ready_ctxs {
            if let Some(pending) = self.pending_reads.remove(&ctx)
                && let Some(node) = self.nodes.get(&node_id)
            {
                let val = node
                    .get_at(&pending.key, idx)
                    .map_err(|e| format!("read_index get_at failed: {e:?}"))?;
                self.total_reads_ok += 1;
                self.history.push(LinEvent {
                    key: pending.key,
                    kind: LinOpKind::Get,
                    invoke_ms: pending.invoke_ms,
                    return_ms: now_ms,
                    outcome: LinOutcome::Ok(val),
                });
            }
        }

        for msg in out.messages {
            let delays = self.net.route(&msg, &self.net_cfg, &mut self.rng);
            for d in delays {
                self.sched
                    .schedule_after(d, ClusterEvent::NetDeliver(msg.clone()));
            }
        }
        Ok(())
    }

    pub fn crash_node(&mut self, id: NodeId, restart_after_ms: Option<u64>) {
        if self.crashed.contains(&id) {
            return;
        }
        self.crashed.insert(id);
        self.paused.remove(&id);
        self.nodes.remove(&id);
        self.total_crashes += 1;

        let crash_cfg = self.profile.crash_config();
        if let Some(fs) = self.filesystems.get(&id) {
            fs.simulate_crash(&mut self.rng, &crash_cfg);
        }
        self.sched.record_trace(format!(
            "t={} CRASH node={id} restart={restart_after_ms:?}",
            self.sched.now_ms()
        ));
        if let Some(delay) = restart_after_ms {
            self.sched
                .schedule_after(delay, ClusterEvent::RestartNode(id));
        }
    }

    pub fn restart_node(&mut self, id: NodeId, now_ms: u64, seq: u64) -> Result<(), String> {
        if !self.crashed.remove(&id) {
            return Ok(());
        }
        let fs = Arc::clone(&self.filesystems[&id]);
        let mut rcfg = self.raft_base_cfg.clone();
        rcfg.id = id;
        let node = KvNode::open(
            fs,
            rcfg,
            self.lsm_opts.clone(),
            SeededRng::from_seed_u64(self.seed.wrapping_add(seq.wrapping_mul(17)).wrapping_add(id)),
            SeededRng::from_seed_u64(self.seed.wrapping_add(seq.wrapping_mul(29)).wrapping_add(id)),
        )
        .map_err(|e| format!("node {id} restart recovery failed: {e:?}"))?;
        self.nodes.insert(id, node);
        self.sched
            .schedule_at(now_ms + 10, ClusterEvent::Tick(id));
        self.sched
            .record_trace(format!("t={now_ms} seq={seq} RESTART node={id}"));
        Ok(())
    }

    pub fn pause_node(&mut self, id: NodeId, duration_ms: u64) {
        if self.crashed.contains(&id) || self.paused.contains(&id) {
            return;
        }
        self.paused.insert(id);
        self.sched
            .schedule_after(duration_ms, ClusterEvent::ResumeNode(id));
        self.sched.record_trace(format!(
            "t={} PAUSE node={id} for={duration_ms}ms",
            self.sched.now_ms()
        ));
    }

    pub fn inject_random_partition(&mut self, duration_ms: u64) {
        let split = self.node_ids.len() / 2;
        if split == 0 {
            return;
        }
        let mut shuffled = self.node_ids.clone();
        // Fisher-Yates shuffle with deterministic RNG.
        for i in (1..shuffled.len()).rev() {
            let j = self.rng.gen_range(0..(i as u64 + 1)) as usize;
            shuffled.swap(i, j);
        }
        let (a, b) = shuffled.split_at(split);
        if self.rng.gen_range(0..3) == 0 {
            // Asymmetric one-way blackhole.
            self.net.block_link(a[0], b[0]);
            self.sched.record_trace(format!(
                "t={} ONE_WAY_BLOCK {}->{} for={duration_ms}ms",
                self.sched.now_ms(),
                a[0],
                b[0]
            ));
        } else {
            self.net.partition_groups(a, b);
            self.sched.record_trace(format!(
                "t={} PARTITION {:?} | {:?} for={duration_ms}ms",
                self.sched.now_ms(),
                a,
                b
            ));
        }
        self.total_partitions += 1;
        self.sched
            .schedule_after(duration_ms, ClusterEvent::HealPartition);
    }

    /// Submits a single-key Put or Delete transaction to the current leader (if any).
    pub fn submit_single_key_write(&mut self, key: Bytes, val: Option<Bytes>) -> bool {
        self.try_submit_single_key_write(key, val).is_ok()
    }

    /// Replay callers need the immediate Ready result, including storage failures.
    pub fn try_submit_single_key_write(
        &mut self,
        key: Bytes,
        val: Option<Bytes>,
    ) -> Result<(), String> {
        let leader = self.leader_id().ok_or("no live leader")?;
        let node = self.nodes.get_mut(&leader).ok_or("leader unavailable")?;
        let client_id = 100 + (self.next_client_seq % 8);
        let seq_id = self.next_client_seq;
        self.next_client_seq += 1;
        let read_ts = node.lsm.applied_index();
        let mut write_set = BTreeMap::new();
        write_set.insert(key.clone(), val.clone());
        let payload = TxnCommitPayload {
            client_id,
            seq_id,
            read_ts,
            isolation: IsolationLevel::SnapshotIsolation,
            read_set_keys: Vec::new(),
            read_set_ranges: Vec::new(),
            write_set,
        };
        let invoke_ms = self.sched.now_ms();
        let kind = match val {
            Some(v) => LinOpKind::Put(v),
            None => LinOpKind::Delete,
        };
        node.propose(RaftCommand::TxnCommit(payload))
            .map_err(|e| e.to_string())?;
        self.pending_writes.insert(
            (client_id, seq_id),
            PendingClientWrite { key, kind, invoke_ms },
        );
        self.drive_node_ready(leader, invoke_ms)
    }

    /// Submits a `ReadIndex` linearizable point read to the current leader.
    pub fn submit_linearizable_read(&mut self, key: Bytes) -> bool {
        self.try_submit_linearizable_read(key).is_ok()
    }

    /// As above, propagate Ready errors to consumers that distinguish invalid runs.
    pub fn try_submit_linearizable_read(&mut self, key: Bytes) -> Result<(), String> {
        let leader = self.leader_id().ok_or("no live leader")?;
        let ctx = self.next_read_ctx;
        self.next_read_ctx += 1;
        let invoke_ms = self.sched.now_ms();
        let node = self.nodes.get_mut(&leader).ok_or("leader unavailable")?;
        node.read_index(ctx).map_err(|e| e.to_string())?;
        self.pending_reads.insert(
            ctx,
            PendingClientRead {
                node_id: leader,
                key,
                invoke_ms,
                confirmed_index: None,
            },
        );
        self.drive_node_ready(leader, invoke_ms)
    }

    /// Marks any still-pending writes at test end as `Unknown` for three-state linearizability check.
    pub fn finalize_pending_as_unknown(&mut self) {
        let pending = std::mem::take(&mut self.pending_writes);
        let now_ms = self.sched.now_ms();
        for (_, p) in pending {
            self.history.push(LinEvent {
                key: p.key,
                kind: p.kind,
                invoke_ms: p.invoke_ms,
                return_ms: now_ms,
                outcome: LinOutcome::Unknown,
            });
        }
    }

    /// Runs one step of background Compaction on a random live node using safe `gc_floor`.
    pub fn step_random_compaction(&mut self) {
        let _ = self.try_random_compaction();
    }

    pub(crate) fn try_random_compaction(&mut self) -> Result<(NodeId, bool), String> {
        let idx = self.rng.gen_range(0..self.node_ids.len() as u64) as usize;
        let id = self.node_ids[idx];
        if let Some(node) = self.nodes.get_mut(&id) {
            let safe_wm = node.lsm.gc_floor();
            if let Some(mut task) = node
                .lsm
                .plan_compaction(safe_wm)
                .map_err(|e| format!("node {id} plan_compaction error: {e}"))?
            {
                while matches!(
                    node.lsm.step_compaction(&mut task, 16)
                        .map_err(|e| format!("node {id} compaction error: {e}"))?,
                    CompactionProgress::InProgress
                ) {}
                return Ok((id, true));
            }
        }
        Ok((id, false))
    }

    pub fn snapshot_all_files(&self) -> Vec<(NodeId, Vec<(String, Vec<u8>)>)> {
        self.filesystems
            .iter()
            .map(|(&id, fs)| {
                let files = fs
                    .list_dir()
                    .unwrap()
                    .into_iter()
                    .map(|name| (name.clone(), fs.file_bytes(&name).unwrap()))
                    .collect();
                (id, files)
            })
            .collect()
    }
}
