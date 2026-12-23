use std::collections::BTreeMap;
use std::path::PathBuf;

use bytes::Bytes;
use lsm_raft_sim::chaos::{Mode, Plan, Verdict};
use lsm_raft_core::mvcc::{IsolationLevel, TxnCommitPayload};
use lsm_raft_core::raft::RaftCommand;
use lsm_raft_sim::net::NetFaultConfig;
use lsm_raft_sim::{
    ChaosProfile, SimCluster, check_linearizability, dst_seed_override,
};

#[test]
fn raft_leader_election_prevote_and_partition_heal() {
    let mut c = SimCluster::new(100, 3, ChaosProfile::Light, 200);
    c.net_cfg = NetFaultConfig::clean();
    c.step_for_ms(600).unwrap();
    let leader1 = c.leader_id().expect("cluster must elect a leader");

    // Isolate the leader from the remaining majority.
    let others: Vec<u64> = c.node_ids.iter().copied().filter(|&id| id != leader1).collect();
    c.net.partition_groups(&[leader1], &others);
    c.step_for_ms(800).unwrap();

    // Majority side must elect a new leader while isolated old leader steps down (CheckQuorum).
    let leader2 = c
        .leader_id()
        .expect("majority partition must elect a new leader");
    assert_ne!(leader1, leader2);

    // Heal partition and verify cluster converges cleanly.
    c.net.heal_all();
    c.step_for_ms(500).unwrap();
    assert!(c.leader_id().is_some());
}

#[test]
fn raft_leader_crash_failover_and_read_index() {
    let mut c = SimCluster::new(202, 3, ChaosProfile::Light, 200);
    c.net_cfg = NetFaultConfig::clean();
    c.step_for_ms(600).unwrap();

    for i in 0..10u64 {
        assert!(c.submit_single_key_write(
            Bytes::from(format!("k-{i}")),
            Some(Bytes::from(format!("v-{i}"))),
        ));
        c.step_for_ms(120).unwrap();
    }

    let old_leader = c.leader_id().unwrap();
    c.crash_node(old_leader, Some(400));
    c.step_for_ms(1200).unwrap();

    assert!(c.submit_linearizable_read(Bytes::from("k-5")));
    c.step_for_ms(400).unwrap();
    assert!(c.total_reads_ok >= 1);

    c.finalize_pending_as_unknown();
    check_linearizability(&c.history).unwrap();
}

#[test]
fn raft_install_snapshot_and_replica_convergence() {
    // Low snapshot threshold (12 entries) forces leader to compact & ship chunked snapshots.
    let mut c = SimCluster::new(303, 3, ChaosProfile::Light, 12);
    c.net_cfg = NetFaultConfig::clean();
    c.step_for_ms(500).unwrap();

    // Crash follower 3 while leader commits far past snapshot threshold.
    let leader = c.leader_id().unwrap();
    let victim = c.node_ids.iter().copied().find(|&id| id != leader).unwrap();
    c.crash_node(victim, None);

    for i in 0..35u64 {
        let _ = c.submit_single_key_write(
            Bytes::from(format!("snap-{i:02}")),
            Some(Bytes::from(format!("val-{i:02}-payload"))),
        );
        c.step_for_ms(90).unwrap();
    }

    // Restart lagging follower: it MUST receive a chunked InstallSnapshot & allocate fresh local sst_ids.
    c.restart_node(victim, c.sched.now_ms(), 999).unwrap();
    c.step_for_ms(1500).unwrap();

    let l_scan = c.nodes[&leader].scan_at(b"snap-00", b"snap-99", u64::MAX).unwrap();
    let v_scan = c.nodes[&victim].scan_at(b"snap-00", b"snap-99", u64::MAX).unwrap();
    assert!(!l_scan.is_empty());
    assert_eq!(l_scan, v_scan, "follower must match leader state after InstallSnapshot");
}

#[test]
fn raft_distributed_mvcc_ssi_blocks_write_skew() {
    let mut c = SimCluster::new(404, 3, ChaosProfile::Light, 200);
    c.net_cfg = NetFaultConfig::clean();
    c.step_for_ms(500).unwrap();

    // Seed acct_a=100, acct_b=100.
    let leader = c.leader_id().unwrap();
    let mut init_ws = BTreeMap::new();
    init_ws.insert(Bytes::from("acct_a"), Some(Bytes::from("100")));
    init_ws.insert(Bytes::from("acct_b"), Some(Bytes::from("100")));
    c.nodes
        .get_mut(&leader)
        .unwrap()
        .propose(RaftCommand::TxnCommit(TxnCommitPayload {
            client_id: 1,
            seq_id: 1,
            read_ts: 0,
            isolation: IsolationLevel::SerializableSnapshot,
            read_set_keys: vec![],
            read_set_ranges: vec![],
            write_set: init_ws,
        }))
        .unwrap();
    c.step_for_ms(300).unwrap();

    let rts = c.nodes[&leader].lsm.applied_index();
    let mut ws1 = BTreeMap::new();
    ws1.insert(Bytes::from("acct_a"), Some(Bytes::from("0")));
    let mut ws2 = BTreeMap::new();
    ws2.insert(Bytes::from("acct_b"), Some(Bytes::from("0")));

    // Two concurrent SSI transactions reading both accounts, writing disjoint accounts.
    let leader = c.leader_id().unwrap();
    c.nodes
        .get_mut(&leader)
        .unwrap()
        .propose(RaftCommand::TxnCommit(TxnCommitPayload {
            client_id: 2,
            seq_id: 1,
            read_ts: rts,
            isolation: IsolationLevel::SerializableSnapshot,
            read_set_keys: vec![Bytes::from("acct_a"), Bytes::from("acct_b")],
            read_set_ranges: vec![],
            write_set: ws1,
        }))
        .unwrap();
    c.nodes
        .get_mut(&leader)
        .unwrap()
        .propose(RaftCommand::TxnCommit(TxnCommitPayload {
            client_id: 3,
            seq_id: 1,
            read_ts: rts,
            isolation: IsolationLevel::SerializableSnapshot,
            read_set_keys: vec![Bytes::from("acct_a"), Bytes::from("acct_b")],
            read_set_ranges: vec![],
            write_set: ws2,
        }))
        .unwrap();
    c.step_for_ms(400).unwrap();

    // Every replica must deterministically commit txn1 and abort txn2!
    for (&id, node) in &c.nodes {
        assert_eq!(
            node.get_at(b"acct_a", u64::MAX).unwrap(),
            Some(Bytes::from("0")),
            "node {id} missing committed acct_a"
        );
        assert_eq!(
            node.get_at(b"acct_b", u64::MAX).unwrap(),
            Some(Bytes::from("100")),
            "node {id} failed to deterministically abort write-skew txn2"
        );
    }
}

fn run_raft_chaos_seed(seed: u64, node_count: usize, rounds: usize) -> SimCluster {
    run_recorded(seed, node_count, rounds, Mode::Normal, None)
}

fn run_recorded(
    seed: u64,
    nodes: usize,
    rounds: usize,
    mode: Mode,
    capture_dir: Option<PathBuf>,
) -> SimCluster {
    let plan = Plan::generate(seed, nodes, rounds, mode).expect("invalid Phase 4 configuration");
    let (record, cluster) = plan.execute();
    let passed = record.verdict == Verdict::Passed;
    if !passed || capture_dir.is_some() {
        let dir = capture_dir.unwrap_or_else(|| {
            PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../target/raft-failures")
        });
        match record.export_unique(&dir) {
            Ok(path) => eprintln!("DST_RECORD={}", path.display()),
            Err(e) => panic!("seed={seed} nodes={nodes} rounds={rounds} mode={mode} {} export failed: {e}", record.verdict),
        }
    }
    if !passed {
        panic!(
            "Phase 4 seed={seed} nodes={nodes} rounds={rounds} mode={mode}\n{}\n{:#?}",
            record.verdict, cluster.sched.recent_trace()
        );
    }
    cluster
}

fn setting<T: std::str::FromStr>(name: &str) -> Option<T> {
    std::env::var(name).ok().map(|raw| raw.parse().unwrap_or_else(|_| panic!("invalid {name}")))
}

#[test]
fn dst_raft_determinism_identical_across_runs() {
    let a = run_raft_chaos_seed(982_341, 3, 25);
    let b = run_raft_chaos_seed(982_341, 3, 25);
    assert_eq!(a.total_committed, b.total_committed);
    assert_eq!(a.total_aborted, b.total_aborted);
    assert_eq!(a.total_crashes, b.total_crashes);
    assert_eq!(a.total_partitions, b.total_partitions);
    assert_eq!(a.snapshot_all_files(), b.snapshot_all_files());
}

#[test]
fn failed_phase4_run_exports_before_panic_and_replays_in_a_second_process() {
    use std::fs;
    use std::process::Command;
    use std::time::{SystemTime, UNIX_EPOCH};

    let nonce = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
    let dir = std::env::temp_dir().canonicalize().unwrap()
        .join(format!("raft-export-{}-{nonce}", std::process::id()));
    fs::create_dir(&dir).unwrap();
    let failed = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "dst_500_seeds_raft_cluster_chaos", "--nocapture"])
        .env("DST_SEED", "125")
        .env("DST_NODES", "5")
        .env("DST_ROUNDS", "22")
        .env("DST_DEMO_LOCAL", "1")
        .env("DST_CAPTURE_DIR", &dir)
        .output().unwrap();
    assert!(!failed.status.success());
    let file = dir.join("seed-125-n5-r22-demo-local-1-000.raft");
    let source = fs::read_to_string(&file).unwrap();
    let sample = include_str!("../../../examples/chaos-125.raft").replace("\r\n", "\n");
    assert!(source == sample);
    let verify = Command::new(env!("CARGO_BIN_EXE_raft-replay"))
        .arg("verify").arg(&file).output().unwrap();
    assert!(verify.status.success(), "{}", String::from_utf8_lossy(&verify.stderr));

    fs::write(&file, source.replacen("event 10 1 tick", "event 10 9 tick", 1)).unwrap();
    let altered = Command::new(env!("CARGO_BIN_EXE_raft-replay"))
        .arg("verify").arg(&file).output().unwrap();
    assert_eq!(altered.status.code(), Some(2));
    fs::remove_file(file).unwrap();
    fs::remove_dir(dir).unwrap();
}

#[test]
fn dst_500_seeds_raft_cluster_chaos() {
    if let Some(seed) = dst_seed_override() {
        let mode = setting("DST_DEMO_LOCAL").map_or(Mode::Normal, Mode::DemoLocal);
        let c = run_recorded(
            seed,
            setting("DST_NODES").unwrap_or(5),
            setting("DST_ROUNDS").unwrap_or(35),
            mode,
            std::env::var_os("DST_CAPTURE_DIR").map(PathBuf::from),
        );
        println!(
            "DST_SEED={seed} OK: committed={} aborted={} reads={} crashes={} partitions={} drops={}",
            c.total_committed,
            c.total_aborted,
            c.total_reads_ok,
            c.total_crashes,
            c.total_partitions,
            c.net.dropped_packets
        );
        return;
    }

    for seed in 1..=500u64 {
        let node_count = if seed % 5 == 0 { 5 } else { 3 };
        let _ = run_raft_chaos_seed(seed, node_count, 22);
    }
}
