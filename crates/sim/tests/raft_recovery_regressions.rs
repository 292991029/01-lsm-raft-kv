use std::sync::Arc;

use bytes::Bytes;
use lsm_raft_core::codec::MAX_USER_KEY_LEN;
use lsm_raft_core::env::{FileSystem, SeededRng};
use lsm_raft_core::error::{AbortReason, KvError};
use lsm_raft_core::kv_node::KvNode;
use lsm_raft_core::mvcc::{IsolationLevel, TxnCommitPayload, TxnOutcome};
use lsm_raft_core::raft::{HardState, RaftCommand, RaftConfig, RaftEntry, RaftWal};
use lsm_raft_core::storage::lsm::sst_filename;
use lsm_raft_core::storage::{LsmOptions, MAX_WAL_PAYLOAD_LEN, RecoveryMode};
use lsm_raft_sim::{ChaosProfile, NetFaultConfig, SimCluster, SimFs};

fn write(client_id: u64, read_ts: u64, key: Bytes) -> RaftCommand {
    RaftCommand::TxnCommit(TxnCommitPayload {
        client_id,
        seq_id: 1,
        read_ts,
        isolation: IsolationLevel::SnapshotIsolation,
        read_set_keys: vec![],
        read_set_ranges: vec![],
        write_set: [(key, Some(Bytes::from("value")))].into(),
    })
}

#[test]
fn invalid_proposals_leave_the_next_log_index_available() {
    let mut cluster = SimCluster::new(1, 1, ChaosProfile::Light, 200);
    cluster.step_for_ms(600).unwrap();
    let node = cluster.nodes.get_mut(&1).unwrap();
    assert_eq!(node.raft.log().last_index(), 1);
    for cmd in [
        write(1, 2, Bytes::from("equal")),
        write(1, u64::MAX, Bytes::from("future")),
        write(1, 1, Bytes::from("\x00__sys_reserved")),
        write(1, 1, Bytes::from(vec![0; MAX_USER_KEY_LEN + 1])),
    ] {
        assert!(matches!(node.propose(cmd), Err(KvError::InvalidArgument(_))));
        assert_eq!(node.raft.log().last_index(), 1);
    }
    assert_eq!(node.propose(write(1, 1, Bytes::from("good"))).unwrap(), 2);
    node.process_ready().unwrap();
    assert_eq!(node.lsm.applied_index(), 2);
    assert_eq!(node.get_at(b"good", 2).unwrap(), Some(Bytes::from("value")));
}

#[test]
fn dedup_overhead_rejects_a_large_write_before_logging() {
    let mut cluster = SimCluster::new(1, 1, ChaosProfile::Light, 200);
    cluster.step_for_ms(600).unwrap();
    let node = cluster.nodes.get_mut(&1).unwrap();
    // Share 64 KiB of value data across 1024 distinct keys. Each operation costs
    // 11 bytes plus its value. Raft is 8 bytes under the limit, LSM is 18 over.
    let value = Bytes::from(vec![1; MAX_WAL_PAYLOAD_LEN / 1024 - 11]);
    let write_set = (0..1024u16)
        .map(|i| {
            let len = if i == 0 { value.len() - 70 } else { value.len() };
            (Bytes::copy_from_slice(&i.to_be_bytes()), Some(value.slice(..len)))
        })
        .collect();
    let cmd = RaftCommand::TxnCommit(TxnCommitPayload {
        client_id: 1,
        seq_id: 1,
        read_ts: 1,
        isolation: IsolationLevel::SnapshotIsolation,
        read_set_keys: vec![],
        read_set_ranges: vec![],
        write_set,
    });
    assert!(matches!(
        node.propose(cmd),
        Err(KvError::InvalidArgument(msg))
            if msg.contains(&format!("LsmWriteBatch payload {}", MAX_WAL_PAYLOAD_LEN + 18))
    ));
    assert_eq!(node.raft.log().last_index(), 1);
    assert_eq!(node.propose(write(1, 1, Bytes::from("good"))).unwrap(), 2);
    node.process_ready().unwrap();
    assert_eq!(node.lsm.applied_index(), 2);
}

fn open_node(fs: &Arc<SimFs>) -> KvNode<SimFs, SeededRng> {
    KvNode::open(
        Arc::clone(fs),
        RaftConfig::for_sim(1, vec![1]),
        LsmOptions::for_sim(),
        SeededRng::from_seed_u64(1),
        SeededRng::from_seed_u64(2),
    )
    .unwrap()
}

#[test]
fn committed_invalid_entry_aborts_durably_but_io_failure_stops_apply() {
    let fs = Arc::new(SimFs::new());
    // An old leader committed an invalid entry followed by a valid one. Bypass
    // proposal validation and recover directly from the existing Raft WAL format.
    let (mut wal, _) = RaftWal::open_or_create(&*fs, RecoveryMode::Strict).unwrap();
    let entries = [
        write(10, 1, Bytes::from("bad")),
        write(20, 0, Bytes::from("good")),
    ]
    .into_iter()
    .enumerate()
    .map(|(i, cmd)| RaftEntry {
        index: i as u64 + 1,
        term: 1,
        entry_type: cmd.entry_type(),
        data: cmd.encode_data(),
    })
    .collect::<Vec<_>>();
    let hard_state = HardState {
        current_term: 1,
        voted_for: 1,
        commit_index: 2,
    };
    wal.persist_ready(None, Some(hard_state), &entries).unwrap();
    drop(wal);

    let mut node = open_node(&fs);
    fs.inject_next_write_eio(false);
    assert!(matches!(node.process_ready(), Err(KvError::Io(_))));
    assert_eq!(node.lsm.applied_index(), 0);
    assert_eq!(node.raft.log().applied_index, 0);

    let out = node.process_ready().unwrap();
    let aborted = TxnOutcome::Aborted(AbortReason::InvalidRequest);
    let committed = TxnOutcome::Committed { commit_ts: 2 };
    assert_eq!(
        out.applied_txns,
        vec![(1, 10, 1, aborted.clone()), (2, 20, 1, committed.clone())]
    );
    assert_eq!(node.lsm.applied_index(), 2);
    assert_eq!(node.raft.log().applied_index, 2);
    assert_eq!(node.get_at(b"bad", 2).unwrap(), None);
    assert_eq!(node.get_at(b"good", 2).unwrap(), Some(Bytes::from("value")));
    drop(node);
    fs.simulate_power_loss();

    // The original outcome for each client must survive recovery, including
    // the new invalid-request abort and the pre-existing success encoding.
    let mut node = open_node(&fs);
    assert_eq!(node.lsm.applied_index(), 2);
    for _ in 0..30 {
        node.tick();
        node.process_ready().unwrap();
    }
    for (client, expected) in [(10, aborted), (20, committed)] {
        let idx = node.propose(write(client, 2, Bytes::from("retry"))).unwrap();
        let out = node.process_ready().unwrap();
        assert_eq!(out.applied_txns, vec![(idx, client, 1, expected)]);
    }
    assert_eq!(node.get_at(b"retry", u64::MAX).unwrap(), None);
}

#[test]
fn failed_sst_read_retries_the_whole_snapshot_and_releases_pins() {
    let mut cluster = SimCluster::new(303, 3, ChaosProfile::Light, 12);
    cluster.net_cfg = NetFaultConfig::clean();
    cluster.step_for_ms(500).unwrap();
    let leader = cluster.leader_id().unwrap();
    let victim = *cluster.node_ids.iter().find(|&&id| id != leader).unwrap();
    cluster.crash_node(victim, None);
    for i in 0..35 {
        assert!(cluster.submit_single_key_write(
            Bytes::from(format!("snap-{i:02}")),
            Some(Bytes::from(format!("val-{i:02}-payload"))),
        ));
        cluster.step_for_ms(90).unwrap();
    }

    let fs = Arc::clone(&cluster.filesystems[&leader]);
    let node = &cluster.nodes[&leader];
    let index = node.lsm.applied_index();
    let rows = node.scan_at(b"snap-00", b"snap-99", u64::MAX).unwrap();
    assert_eq!(rows.len(), 35);
    let ids = node.lsm.stats().l0_sst_ids;
    assert!(ids.len() >= 2);
    // Hide the final file so a partial snapshot could contain seemingly valid rows.
    let name = sst_filename(*ids.last().unwrap());
    fs.rename(&name, "unavailable.tmp").unwrap();
    cluster.step_for_ms(300).unwrap();
    cluster
        .restart_node(victim, cluster.sched.now_ms(), 999)
        .unwrap();
    cluster.step_for_ms(1500).unwrap();
    assert!(
        cluster
            .sched
            .recent_trace()
            .iter()
            .any(|s| s.contains("SNAPSHOT_EXPORT_FAILED") && s.contains(&name))
    );
    assert!(cluster.nodes[&victim].lsm.applied_index() < index);

    fs.rename("unavailable.tmp", &name).unwrap();
    cluster.step_for_ms(1500).unwrap();
    for node in cluster.nodes.values() {
        assert_eq!(node.lsm.applied_index(), index);
        assert_eq!(node.scan_at(b"snap-00", b"snap-99", u64::MAX).unwrap(), rows);
    }

    // Both failed attempts and the final successful export must release every pin.
    let leader_lsm = &mut cluster.nodes.get_mut(&leader).unwrap().lsm;
    assert!(leader_lsm.compact_forced_once(0).unwrap());
    for id in ids {
        assert!(
            fs.file_bytes(&sst_filename(id)).is_none(),
            "leaked pin on {id}"
        );
    }
}
