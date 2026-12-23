use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use lsm_raft_core::codec::{ValueKind, crc32};
use lsm_raft_core::env::{FileSystem, ReadableFile, SeededRng, WritableFile};
use lsm_raft_core::error::{AbortReason, KvError, NodeId};
use lsm_raft_core::kv_node::KvNode;
use lsm_raft_core::mvcc::{IsolationLevel, TxnCommitPayload, TxnOutcome};
use lsm_raft_core::raft::storage::encode_entries_chunked_with_limit;
use lsm_raft_core::raft::{
    AppendOutcome, HardState, RaftCommand, RaftConfig, RaftEntry, RaftEntryType, RaftLog,
    RaftMessage, RaftMessagePayload, RaftNode, RaftWal, Role, SnapshotChunk, SnapshotFileMeta,
    SnapshotMeta,
};
use lsm_raft_core::storage::compaction::pick_compaction;
use lsm_raft_core::storage::manifest::{
    CURRENT_FILE, ManifestLog, ManifestRecord, manifest_filename,
};
use lsm_raft_core::storage::wal::{
    LsmWriteBatch, RaftBatchMeta, RecoveryMode, WalRecordType, WalWriter, WriteOp, decode_frames,
    wal_filename,
};
use lsm_raft_core::storage::{LsmCore, LsmOptions};
use lsm_raft_sim::SimFs;
use lsm_raft_sim::invariants::RaftInvariantChecker;

fn open_kv(fs: &Arc<SimFs>, id: u64, peers: Vec<u64>) -> KvNode<SimFs, SeededRng> {
    let mut cfg = RaftConfig::for_sim(id, peers);
    cfg.snapshot_threshold_entries = 1000;
    KvNode::open(
        Arc::clone(fs),
        cfg,
        LsmOptions::for_sim(),
        SeededRng::from_seed_u64(11 + id),
        SeededRng::from_seed_u64(23 + id),
    )
    .unwrap()
}

fn entry(index: u64, term: u64, byte: u8) -> RaftEntry {
    RaftEntry {
        index,
        term,
        entry_type: RaftEntryType::Noop,
        data: Bytes::from(vec![byte; 4]),
    }
}

#[test]
fn c1_maybe_append_behind_snapshot_clamps_commit_to_snapshot_index() {
    let mut log = RaftLog::new(5, 2, vec![entry(6, 2, 1), entry(7, 2, 2)]);
    log.committed_index = 5;
    // Leader is behind our snapshot (prev_index=3 < 5) and sends no entries past snapshot_index.
    let outcome = log.maybe_append(3, 1, 7, &[entry(4, 1, 9), entry(5, 2, 0)]);
    assert_eq!(
        outcome,
        AppendOutcome::Matched {
            match_index: 5,
            truncated_from: None,
        }
    );
    assert_eq!(
        log.committed_index, 5,
        "must not advance commit_index past verified snapshot_index"
    );
}

#[test]
fn c2_empty_ops_wal_and_empty_memtable_snapshot_preserve_metadata() {
    let fs = Arc::new(SimFs::new());
    let mut lsm = LsmCore::open(
        Arc::clone(&fs),
        SeededRng::from_seed_u64(1),
        LsmOptions::for_sim(),
    )
    .unwrap();
    // Apply only empty-ops batches (Noop / AdvanceGcFloor).
    lsm.apply_write_batch(LsmWriteBatch {
        commit_ts: 15,
        raft_meta: Some(RaftBatchMeta {
            applied_index: 15,
            applied_term: 3,
            gc_floor: 9,
        }),
        client_dedup: vec![],
        ops: vec![],
    })
    .unwrap();
    drop(lsm);

    // First reopen replays empty-ops WAL, persists UpdateMeta to MANIFEST, then unlinks WAL.
    let lsm2 = LsmCore::open(
        Arc::clone(&fs),
        SeededRng::from_seed_u64(2),
        LsmOptions::for_sim(),
    )
    .unwrap();
    assert_eq!(lsm2.applied_index(), 15);
    assert_eq!(lsm2.applied_term(), 3);
    assert_eq!(lsm2.gc_floor(), 9);
    assert_eq!(lsm2.current_ts(), 15);
    drop(lsm2);

    // Second reopen (WAL is now gone!) must still recover metadata from MANIFEST.
    let lsm3 = LsmCore::open(
        Arc::clone(&fs),
        SeededRng::from_seed_u64(3),
        LsmOptions::for_sim(),
    )
    .unwrap();
    assert_eq!(lsm3.applied_index(), 15);
    assert_eq!(lsm3.applied_term(), 3);
    assert_eq!(lsm3.gc_floor(), 9);
    assert_eq!(lsm3.current_ts(), 15);
    drop(lsm3);

    // KvNode::trigger_local_snapshot must persist metadata even when active memtable is empty.
    let kv_fs = Arc::new(SimFs::new());
    let mut node = open_kv(&kv_fs, 1, vec![1]);
    node.lsm
        .apply_write_batch(LsmWriteBatch {
            commit_ts: 20,
            raft_meta: Some(RaftBatchMeta {
                applied_index: 20,
                applied_term: 4,
                gc_floor: 12,
            }),
            client_dedup: vec![],
            ops: vec![],
        })
        .unwrap();
    node.trigger_local_snapshot().unwrap();
    drop(node);
    let reopened = open_kv(&kv_fs, 1, vec![1]);
    assert_eq!(reopened.lsm.applied_index(), 20);
    assert_eq!(reopened.lsm.applied_term(), 4);
    assert_eq!(reopened.lsm.gc_floor(), 12);
}

#[test]
fn c3_flushing_older_immutable_uses_freeze_time_metadata() {
    let fs = Arc::new(SimFs::new());
    let mut opts = LsmOptions::for_sim();
    opts.memtable_size_bytes = 64 * 1024;
    let mut lsm = LsmCore::open(Arc::clone(&fs), SeededRng::from_seed_u64(1), opts).unwrap();

    // Write into memtable #1 at applied_index=5, term=1.
    lsm.apply_write_batch(LsmWriteBatch {
        commit_ts: 5,
        raft_meta: Some(RaftBatchMeta {
            applied_index: 5,
            applied_term: 1,
            gc_floor: 2,
        }),
        client_dedup: vec![],
        ops: vec![WriteOp {
            kind: ValueKind::Put,
            key: Bytes::from("old_k"),
            value: Bytes::from("old_v"),
        }],
    })
    .unwrap();
    assert!(lsm.force_freeze_memtable().unwrap());

    // Advance active memtable #2 to applied_index=50, term=9.
    lsm.apply_write_batch(LsmWriteBatch {
        commit_ts: 50,
        raft_meta: Some(RaftBatchMeta {
            applied_index: 50,
            applied_term: 9,
            gc_floor: 40,
        }),
        client_dedup: vec![],
        ops: vec![WriteOp {
            kind: ValueKind::Put,
            key: Bytes::from("new_k"),
            value: Bytes::from("new_v"),
        }],
    })
    .unwrap();

    // Flush ONLY the older immutable memtable (#1).
    assert!(lsm.flush_next_immutable().unwrap());
    drop(lsm);

    // Inspect MANIFEST directly: AddL0 must record freeze-time applied_index=5, NOT 50.
    let current = String::from_utf8(fs.file_bytes(CURRENT_FILE).unwrap()).unwrap();
    let mraw = fs.file_bytes(current.trim()).unwrap();
    let decoded = decode_frames(&mraw, RecoveryMode::Strict).unwrap();
    let add_l0 = decoded
        .frames
        .iter()
        .filter_map(|(t, p)| ManifestRecord::decode(*t, p).ok())
        .find_map(|r| match r {
            ManifestRecord::AddL0 {
                applied_index,
                applied_term,
                max_ts,
                gc_floor,
                ..
            } => Some((applied_index, applied_term, max_ts, gc_floor)),
            _ => None,
        })
        .expect("AddL0 record must exist");
    assert_eq!(add_l0, (5, 1, 5, 2));
}

#[test]
fn c4_kv_node_open_repairs_crash_between_lsm_snapshot_and_raft_wal_rotate() {
    let fs = Arc::new(SimFs::new());
    let mut lsm = LsmCore::open(
        Arc::clone(&fs),
        SeededRng::from_seed_u64(1),
        LsmOptions::for_sim(),
    )
    .unwrap();
    lsm.install_snapshot_atomic(10, 4, 3, vec![vec![], vec![], vec![], vec![]])
        .unwrap();
    drop(lsm);

    // Write a conflicting entry at index=10 with term=2 into raft_wal (simulating crash before rotate).
    let (mut wal, _) = RaftWal::open_or_create(&*fs, RecoveryMode::Strict).unwrap();
    wal.persist_ready(
        None,
        Some(HardState {
            current_term: 4,
            voted_for: 1,
            commit_index: 5,
        }),
        &[entry(9, 2, 1), entry(10, 2, 2), entry(11, 2, 3)],
    )
    .unwrap();
    drop(wal);

    let node = open_kv(&fs, 1, vec![1, 2, 3]);
    assert_eq!(node.raft.log().snapshot_index, 10);
    assert_eq!(node.raft.log().snapshot_term, 4);
    assert_eq!(node.raft.log().applied_index, 10);
    assert_eq!(node.raft.log().committed_index, 10);
    assert_eq!(node.raft.log().last_index(), 10);
    assert!(node.raft.log().all_entries().is_empty());
}

#[test]
fn c5_manifest_torn_tail_preserves_metadata_and_decodes_legacy_snapshot() {
    // 1. Legacy InstallSnapshot without trailing 24 bytes decodes cleanly.
    let mut legacy_payload = Vec::new();
    legacy_payload.extend_from_slice(&10u64.to_le_bytes()); // snapshot_index
    legacy_payload.extend_from_slice(&2u64.to_le_bytes()); // snapshot_term
    legacy_payload.extend_from_slice(&5u64.to_le_bytes()); // gc_floor
    legacy_payload.extend_from_slice(&1u32.to_le_bytes()); // level_count
    legacy_payload.extend_from_slice(&0u32.to_le_bytes()); // level 0 len
    legacy_payload.extend_from_slice(&3u64.to_le_bytes()); // new_wal_id
    let decoded = ManifestRecord::decode(0x13, &legacy_payload).unwrap();
    assert_eq!(
        decoded,
        ManifestRecord::InstallSnapshot {
            snapshot_index: 10,
            snapshot_term: 2,
            gc_floor: 5,
            levels: vec![vec![]],
            new_wal_id: 3,
            max_ts: 0,
            max_seen_sst_id: 0,
            max_seen_wal_id: 3,
        }
    );

    // 2. Torn-tail rotation preserves max_ts, max_seen_sst_id, max_seen_wal_id.
    let fs = Arc::new(SimFs::new());
    let (mut mlog, _, _) = ManifestLog::open_or_create(&*fs, 4, RecoveryMode::TolerateTailTear).unwrap();
    mlog.append(&ManifestRecord::InstallSnapshot {
        snapshot_index: 20,
        snapshot_term: 3,
        gc_floor: 7,
        levels: vec![vec![], vec![], vec![], vec![]],
        new_wal_id: 4,
        max_ts: 99,
        max_seen_sst_id: 42,
        max_seen_wal_id: 11,
    })
    .unwrap();
    let mname = manifest_filename(mlog.seq());
    drop(mlog);
    let mut raw = fs.file_bytes(&mname).unwrap();
    raw.extend_from_slice(&[0xDE, 0xAD, 0xBE]); // torn tail
    fs.overwrite_file(&mname, raw).unwrap();

    let (_mlog2, state, _) =
        ManifestLog::open_or_create(&*fs, 4, RecoveryMode::TolerateTailTear).unwrap();
    assert_eq!(state.max_ts, 99);
    assert_eq!(state.max_seen_sst_id, 42);
    assert_eq!(state.max_seen_wal_id, 11);
}

#[test]
fn c6_raft_entries_chunked_encoding_splits_oversized_batches() {
    let entries: Vec<RaftEntry> = (1..=5)
        .map(|i| RaftEntry {
            index: i,
            term: 1,
            entry_type: RaftEntryType::Noop,
            data: Bytes::from(vec![i as u8; 20]),
        })
        .collect();
    // Each entry is 8+8+1+4+20 = 41 bytes; payload header = 4 bytes.
    // Limit 100 fits at most 2 entries per frame -> 3 frames.
    let frames = encode_entries_chunked_with_limit(&entries, 100).unwrap();
    assert_eq!(frames.len(), 3);
    for f in &frames {
        let dec = decode_frames(f, RecoveryMode::Strict).unwrap();
        assert_eq!(dec.frames.len(), 1);
        assert_eq!(dec.frames[0].0, WalRecordType::RaftEntries as u8);
        assert!(dec.frames[0].1.len() <= 100);
    }

    // Single entry exceeding max_payload must return InvalidArgument.
    let err = encode_entries_chunked_with_limit(&entries[..1], 40).unwrap_err();
    assert!(matches!(err, KvError::InvalidArgument(_)));
}

#[test]
fn c7_and_h1_prevote_resp_higher_term_and_leader_lease_rejection() {
    let cfg = RaftConfig::for_sim(1, vec![1, 2, 3]);
    let mut node = RaftNode::new(
        cfg,
        SeededRng::from_seed_u64(5),
        HardState {
            current_term: 2,
            voted_for: 0,
            commit_index: 0,
        },
        RaftLog::new(0, 0, vec![]),
    );
    // Advance into PreCandidate at term=2 (sends PreVoteReq term=3).
    for _ in 0..30 {
        node.tick();
        if node.role() == Role::PreCandidate {
            break;
        }
    }
    assert_eq!(node.role(), Role::PreCandidate);

    // PreVoteResp(granted=false, term=5) must step down and adopt term 5 (no livelock).
    node.step(RaftMessage {
        from: 2,
        to: 1,
        term: 5,
        payload: RaftMessagePayload::PreVoteResp { granted: false },
    })
    .unwrap();
    assert_eq!(node.role(), Role::Follower);
    assert_eq!(node.term(), 5);

    // Re-enter PreCandidate and accept granted PreVoteResp with term == current_term + 1.
    for _ in 0..30 {
        node.tick();
        if node.role() == Role::PreCandidate {
            break;
        }
    }
    assert_eq!(node.role(), Role::PreCandidate);
    node.step(RaftMessage {
        from: 2,
        to: 1,
        term: 6,
        payload: RaftMessagePayload::PreVoteResp { granted: true },
    })
    .unwrap();
    assert_eq!(node.role(), Role::Candidate);
    assert_eq!(node.term(), 6);

    // Elect node 1 as Leader and verify H1: healthy Leader rejects disruptive PreVoteReq & VoteReq.
    node.step(RaftMessage {
        from: 2,
        to: 1,
        term: 6,
        payload: RaftMessagePayload::VoteResp { granted: true },
    })
    .unwrap();
    assert_eq!(node.role(), Role::Leader);
    let _ = node.take_messages();

    node.step(RaftMessage {
        from: 3,
        to: 1,
        term: 7,
        payload: RaftMessagePayload::PreVoteReq {
            last_log_index: 100,
            last_log_term: 7,
        },
    })
    .unwrap();
    node.step(RaftMessage {
        from: 3,
        to: 1,
        term: 7,
        payload: RaftMessagePayload::VoteReq {
            last_log_index: 100,
            last_log_term: 7,
        },
    })
    .unwrap();
    let msgs = node.take_messages();
    assert!(msgs.iter().any(|m| matches!(
        m.payload,
        RaftMessagePayload::PreVoteResp { granted: false }
    )));
    assert!(msgs.iter().any(|m| matches!(
        m.payload,
        RaftMessagePayload::VoteResp { granted: false }
    )));
    assert_eq!(node.role(), Role::Leader);
    assert_eq!(node.term(), 6);
}

#[test]
fn h2_process_ready_restores_state_on_error_and_recovers_poisoned_wal() {
    let fs = Arc::new(SimFs::new());
    let mut node = open_kv(&fs, 1, vec![1]);
    for _ in 0..30 {
        node.tick();
        if node.is_leader() {
            break;
        }
    }
    assert!(node.is_leader());

    fs.inject_next_write_eio(true);
    assert!(matches!(node.process_ready(), Err(KvError::Io(_))));
    // Next call must recover by rotating poisoned raft_wal and still complete cleanly.
    let _out = node.process_ready().unwrap();
    assert_eq!(node.lsm.applied_index(), 1);
}

#[test]
fn h3_manifest_avoids_already_exists_and_recovers_poisoned_handle() {
    let fs = Arc::new(SimFs::new());
    // Leave an orphan MANIFEST-000001 with no CURRENT file.
    let mut orphan = fs.create_new(&manifest_filename(1)).unwrap();
    orphan.sync_data().unwrap();
    drop(orphan);
    fs.sync_dir().unwrap();

    // Opening must allocate MANIFEST-000002 instead of failing with AlreadyExists.
    let (mut mlog, _, is_fresh) =
        ManifestLog::open_or_create(&*fs, 4, RecoveryMode::TolerateTailTear).unwrap();
    assert!(is_fresh);
    assert_eq!(mlog.seq(), 2);

    fs.inject_next_sync_eio();
    assert!(mlog
        .append(&ManifestRecord::NewMemtable { new_wal_id: 5 })
        .is_err());
    assert!(mlog.is_poisoned());
    mlog.recover(&*fs).unwrap();
    assert!(!mlog.is_poisoned());
    assert_eq!(mlog.seq(), 3);
    mlog.append(&ManifestRecord::NewMemtable { new_wal_id: 6 })
        .unwrap();
}

#[test]
fn h4_wal_sync_eio_truncates_rejected_batch_so_it_cannot_resurrect() {
    let fs = Arc::new(SimFs::new());
    let mut wal = WalWriter::create(&*fs, 1).unwrap();
    let good = LsmWriteBatch {
        commit_ts: 1,
        raft_meta: None,
        client_dedup: vec![],
        ops: vec![WriteOp {
            kind: ValueKind::Put,
            key: Bytes::from("k1"),
            value: Bytes::from("v1"),
        }],
    };
    let bad = LsmWriteBatch {
        commit_ts: 2,
        raft_meta: None,
        client_dedup: vec![],
        ops: vec![WriteOp {
            kind: ValueKind::Put,
            key: Bytes::from("k2"),
            value: Bytes::from("v2"),
        }],
    };
    wal.append_batch(&good, true).unwrap();
    let good_len = fs.file_bytes(&wal_filename(1)).unwrap().len();

    fs.inject_next_sync_eio();
    assert!(matches!(wal.append_batch(&bad, true), Err(KvError::Io(_))));
    assert!(wal.is_poisoned());
    assert_eq!(fs.file_bytes(&wal_filename(1)).unwrap().len(), good_len);

    // Reopen must see k1 and NOT k2.
    let reader = fs.open_read(&wal_filename(1)).unwrap();
    let len = reader.len().unwrap() as usize;
    let raw = reader.read_at(0, len).unwrap();
    let dec = decode_frames(&raw, RecoveryMode::Strict).unwrap();
    assert_eq!(dec.frames.len(), 1);
    assert_eq!(LsmWriteBatch::decode_payload(&dec.frames[0].1).unwrap(), good);
}

#[test]
fn h6_read_index_rejects_zero_and_retries_heartbeat() {
    let cfg = RaftConfig::for_sim(1, vec![1, 2, 3]);
    let mut node = RaftNode::new(
        cfg,
        SeededRng::from_seed_u64(9),
        HardState::default(),
        RaftLog::new(0, 0, vec![]),
    );
    for _ in 0..30 {
        node.tick();
        if node.role() == Role::PreCandidate {
            break;
        }
    }
    node.step(RaftMessage {
        from: 2,
        to: 1,
        term: 1,
        payload: RaftMessagePayload::PreVoteResp { granted: true },
    })
    .unwrap();
    node.step(RaftMessage {
        from: 2,
        to: 1,
        term: 1,
        payload: RaftMessagePayload::VoteResp { granted: true },
    })
    .unwrap();
    assert_eq!(node.role(), Role::Leader);
    // Commit noop so read_index proceeds immediately.
    node.step(RaftMessage {
        from: 2,
        to: 1,
        term: 1,
        payload: RaftMessagePayload::AppendEntriesResp {
            success: true,
            match_index: 1,
            conflict_term: 0,
            conflict_index: 0,
        },
    })
    .unwrap();
    assert!(matches!(
        node.read_index(0),
        Err(KvError::InvalidArgument(_))
    ));
    node.read_index(77).unwrap();
    let _ = node.take_messages();

    // Advance heartbeat ticks; leader must resend HeartbeatReq with ctx=77.
    for _ in 0..node.config().heartbeat_ticks {
        node.tick();
    }
    let msgs = node.take_messages();
    assert!(msgs.iter().any(|m| matches!(
        m.payload,
        RaftMessagePayload::HeartbeatReq { ctx: 77, .. }
    )));
}

#[test]
fn h7_invariants_detect_type_outcome_prefix_and_tail_truncation() {
    let mut checker = RaftInvariantChecker::new();
    checker.record_applied_type(1, RaftEntryType::Noop).unwrap();
    assert!(
        checker
            .record_applied_type(1, RaftEntryType::TxnCommit)
            .is_err()
    );
    checker
        .record_applied_outcome(2, &TxnOutcome::Committed { commit_ts: 2 })
        .unwrap();
    assert!(
        checker
            .record_applied_outcome(2, &TxnOutcome::Aborted(AbortReason::InvalidRequest))
            .is_err()
    );

    // (a) LogMatching predecessor prefix term mismatch at the same (index, term).
    let fs1 = Arc::new(SimFs::new());
    let fs2 = Arc::new(SimFs::new());
    let mut n1 = open_kv(&fs1, 1, vec![1, 2]);
    let mut n2 = open_kv(&fs2, 2, vec![1, 2]);
    n1.raft.log_mut().append_leader(entry(1, 1, 1));
    n1.raft.log_mut().append_leader(entry(2, 3, 9));
    n2.raft.log_mut().append_leader(entry(1, 2, 1));
    n2.raft.log_mut().append_leader(entry(2, 3, 9));
    let mut nodes: BTreeMap<NodeId, KvNode<SimFs, SeededRng>> = BTreeMap::new();
    nodes.insert(1, n1);
    nodes.insert(2, n2);
    let mut prefix_checker = RaftInvariantChecker::new();
    let prefix_err = prefix_checker.check_nodes(&nodes).unwrap_err();
    assert!(
        prefix_err.contains("LogMatching prefix violated"),
        "unexpected error: {prefix_err}"
    );

    // (b) LeaderAppendOnly same-term tail truncation.
    let lfs1 = Arc::new(SimFs::new());
    let mut leader_long = open_kv(&lfs1, 1, vec![1]);
    for _ in 0..30 {
        leader_long.tick();
        if leader_long.is_leader() {
            break;
        }
    }
    assert!(leader_long.is_leader());
    leader_long.raft.log_mut().append_leader(entry(2, 1, 7));
    let mut long_map: BTreeMap<NodeId, KvNode<SimFs, SeededRng>> = BTreeMap::new();
    long_map.insert(1, leader_long);
    let mut tail_checker = RaftInvariantChecker::new();
    tail_checker.check_nodes(&long_map).unwrap();

    let lfs2 = Arc::new(SimFs::new());
    let mut leader_short = open_kv(&lfs2, 1, vec![1]);
    for _ in 0..30 {
        leader_short.tick();
        if leader_short.is_leader() {
            break;
        }
    }
    assert!(leader_short.is_leader());
    let mut short_map: BTreeMap<NodeId, KvNode<SimFs, SeededRng>> = BTreeMap::new();
    short_map.insert(1, leader_short);
    let tail_err = tail_checker.check_nodes(&short_map).unwrap_err();
    assert!(
        tail_err.contains("tail truncated"),
        "unexpected error: {tail_err}"
    );
}

#[test]
fn h8_snapshot_bounds_and_out_of_order_chunks_and_peer_validation() {
    let cfg = RaftConfig::for_sim(1, vec![1, 2, 3]);
    let mut node = RaftNode::new(
        cfg,
        SeededRng::from_seed_u64(3),
        HardState {
            current_term: 2,
            voted_for: 0,
            commit_index: 0,
        },
        RaftLog::new(0, 0, vec![]),
    );
    // Unknown peer is ignored.
    node.step(RaftMessage {
        from: 99,
        to: 1,
        term: 100,
        payload: RaftMessagePayload::HeartbeatReq {
            leader_commit: 0,
            ctx: 0,
        },
    })
    .unwrap();
    assert_eq!(node.term(), 2);

    // Oversized file_size in SnapshotMeta is rejected without panic/OOM.
    node.step(RaftMessage {
        from: 2,
        to: 1,
        term: 2,
        payload: RaftMessagePayload::InstallSnapshotReq {
            chunk: SnapshotChunk {
                snapshot_index: 10,
                snapshot_term: 2,
                meta: Some(SnapshotMeta {
                    snapshot_index: 10,
                    snapshot_term: 2,
                    gc_floor: 0,
                    level_count: 1,
                    files: vec![SnapshotFileMeta {
                        level: 0,
                        file_size: 512 * 1024 * 1024,
                        crc32: 0,
                    }],
                }),
                file_idx: 0,
                offset: 0,
                data: Bytes::new(),
                done: false,
            },
        },
    })
    .unwrap();
    assert!(node.take_messages().iter().any(|m| matches!(
        m.payload,
        RaftMessagePayload::InstallSnapshotResp { success: false, .. }
    )));

    // Out-of-order & duplicate valid chunks assemble via interval tracking.
    let file_data = Bytes::from_static(b"abcdefgh");
    let meta = SnapshotMeta {
        snapshot_index: 12,
        snapshot_term: 2,
        gc_floor: 0,
        level_count: 1,
        files: vec![SnapshotFileMeta {
            level: 0,
            file_size: file_data.len() as u64,
            crc32: crc32(&file_data),
        }],
    };
    // Chunk 2nd half with meta first, then duplicate, then 1st half.
    node.step(RaftMessage {
        from: 2,
        to: 1,
        term: 2,
        payload: RaftMessagePayload::InstallSnapshotReq {
            chunk: SnapshotChunk {
                snapshot_index: 12,
                snapshot_term: 2,
                meta: Some(meta),
                file_idx: 0,
                offset: 4,
                data: file_data.slice(4..8),
                done: true,
            },
        },
    })
    .unwrap();
    node.step(RaftMessage {
        from: 2,
        to: 1,
        term: 2,
        payload: RaftMessagePayload::InstallSnapshotReq {
            chunk: SnapshotChunk {
                snapshot_index: 12,
                snapshot_term: 2,
                meta: None,
                file_idx: 0,
                offset: 0,
                data: file_data.slice(0..4),
                done: false,
            },
        },
    })
    .unwrap();
    assert!(node.ready().snapshot.is_some());
}

#[test]
fn medium_compaction_zero_trigger_and_manifest_level_cap() {
    let mut opts = LsmOptions::for_sim();
    opts.l0_compaction_trigger = 0;
    let empty_l0: std::collections::VecDeque<Arc<lsm_raft_core::storage::SsTable<SimFs>>> =
        std::collections::VecDeque::new();
    let levels = vec![vec![], vec![]];
    assert!(pick_compaction(&empty_l0, &levels, &opts).is_none());

    // Crafted InstallSnapshot claiming huge level_count must fail with Corruption, not OOM.
    let mut bad = Vec::new();
    bad.extend_from_slice(&1u64.to_le_bytes());
    bad.extend_from_slice(&1u64.to_le_bytes());
    bad.extend_from_slice(&0u64.to_le_bytes());
    bad.extend_from_slice(&u32::MAX.to_le_bytes());
    assert!(matches!(
        ManifestRecord::decode(0x13, &bad),
        Err(KvError::Corruption(_))
    ));
}

#[derive(Default)]
struct FaultRule {
    name_contains: String,
    fail_on_sync: bool,
    skip_hits: usize,
    armed: bool,
}

struct TargetedFailFs {
    inner: Arc<SimFs>,
    rule: Arc<Mutex<FaultRule>>,
}

impl TargetedFailFs {
    fn new(inner: Arc<SimFs>) -> Self {
        Self {
            inner,
            rule: Arc::new(Mutex::new(FaultRule::default())),
        }
    }

    fn arm_write_fail(&self, name_contains: &str, skip_hits: usize) {
        let mut r = self.rule.lock().unwrap();
        *r = FaultRule {
            name_contains: name_contains.to_string(),
            fail_on_sync: false,
            skip_hits,
            armed: true,
        };
    }

    fn arm_sync_fail(&self, name_contains: &str, skip_hits: usize) {
        let mut r = self.rule.lock().unwrap();
        *r = FaultRule {
            name_contains: name_contains.to_string(),
            fail_on_sync: true,
            skip_hits,
            armed: true,
        };
    }
}

struct TargetedFailWritable {
    inner: <SimFs as FileSystem>::Writable,
    name: String,
    rule: Arc<Mutex<FaultRule>>,
}

impl TargetedFailWritable {
    fn maybe_fail(&self, is_sync: bool) -> lsm_raft_core::error::Result<()> {
        let mut r = self.rule.lock().unwrap();
        if r.armed && r.fail_on_sync == is_sync && self.name.starts_with(&r.name_contains) {
            if r.skip_hits > 0 {
                r.skip_hits -= 1;
                return Ok(());
            }
            r.armed = false;
            return Err(KvError::Io(format!(
                "injected targeted {} EIO on {}",
                if is_sync { "sync" } else { "write" },
                self.name
            )));
        }
        Ok(())
    }
}

impl WritableFile for TargetedFailWritable {
    fn write_all(&mut self, data: &[u8]) -> lsm_raft_core::error::Result<()> {
        self.maybe_fail(false)?;
        self.inner.write_all(data)
    }

    fn sync_data(&mut self) -> lsm_raft_core::error::Result<()> {
        self.maybe_fail(true)?;
        self.inner.sync_data()
    }

    fn truncate(&mut self, size: u64) -> lsm_raft_core::error::Result<()> {
        self.inner.truncate(size)
    }
}

impl FileSystem for TargetedFailFs {
    type Writable = TargetedFailWritable;
    type Readable = <SimFs as FileSystem>::Readable;

    fn open_append(&self, name: &str) -> lsm_raft_core::error::Result<Self::Writable> {
        Ok(TargetedFailWritable {
            inner: self.inner.open_append(name)?,
            name: name.to_string(),
            rule: Arc::clone(&self.rule),
        })
    }

    fn create_new(&self, name: &str) -> lsm_raft_core::error::Result<Self::Writable> {
        Ok(TargetedFailWritable {
            inner: self.inner.create_new(name)?,
            name: name.to_string(),
            rule: Arc::clone(&self.rule),
        })
    }

    fn open_read(&self, name: &str) -> lsm_raft_core::error::Result<Self::Readable> {
        self.inner.open_read(name)
    }

    fn rename(&self, from: &str, to: &str) -> lsm_raft_core::error::Result<()> {
        self.inner.rename(from, to)
    }

    fn remove(&self, name: &str) -> lsm_raft_core::error::Result<()> {
        self.inner.remove(name)
    }

    fn list_dir(&self) -> lsm_raft_core::error::Result<Vec<String>> {
        self.inner.list_dir()
    }

    fn sync_dir(&self) -> lsm_raft_core::error::Result<()> {
        self.inner.sync_dir()
    }
}

#[test]
fn raft_wal_compact_and_rotate_recovers_from_sync_eio_without_already_exists() {
    let raw = Arc::new(SimFs::new());
    let fs = TargetedFailFs::new(Arc::clone(&raw));
    let (mut wal, _) = RaftWal::open_or_create(&fs, RecoveryMode::Strict).unwrap();
    let hs = HardState {
        current_term: 3,
        voted_for: 1,
        commit_index: 5,
    };

    fs.arm_sync_fail("raft_wal_", 0);
    assert!(matches!(
        wal.compact_and_rotate(&fs, hs, 5, 3, &[entry(6, 3, 2)]),
        Err(KvError::Io(_))
    ));
    // Retry must succeed without AlreadyExists and leave a clean segment.
    wal.compact_and_rotate(&fs, hs, 5, 3, &[entry(6, 3, 2)])
        .unwrap();
    drop(wal);

    let (_wal2, rec) = RaftWal::open_or_create(&*raw, RecoveryMode::Strict).unwrap();
    assert_eq!(rec.snapshot_index, 5);
    assert_eq!(rec.snapshot_term, 3);
    assert_eq!(rec.hard_state, hs);
    assert_eq!(rec.entries.len(), 1);
    assert_eq!(rec.entries[0].index, 6);
}

#[test]
fn trigger_local_snapshot_preserves_in_memory_log_on_wal_rotate_eio() {
    let raw = Arc::new(SimFs::new());
    let fs = Arc::new(TargetedFailFs::new(Arc::clone(&raw)));
    let mut cfg = RaftConfig::for_sim(1, vec![1]);
    cfg.snapshot_threshold_entries = 1000;
    let mut node = KvNode::open(
        Arc::clone(&fs),
        cfg,
        LsmOptions::for_sim(),
        SeededRng::from_seed_u64(11),
        SeededRng::from_seed_u64(22),
    )
    .unwrap();
    for _ in 0..30 {
        node.tick();
        if node.is_leader() {
            break;
        }
    }
    assert!(node.is_leader());
    node.process_ready().unwrap();
    let idx = node
        .propose(RaftCommand::TxnCommit(TxnCommitPayload {
            client_id: 1,
            seq_id: 1,
            read_ts: 1,
            isolation: IsolationLevel::SnapshotIsolation,
            read_set_keys: vec![],
            read_set_ranges: vec![],
            write_set: [(Bytes::from_static(b"k"), Some(Bytes::from_static(b"v")))].into(),
        }))
        .unwrap();
    assert_eq!(idx, 2);
    node.process_ready().unwrap();
    assert_eq!(node.raft.log().snapshot_index, 0);
    assert_eq!(node.raft.log().all_entries().len(), 2);

    fs.arm_write_fail("raft_wal_", 0);
    assert!(matches!(
        node.trigger_local_snapshot(),
        Err(KvError::Io(_))
    ));
    // In-memory Raft log must NOT have compacted before WAL rotation succeeded.
    assert_eq!(node.raft.log().snapshot_index, 0);
    assert_eq!(node.raft.log().all_entries().len(), 2);

    node.trigger_local_snapshot().unwrap();
    assert_eq!(node.raft.log().snapshot_index, 2);
    assert!(node.raft.log().all_entries().is_empty());
}

#[test]
fn process_ready_preserves_applied_txns_when_mid_batch_apply_fails() {
    let raw = Arc::new(SimFs::new());
    let fs = Arc::new(TargetedFailFs::new(Arc::clone(&raw)));
    let mut cfg = RaftConfig::for_sim(1, vec![1]);
    cfg.snapshot_threshold_entries = 1000;
    let mut node = KvNode::open(
        Arc::clone(&fs),
        cfg,
        LsmOptions::for_sim(),
        SeededRng::from_seed_u64(31),
        SeededRng::from_seed_u64(42),
    )
    .unwrap();
    for _ in 0..30 {
        node.tick();
        if node.is_leader() {
            break;
        }
    }
    assert!(node.is_leader());
    node.process_ready().unwrap(); // applies noop at index 1

    let mk_txn = |seq_id: u64, k: &'static [u8]| {
        RaftCommand::TxnCommit(TxnCommitPayload {
            client_id: 7,
            seq_id,
            read_ts: 1,
            isolation: IsolationLevel::SnapshotIsolation,
            read_set_keys: vec![],
            read_set_ranges: vec![],
            write_set: [(Bytes::from_static(k), Some(Bytes::from_static(b"v")))].into(),
        })
    };
    let idx1 = node.propose(mk_txn(1, b"k1")).unwrap();
    let idx2 = node.propose(mk_txn(2, b"k2")).unwrap();
    assert_eq!((idx1, idx2), (2, 3));

    // Allow entry 2's LSM WAL write to succeed, then fail entry 3's LSM WAL write.
    fs.arm_write_fail("wal_", 1);
    assert!(matches!(node.process_ready(), Err(KvError::Io(_))));
    assert_eq!(node.lsm.applied_index(), 2);
    assert_eq!(node.raft.log().applied_index, 2);

    // Retry must finish entry 3 and emit BOTH txns & fingerprints without loss.
    let out = node.process_ready().unwrap();
    assert_eq!(node.lsm.applied_index(), 3);
    assert_eq!(node.raft.log().applied_index, 3);
    assert_eq!(out.applied_txns.len(), 2);
    assert_eq!(out.applied_txns[0].0, 2);
    assert_eq!(out.applied_txns[1].0, 3);
    assert_eq!(out.applied_log_fingerprints.len(), 2);
    assert_eq!(out.applied_entry_types.len(), 2);
}

#[test]
fn h8_rejects_mismatched_term_oob_chunk_and_excess_level_count() {
    let cfg = RaftConfig::for_sim(1, vec![1, 2, 3]);
    let mut node = RaftNode::new(
        cfg,
        SeededRng::from_seed_u64(3),
        HardState {
            current_term: 2,
            voted_for: 0,
            commit_index: 0,
        },
        RaftLog::new(0, 0, vec![]),
    );
    let data = Bytes::from_static(b"abcdefgh");
    let meta = SnapshotMeta {
        snapshot_index: 12,
        snapshot_term: 2,
        gc_floor: 0,
        level_count: 1,
        files: vec![SnapshotFileMeta {
            level: 0,
            file_size: data.len() as u64,
            crc32: crc32(&data),
        }],
    };
    node.step(RaftMessage {
        from: 2,
        to: 1,
        term: 2,
        payload: RaftMessagePayload::InstallSnapshotReq {
            chunk: SnapshotChunk {
                snapshot_index: 12,
                snapshot_term: 2,
                meta: Some(meta),
                file_idx: 0,
                offset: 0,
                data: data.slice(0..4),
                done: false,
            },
        },
    })
    .unwrap();
    let _ = node.take_messages();

    // Mismatched snapshot_term must return success=false.
    node.step(RaftMessage {
        from: 2,
        to: 1,
        term: 2,
        payload: RaftMessagePayload::InstallSnapshotReq {
            chunk: SnapshotChunk {
                snapshot_index: 12,
                snapshot_term: 1,
                meta: None,
                file_idx: 0,
                offset: 4,
                data: data.slice(4..8),
                done: true,
            },
        },
    })
    .unwrap();
    assert!(node.take_messages().iter().any(|m| matches!(
        m.payload,
        RaftMessagePayload::InstallSnapshotResp { success: false, .. }
    )));

    // Out-of-bounds file_idx must return success=false.
    node.step(RaftMessage {
        from: 2,
        to: 1,
        term: 2,
        payload: RaftMessagePayload::InstallSnapshotReq {
            chunk: SnapshotChunk {
                snapshot_index: 12,
                snapshot_term: 2,
                meta: None,
                file_idx: 9,
                offset: 0,
                data: data.slice(0..1),
                done: false,
            },
        },
    })
    .unwrap();
    assert!(node.take_messages().iter().any(|m| matches!(
        m.payload,
        RaftMessagePayload::InstallSnapshotResp { success: false, .. }
    )));

    // Out-of-bounds offset+len must return success=false.
    node.step(RaftMessage {
        from: 2,
        to: 1,
        term: 2,
        payload: RaftMessagePayload::InstallSnapshotReq {
            chunk: SnapshotChunk {
                snapshot_index: 12,
                snapshot_term: 2,
                meta: None,
                file_idx: 0,
                offset: 6,
                data: data.slice(0..4),
                done: true,
            },
        },
    })
    .unwrap();
    assert!(node.take_messages().iter().any(|m| matches!(
        m.payload,
        RaftMessagePayload::InstallSnapshotResp { success: false, .. }
    )));

    // LsmCore::install_snapshot_atomic must reject level_count > local level_count.
    let fs = Arc::new(SimFs::new());
    let opts = LsmOptions::for_sim();
    let too_many_levels = opts.level_count + 1;
    let mut lsm = LsmCore::open(Arc::clone(&fs), SeededRng::from_seed_u64(1), opts).unwrap();
    let err = lsm
        .install_snapshot_atomic(5, 1, 0, vec![vec![]; too_many_levels])
        .unwrap_err();
    assert!(matches!(err, KvError::Corruption(_)));
}
