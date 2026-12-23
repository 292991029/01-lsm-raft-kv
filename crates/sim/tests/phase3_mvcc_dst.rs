use std::collections::BTreeSet;
use std::sync::Arc;

use bytes::Bytes;
use lsm_raft_core::env::{DeterministicRng, FileSystem, SeededRng};
use lsm_raft_core::error::{AbortReason, KvError};
use lsm_raft_core::mvcc::{IsolationLevel, MvccEngine, ReadOnlyTxn, ReadWriteTxn, TxnOutcome};
use lsm_raft_core::storage::{CompactionProgress, LsmOptions};
use lsm_raft_sim::{
    ChaosProfile, DstFailureReport, ShadowOracle, SimFs, SimScheduler, dst_seed_override,
};

#[test]
fn si_snapshot_isolation_and_write_write_conflict() {
    let fs = Arc::new(SimFs::new());
    let mut eng =
        MvccEngine::open(fs, SeededRng::from_seed_u64(1), LsmOptions::for_sim()).unwrap();

    // Seed initial state.
    let mut init = eng.begin_rw_txn(IsolationLevel::SnapshotIsolation);
    init.put("a", "10").unwrap();
    init.put("b", "20").unwrap();
    assert!(matches!(
        eng.commit_txn(&mut init).unwrap(),
        TxnOutcome::Committed { .. }
    ));

    // Read-Your-Own-Writes for both get and scan + Snapshot Isolation visibility.
    let mut t1 = eng.begin_rw_txn(IsolationLevel::SnapshotIsolation);
    let mut t2 = eng.begin_rw_txn(IsolationLevel::SnapshotIsolation);

    t1.put("a", "100").unwrap();
    t1.delete("b").unwrap();
    t1.put("c", "300").unwrap();
    assert_eq!(t1.get(&eng, b"a").unwrap(), Some(Bytes::from("100")));
    assert_eq!(t1.get(&eng, b"b").unwrap(), None);
    assert_eq!(
        t1.scan(&eng, b"a", b"z").unwrap(),
        vec![
            (Bytes::from("a"), Bytes::from("100")),
            (Bytes::from("c"), Bytes::from("300")),
        ]
    );
    // t2 still sees old snapshot.
    assert_eq!(t2.get(&eng, b"a").unwrap(), Some(Bytes::from("10")));
    assert_eq!(t2.get(&eng, b"b").unwrap(), Some(Bytes::from("20")));

    // First-Committer-Wins: t1 commits, t2 conflicts on write-write (Delete vs Put).
    assert!(matches!(
        eng.commit_txn(&mut t1).unwrap(),
        TxnOutcome::Committed { .. }
    ));
    t2.put("b", "999").unwrap();
    assert!(matches!(
        eng.commit_txn(&mut t2).unwrap(),
        TxnOutcome::Aborted(AbortReason::WriteWriteConflict { .. })
    ));
    assert_eq!(eng.active_snapshots(), 0);

    // Verify SI allows classic Write Skew when write sets are disjoint.
    let mut w1 = eng.begin_rw_txn(IsolationLevel::SnapshotIsolation);
    let mut w2 = eng.begin_rw_txn(IsolationLevel::SnapshotIsolation);
    let _ = w1.get(&eng, b"a").unwrap();
    let _ = w1.get(&eng, b"c").unwrap();
    let _ = w2.get(&eng, b"a").unwrap();
    let _ = w2.get(&eng, b"c").unwrap();
    w1.put("a", "skew_a").unwrap();
    w2.put("c", "skew_c").unwrap();
    assert!(matches!(
        eng.commit_txn(&mut w1).unwrap(),
        TxnOutcome::Committed { .. }
    ));
    assert!(matches!(
        eng.commit_txn(&mut w2).unwrap(),
        TxnOutcome::Committed { .. }
    ));
}

#[test]
fn ssi_blocks_write_skew_and_phantom_range() {
    let fs = Arc::new(SimFs::new());
    let mut eng =
        MvccEngine::open(fs, SeededRng::from_seed_u64(2), LsmOptions::for_sim()).unwrap();

    // Initialize dual bank accounts (invariant: sum >= 100).
    let mut init = eng.begin_rw_txn(IsolationLevel::SerializableSnapshot);
    init.put("acct_a", "100").unwrap();
    init.put("acct_b", "100").unwrap();
    assert!(matches!(
        eng.commit_txn(&mut init).unwrap(),
        TxnOutcome::Committed { .. }
    ));

    // Classic Write Skew under SSI: second committer MUST abort with ReadWriteConflict.
    let mut t1 = eng.begin_rw_txn(IsolationLevel::SerializableSnapshot);
    let mut t2 = eng.begin_rw_txn(IsolationLevel::SerializableSnapshot);
    let _ = t1.get(&eng, b"acct_a").unwrap();
    let _ = t1.get(&eng, b"acct_b").unwrap();
    let _ = t2.get(&eng, b"acct_a").unwrap();
    let _ = t2.get(&eng, b"acct_b").unwrap();
    t1.put("acct_a", "0").unwrap();
    t2.put("acct_b", "0").unwrap();
    assert!(matches!(
        eng.commit_txn(&mut t1).unwrap(),
        TxnOutcome::Committed { .. }
    ));
    assert!(matches!(
        eng.commit_txn(&mut t2).unwrap(),
        TxnOutcome::Aborted(AbortReason::ReadWriteConflict { .. })
    ));

    // Phantom range conflict under SSI (both insert and delete inside scanned range).
    let mut r1 = eng.begin_rw_txn(IsolationLevel::SerializableSnapshot);
    let _ = r1.scan(&eng, b"item_0", b"item_9").unwrap();
    let mut r2 = eng.begin_rw_txn(IsolationLevel::SerializableSnapshot);
    r2.put("item_5", "phantom").unwrap();
    assert!(matches!(
        eng.commit_txn(&mut r2).unwrap(),
        TxnOutcome::Committed { .. }
    ));
    r1.put("summary", "count=0").unwrap();
    assert!(matches!(
        eng.commit_txn(&mut r1).unwrap(),
        TxnOutcome::Aborted(AbortReason::RangeConflict { .. })
    ));

    // Phantom caused by DELETE (tombstone must still be detected by raw range check!).
    let mut d1 = eng.begin_rw_txn(IsolationLevel::SerializableSnapshot);
    let _ = d1.scan(&eng, b"item_0", b"item_9").unwrap();
    let mut d2 = eng.begin_rw_txn(IsolationLevel::SerializableSnapshot);
    d2.delete("item_5").unwrap();
    assert!(matches!(
        eng.commit_txn(&mut d2).unwrap(),
        TxnOutcome::Committed { .. }
    ));
    d1.put("summary", "count=1").unwrap();
    assert!(matches!(
        eng.commit_txn(&mut d1).unwrap(),
        TxnOutcome::Aborted(AbortReason::RangeConflict { .. })
    ));
    assert_eq!(eng.active_snapshots(), 0);
}

#[test]
fn watermark_protects_long_snapshot_and_reclaims_after_close() {
    let fs = Arc::new(SimFs::new());
    let mut opts = LsmOptions::for_sim();
    opts.level_count = 3;
    opts.memtable_size_bytes = 2 * 1024;
    opts.target_sst_size_bytes = 2 * 1024;
    opts.l0_compaction_trigger = 2;
    let mut eng = MvccEngine::open(fs.clone(), SeededRng::from_seed_u64(3), opts).unwrap();

    // Seed initial version and open a long-lived read-only snapshot.
    for i in 0..40u64 {
        eng.lsm_mut()
            .put(format!("k-{i:03}"), format!("v1-{i:03}-{}", "a".repeat(60)))
            .unwrap();
    }
    let ro = eng.begin_ro_txn();
    let pinned_ts = ro.read_ts();
    assert_eq!(eng.watermark(), pinned_ts);

    // Overwrite and delete all keys across multiple flushes + compactions to bottom level.
    for round in 2..=6u64 {
        for i in 0..40u64 {
            eng.lsm_mut()
                .put(
                    format!("k-{i:03}"),
                    format!("v{round}-{i:03}-{}", "b".repeat(60)),
                )
                .unwrap();
        }
        let _ = eng.force_freeze_memtable();
        while eng.flush_next_immutable().unwrap() {}
        while eng.compact_forced_once().unwrap() {}
    }
    for i in 0..40u64 {
        eng.lsm_mut().delete(format!("k-{i:03}")).unwrap();
    }
    let _ = eng.force_freeze_memtable();
    while eng.flush_next_immutable().unwrap() {}
    while eng.compact_forced_once().unwrap() {}

    // Long snapshot MUST still see every v1 value untouched!
    for i in 0..40u64 {
        assert_eq!(
            ro.get(&eng, format!("k-{i:03}").as_bytes()).unwrap(),
            Some(Bytes::from(format!("v1-{i:03}-{}", "a".repeat(60)))),
            "watermark GC prematurely dropped version visible to long snapshot"
        );
    }
    assert_eq!(eng.lsm().get(b"k-000").unwrap(), None);
    let bytes_while_pinned = fs.total_bytes();

    // Close long snapshot and compact again -> old versions and bottom tombstones MUST be reclaimed.
    eng.end_ro_txn(ro);
    assert_eq!(eng.active_snapshots(), 0);
    assert_eq!(eng.watermark(), eng.current_ts());
    // Re-trigger compaction across levels by flushing a tiny sentinel or forcing bottom merge.
    for i in 0..40u64 {
        eng.lsm_mut().delete(format!("k-{i:03}")).unwrap();
    }
    let _ = eng.force_freeze_memtable();
    while eng.flush_next_immutable().unwrap() {}
    while eng.compact_forced_once().unwrap() {}

    let bytes_after_release = fs.total_bytes();
    assert!(
        bytes_after_release * 4 < bytes_while_pinned,
        "expected significant reclamation after releasing watermark: pinned={bytes_while_pinned}B, after={bytes_after_release}B"
    );
    assert!(eng.lsm().scan(b"k-000", b"k-999").unwrap().is_empty());
}

#[derive(Clone, Copy, Debug)]
enum SimEvent {
    ClientStep,
    FlushStep,
    CompactStep,
    CrashAndRestart,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct RunSummary {
    committed: u64,
    aborted: u64,
    eio_hits: u64,
    crashes: u64,
    files: Vec<(String, Vec<u8>)>,
    trace: Vec<String>,
}

fn run_mvcc_dst_seed(seed: u64, profile: ChaosProfile, steps: usize) -> RunSummary {
    let fs = Arc::new(SimFs::new());
    let mut rng = SeededRng::from_seed_u64(seed);
    let mut sched: SimScheduler<SimEvent> = SimScheduler::new();
    let crash_cfg = profile.crash_config();
    let eio_prob = profile.eio_prob_per_10k();

    let mut opts = LsmOptions::for_sim();
    opts.memtable_size_bytes = 2 * 1024;
    opts.target_sst_size_bytes = 2 * 1024;
    opts.l0_compaction_trigger = 3;
    opts.l1_base_bytes = 4 * 1024;

    let mut eng = MvccEngine::open(
        fs.clone(),
        SeededRng::from_seed_u64(seed.wrapping_add(1)),
        opts.clone(),
    )
    .unwrap();
    let mut oracle = ShadowOracle::new();

    let mut ro_txns: Vec<ReadOnlyTxn> = Vec::new();
    let mut rw_txns: Vec<(ReadWriteTxn, Vec<(Bytes, Option<Bytes>)>)> = Vec::new();
    let mut active_flush = None;
    let mut active_comp = None;

    let mut committed = 0u64;
    let mut aborted = 0u64;
    let mut eio_hits = 0u64;
    let mut crashes = 0u64;

    // Seed initial event schedule.
    for _ in 0..steps {
        let r = rng.gen_range(0..100);
        let delay = rng.gen_range(1..10);
        let ev = if r < 68 {
            SimEvent::ClientStep
        } else if r < 82 {
            SimEvent::FlushStep
        } else if r < 95 {
            SimEvent::CompactStep
        } else {
            SimEvent::CrashAndRestart
        };
        sched.schedule_after(delay, ev);
    }

    let fail = |sched: &SimScheduler<SimEvent>, invariant: String| -> ! {
        DstFailureReport {
            seed,
            profile,
            scenario: "single_node_mvcc_chaos",
            test_bin: "phase3_mvcc_dst",
            invariant,
            last_events: sched.recent_trace(),
        }
        .panic_with_report()
    };

    while let Some((now_ms, seq, ev)) = sched.pop_next() {
        match ev {
            SimEvent::ClientStep => {
                let op = rng.gen_range(0..100);
                if op < 12 && ro_txns.len() < 3 {
                    let ro = eng.begin_ro_txn();
                    sched.record_trace(format!(
                        "t={now_ms} seq={seq} BEGIN_RO read_ts={}",
                        ro.read_ts()
                    ));
                    ro_txns.push(ro);
                } else if op < 22 && !ro_txns.is_empty() {
                    let idx = rng.gen_range(0..ro_txns.len() as u64) as usize;
                    let ro = ro_txns.swap_remove(idx);
                    let rts = ro.read_ts();
                    let k = format!("k-{:02}", rng.gen_range(0..40));
                    let got = ro.get(&eng, k.as_bytes()).unwrap();
                    let exp = oracle.get_at(k.as_bytes(), rts);
                    if got != exp {
                        fail(
                            &sched,
                            format!("RO get mismatch k={k} read_ts={rts} got={got:?} exp={exp:?}"),
                        );
                    }
                    let got_scan = ro.scan(&eng, b"k-00", b"k-99").unwrap();
                    let exp_scan = oracle.scan_at(b"k-00", b"k-99", rts);
                    if got_scan != exp_scan {
                        fail(
                            &sched,
                            format!("RO scan mismatch read_ts={rts}"),
                        );
                    }
                    sched.record_trace(format!("t={now_ms} seq={seq} END_RO read_ts={rts}"));
                    eng.end_ro_txn(ro);
                } else if op < 38 && rw_txns.len() < 4 {
                    let iso = if rng.gen_range(0..2) == 0 {
                        IsolationLevel::SnapshotIsolation
                    } else {
                        IsolationLevel::SerializableSnapshot
                    };
                    let rw = eng.begin_rw_txn(iso);
                    sched.record_trace(format!(
                        "t={now_ms} seq={seq} BEGIN_RW iso={iso:?} read_ts={}",
                        rw.read_ts()
                    ));
                    rw_txns.push((rw, Vec::new()));
                } else if op < 72 && !rw_txns.is_empty() {
                    let idx = rng.gen_range(0..rw_txns.len() as u64) as usize;
                    let (ref mut rw, ref mut log) = rw_txns[idx];
                    let sub = rng.gen_range(0..100);
                    let k = format!("k-{:02}", rng.gen_range(0..40));
                    if sub < 40 {
                        let v = format!("v-{seed}-{seq}");
                        rw.put(k.clone(), v.clone()).unwrap();
                        log.push((Bytes::from(k), Some(Bytes::from(v))));
                    } else if sub < 55 {
                        rw.delete(k.clone()).unwrap();
                        log.push((Bytes::from(k), None));
                    } else if sub < 80 {
                        let got = rw.get(&eng, k.as_bytes()).unwrap();
                        // Verify against oracle + local write buffer.
                        let exp = log
                            .iter()
                            .rev()
                            .find(|(lk, _)| lk.as_ref() == k.as_bytes())
                            .map(|(_, v)| v.clone())
                            .unwrap_or_else(|| oracle.get_at(k.as_bytes(), rw.read_ts()));
                        if got != exp {
                            fail(
                                &sched,
                                format!(
                                    "RW get mismatch k={k} read_ts={} got={got:?} exp={exp:?}",
                                    rw.read_ts()
                                ),
                            );
                        }
                    } else {
                        let a = rng.gen_range(0..35);
                        let b = a + rng.gen_range(1..12);
                        let start = format!("k-{a:02}");
                        let end = format!("k-{b:02}");
                        let _ = rw.scan(&eng, start.as_bytes(), end.as_bytes()).unwrap();
                    }
                } else if !rw_txns.is_empty() {
                    let idx = rng.gen_range(0..rw_txns.len() as u64) as usize;
                    let (mut rw, log) = rw_txns.swap_remove(idx);
                    if rng.gen_range(0..100) < 10 {
                        sched.record_trace(format!(
                            "t={now_ms} seq={seq} ABORT_RW read_ts={}",
                            rw.read_ts()
                        ));
                        eng.abort_txn(rw);
                        continue;
                    }
                    // Optional transient EIO injection before WAL append.
                    if rw.write_set_len() > 0 && rng.gen_range(0..10_000) < eio_prob {
                        fs.inject_next_write_eio(rng.gen_range(0..2) == 0);
                    }
                    let commit_payload = rw.to_commit_payload(0, 0);
                    let ops_len = commit_payload.write_set.len();
                    match eng.commit_txn(&mut rw) {
                        Ok(TxnOutcome::Committed { commit_ts }) => {
                            committed += 1;
                            for (k, v) in commit_payload.write_set {
                                match v {
                                    Some(val) => oracle.record_put(k, commit_ts, val),
                                    None => oracle.record_delete(k, commit_ts),
                                }
                            }
                            sched.record_trace(format!(
                                "t={now_ms} seq={seq} COMMIT ts={commit_ts} ops={ops_len}"
                            ));
                        }
                        Ok(TxnOutcome::Aborted(reason)) => {
                            aborted += 1;
                            sched.record_trace(format!(
                                "t={now_ms} seq={seq} CONFLICT_ABORT {reason:?}"
                            ));
                        }
                        Err(KvError::WriteStall) => {
                            active_flush = None;
                            let _ = eng.flush_next_immutable();
                            rw_txns.push((rw, log));
                        }
                        Err(KvError::Io(_)) => {
                            eio_hits += 1;
                            sched.record_trace(format!("t={now_ms} seq={seq} EIO_ON_COMMIT"));
                            eng.abort_txn(rw);
                        }
                        Err(e) => fail(&sched, format!("unexpected commit error: {e:?}")),
                    }
                }
            }
            SimEvent::FlushStep => {
                if active_flush.is_none() {
                    let _ = eng.force_freeze_memtable();
                    active_flush = eng.plan_flush();
                }
                if let Some(mut task) = active_flush.take() {
                    match eng.step_flush(&mut task, 4).unwrap() {
                        CompactionProgress::InProgress => active_flush = Some(task),
                        CompactionProgress::Done { output_ssts, .. } => {
                            sched.record_trace(format!(
                                "t={now_ms} seq={seq} FLUSH_DONE out={output_ssts}"
                            ));
                        }
                    }
                }
            }
            SimEvent::CompactStep => {
                if active_comp.is_none() {
                    active_comp = eng.plan_compaction().unwrap();
                }
                if let Some(mut task) = active_comp.take() {
                    match eng.step_compaction(&mut task, 5).unwrap() {
                        CompactionProgress::InProgress => active_comp = Some(task),
                        CompactionProgress::Done {
                            input_ssts,
                            output_ssts,
                        } => {
                            sched.record_trace(format!(
                                "t={now_ms} seq={seq} COMPACT_DONE in={input_ssts} out={output_ssts} wm={}",
                                eng.watermark()
                            ));
                        }
                    }
                }
            }
            SimEvent::CrashAndRestart => {
                crashes += 1;
                sched.record_trace(format!("t={now_ms} seq={seq} CRASH_AND_RESTART"));
                // Active in-memory transactions are lost on crash.
                ro_txns.clear();
                rw_txns.clear();
                drop(active_flush.take());
                drop(active_comp.take());
                drop(eng);

                fs.simulate_crash(&mut rng, &crash_cfg);
                eng = MvccEngine::open(
                    fs.clone(),
                    SeededRng::from_seed_u64(seed.wrapping_add(seq + 1000)),
                    opts.clone(),
                )
                .unwrap_or_else(|e| fail(&sched, format!("recovery failed: {e:?}")));

                let got = eng.lsm().scan(b"k-00", b"k-99").unwrap();
                let exp = oracle.scan_at(b"k-00", b"k-99", u64::MAX);
                if got != exp {
                    fail(
                        &sched,
                        format!(
                            "post-crash scan mismatch: got {} rows, exp {} rows",
                            got.len(),
                            exp.len()
                        ),
                    );
                }

                // Verify clean directory hygiene and disjoint L1+ ranges.
                let live_ids: BTreeSet<u64> = eng.lsm().live_sst_ids();
                for name in fs.list_dir().unwrap() {
                    if name.ends_with(".tmp") {
                        fail(&sched, format!("orphan tmp file left: {name}"));
                    }
                    if let Some(rest) = name.strip_prefix("sst_")
                        && let Some(digits) = rest.strip_suffix(".sst")
                    {
                        let id = digits.parse::<u64>().unwrap();
                        if !live_ids.contains(&id) {
                            fail(&sched, format!("unreferenced sst file left: {name}"));
                        }
                    }
                }
                for (lvl_idx, ranges) in eng.lsm().level_sst_ranges().into_iter().enumerate().skip(1)
                {
                    for pair in ranges.windows(2) {
                        if pair[0].2 >= pair[1].1 {
                            fail(
                                &sched,
                                format!(
                                    "level {lvl_idx} overlap between sst {} and {}",
                                    pair[0].0, pair[1].0
                                ),
                            );
                        }
                    }
                }
            }
        }
    }

    // Drain remaining active snapshots and verify final consistency.
    for ro in ro_txns.drain(..) {
        let rts = ro.read_ts();
        if ro.scan(&eng, b"k-00", b"k-99").unwrap() != oracle.scan_at(b"k-00", b"k-99", rts) {
            fail(&sched, format!("final RO scan mismatch read_ts={rts}"));
        }
        eng.end_ro_txn(ro);
    }
    for (rw, _) in rw_txns.drain(..) {
        eng.abort_txn(rw);
    }
    if eng.lsm().scan(b"k-00", b"k-99").unwrap() != oracle.scan_at(b"k-00", b"k-99", u64::MAX) {
        fail(&sched, "final full scan mismatch".into());
    }

    drop(active_flush.take());
    drop(active_comp.take());
    drop(eng);

    let files = fs
        .list_dir()
        .unwrap()
        .into_iter()
        .map(|name| (name.clone(), fs.file_bytes(&name).unwrap()))
        .collect();

    RunSummary {
        committed,
        aborted,
        eio_hits,
        crashes,
        files,
        trace: sched.recent_trace(),
    }
}

#[test]
fn dst_determinism_identical_across_runs() {
    let run_a = run_mvcc_dst_seed(982_341, ChaosProfile::Medium, 260);
    let run_b = run_mvcc_dst_seed(982_341, ChaosProfile::Medium, 260);
    assert!(run_a.committed > 0);
    assert_eq!(run_a.committed, run_b.committed);
    assert_eq!(run_a.aborted, run_b.aborted);
    assert_eq!(run_a.eio_hits, run_b.eio_hits);
    assert_eq!(run_a.crashes, run_b.crashes);
    assert_eq!(run_a.trace, run_b.trace);
    assert_eq!(
        run_a.files, run_b.files,
        "same DST seed must produce byte-for-byte identical disk state"
    );
}

#[test]
fn dst_500_seeds_mvcc_chaos() {
    if let Some(seed) = dst_seed_override() {
        let s = run_mvcc_dst_seed(seed, ChaosProfile::Medium, 220);
        println!(
            "DST_SEED={seed} OK: committed={} aborted={} eio={} crashes={}",
            s.committed, s.aborted, s.eio_hits, s.crashes
        );
        return;
    }
    for seed in 1..=500u64 {
        let _ = run_mvcc_dst_seed(seed, ChaosProfile::Medium, 180);
    }
}
