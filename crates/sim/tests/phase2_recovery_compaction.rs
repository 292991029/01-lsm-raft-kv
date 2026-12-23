use std::collections::BTreeSet;
use std::sync::Arc;

use bytes::Bytes;
use lsm_raft_core::env::{DeterministicRng, FileSystem, SeededRng};
use lsm_raft_core::error::KvError;
use lsm_raft_core::storage::{
    CURRENT_FILE, CompactionProgress, LsmCore, LsmOptions, RecoveryMode,
};
use lsm_raft_sim::fs::CrashFaultConfig;
use lsm_raft_sim::{ShadowOracle, SimFs};

#[test]
fn wal_torn_write_recovery_and_rotation() {
    let fs = Arc::new(SimFs::new());
    let opts = LsmOptions::for_sim();
    let wal_id = {
        let mut lsm =
            LsmCore::open(fs.clone(), SeededRng::from_seed_u64(101), opts.clone()).unwrap();
        lsm.put("k1", "v1").unwrap();
        lsm.put("k2", "v2").unwrap();
        lsm.stats().active_wal_id
    };

    // Append a torn trailing frame directly to the active WAL.
    let wal_name = format!("wal_{wal_id:06}.log");
    let mut raw = fs.file_bytes(&wal_name).unwrap();
    raw.extend_from_slice(&[0xDE, 0xAD, 0xBE, 0xEF, 0x20, 0x00, 0x00, 0x00, 0x01, 0xAA]);
    fs.overwrite_file(&wal_name, raw).unwrap();

    // Default recovery tolerates trailing tear and rotates to a brand-new WAL.
    let mut recovered =
        LsmCore::open(fs.clone(), SeededRng::from_seed_u64(102), opts.clone()).unwrap();
    assert_eq!(recovered.get(b"k1").unwrap(), Some(Bytes::from("v1")));
    assert_eq!(recovered.get(b"k2").unwrap(), Some(Bytes::from("v2")));
    assert!(recovered.stats().active_wal_id > wal_id);

    // Subsequent writes remain durable across another restart.
    recovered.put("k3", "v3").unwrap();
    drop(recovered);
    let reopened = LsmCore::open(fs, SeededRng::from_seed_u64(103), opts).unwrap();
    assert_eq!(reopened.get(b"k3").unwrap(), Some(Bytes::from("v3")));
}

#[test]
fn bitflip_corruption_detected_across_wal_manifest_sst() {
    // 1) WAL tail-frame BitFlip detected in Strict mode.
    let fs = Arc::new(SimFs::new());
    let wal_id = {
        let mut lsm =
            LsmCore::open(fs.clone(), SeededRng::from_seed_u64(1), LsmOptions::for_sim()).unwrap();
        lsm.put("a", "alpha").unwrap();
        lsm.put("b", "beta").unwrap();
        lsm.stats().active_wal_id
    };
    let wal_name = format!("wal_{wal_id:06}.log");
    let wal_len = fs.file_bytes(&wal_name).unwrap().len();
    fs.corrupt_byte(&wal_name, wal_len - 2).unwrap();
    let mut strict_opts = LsmOptions::for_sim();
    strict_opts.recovery_mode = RecoveryMode::Strict;
    assert!(matches!(
        LsmCore::open(fs, SeededRng::from_seed_u64(2), strict_opts),
        Err(KvError::Corruption(_))
    ));

    // 2) WAL mid-log BitFlip detected even in default TolerateTailTear mode.
    let fs_mid = Arc::new(SimFs::new());
    let wal_id_mid = {
        let mut lsm =
            LsmCore::open(fs_mid.clone(), SeededRng::from_seed_u64(3), LsmOptions::for_sim())
                .unwrap();
        lsm.put("a", "alpha").unwrap();
        lsm.put("b", "beta").unwrap();
        lsm.stats().active_wal_id
    };
    fs_mid
        .corrupt_byte(&format!("wal_{wal_id_mid:06}.log"), 10)
        .unwrap();
    assert!(matches!(
        LsmCore::open(fs_mid, SeededRng::from_seed_u64(4), LsmOptions::for_sim()),
        Err(KvError::Corruption(_))
    ));

    // 3) MANIFEST BitFlip detected in Strict mode.
    let fs_m = Arc::new(SimFs::new());
    {
        let mut lsm =
            LsmCore::open(fs_m.clone(), SeededRng::from_seed_u64(5), LsmOptions::for_sim())
                .unwrap();
        lsm.put("x", "val").unwrap();
        lsm.force_freeze_memtable().unwrap();
        lsm.flush_next_immutable().unwrap();
    }
    let manifest_name = String::from_utf8(fs_m.file_bytes(CURRENT_FILE).unwrap())
        .unwrap()
        .trim()
        .to_string();
    fs_m.corrupt_byte(&manifest_name, 10).unwrap();
    let mut strict_m = LsmOptions::for_sim();
    strict_m.recovery_mode = RecoveryMode::Strict;
    assert!(matches!(
        LsmCore::open(fs_m, SeededRng::from_seed_u64(6), strict_m),
        Err(KvError::Corruption(_))
    ));
}

#[test]
fn eio_poisons_wal_and_rotates_cleanly() {
    let fs = Arc::new(SimFs::new());
    let mut lsm =
        LsmCore::open(fs.clone(), SeededRng::from_seed_u64(202), LsmOptions::for_sim()).unwrap();
    lsm.put("good1", "v1").unwrap();
    let wal_before = lsm.stats().active_wal_id;

    // Inject partial write + EIO: failed write must NOT pollute MemTable or reuse dirty handle.
    fs.inject_next_write_eio(true);
    let err = lsm.put("failed_key", "should_not_exist");
    assert!(matches!(err, Err(KvError::Io(_))));
    assert_eq!(lsm.get(b"failed_key").unwrap(), None);
    assert!(
        lsm.stats().active_wal_id > wal_before,
        "WAL must rotate after poisoned EIO handle"
    );

    lsm.put("good2", "v2").unwrap();
    drop(lsm);

    // Restart must recover good1 & good2 cleanly while discarding failed_key's torn prefix.
    let reopened =
        LsmCore::open(fs, SeededRng::from_seed_u64(203), LsmOptions::for_sim()).unwrap();
    assert_eq!(reopened.get(b"good1").unwrap(), Some(Bytes::from("v1")));
    assert_eq!(reopened.get(b"failed_key").unwrap(), None);
    assert_eq!(reopened.get(b"good2").unwrap(), Some(Bytes::from("v2")));
}

#[test]
fn tombstone_does_not_resurrect_lower_level_keys() {
    let fs = Arc::new(SimFs::new());
    let mut opts = LsmOptions::for_sim();
    opts.level_count = 3; // L0, L1, L2
    let mut lsm = LsmCore::open(fs, SeededRng::from_seed_u64(303), opts).unwrap();

    // Put k1 and push it all the way down to L2.
    lsm.put("k1", "old_val").unwrap();
    lsm.force_freeze_memtable().unwrap();
    lsm.flush_next_immutable().unwrap();
    while lsm.compact_forced_once(lsm.current_ts()).unwrap() {}
    assert_eq!(lsm.level_sst_counts(), vec![0, 0, 1]);

    // Write tombstone in L0 and compact L0 -> L1 only.
    lsm.delete("k1").unwrap();
    lsm.force_freeze_memtable().unwrap();
    lsm.flush_next_immutable().unwrap();
    lsm.compact_forced_once(lsm.current_ts()).unwrap(); // L0 -> L1
    assert_eq!(lsm.level_sst_counts(), vec![0, 1, 1]);
    // Tombstone MUST have been preserved in L1 because L2 overlaps k1!
    assert_eq!(lsm.get(b"k1").unwrap(), None);

    // Now compact L1 -> L2: bottom level is cleared completely (no empty SST created).
    lsm.compact_forced_once(lsm.current_ts()).unwrap();
    assert_eq!(lsm.level_sst_counts(), vec![0, 0, 0]);
    assert_eq!(lsm.get(b"k1").unwrap(), None);
}

#[test]
fn lru_block_cache_hits_and_deterministic_eviction() {
    let fs = Arc::new(SimFs::new());
    let mut opts = LsmOptions::for_sim();
    opts.target_block_size_bytes = 256;
    opts.block_cache_bytes = 1024; // holds only a few blocks -> forces evictions

    let mut lsm = LsmCore::open(fs, SeededRng::from_seed_u64(404), opts).unwrap();
    for i in 0..80u64 {
        lsm.put(format!("k-{i:04}"), format!("val-{i:04}-padding")).unwrap();
    }
    lsm.force_freeze_memtable().unwrap();
    lsm.flush_next_immutable().unwrap();

    // Repeated reads of k-0000 should hit the cache.
    assert_eq!(lsm.get(b"k-0000").unwrap(), Some(Bytes::from("val-0000-padding")));
    let hits_before = lsm.cache_stats().hits;
    assert_eq!(lsm.get(b"k-0000").unwrap(), Some(Bytes::from("val-0000-padding")));
    assert!(lsm.cache_stats().hits > hits_before, "expected cache hit on repeat read");

    // Sweep through all keys to trigger deterministic LRU evictions.
    for i in 0..80u64 {
        let _ = lsm.get(format!("k-{i:04}").as_bytes()).unwrap();
    }
    assert!(
        lsm.cache_stats().evictions > 0,
        "expected deterministic LRU evictions under tight cache budget"
    );
}

fn run_crash_dst_seed(seed: u64) {
    let fs = Arc::new(SimFs::new());
    let mut rng = SeededRng::from_seed_u64(seed);
    let mut opts = LsmOptions::for_sim();
    opts.memtable_size_bytes = 2 * 1024;
    opts.target_sst_size_bytes = 2 * 1024;
    opts.l0_compaction_trigger = 3;
    opts.l1_base_bytes = 4 * 1024;

    let crash_cfg = CrashFaultConfig {
        torn_write_prob_pct: 40,
        unsynced_dir_rollback_prob_pct: 40,
    };

    let mut lsm = LsmCore::open(
        fs.clone(),
        SeededRng::from_seed_u64(seed.wrapping_add(1)),
        opts.clone(),
    )
    .unwrap();
    let mut oracle = ShadowOracle::new();
    let mut active_flush = None;
    let mut active_comp = None;

    for step in 0..260usize {
        let op = rng.gen_range(0..100);
        if op < 45 {
            let k = format!("k-{:03}", rng.gen_range(0..80));
            let v = format!("v-{seed}-{step}-{}", rng.next_u64() % 10_000);
            match lsm.put(k.clone(), v.clone()) {
                Ok(ts) => oracle.record_put(k, ts, v),
                Err(KvError::WriteStall) => {
                    active_flush = None;
                    lsm.flush_next_immutable().unwrap();
                    let ts = lsm.put(k.clone(), v.clone()).unwrap();
                    oracle.record_put(k, ts, v);
                }
                Err(e) => panic!("seed={seed} step={step} put error: {e:?}"),
            }
        } else if op < 62 {
            let k = format!("k-{:03}", rng.gen_range(0..80));
            match lsm.delete(k.clone()) {
                Ok(ts) => oracle.record_delete(k, ts),
                Err(KvError::WriteStall) => {
                    active_flush = None;
                    lsm.flush_next_immutable().unwrap();
                    let ts = lsm.delete(k.clone()).unwrap();
                    oracle.record_delete(k, ts);
                }
                Err(e) => panic!("seed={seed} step={step} delete error: {e:?}"),
            }
        } else if op < 76 {
            if active_flush.is_none() {
                let _ = lsm.force_freeze_memtable();
                active_flush = lsm.plan_flush();
            }
            if let Some(mut task) = active_flush.take()
                && matches!(
                    lsm.step_flush(&mut task, 3).unwrap(),
                    CompactionProgress::InProgress
                )
            {
                active_flush = Some(task);
            }
        } else if op < 90 {
            if active_comp.is_none() {
                active_comp = lsm.plan_compaction_latest().unwrap();
            }
            if let Some(mut task) = active_comp.take()
                && matches!(
                    lsm.step_compaction(&mut task, 4).unwrap(),
                    CompactionProgress::InProgress
                )
            {
                active_comp = Some(task);
            }
        } else {
            // Abrupt power loss mid-flush / mid-compaction / mid-write!
            drop(active_flush.take());
            drop(active_comp.take());
            drop(lsm);

            fs.simulate_crash(&mut rng, &crash_cfg);
            lsm = LsmCore::open(
                fs.clone(),
                SeededRng::from_seed_u64(seed.wrapping_add(step as u64 + 7)),
                opts.clone(),
            )
            .unwrap_or_else(|e| panic!("seed={seed} step={step} recovery failed: {e:?}"));

            // Verify zero acknowledged data loss & exact match with ShadowOracle.
            assert_eq!(
                lsm.scan(b"k-000", b"k-999").unwrap(),
                oracle.scan_at(b"k-000", b"k-999", u64::MAX),
                "seed={seed} step={step} mismatch after crash recovery"
            );

            // Verify no orphan `.tmp` or unreferenced `.sst` files remain after recovery.
            let live_ids: BTreeSet<u64> = lsm.live_sst_ids();
            for name in fs.list_dir().unwrap() {
                assert!(
                    !name.ends_with(".tmp"),
                    "seed={seed} orphan tmp file left after recovery: {name}"
                );
                if let Some(rest) = name.strip_prefix("sst_")
                    && let Some(digits) = rest.strip_suffix(".sst")
                {
                    let id = digits.parse::<u64>().unwrap();
                    assert!(
                        live_ids.contains(&id),
                        "seed={seed} unreferenced sst file left after recovery: {name}"
                    );
                }
            }

            // Verify L1..Ln key ranges are strictly sorted and non-overlapping.
            for (lvl_idx, ranges) in lsm.level_sst_ranges().into_iter().enumerate().skip(1) {
                for pair in ranges.windows(2) {
                    assert!(
                        pair[0].2 < pair[1].1,
                        "seed={seed} level {lvl_idx} overlap between sst {} and {}",
                        pair[0].0,
                        pair[1].0
                    );
                }
            }
        }
    }
}

#[test]
fn dst_200_seeds_crash_recovery() {
    if let Ok(seed_str) = std::env::var("DST_SEED") {
        let seed: u64 = seed_str.parse().expect("invalid DST_SEED");
        run_crash_dst_seed(seed);
        return;
    }
    for seed in 1..=200u64 {
        run_crash_dst_seed(seed);
    }
}

/// Phase 2 acceptance gate: write 100k keys, delete all 100k, compact, verify disk < 15%.
/// Run with:
/// `cargo test --offline --release -p lsm-raft-sim --test phase2_recovery_compaction space_reclamation_100k_keys_delete_and_compact -- --ignored --nocapture`
#[test]
#[ignore]
fn space_reclamation_100k_keys_delete_and_compact() {
    let total = 100_000u64;
    let fs = Arc::new(SimFs::new());
    let mut opts = LsmOptions::default();
    opts.memtable_size_bytes = 1024 * 1024;
    opts.target_sst_size_bytes = 1024 * 1024;
    opts.l1_base_bytes = 4 * 1024 * 1024;
    opts.sync_on_write = false;

    let mut lsm = LsmCore::open(fs.clone(), SeededRng::from_seed_u64(505), opts).unwrap();

    for i in 0..total {
        let k = format!("k-{i:06}");
        let v = format!("value-{i:06}-{}", "x".repeat(80));
        if matches!(lsm.put(k.clone(), v.clone()), Err(KvError::WriteStall)) {
            lsm.flush_next_immutable().unwrap();
            lsm.put(k, v).unwrap();
        }
    }
    while lsm.flush_next_immutable().unwrap() {}
    lsm.force_freeze_memtable().unwrap();
    while lsm.flush_next_immutable().unwrap() {}
    while lsm.compact_forced_once(lsm.current_ts()).unwrap() {}
    let active_bytes = fs.total_bytes();
    assert!(active_bytes > 0);

    // Delete all 100,000 keys and compact to steady state.
    for i in 0..total {
        let k = format!("k-{i:06}");
        if matches!(lsm.delete(k.clone()), Err(KvError::WriteStall)) {
            lsm.flush_next_immutable().unwrap();
            lsm.delete(k).unwrap();
        }
    }
    while lsm.flush_next_immutable().unwrap() {}
    lsm.force_freeze_memtable().unwrap();
    while lsm.flush_next_immutable().unwrap() {}
    while lsm.compact_forced_once(lsm.current_ts()).unwrap() {}

    let reclaimed_bytes = fs.total_bytes();
    let ratio_pct = (reclaimed_bytes as f64) * 100.0 / (active_bytes as f64);
    println!(
        "Space reclamation: active={active_bytes}B, after_delete={reclaimed_bytes}B ({ratio_pct:.2}%), levels={:?}",
        lsm.level_sst_counts()
    );
    assert!(
        lsm.scan(b"k-000000", b"k-999999").unwrap().is_empty(),
        "expected empty database after deleting all keys"
    );
    assert!(
        reclaimed_bytes * 100 < active_bytes * 15,
        "expected disk usage < 15% of active data, got {ratio_pct:.2}%"
    );
}
