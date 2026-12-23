use std::sync::Arc;
use std::time::Instant;

use bytes::Bytes;
use lsm_raft_core::codec::{InternalKey, MAX_USER_KEY_LEN};
use lsm_raft_core::env::{DeterministicRng, FileSystem, SeededRng};
use lsm_raft_core::error::KvError;
use lsm_raft_core::storage::{
    BloomFilter, CompactionProgress, FOOTER_SIZE, LsmCore, LsmOptions, SsTable, SsTableBuilder,
};
use lsm_raft_sim::{ShadowOracle, SimFs};

#[test]
fn prefix_keys_and_mvcc_across_mem_imm_l0() {
    let fs = Arc::new(SimFs::new());
    let mut lsm = LsmCore::open(fs, SeededRng::from_seed_u64(11), LsmOptions::for_sim()).unwrap();

    // Write interleaving prefix keys across active memtable, immutable, and L0 SSTable.
    let ts1 = lsm.put("a", "a_v1").unwrap();
    let ts2 = lsm.put("ab", "ab_v1").unwrap();
    let ts3 = lsm.put("abc", "abc_v1").unwrap();
    lsm.force_freeze_memtable().unwrap();
    lsm.flush_next_immutable().unwrap();

    let ts4 = lsm.put("a", "a_v2").unwrap();
    let ts5 = lsm.delete("ab").unwrap();
    lsm.force_freeze_memtable().unwrap(); // stays in immutable

    let ts6 = lsm.put("ab", "ab_v2").unwrap();
    let ts7 = lsm.delete("a").unwrap();

    // Point reads at every historical timestamp.
    assert_eq!(lsm.get_at(b"a", ts1).unwrap(), Some(Bytes::from("a_v1")));
    assert_eq!(lsm.get_at(b"ab", ts1).unwrap(), None);
    assert_eq!(lsm.get_at(b"ab", ts2).unwrap(), Some(Bytes::from("ab_v1")));
    assert_eq!(lsm.get_at(b"abc", ts3).unwrap(), Some(Bytes::from("abc_v1")));
    assert_eq!(lsm.get_at(b"a", ts4).unwrap(), Some(Bytes::from("a_v2")));
    assert_eq!(lsm.get_at(b"ab", ts5).unwrap(), None);
    assert_eq!(lsm.get_at(b"ab", ts6).unwrap(), Some(Bytes::from("ab_v2")));
    assert_eq!(lsm.get_at(b"a", ts7).unwrap(), None);

    // Range scans at different snapshots.
    assert_eq!(
        lsm.scan_at(b"a", b"abd", ts3).unwrap(),
        vec![
            (Bytes::from("a"), Bytes::from("a_v1")),
            (Bytes::from("ab"), Bytes::from("ab_v1")),
            (Bytes::from("abc"), Bytes::from("abc_v1")),
        ]
    );
    assert_eq!(
        lsm.scan_at(b"a", b"abd", ts5).unwrap(),
        vec![
            (Bytes::from("a"), Bytes::from("a_v2")),
            (Bytes::from("abc"), Bytes::from("abc_v1")),
        ]
    );
    assert_eq!(
        lsm.scan(b"a", b"abd").unwrap(),
        vec![
            (Bytes::from("ab"), Bytes::from("ab_v2")),
            (Bytes::from("abc"), Bytes::from("abc_v1")),
        ]
    );
}

#[test]
fn boundary_and_malformed_inputs() {
    let fs = Arc::new(SimFs::new());
    let mut lsm = LsmCore::open(fs.clone(), SeededRng::from_seed_u64(13), LsmOptions::for_sim()).unwrap();

    // Empty value.
    lsm.put("empty", "").unwrap();
    assert_eq!(lsm.get(b"empty").unwrap(), Some(Bytes::new()));

    // Oversized value (> 4KB) occupies its own data block.
    let big_val = vec![b'X'; 12 * 1024];
    lsm.put("big_val", big_val.clone()).unwrap();

    // Maximum allowed user key (65535 B).
    let max_key = vec![b'K'; MAX_USER_KEY_LEN];
    lsm.put(max_key.clone(), "ok").unwrap();

    // Key exceeding MAX_USER_KEY_LEN must be rejected.
    let too_big_key = vec![b'Z'; MAX_USER_KEY_LEN + 1];
    assert!(matches!(
        lsm.put(too_big_key, "nope"),
        Err(KvError::InvalidArgument(_))
    ));

    lsm.force_freeze_memtable().unwrap();
    lsm.flush_next_immutable().unwrap();
    assert_eq!(lsm.get(b"empty").unwrap(), Some(Bytes::new()));
    assert_eq!(lsm.get(b"big_val").unwrap(), Some(Bytes::from(big_val)));
    assert_eq!(lsm.get(&max_key).unwrap(), Some(Bytes::from("ok")));

    // Empty SSTable builder must refuse to finish.
    let mut empty_writer = fs.create_new("empty.sst").unwrap();
    let empty_builder = SsTableBuilder::new(4096);
    assert!(matches!(
        empty_builder.finish_to_file(&mut empty_writer),
        Err(KvError::InvalidArgument(_))
    ));

    // Empty Bloom filter must never panic / divide by zero.
    let empty_bf = BloomFilter::build(&[]);
    assert!(!empty_bf.may_contain(b"foo"));
}

#[test]
fn same_user_key_version_chain_never_splits_across_ssts() {
    let fs = Arc::new(SimFs::new());
    let mut opts = LsmOptions::for_sim();
    opts.target_sst_size_bytes = 2 * 1024;
    opts.target_block_size_bytes = 512;
    opts.memtable_size_bytes = 64 * 1024;

    let mut lsm = LsmCore::open(fs.clone(), SeededRng::from_seed_u64(19), opts).unwrap();

    // Write 120 versions of the same user key (> target_sst_size_bytes).
    let mut timestamps = Vec::new();
    for i in 0..120u64 {
        let val = format!("version-{i:04}-padding-payload-to-grow-chain");
        timestamps.push((lsm.put("hot_key", val.clone()).unwrap(), val));
    }
    lsm.put("zzz_after", "tail").unwrap();

    lsm.force_freeze_memtable().unwrap();
    lsm.flush_next_immutable().unwrap();

    let stats = lsm.stats();
    let mut sst_containing_hot_key = 0;
    for sst_id in stats.l0_sst_ids {
        let reader = fs.open_read(&format!("sst_{sst_id:06}.sst")).unwrap();
        let sst = SsTable::<SimFs>::open(sst_id, reader).unwrap();
        if sst.first_user_key() <= b"hot_key".as_slice()
            && sst.last_user_key() >= b"hot_key".as_slice()
        {
            sst_containing_hot_key += 1;
        }
    }
    assert_eq!(
        sst_containing_hot_key, 1,
        "all versions of a single user_key must stay inside one SSTable"
    );

    for (ts, expected) in timestamps {
        assert_eq!(lsm.get_at(b"hot_key", ts).unwrap(), Some(Bytes::from(expected)));
    }
}

#[test]
fn bloom_filter_zero_false_negatives_and_low_fpr() {
    let n = 10_000usize;
    let keys: Vec<Vec<u8>> = (0..n).map(|i| format!("key-{i:08}").into_bytes()).collect();
    let refs: Vec<&[u8]> = keys.iter().map(Vec::as_slice).collect();
    let bf = BloomFilter::build(&refs);
    let decoded = BloomFilter::decode(&bf.encode()).unwrap();

    for key in &keys {
        assert!(decoded.may_contain(key), "false negative detected");
    }

    let mut false_positives = 0usize;
    let probe = 10_000usize;
    for i in n..(n + probe) {
        let k = format!("key-{i:08}");
        if decoded.may_contain(k.as_bytes()) {
            false_positives += 1;
        }
    }
    let fpr = false_positives as f64 / probe as f64;
    assert!(
        fpr < 0.02,
        "bloom filter false positive rate too high: {fpr:.4}"
    );
}

#[test]
fn sstable_detects_single_bit_corruption_in_every_section() {
    let fs = Arc::new(SimFs::new());
    let mut writer = fs.create_new("sst_test.sst").unwrap();
    let mut builder = SsTableBuilder::new(256);

    for i in 0..80u64 {
        let k = format!("k-{i:04}");
        let v = format!("value-{i:04}-payload");
        builder.add(&InternalKey::put(k, i + 1), v.as_bytes()).unwrap();
    }
    let (_meta, total_size) = builder.finish_to_file(&mut writer).unwrap();
    drop(writer);

    let orig = fs.file_bytes("sst_test.sst").unwrap();
    assert_eq!(orig.len() as u64, total_size);

    // Read footer offsets so we explicitly flip one byte in every block section.
    let footer_start = orig.len() - FOOTER_SIZE;
    let filter_off = u64::from_le_bytes(orig[footer_start..footer_start + 8].try_into().unwrap()) as usize;
    let index_off = u64::from_le_bytes(orig[footer_start + 12..footer_start + 20].try_into().unwrap()) as usize;
    let meta_off = u64::from_le_bytes(orig[footer_start + 24..footer_start + 32].try_into().unwrap()) as usize;

    let section_offsets = [
        ("data_block", 4usize),
        ("filter_block", filter_off + 2),
        ("index_block", index_off + 2),
        ("meta_block", meta_off + 2),
        ("footer", footer_start + 10),
        ("footer_magic", footer_start + 42),
    ];

    for (name, offset) in section_offsets {
        let test_fs = Arc::new(SimFs::new());
        let mut w = test_fs.create_new("victim.sst").unwrap();
        lsm_raft_core::env::WritableFile::write_all(&mut w, &orig).unwrap();
        lsm_raft_core::env::WritableFile::sync_data(&mut w).unwrap();
        drop(w);

        test_fs.corrupt_byte("victim.sst", offset).unwrap();
        let reader = test_fs.open_read("victim.sst").unwrap();
        let res = SsTable::<SimFs>::open(1, reader).and_then(|sst| {
            // Data block corruption triggers on block read / lookup.
            sst.get_at(b"k-0000", 100)
        });
        assert!(
            matches!(res, Err(KvError::Corruption(_))),
            "corruption in {name} (offset {offset}) was not detected: {res:?}"
        );
    }
}

#[test]
fn write_stall_backpressure_and_steppable_flush() {
    let fs = Arc::new(SimFs::new());
    let mut opts = LsmOptions::for_sim();
    opts.memtable_size_bytes = 256;
    opts.max_immutable_memtables = 2;

    let mut lsm = LsmCore::open(fs, SeededRng::from_seed_u64(23), opts).unwrap();

    // Fill active + 2 immutable memtables until WriteStall fires.
    let mut stalled = false;
    let mut written = Vec::new();
    for i in 0..500u64 {
        let k = format!("k-{i:04}");
        let v = "x".repeat(80);
        match lsm.put(k.clone(), v.clone()) {
            Ok(_) => written.push((k, v)),
            Err(KvError::WriteStall) => {
                stalled = true;
                break;
            }
            Err(e) => panic!("unexpected error: {e:?}"),
        }
    }
    assert!(stalled, "expected WriteStall when immutable queue is full");

    // Step-flush one immutable memtable with tiny budget while reading live state.
    let mut task = lsm.plan_flush().expect("must have immutable memtable");
    let mut steps = 0usize;
    loop {
        steps += 1;
        // Verify reads remain accurate mid-flush.
        let (sample_k, sample_v) = &written[0];
        assert_eq!(lsm.get(sample_k.as_bytes()).unwrap(), Some(Bytes::from(sample_v.clone())));
        match lsm.step_flush(&mut task, 2).unwrap() {
            CompactionProgress::InProgress => {}
            CompactionProgress::Done { output_ssts, .. } => {
                assert!(output_ssts >= 1);
                break;
            }
        }
    }
    assert!(steps >= 2, "expected multiple flush steps with budget=2");

    // Writes resume cleanly after flush freed a slot.
    lsm.put("after_stall", "recovered").unwrap();
    assert_eq!(lsm.get(b"after_stall").unwrap(), Some(Bytes::from("recovered")));
}

fn run_deterministic_workload(seed: u64) -> Vec<(String, Vec<u8>)> {
    let fs = Arc::new(SimFs::new());
    let mut rng = SeededRng::from_seed_u64(seed);
    let mut lsm = LsmCore::open(
        fs.clone(),
        SeededRng::from_seed_u64(seed.wrapping_add(1)),
        LsmOptions::for_sim(),
    )
    .unwrap();

    let mut active_flush = None;
    for i in 0..1_500u64 {
        let key = format!("k-{:04}", rng.gen_range(0..200));
        let op = rng.gen_range(0..10);
        if op < 7 {
            let val = format!("v-{i}-{}", rng.next_u64());
            if matches!(lsm.put(key, val), Err(KvError::WriteStall)) {
                lsm.flush_next_immutable().unwrap();
            }
        } else if matches!(lsm.delete(key), Err(KvError::WriteStall)) {
            lsm.flush_next_immutable().unwrap();
        }

        if active_flush.is_none() && i % 97 == 0 {
            let _ = lsm.force_freeze_memtable();
            active_flush = lsm.plan_flush();
        }
        if let Some(mut task) = active_flush.take()
            && matches!(lsm.step_flush(&mut task, 7).unwrap(), CompactionProgress::InProgress)
        {
            active_flush = Some(task);
        }
    }
    if let Some(mut task) = active_flush.take() {
        while matches!(lsm.step_flush(&mut task, 64).unwrap(), CompactionProgress::InProgress) {}
    }
    let _ = lsm.force_freeze_memtable();
    while lsm.flush_next_immutable().unwrap() {}

    fs.list_dir()
        .unwrap()
        .into_iter()
        .map(|name| {
            let bytes = fs.file_bytes(&name).unwrap();
            (name, bytes)
        })
        .collect()
}

#[test]
fn deterministic_seed_produces_byte_identical_sstables() {
    let run_a = run_deterministic_workload(42);
    let run_b = run_deterministic_workload(42);
    assert!(!run_a.is_empty());
    assert_eq!(run_a, run_b, "same seed must produce byte-for-byte identical SSTables");
}

#[test]
fn shadow_oracle_random_chaos_20k_ops() {
    let fs = Arc::new(SimFs::new());
    let mut rng = SeededRng::from_seed_u64(982_341);
    let mut opts = LsmOptions::for_sim();
    opts.memtable_size_bytes = 4 * 1024;
    opts.target_sst_size_bytes = 4 * 1024;
    opts.max_immutable_memtables = 4;

    let mut lsm = LsmCore::open(fs, SeededRng::from_seed_u64(982_342), opts).unwrap();
    let mut oracle = ShadowOracle::new();
    let mut active_flush = None;
    let mut snapshots = vec![0u64];

    for _step in 0..20_000usize {
        let op = rng.gen_range(0..100);
        if op < 40 {
            let k = format!("k-{:04}", rng.gen_range(0..300));
            let v = format!("v-{}", rng.next_u64() % 100_000);
            match lsm.put(k.clone(), v.clone()) {
                Ok(ts) => {
                    oracle.record_put(k, ts, v);
                    if ts % 500 == 0 {
                        snapshots.push(ts);
                    }
                }
                Err(KvError::WriteStall) => {
                    active_flush = None;
                    lsm.flush_next_immutable().unwrap();
                    let ts = lsm.put(k.clone(), v.clone()).unwrap();
                    oracle.record_put(k, ts, v);
                }
                Err(e) => panic!("put failed: {e:?}"),
            }
        } else if op < 55 {
            let k = format!("k-{:04}", rng.gen_range(0..300));
            match lsm.delete(k.clone()) {
                Ok(ts) => oracle.record_delete(k, ts),
                Err(KvError::WriteStall) => {
                    active_flush = None;
                    lsm.flush_next_immutable().unwrap();
                    let ts = lsm.delete(k.clone()).unwrap();
                    oracle.record_delete(k, ts);
                }
                Err(e) => panic!("delete failed: {e:?}"),
            }
        } else if op < 75 {
            let k = format!("k-{:04}", rng.gen_range(0..320));
            let read_ts = if rng.gen_range(0..3) == 0 {
                snapshots[rng.gen_range(0..snapshots.len() as u64) as usize]
            } else {
                u64::MAX
            };
            assert_eq!(
                lsm.get_at(k.as_bytes(), read_ts).unwrap(),
                oracle.get_at(k.as_bytes(), read_ts),
                "get_at mismatch for key={k} read_ts={read_ts}"
            );
        } else if op < 88 {
            let a = rng.gen_range(0..320);
            let b = a + rng.gen_range(1..40);
            let start = format!("k-{a:04}");
            let end = format!("k-{b:04}");
            let read_ts = if rng.gen_range(0..3) == 0 {
                snapshots[rng.gen_range(0..snapshots.len() as u64) as usize]
            } else {
                u64::MAX
            };
            assert_eq!(
                lsm.scan_at(start.as_bytes(), end.as_bytes(), read_ts).unwrap(),
                oracle.scan_at(start.as_bytes(), end.as_bytes(), read_ts),
                "scan_at mismatch for [{start}, {end}) read_ts={read_ts}"
            );
        } else if op < 94 {
            let _ = lsm.force_freeze_memtable();
        } else {
            if active_flush.is_none() {
                active_flush = lsm.plan_flush();
            }
            if let Some(mut task) = active_flush.take()
                && matches!(lsm.step_flush(&mut task, 5).unwrap(), CompactionProgress::InProgress)
            {
                active_flush = Some(task);
            }
        }
    }
}

/// Phase 1 acceptance gate: 1,000,000 keys write/overwrite/delete + verification.
/// Run with:
/// `cargo test --release -p lsm-raft-sim --test phase1_lsm test_one_million_keys_correctness -- --ignored --nocapture`
#[test]
#[ignore]
fn test_one_million_keys_correctness() {
    let total = 1_000_000u64;
    let fs = Arc::new(SimFs::new());
    let mut opts = LsmOptions::default();
    opts.memtable_size_bytes = 4 * 1024 * 1024;
    opts.target_sst_size_bytes = 4 * 1024 * 1024;
    opts.max_immutable_memtables = 4;

    let mut lsm = LsmCore::open(fs.clone(), SeededRng::from_seed_u64(1_000_000), opts).unwrap();

    let t0 = Instant::now();
    for i in 0..total {
        let key = format!("k-{i:07}");
        let val = format!("v-{i:07}-payload");
        match lsm.put(key.clone(), val.clone()) {
            Ok(_) => {}
            Err(KvError::WriteStall) => {
                lsm.flush_next_immutable().unwrap();
                lsm.put(key, val).unwrap();
            }
            Err(e) => panic!("write failed at {i}: {e:?}"),
        }
    }
    // Overwrite every 10th key and delete every 17th key.
    for i in (0..total).step_by(10) {
        let key = format!("k-{i:07}");
        let val = format!("u-{i:07}-updated");
        if matches!(lsm.put(key.clone(), val.clone()), Err(KvError::WriteStall)) {
            lsm.flush_next_immutable().unwrap();
            lsm.put(key, val).unwrap();
        }
    }
    for i in (0..total).step_by(17) {
        let key = format!("k-{i:07}");
        if matches!(lsm.delete(key.clone()), Err(KvError::WriteStall)) {
            lsm.flush_next_immutable().unwrap();
            lsm.delete(key).unwrap();
        }
    }
    while lsm.flush_next_immutable().unwrap() {}
    lsm.force_freeze_memtable().unwrap();
    while lsm.flush_next_immutable().unwrap() {}
    let write_elapsed = t0.elapsed();

    let t1 = Instant::now();
    let mut live_count = 0u64;
    let scan_batch = 10_000u64;
    for start_idx in (0..total).step_by(scan_batch as usize) {
        let end_idx = (start_idx + scan_batch).min(total);
        let start = format!("k-{start_idx:07}");
        let end = format!("k-{end_idx:07}");
        let rows = lsm.scan(start.as_bytes(), end.as_bytes()).unwrap();
        let mut expected = Vec::with_capacity(scan_batch as usize);
        for i in start_idx..end_idx {
            if i % 17 == 0 {
                continue;
            }
            let k = Bytes::from(format!("k-{i:07}"));
            let v = if i % 10 == 0 {
                Bytes::from(format!("u-{i:07}-updated"))
            } else {
                Bytes::from(format!("v-{i:07}-payload"))
            };
            expected.push((k, v));
        }
        assert_eq!(rows, expected, "scan mismatch in [{start}, {end})");
        live_count += rows.len() as u64;
    }
    let verify_elapsed = t1.elapsed();

    let stats = lsm.stats();
    println!(
        "1M keys OK: write={write_elapsed:?}, verify={verify_elapsed:?}, live={live_count}, l0_ssts={}, disk_bytes={}",
        stats.l0_sst_count,
        fs.total_bytes()
    );
}
