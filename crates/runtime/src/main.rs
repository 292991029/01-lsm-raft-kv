use std::fs;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

use lsm_raft_core::env::{DeterministicRng, FileSystem, SeededRng, WritableFile};
use lsm_raft_core::error::{KvError, Result};
use lsm_raft_core::storage::{LsmCore, LsmOptions};
use lsm_raft_runtime::StdFs;

struct CountingWritable<W: WritableFile> {
    inner: W,
    written: Arc<AtomicU64>,
}

impl<W: WritableFile> WritableFile for CountingWritable<W> {
    fn write_all(&mut self, data: &[u8]) -> Result<()> {
        self.inner.write_all(data)?;
        self.written.fetch_add(data.len() as u64, Ordering::Relaxed);
        Ok(())
    }

    fn sync_data(&mut self) -> Result<()> {
        self.inner.sync_data()
    }

    fn truncate(&mut self, size: u64) -> Result<()> {
        self.inner.truncate(size)
    }
}

struct CountingFs {
    inner: StdFs,
    written: Arc<AtomicU64>,
}

impl CountingFs {
    fn new(inner: StdFs) -> Self {
        Self {
            inner,
            written: Arc::new(AtomicU64::new(0)),
        }
    }

    fn written_bytes(&self) -> u64 {
        self.written.load(Ordering::Relaxed)
    }
}

impl FileSystem for CountingFs {
    type Writable = CountingWritable<<StdFs as FileSystem>::Writable>;
    type Readable = <StdFs as FileSystem>::Readable;

    fn open_append(&self, name: &str) -> Result<Self::Writable> {
        Ok(CountingWritable {
            inner: self.inner.open_append(name)?,
            written: Arc::clone(&self.written),
        })
    }

    fn create_new(&self, name: &str) -> Result<Self::Writable> {
        Ok(CountingWritable {
            inner: self.inner.create_new(name)?,
            written: Arc::clone(&self.written),
        })
    }

    fn open_read(&self, name: &str) -> Result<Self::Readable> {
        self.inner.open_read(name)
    }

    fn rename(&self, from: &str, to: &str) -> Result<()> {
        self.inner.rename(from, to)
    }

    fn remove(&self, name: &str) -> Result<()> {
        self.inner.remove(name)
    }

    fn list_dir(&self) -> Result<Vec<String>> {
        self.inner.list_dir()
    }

    fn sync_dir(&self) -> Result<()> {
        self.inner.sync_dir()
    }
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    if args.len() >= 2 && args[1] == "bench" {
        let mut keys: u64 = 100_000;
        let mut sync = false;
        let mut i = 2;
        while i < args.len() {
            if args[i] == "--keys" && i + 1 < args.len() {
                keys = args[i + 1].parse().expect("invalid --keys value");
                i += 2;
            } else if args[i] == "--sync" {
                sync = true;
                i += 1;
            } else {
                i += 1;
            }
        }
        run_benchmark(keys, sync);
        return;
    }

    println!("01-lsm-raft-kv v{}", env!("CARGO_PKG_VERSION"));
    println!("Usage:");
    println!("  lsm-raft-runtime bench [--keys N] [--sync]");
}

fn dir_size_bytes(fs: &StdFs) -> u64 {
    let mut total = 0u64;
    if let Ok(names) = fs.list_dir() {
        for name in names {
            if let Ok(meta) = fs::metadata(fs.root().join(name)) {
                total += meta.len();
            }
        }
    }
    total
}

fn percentile_us(samples: &mut [u64], pct: f64) -> u64 {
    if samples.is_empty() {
        return 0;
    }
    samples.sort_unstable();
    let idx = ((samples.len() - 1) as f64 * pct).round() as usize;
    samples[idx.min(samples.len() - 1)]
}

fn run_benchmark(num_keys: u64, sync_on_write: bool) {
    let dir = std::env::temp_dir().join(format!("lsm-raft-bench-{}-{}", num_keys, sync_on_write));
    let _ = fs::remove_dir_all(&dir);
    let raw_fs = StdFs::open_dir(&dir).expect("create bench dir");
    let fs = Arc::new(CountingFs::new(raw_fs));

    let mut opts = LsmOptions::default();
    opts.sync_on_write = sync_on_write;
    let mut lsm =
        LsmCore::open(fs.clone(), SeededRng::from_seed_u64(42), opts).expect("open lsm");

    let val_payload = "V".repeat(100);
    let logical_bytes_per_op = 16u64 + 100u64;

    println!(
        "=== 01-lsm-raft-kv Benchmark (keys={num_keys}, key=16B, val=100B, sync_on_write={sync_on_write}) ==="
    );
    println!("| Workload | Ops | QPS | p50 (us) | p99 (us) |");
    println!("| :--- | ---: | ---: | ---: | ---: |");

    // 1. Sequential write
    let mut lat = Vec::with_capacity(num_keys as usize);
    let t0 = Instant::now();
    for i in 0..num_keys {
        let k = format!("key-{i:012}");
        let ts = Instant::now();
        match lsm.put(k.clone(), val_payload.clone()) {
            Ok(_) => {}
            Err(KvError::WriteStall) => {
                lsm.flush_next_immutable().unwrap();
                lsm.put(k, val_payload.clone()).unwrap();
            }
            Err(e) => panic!("seq_write failed: {e:?}"),
        }
        lat.push(ts.elapsed().as_micros() as u64);
    }
    lsm.flush_all_memtables().unwrap();
    let elapsed = t0.elapsed().as_secs_f64();
    let seq_qps = num_keys as f64 / elapsed;
    println!(
        "| `seq_write` | {num_keys} | {seq_qps:.0} | {} | {} |",
        percentile_us(&mut lat, 0.50),
        percentile_us(&mut lat, 0.99)
    );

    // 2. Random write (shuffled indices)
    let mut rng = SeededRng::from_seed_u64(777);
    let mut order: Vec<u64> = (0..num_keys).collect();
    for i in (1..order.len()).rev() {
        let j = rng.gen_range(0..(i as u64 + 1)) as usize;
        order.swap(i, j);
    }
    lat.clear();
    let t0 = Instant::now();
    for &idx in &order {
        let k = format!("key-{idx:012}");
        let ts = Instant::now();
        match lsm.put(k.clone(), val_payload.clone()) {
            Ok(_) => {}
            Err(KvError::WriteStall) => {
                lsm.flush_next_immutable().unwrap();
                lsm.put(k, val_payload.clone()).unwrap();
            }
            Err(e) => panic!("rand_write failed: {e:?}"),
        }
        lat.push(ts.elapsed().as_micros() as u64);
    }
    lsm.flush_all_memtables().unwrap();
    while lsm.compact_once(lsm.current_ts()).unwrap() {}
    let elapsed = t0.elapsed().as_secs_f64();
    let rand_qps = num_keys as f64 / elapsed;
    println!(
        "| `rand_write` | {num_keys} | {rand_qps:.0} | {} | {} |",
        percentile_us(&mut lat, 0.50),
        percentile_us(&mut lat, 0.99)
    );

    let disk_bytes = dir_size_bytes(&fs.inner);
    let physical_written = fs.written_bytes();
    let live_logical = num_keys * logical_bytes_per_op;
    let total_logical_written = num_keys * 2 * logical_bytes_per_op;
    let saf = disk_bytes as f64 / live_logical as f64;
    let waf = physical_written as f64 / total_logical_written as f64;

    // 3. Point Get Hit
    let read_ops = (num_keys / 10).max(1_000).min(100_000);
    lat.clear();
    let t0 = Instant::now();
    for _ in 0..read_ops {
        let idx = rng.gen_range(0..num_keys);
        let k = format!("key-{idx:012}");
        let ts = Instant::now();
        let res = lsm.get(k.as_bytes()).unwrap();
        assert!(res.is_some());
        lat.push(ts.elapsed().as_micros() as u64);
    }
    let elapsed = t0.elapsed().as_secs_f64();
    println!(
        "| `point_get_hit` | {read_ops} | {:.0} | {} | {} |",
        read_ops as f64 / elapsed,
        percentile_us(&mut lat, 0.50),
        percentile_us(&mut lat, 0.99)
    );

    // 4. Point Get Miss (Bloom Filter showcase)
    lat.clear();
    let t0 = Instant::now();
    for i in 0..read_ops {
        let k = format!("miss-{i:011}");
        let ts = Instant::now();
        let res = lsm.get(k.as_bytes()).unwrap();
        assert!(res.is_none());
        lat.push(ts.elapsed().as_micros() as u64);
    }
    let elapsed = t0.elapsed().as_secs_f64();
    println!(
        "| `point_get_miss` | {read_ops} | {:.0} | {} | {} |",
        read_ops as f64 / elapsed,
        percentile_us(&mut lat, 0.50),
        percentile_us(&mut lat, 0.99)
    );

    // 5. Range Scan (100 keys)
    let scan_ops = (num_keys / 100).max(100).min(10_000);
    lat.clear();
    let t0 = Instant::now();
    for _ in 0..scan_ops {
        let start_idx = rng.gen_range(0..num_keys.saturating_sub(100).max(1));
        let start = format!("key-{start_idx:012}");
        let end = format!("key-{:012}", start_idx + 100);
        let ts = Instant::now();
        let rows = lsm.scan(start.as_bytes(), end.as_bytes()).unwrap();
        assert!(!rows.is_empty());
        lat.push(ts.elapsed().as_micros() as u64);
    }
    let elapsed = t0.elapsed().as_secs_f64();
    println!(
        "| `range_scan_100` | {scan_ops} | {:.0} | {} | {} |",
        scan_ops as f64 / elapsed,
        percentile_us(&mut lat, 0.50),
        percentile_us(&mut lat, 0.99)
    );

    println!();
    println!(
        "Disk footprint: {disk_bytes} B | Physical written: {physical_written} B | Live logical: {live_logical} B | SAF={saf:.2}x | WAF={waf:.2}x | Levels={:?}",
        lsm.level_sst_counts()
    );
    let cs = lsm.cache_stats();
    println!(
        "Block Cache: hits={} misses={} evictions={} entries={}",
        cs.hits, cs.misses, cs.evictions, cs.entries
    );

    drop(lsm);
    let _ = fs::remove_dir_all(&dir);
}
