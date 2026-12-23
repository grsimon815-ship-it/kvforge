//! Built-in reproducible benchmark harness measuring throughput, latency, Bloom skips, and write amplification.

use std::path::Path;
use std::time::Instant;

use crate::engine::Engine;
use crate::error::Result;
use crate::types::Options;

/// Configuration for [`run_benchmark`].
#[derive(Debug, Clone)]
pub struct BenchConfig {
    pub ops: usize,
    pub value_size: usize,
    pub seed: u64,
}

impl Default for BenchConfig {
    fn default() -> Self {
        Self {
            ops: 25_000,
            value_size: 128,
            seed: 0xC0FF_EE42_900D_F00D,
        }
    }
}

/// Throughput and tail-latency metrics for a single benchmark phase.
#[derive(Debug, Clone)]
pub struct PhaseMetrics {
    pub name: &'static str,
    pub ops: usize,
    pub elapsed_ms: f64,
    pub ops_per_sec: f64,
    pub mb_per_sec: f64,
    pub p50_us: f64,
    pub p95_us: f64,
    pub p99_us: f64,
}

/// Full benchmark output across write, read, miss, and scan workloads.
#[derive(Debug, Clone)]
pub struct BenchReport {
    pub ops: usize,
    pub value_size: usize,
    pub phases: Vec<PhaseMetrics>,
    pub flushes: u64,
    pub compactions: u64,
    pub total_sst_tables: usize,
    pub total_sst_bytes: u64,
    pub write_amplification: f64,
    pub bloom_checks: u64,
    pub bloom_skips: u64,
    pub bloom_skip_rate: f64,
    pub bloom_false_positive_rate: f64,
}

/// Execute a multi-phase LSM-Tree benchmark inside `dir`.
pub fn run_benchmark(dir: &Path, config: &BenchConfig) -> Result<BenchReport> {
    let ops = config.ops.max(100);
    let value_size = config.value_size.max(8);

    let options = Options {
        memtable_max_bytes: 256 * 1024,
        level_base_bytes: 1024 * 1024,
        target_sstable_bytes: 512 * 1024,
        l0_compaction_trigger: 4,
        ..Options::default()
    };

    let engine = Engine::open(dir, options)?;
    let value = vec![b'V'; value_size];

    // Phase 1: Sequential writes + flush to SSTables
    let seq_write = {
        let mut lat_us = Vec::with_capacity(ops);
        let t0 = Instant::now();
        for i in 0..ops {
            let key = format!("seq:{i:08}");
            let s = Instant::now();
            engine.put(key.into_bytes(), value.clone())?;
            lat_us.push(s.elapsed().as_nanos() as f64 / 1000.0);
        }
        engine.flush()?;
        let elapsed = t0.elapsed();
        build_phase(
            "Sequential Write",
            ops,
            value_size,
            elapsed.as_secs_f64(),
            lat_us,
        )
    };

    // Phase 2: Random overwrites (exercises L0 compaction & MVCC deduplication)
    let rand_ops = ops / 2;
    let rand_write = {
        let mut rng = Rng::new(config.seed);
        let mut lat_us = Vec::with_capacity(rand_ops);
        let t0 = Instant::now();
        for _ in 0..rand_ops {
            let id = rng.next_u64() as usize % ops;
            let key = format!("seq:{id:08}");
            let s = Instant::now();
            engine.put(key.into_bytes(), value.clone())?;
            lat_us.push(s.elapsed().as_nanos() as f64 / 1000.0);
        }
        engine.flush()?;
        let elapsed = t0.elapsed();
        build_phase(
            "Random Overwrite",
            rand_ops,
            value_size,
            elapsed.as_secs_f64(),
            lat_us,
        )
    };

    // Phase 3: Random existing point reads
    let read_ops = (ops / 2).min(20_000);
    let rand_read = {
        let mut rng = Rng::new(config.seed ^ 0x1234_5678);
        let mut lat_us = Vec::with_capacity(read_ops);
        let t0 = Instant::now();
        for _ in 0..read_ops {
            let id = rng.next_u64() as usize % ops;
            let key = format!("seq:{id:08}");
            let s = Instant::now();
            let hit = engine.get(key.as_bytes())?;
            lat_us.push(s.elapsed().as_nanos() as f64 / 1000.0);
            debug_assert!(hit.is_some());
        }
        let elapsed = t0.elapsed();
        build_phase(
            "Random Point Read",
            read_ops,
            value_size,
            elapsed.as_secs_f64(),
            lat_us,
        )
    };

    let stats_before_miss = engine.stats()?;

    // Phase 4: In-range missing-key probes (exercises SSTable Bloom filters directly)
    let miss_read = {
        let mut rng = Rng::new(config.seed ^ 0x5678_1234);
        let mut lat_us = Vec::with_capacity(read_ops);
        let t0 = Instant::now();
        for _ in 0..read_ops {
            let id = rng.next_u64() as usize % (ops - 1);
            // Strictly between seq:{id:08} and seq:{id+1:08}, forcing Bloom checks inside SSTable bounds.
            let key = format!("seq:{id:08}x");
            let s = Instant::now();
            let hit = engine.get(key.as_bytes())?;
            lat_us.push(s.elapsed().as_nanos() as f64 / 1000.0);
            debug_assert!(hit.is_none());
        }
        let elapsed = t0.elapsed();
        build_phase(
            "In-Range Miss (BF)",
            read_ops,
            0,
            elapsed.as_secs_f64(),
            lat_us,
        )
    };

    // Phase 5: Prefix scans (100 entries each)
    let scan_iters = 50usize;
    let scan_limit = 100usize;
    let prefix_scan = {
        let mut lat_us = Vec::with_capacity(scan_iters);
        let t0 = Instant::now();
        for i in 0..scan_iters {
            let bucket = i % 10;
            let prefix = format!("seq:0000{bucket}");
            let s = Instant::now();
            let _rows = engine.scan_prefix(prefix.as_bytes(), Some(scan_limit))?;
            lat_us.push(s.elapsed().as_nanos() as f64 / 1000.0);
        }
        let elapsed = t0.elapsed();
        build_phase(
            "Prefix Scan (100)",
            scan_iters,
            value_size * scan_limit,
            elapsed.as_secs_f64(),
            lat_us,
        )
    };

    let stats = engine.stats()?;
    let miss_checks = stats
        .bloom_checks
        .saturating_sub(stats_before_miss.bloom_checks);
    let miss_skips = stats
        .bloom_skips
        .saturating_sub(stats_before_miss.bloom_skips);
    let miss_fps = stats
        .bloom_false_positives
        .saturating_sub(stats_before_miss.bloom_false_positives);
    let miss_negatives = miss_skips + miss_fps;

    Ok(BenchReport {
        ops,
        value_size,
        phases: vec![seq_write, rand_write, rand_read, miss_read, prefix_scan],
        flushes: stats.flushes,
        compactions: stats.compactions,
        total_sst_tables: stats.total_sst_tables,
        total_sst_bytes: stats.total_sst_bytes,
        write_amplification: stats.write_amplification(),
        bloom_checks: miss_checks,
        bloom_skips: miss_skips,
        bloom_skip_rate: if miss_checks == 0 {
            0.0
        } else {
            miss_skips as f64 / miss_checks as f64
        },
        bloom_false_positive_rate: if miss_negatives == 0 {
            0.0
        } else {
            miss_fps as f64 / miss_negatives as f64
        },
    })
}

fn build_phase(
    name: &'static str,
    ops: usize,
    value_size: usize,
    elapsed_secs: f64,
    mut latencies_us: Vec<f64>,
) -> PhaseMetrics {
    latencies_us.sort_by(|a, b| a.total_cmp(b));
    let safe_secs = elapsed_secs.max(1e-9);
    let total_bytes = (ops as f64) * ((12 + value_size) as f64);
    PhaseMetrics {
        name,
        ops,
        elapsed_ms: safe_secs * 1000.0,
        ops_per_sec: ops as f64 / safe_secs,
        mb_per_sec: total_bytes / (1024.0 * 1024.0) / safe_secs,
        p50_us: percentile(&latencies_us, 0.50),
        p95_us: percentile(&latencies_us, 0.95),
        p99_us: percentile(&latencies_us, 0.99),
    }
}

fn percentile(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let idx = ((sorted.len() - 1) as f64 * p).round() as usize;
    sorted[idx.min(sorted.len() - 1)]
}

struct Rng {
    state: u64,
}

impl Rng {
    fn new(seed: u64) -> Self {
        Self { state: seed | 1 }
    }

    fn next_u64(&mut self) -> u64 {
        // xorshift64*
        let mut x = self.state;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.state = x;
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }
}
