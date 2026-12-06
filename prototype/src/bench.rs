// bench.rs — `zeno bench` (V0.8, extended V0.12): measure Zeno's own
// throughput and latency, nothing else's.
//
// What it measures, honestly: the ENGINE API directly (not the
// wire protocol) — autocommit KV `put` / `get` and table
// `insert` / full `select`, at several row counts, with a warmup
// before each measured run. Every number printed is a measurement
// taken on this machine, in this run; there is no comparison with
// PostgreSQL or MongoDB here, because neither is installed in
// this sandbox (checked: `which psql mongod postgres` finds
// nothing) — see `docs/V1-READINESS.md`, which says so plainly.
//
// V0.12 adds (full run; `--quick` runs only the original
// row-count section): small vs large values, sequential vs
// random reads, mixed read/write, 1/4/16 concurrent clients
// (threads sharing one engine behind its lock — the prototype
// has no lock-free concurrency, so this measures that design,
// not true parallelism), full scans, the 4 KiB vs 64 KiB
// block-size comparison (cold-cache random reads + full scan),
// recovery time (drop + reopen), compaction time, and memory /
// disk / write-amplification numbers. Latencies are reported
// as median / p95 / p99 / mean — never an average alone.
// Machine, build mode, Zeno version and the exact command are
// printed next to the numbers; `docs/BENCHMARKS.md` records
// them versioned, so a later version can be compared honestly.
//
// Method: a fresh temporary data directory (deleted afterwards),
// so the benchmark never touches the user's real data. For each
// row count N: warmup (100 puts + 100 gets, untimed), then THREE
// measured runs of N puts, N gets, N table inserts, and one full
// table select each — the reported numbers are the median across
// the three runs, because a single sample varies 2x run to run
// (review). Per-operation latencies are timed one by one
// (`Instant` around each call) and reported as median / p95 /
// p99 / mean, plus ops/s. The machine (CPU, core count,
// build mode) is printed next to the numbers, because a number
// without its machine is not a measurement.
//
// V0.13 adds (full run): group commit on/off (single puts vs
// `put_batch`, plus async mode for the fsync cost — labelled as
// not durable per write), background flush on/off (the p99
// stalls a sync flush causes), levelled vs tiered compaction on
// identical workloads, streaming vs materialised compaction
// (time + peak-RSS growth), and write amplification per policy.
// `ZENO_BENCH_DIR` points the run at a real-disk directory so
// fsync-bound numbers are real, not tmpfs numbers.
//
// Known costs baked into the numbers: one autocommit `put` is
// ONE WAL fsync group (write + commit records in one
// `append_batch` — V0.12 did two fsyncs, see `txn.rs`), so the
// put numbers are still fsync-bound on most disks, not
// CPU-bound. A debug build is much slower than release — the
// output says which one ran, and a debug run's numbers are not
// representative. The "RAM bigger than dataset" question: this
// sandbox has ~6 GiB of RAM, and a true >RAM dataset is not
// built here (generation time). V0.13's streaming compaction
// holds one block per input table + the sparse index + the
// Bloom filter, so a multi-GB compact no longer needs GBs of
// RAM — the streaming section measures peak-RSS growth on a
// 20 MB dataset to prove the bound, not the whole dataset.
// The materialised merge is kept only for that comparison.

use crate::config::{CompactionPolicy, EngineConfig, SyncMode};
use crate::engine::Engine;
use crate::sstable::{sstable_path, SsTable, WriteOptions};
use crate::table::TableStore;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// Default row counts, in order: 100 / 1000 / 10000.
pub const DEFAULT_ROWS: &[usize] = &[100, 1000, 10000];

/// Largest single row count accepted (a runaway `bench --rows`
/// must not write forever) and largest list length.
const MAX_ROWS: usize = 100_000;
const MAX_LIST: usize = 10;

/// Number of measured runs per row count; the reported numbers
/// are the median across these runs. A single sample varied 2x
/// run to run (review: KV put 26536 -> 11352 -> 14111 ops/s,
/// p95 51.6 -> 189.1 -> 412.3 µs across three `--rows 1000` runs,
/// median stable) — one run's numbers are not a measurement.
pub const RUNS_PER_COUNT: usize = 3;

/// Parse a `--rows` value like "100,1000,10000" into row counts.
pub fn parse_rows(value: &str) -> Result<Vec<usize>, String> {
    let mut out = Vec::new();
    for part in value.split(',') {
        let n: usize = part
            .trim()
            .parse()
            .map_err(|_| format!("--rows needs numbers like 100,1000,10000, got '{value}'"))?;
        if n == 0 || n > MAX_ROWS {
            return Err(format!("--rows needs counts from 1 to {MAX_ROWS}, got {n}"));
        }
        // M2 (V0.8 review): a duplicate count used to be accepted
        // and then failed mid-run, because both iterations tried to
        // create the same `bench{n}` table ("table 'bench100'
        // already exists"). Reject it here, with a clear error.
        if out.contains(&n) {
            return Err(format!(
                "--rows has duplicate count {n} — each row count may appear only once (got '{value}')"
            ));
        }
        out.push(n);
    }
    if out.is_empty() || out.len() > MAX_LIST {
        return Err(format!(
            "--rows needs 1 to {MAX_LIST} counts, got {}",
            out.len()
        ));
    }
    Ok(out)
}

/// Median / p95 / p99 / mean of per-operation latencies, in microseconds.
struct Latency {
    median_us: f64,
    p95_us: f64,
    p99_us: f64,
    mean_us: f64,
}

fn percentile(sorted_nanos: &[u64], pct: u64) -> f64 {
    let n = sorted_nanos.len();
    if n == 0 {
        return 0.0;
    }
    // Nearest-rank: the element at ceil(pct/100 * n), 1-based.
    let rank = ((pct as usize * n).div_ceil(100)).max(1).min(n);
    sorted_nanos[rank - 1] as f64 / 1000.0
}

fn summarize(mut nanos: Vec<u64>) -> Latency {
    nanos.sort_unstable();
    let n = nanos.len();
    let median_us = if n == 0 {
        0.0
    } else if n % 2 == 1 {
        nanos[n / 2] as f64 / 1000.0
    } else {
        (nanos[n / 2 - 1] + nanos[n / 2]) as f64 / 2.0 / 1000.0
    };
    let mean_us = if n == 0 {
        0.0
    } else {
        nanos.iter().sum::<u64>() as f64 / n as f64 / 1000.0
    };
    Latency {
        median_us,
        p95_us: percentile(&nanos, 95),
        p99_us: percentile(&nanos, 99),
        mean_us,
    }
}

/// This process's resident memory in MiB, from /proc/self/status
/// (Linux). `None` off Linux or when the file cannot be read.
/// Peak RSS of this process in MiB (VmHWM, Linux). Unlike
/// `rss_mib` it never goes down, so the growth across one
/// operation is that operation's memory cost (minus what an
/// earlier, bigger operation already peaked at).
fn peak_rss_mib() -> Option<f64> {
    std::fs::read_to_string("/proc/self/status")
        .ok()?
        .lines()
        .find(|l| l.starts_with("VmHWM:"))?
        .split_whitespace()
        .nth(1)?
        .parse::<f64>()
        .ok()
        .map(|kib| kib / 1024.0)
}

fn rss_mib() -> Option<f64> {
    std::fs::read_to_string("/proc/self/status")
        .ok()?
        .lines()
        .find(|l| l.starts_with("VmRSS:"))?
        .split_whitespace()
        .nth(1)?
        .parse::<f64>()
        .ok()
        .map(|kib| kib / 1024.0)
}

/// Bytes read from / written to disk by this process, from
/// /proc/self/io. These are the kernel's counts, not Zeno's own
/// accounting — page-cache effects apply, so they are reported
/// as observed, not as a precise per-operation cost.
fn io_bytes() -> (u64, u64) {
    let text = std::fs::read_to_string("/proc/self/io").unwrap_or_default();
    let mut read = 0u64;
    let mut written = 0u64;
    for line in text.lines() {
        if let Some(v) = line.strip_prefix("read_bytes:") {
            read = v.trim().parse().unwrap_or(0);
        }
        if let Some(v) = line.strip_prefix("write_bytes:") {
            written = v.trim().parse().unwrap_or(0);
        }
    }
    (read, written)
}

/// Total bytes under `dir`, recursively (data files only — the
/// bench temp dir holds nothing else).
fn dir_bytes(dir: &std::path::Path) -> u64 {
    fn walk(p: &std::path::Path, total: &mut u64) {
        if let Ok(entries) = std::fs::read_dir(p) {
            for entry in entries.flatten() {
                let path = entry.path();
                if path.is_dir() {
                    walk(&path, total);
                } else if let Ok(meta) = entry.metadata() {
                    *total += meta.len();
                }
            }
        }
    }
    let mut total = 0;
    walk(dir, &mut total);
    total
}

/// Deterministic shuffled order of 0..n (xorshift64, fixed
/// seed) — the same "random" order every run, so random-read
/// numbers are reproducible and comparable across versions.
fn shuffled_indices(n: usize, seed: u64) -> Vec<usize> {
    let mut out: Vec<usize> = (0..n).collect();
    let mut state = seed | 1;
    let mut next = move || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };
    for i in (1..n).rev() {
        let j = (next() % (i as u64 + 1)) as usize;
        out.swap(i, j);
    }
    out
}

/// A deterministic value of about `bytes` bytes for row `i`.
fn bench_value_sized(i: usize, bytes: usize) -> String {
    let head = format!("v{i:06}-");
    let fill = bytes.saturating_sub(head.len());
    format!("{head}{}", "x".repeat(fill))
}

/// One line of CPU model from /proc/cpuinfo (Linux), if readable.
fn cpu_model() -> String {
    std::fs::read_to_string("/proc/cpuinfo")
        .ok()
        .and_then(|text| {
            text.lines()
                .find(|l| l.starts_with("model name"))
                .and_then(|l| l.split(':').nth(1))
                .map(|m| m.trim().to_string())
        })
        .unwrap_or_else(|| "(unknown CPU — /proc/cpuinfo not readable)".to_string())
}

/// Owns a bench temp directory and removes it when dropped — on
/// EVERY exit path: success, any `return Err`, or a panic
/// (unwind). M3 (V0.8 review): the old code removed the dir only
/// at the end of `run()`, so any error in the middle (duplicate
/// table, get-mismatch, select count mismatch) leaked
/// `/tmp/zeno-bench-<pid>-<nanos>/` after every failed run.
/// The guard is created before the engine opens, and it is
/// declared before the engine/tables, so on any early return the
/// engine and tables drop first and the dir goes last.
struct BenchTempDir {
    path: PathBuf,
}

impl BenchTempDir {
    fn new(path: PathBuf) -> Self {
        Self { path }
    }
}

impl Drop for BenchTempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

/// One measured run at one row count: ops/s + latency summary
/// per operation, and the full-scan select time.
#[derive(Clone, Copy, Default)]
struct RunMetrics {
    put_ops: f64,
    put_median_us: f64,
    put_p95_us: f64,
    put_p99_us: f64,
    put_mean_us: f64,
    get_ops: f64,
    get_median_us: f64,
    get_p95_us: f64,
    get_p99_us: f64,
    get_mean_us: f64,
    insert_ops: f64,
    insert_median_us: f64,
    insert_p95_us: f64,
    insert_p99_us: f64,
    insert_mean_us: f64,
    select_ms: f64,
    select_us_per_row: f64,
}

/// Median of each field across the runs (for 3 runs, the middle
/// value). The median run's numbers are what gets printed.
fn median_of_runs(runs: &[RunMetrics]) -> RunMetrics {
    let med = |f: fn(&RunMetrics) -> f64| -> f64 {
        let mut vals: Vec<f64> = runs.iter().map(f).collect();
        vals.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
        vals[vals.len() / 2]
    };
    RunMetrics {
        put_ops: med(|m| m.put_ops),
        put_median_us: med(|m| m.put_median_us),
        put_p95_us: med(|m| m.put_p95_us),
        put_p99_us: med(|m| m.put_p99_us),
        put_mean_us: med(|m| m.put_mean_us),
        get_ops: med(|m| m.get_ops),
        get_median_us: med(|m| m.get_median_us),
        get_p95_us: med(|m| m.get_p95_us),
        get_p99_us: med(|m| m.get_p99_us),
        get_mean_us: med(|m| m.get_mean_us),
        insert_ops: med(|m| m.insert_ops),
        insert_median_us: med(|m| m.insert_median_us),
        insert_p95_us: med(|m| m.insert_p95_us),
        insert_p99_us: med(|m| m.insert_p99_us),
        insert_mean_us: med(|m| m.insert_mean_us),
        select_ms: med(|m| m.select_ms),
        select_us_per_row: med(|m| m.select_us_per_row),
    }
}

/// One measured run at row count `n`: warmup, then N timed puts,
/// N timed gets (values verified), N timed inserts into a fresh
/// table, and one timed full select. The table name carries the
/// run index, so the runs of one row count never collide with
/// each other.
fn measure_once(
    engine: &mut Engine,
    tables: &mut TableStore,
    n: usize,
    run_idx: usize,
) -> Result<RunMetrics, String> {
    // Warmup (untimed): same operations, smaller count, so the
    // first measured put does not pay the cold-start cost.
    for i in 0..100 {
        let key = format!("warm:k{i:04}");
        let value = bench_value(i);
        engine
            .put(&key, &value)
            .map_err(|e| format!("warmup put failed: {e}"))?;
        let _ = engine.get(&key);
        engine
            .delete(&key)
            .map_err(|e| format!("warmup delete failed: {e}"))?;
    }

    // KV put: N timed puts, one latency sample each.
    let mut lat = Vec::with_capacity(n);
    let start = Instant::now();
    for i in 0..n {
        let key = format!("bench:k{i:06}");
        let value = bench_value(i);
        let t = Instant::now();
        engine
            .put(&key, &value)
            .map_err(|e| format!("bench put failed: {e}"))?;
        lat.push(t.elapsed().as_nanos() as u64);
    }
    let put_total = start.elapsed();
    let put = summarize(lat);

    // KV get: N timed gets, verifying every value matches.
    let mut lat = Vec::with_capacity(n);
    let mut mismatches = 0;
    let start = Instant::now();
    for i in 0..n {
        let key = format!("bench:k{i:06}");
        let t = Instant::now();
        let got = engine.get(&key);
        lat.push(t.elapsed().as_nanos() as u64);
        if got.as_deref() != Some(bench_value(i).as_str()) {
            mismatches += 1;
        }
    }
    let get_total = start.elapsed();
    let get = summarize(lat);
    if mismatches != 0 {
        return Err(format!(
            "bench get: {mismatches} of {n} values did not match"
        ));
    }

    // Table insert: N timed inserts into a fresh table.
    let table = format!("bench{n}-r{run_idx}");
    tables
        .create_table(&table, vec!["id".into(), "name".into(), "city".into()])
        .map_err(|e| e.to_string())?;
    let mut lat = Vec::with_capacity(n);
    let start = Instant::now();
    for i in 0..n {
        let values = vec![
            Some(i.to_string()),
            Some(format!("name{i}")),
            Some("Delhi".to_string()),
        ];
        let t = Instant::now();
        tables
            .insert(&mut *engine, &table, values)
            .map_err(|e| e.to_string())?;
        lat.push(t.elapsed().as_nanos() as u64);
    }
    let insert_total = start.elapsed();
    let insert = summarize(lat);

    // Table select: one full scan, timed as a whole.
    let start = Instant::now();
    let rows = tables
        .select(&mut *engine, &table, None)
        .map_err(|e| e.to_string())?;
    let select_total = start.elapsed();
    if rows.len() != n {
        return Err(format!(
            "bench select: expected {n} rows, got {}",
            rows.len()
        ));
    }

    let ops = |total: Duration| -> f64 {
        if total.as_secs_f64() > 0.0 {
            n as f64 / total.as_secs_f64()
        } else {
            0.0
        }
    };
    Ok(RunMetrics {
        put_ops: ops(put_total),
        put_median_us: put.median_us,
        put_p95_us: put.p95_us,
        put_p99_us: put.p99_us,
        put_mean_us: put.mean_us,
        get_ops: ops(get_total),
        get_median_us: get.median_us,
        get_p95_us: get.p95_us,
        get_p99_us: get.p99_us,
        get_mean_us: get.mean_us,
        insert_ops: ops(insert_total),
        insert_median_us: insert.median_us,
        insert_p95_us: insert.p95_us,
        insert_p99_us: insert.p99_us,
        insert_mean_us: insert.mean_us,
        select_ms: select_total.as_secs_f64() * 1000.0,
        select_us_per_row: select_total.as_secs_f64() * 1_000_000.0 / n as f64,
    })
}

/// Run the benchmark and print the results. The data directory is
/// a fresh temporary one, removed afterwards (best effort).
/// The full run (all V0.12 sections); `--quick` runs only the
/// row-count section.
pub fn run(rows_list: &[usize]) -> Result<(), String> {
    run_with_options(rows_list, false)
}

/// Like `run`, with `quick` selecting only the original
/// row-count section (V0.12).
pub fn run_with_options(rows_list: &[usize], quick: bool) -> Result<(), String> {
    // V0.13: `ZENO_BENCH_DIR` points the whole run at a real
    // disk directory instead of /tmp (a 512 MB tmpfs here, where
    // fsync is nearly free and group-commit numbers would be
    // meaningless). A pointed-at directory is KEPT after the run
    // (it may hold the user's data); the temp dir is removed.
    let bench_dir_env = std::env::var("ZENO_BENCH_DIR")
        .ok()
        .filter(|s| !s.trim().is_empty());
    let keep_dir = bench_dir_env.is_some();
    let dir: PathBuf = match bench_dir_env {
        Some(p) => {
            let p = PathBuf::from(p);
            std::fs::create_dir_all(&p).map_err(|e| e.to_string())?;
            p
        }
        None => std::env::temp_dir().join(format!(
            "zeno-bench-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0)
        )),
    };
    // M3: the guard owns the temp dir from here on — any return
    // below (Ok, Err, or panic unwind) removes it. It is dropped
    // explicitly at the end of the success path so the result can
    // be reported honestly. Only for the temp dir: a directory
    // the user pointed at with ZENO_BENCH_DIR is never deleted.
    let bench_dir = if keep_dir {
        None
    } else {
        Some(BenchTempDir::new(dir.clone()))
    };
    let mut engine = Engine::open(&dir).map_err(|e| format!("cannot open bench dir: {e}"))?;
    let mut tables = TableStore::open(&dir).map_err(|e| format!("cannot open tables: {e}"))?;

    let mode = if cfg!(debug_assertions) {
        "debug (NOT representative — build with --release for real numbers)"
    } else {
        "release"
    };
    println!("Zeno bench — own engine only (no PostgreSQL/MongoDB comparison: neither is installed here)");
    println!(
        "  machine : {} / {} — {} CPU(s), {} CPUs available, build: {mode}",
        std::env::consts::OS,
        std::env::consts::ARCH,
        cpu_model(),
        std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(0)
    );
    if keep_dir {
        println!(
            "  data dir: {} (ZENO_BENCH_DIR — real disk, kept after the run)",
            dir.display()
        );
    } else {
        println!(
            "  data dir: {} (fresh temp dir, removed after the run)",
            dir.display()
        );
    }
    println!("  method  : warmup 100 puts + 100 gets, then {RUNS_PER_COUNT} measured runs per row count;");
    println!("            reported numbers are the median of the {RUNS_PER_COUNT} runs — a single sample");
    println!("            varies run to run, so one run's numbers are not a measurement.");
    println!("            KV put = 1 autocommit write (1 WAL fsync group: write + commit records in one append_batch — V0.12 did 2 fsyncs); values ~60 bytes;");
    println!("            table insert = 1 row (id, name, city); select = full scan, all rows.");

    for &n in rows_list {
        let mut runs = Vec::with_capacity(RUNS_PER_COUNT);
        for run_idx in 0..RUNS_PER_COUNT {
            runs.push(measure_once(&mut engine, &mut tables, n, run_idx)?);
        }
        let m = median_of_runs(&runs);
        println!();
        println!("  rows = {n} (median of {RUNS_PER_COUNT} runs)");
        println!(
            "    KV put       : {:>8.0} ops/s  median {:>8.1} µs  p95 {:>8.1} µs  p99 {:>8.1} µs  mean {:>8.1} µs",
            m.put_ops, m.put_median_us, m.put_p95_us, m.put_p99_us, m.put_mean_us
        );
        println!(
            "    KV get       : {:>8.0} ops/s  median {:>8.1} µs  p95 {:>8.1} µs  p99 {:>8.1} µs  mean {:>8.1} µs",
            m.get_ops, m.get_median_us, m.get_p95_us, m.get_p99_us, m.get_mean_us
        );
        println!(
            "    table insert : {:>8.0} ops/s  median {:>8.1} µs  p95 {:>8.1} µs  p99 {:>8.1} µs  mean {:>8.1} µs",
            m.insert_ops, m.insert_median_us, m.insert_p95_us, m.insert_p99_us, m.insert_mean_us
        );
        println!(
            "    table select : {:>8} rows in {:>7.1} ms (full scan, {:.1} µs/row)",
            n, m.select_ms, m.select_us_per_row
        );
    }

    if !quick {
        extra_sections(&mut engine, &dir)?;
        // Recovery + concurrency need to OWN the engine (the
        // recovery drops it and reopens the same directory; the
        // concurrency section moves it into an Arc) — so they
        // run here, where `run_with_options` owns it, not
        // inside `extra_sections`, which only borrows it.
        drop(tables);
        let engine = recovery_section(engine, &dir)?;
        let engine = concurrency_section(engine)?;
        drop(engine);
    } else {
        drop(tables);
        drop(engine);
    }
    drop(bench_dir);
    if keep_dir {
        println!("\nbench dir kept (ZENO_BENCH_DIR): {}", dir.display());
    } else if dir.exists() {
        println!("\nwarning: could not remove bench dir {}", dir.display());
    } else {
        println!("\nbench dir removed: {}", dir.display());
    }
    Ok(())
}

/// The V0.12 sections: value sizes, sequential vs random reads,
/// mixed read/write, full scans, the block-size comparison,
/// recovery + compaction timing, and concurrency. Each section
/// prints its own method line, so a number is never separated
/// from how it was measured.
fn extra_sections(engine: &mut Engine, dir: &Path) -> Result<(), String> {
    let rss_start = rss_mib();
    println!("\n  --- V0.12 sections (same engine, same temp dir) ---");
    if let Some(rss) = rss_start {
        println!("  process RSS at section start: {rss:.1} MiB");
    }

    // --- Value sizes: 5000 small (~60 B) vs 5000 large (4 KiB)
    // random puts + random gets (shuffled order, fixed seed).
    for (label, value_bytes) in [("small ~60 B", 60usize), ("large 4 KiB", 4096usize)] {
        let n = 5000usize;
        let prefix = if value_bytes <= 60 {
            "sz-small"
        } else {
            "sz-large"
        };
        let order = shuffled_indices(n, 0x5EED);
        let mut lat = Vec::with_capacity(n);
        let start = Instant::now();
        for &i in &order {
            let key = format!("{prefix}:k{i:05}");
            let value = bench_value_sized(i, value_bytes);
            let t = Instant::now();
            engine
                .put(&key, &value)
                .map_err(|e| format!("value-size put failed: {e}"))?;
            lat.push(t.elapsed().as_nanos() as u64);
        }
        let put_total = start.elapsed();
        let put = summarize(lat);
        let mut lat = Vec::with_capacity(n);
        let mut mismatches = 0;
        let start = Instant::now();
        for &i in &order {
            let key = format!("{prefix}:k{i:05}");
            let t = Instant::now();
            let got = engine.get(&key);
            lat.push(t.elapsed().as_nanos() as u64);
            if got.as_deref() != Some(bench_value_sized(i, value_bytes).as_str()) {
                mismatches += 1;
            }
        }
        let get_total = start.elapsed();
        let get = summarize(lat);
        if mismatches != 0 {
            return Err(format!(
                "value-size get: {mismatches} of {n} values did not match"
            ));
        }
        let ops = |total: Duration| n as f64 / total.as_secs_f64();
        println!("\n  value size {label} (n={n}, shuffled order)");
        println!(
            "    put random   : {:>8.0} ops/s  median {:>8.1} µs  p95 {:>8.1} µs  p99 {:>8.1} µs",
            ops(put_total),
            put.median_us,
            put.p95_us,
            put.p99_us
        );
        println!(
            "    get random   : {:>8.0} ops/s  median {:>8.1} µs  p95 {:>8.1} µs  p99 {:>8.1} µs",
            ops(get_total),
            get.median_us,
            get.p95_us,
            get.p99_us
        );
    }

    // --- Sequential vs random reads over the same 5000 small keys.
    let n = 5000usize;
    let mut lat = Vec::with_capacity(n);
    let start = Instant::now();
    for i in 0..n {
        let key = format!("sz-small:k{i:05}");
        let t = Instant::now();
        let _ = engine.get(&key);
        lat.push(t.elapsed().as_nanos() as u64);
    }
    let seq = summarize(lat);
    let seq_total = start.elapsed();
    let order = shuffled_indices(n, 0x5EED);
    let mut lat = Vec::with_capacity(n);
    let start = Instant::now();
    for &i in &order {
        let key = format!("sz-small:k{i:05}");
        let t = Instant::now();
        let _ = engine.get(&key);
        lat.push(t.elapsed().as_nanos() as u64);
    }
    let rand = summarize(lat);
    let rand_total = start.elapsed();
    println!("\n  sequential vs random reads (n={n}, small values, memtable+SSTables)");
    println!(
        "    get sequential: {:>8.0} ops/s  median {:>8.1} µs  p95 {:>8.1} µs  p99 {:>8.1} µs",
        n as f64 / seq_total.as_secs_f64(),
        seq.median_us,
        seq.p95_us,
        seq.p99_us
    );
    println!(
        "    get random    : {:>8.0} ops/s  median {:>8.1} µs  p95 {:>8.1} µs  p99 {:>8.1} µs",
        n as f64 / rand_total.as_secs_f64(),
        rand.median_us,
        rand.p95_us,
        rand.p99_us
    );

    // --- Mixed read/write: 80% get / 20% put over 5000 ops.
    let n = 5000usize;
    let mut lat = Vec::with_capacity(n);
    let start = Instant::now();
    for i in 0..n {
        let t = Instant::now();
        if i % 5 == 4 {
            let key = format!("mix:k{i:05}");
            engine
                .put(&key, &bench_value(i))
                .map_err(|e| format!("mixed put failed: {e}"))?;
        } else {
            let key = format!("sz-small:k{:05}", (i * 7) % 5000);
            let _ = engine.get(&key);
        }
        lat.push(t.elapsed().as_nanos() as u64);
    }
    let mixed_total = start.elapsed();
    let mixed = summarize(lat);
    println!("\n  mixed read/write 80% get / 20% put (n={n} ops)");
    println!(
        "    mixed         : {:>8.0} ops/s  median {:>8.1} µs  p95 {:>8.1} µs  p99 {:>8.1} µs",
        n as f64 / mixed_total.as_secs_f64(),
        mixed.median_us,
        mixed.p95_us,
        mixed.p99_us
    );

    // --- Full scan: one prefix scan over the 5000 small keys.
    let start = Instant::now();
    let rows = engine.scan_prefix("sz-small:");
    let scan_total = start.elapsed();
    println!("\n  full scan (prefix scan, {} rows)", rows.len());
    println!(
        "    scan          : {} rows in {:.1} ms ({:.1} µs/row)",
        rows.len(),
        scan_total.as_secs_f64() * 1000.0,
        scan_total.as_secs_f64() * 1_000_000.0 / rows.len().max(1) as f64
    );

    // --- Block-size comparison: the same 20,000 entries
    // (~200-byte values) as a 4 KiB-block table and a 64 KiB-block
    // table; cold-cache random reads (fresh cache per table) and
    // a full scan each. This is what chose the default block size.
    block_size_comparison(dir)?;

    // --- V0.13 sections (same engine, same temp dir) ---
    v13_sections(dir)?;

    if let Some(rss) = rss_mib() {
        println!("\n  process RSS at section end: {rss:.1} MiB");
    }
    let stats = engine.stats();
    println!(
        "  SSTables in memory: {} bytes (index + Bloom + cached blocks) vs {} bytes on disk; block cache: {} hit(s) / {} miss(es) / {} eviction(s), {} bytes held",
        stats.sstable_memory_bytes,
        stats.sstable_disk_bytes,
        stats.block_cache.hits,
        stats.block_cache.misses,
        stats.block_cache.evictions,
        stats.block_cache.bytes
    );
    Ok(())
}

/// V0.13 sections: group commit on/off, background flush
/// on/off, levelled vs tiered, streaming vs materialised, and
/// write amplification per policy. Each sub-section builds its
/// own fresh sub-directory under `dir` so the workloads are
/// identical and independent; the numbers are printed with
/// their method, never bare.
fn v13_sections(dir: &Path) -> Result<(), String> {
    println!("\n  --- V0.13 sections (group commit, background flush, measured compaction) ---");
    println!("  method  : same workload, same machine, back to back. Group commit: single puts (one fsync group each) vs `put_batch` in chunks of 1000 (one group per 64 records); async mode (window 0, no fsync per write — NOT durable per write) shows the fsync cost alone. Background flush: 5000 puts at memtable limit 64, flush in background vs flush on the write path. Policies: identical 3000-key workloads (1500 rewrites, 750 deletes). Streaming vs materialised: 20,000 keys x 1 KiB, peak-RSS (VmHWM) growth across the compact. Write amplification: isolated sub-dir per policy, dir bytes / logical bytes.");
    group_commit_section(dir)?;
    background_flush_section(dir)?;
    policies_section(dir)?;
    streaming_section(dir)?;
    write_amp_policies_section(dir)?;
    Ok(())
}

/// Group commit on/off: the same 5000 puts, three ways.
/// Per-put latencies are timed one by one for the single-put
/// runs; for `put_batch` each chunk's time is divided by the
/// chunk size, giving the effective per-put latency.
fn group_commit_section(dir: &Path) -> Result<(), String> {
    let n = 5000usize;
    println!("\n  group commit (n={n} puts, ~60-byte values, memtable limit 64, tmpfs unless ZENO_BENCH_DIR)");
    // Single puts: one fsync group per put.
    let sub = dir.join("gc-single");
    std::fs::create_dir_all(&sub).map_err(|e| e.to_string())?;
    let mut e =
        Engine::open_with_config(&sub, EngineConfig::default()).map_err(|e| e.to_string())?;
    let mut lat = Vec::with_capacity(n);
    let start = Instant::now();
    for i in 0..n {
        let t = Instant::now();
        e.put(&format!("gc:k{i:05}"), &bench_value_sized(i, 60))
            .map_err(|e| format!("group-commit single put failed: {e}"))?;
        lat.push(t.elapsed().as_nanos() as u64);
    }
    let total = start.elapsed();
    let s = summarize(lat);
    let groups = e.stats().group_commit_groups;
    println!(
        "    single puts   : {:>8.0} ops/s in {:.2}s  median {:>6.1} µs  p95 {:>6.1} µs  p99 {:>6.1} µs  ({} fsync groups)",
        n as f64 / total.as_secs_f64(),
        total.as_secs_f64(),
        s.median_us,
        s.p95_us,
        s.p99_us,
        groups
    );
    if e.get("gc:k00000").as_deref() != Some(bench_value_sized(0, 60).as_str()) {
        return Err("group-commit single-put spot check failed".to_string());
    }
    drop(e);

    // Batched puts: chunks of 1000, one fsync group per 64
    // records inside each chunk.
    let sub = dir.join("gc-batch");
    std::fs::create_dir_all(&sub).map_err(|e| e.to_string())?;
    let mut e =
        Engine::open_with_config(&sub, EngineConfig::default()).map_err(|e| e.to_string())?;
    let mut lat = Vec::with_capacity(n);
    let start = Instant::now();
    for chunk in (0..n).step_by(1000) {
        let writes: Vec<(String, String)> = (chunk..(chunk + 1000).min(n))
            .map(|i| (format!("gc:k{i:05}"), bench_value_sized(i, 60)))
            .collect();
        let t = Instant::now();
        e.put_batch(&writes)
            .map_err(|e| format!("group-commit batch put failed: {e}"))?;
        let per_put = t.elapsed().as_nanos() as u64 / writes.len() as u64;
        lat.extend(std::iter::repeat_n(per_put, writes.len()));
    }
    let total = start.elapsed();
    let s = summarize(lat);
    let groups = e.stats().group_commit_groups;
    println!(
        "    put_batch x1000: {:>8.0} ops/s in {:.2}s  median {:>6.1} µs  p95 {:>6.1} µs  p99 {:>6.1} µs  ({} fsync groups)",
        n as f64 / total.as_secs_f64(),
        total.as_secs_f64(),
        s.median_us,
        s.p95_us,
        s.p99_us,
        groups
    );
    if e.get("gc:k04999").as_deref() != Some(bench_value_sized(4999, 60).as_str()) {
        return Err("group-commit batch spot check failed".to_string());
    }
    drop(e);

    // Async, window 0: no fsync per write — the fsync cost
    // alone. NOT durable per write; the number is a ceiling,
    // not a mode to run a database in.
    let sub = dir.join("gc-async");
    std::fs::create_dir_all(&sub).map_err(|e| e.to_string())?;
    let cfg = EngineConfig {
        sync_mode: SyncMode::Async,
        group_commit_window_ms: 0,
        ..Default::default()
    };
    let mut e = Engine::open_with_config(&sub, cfg).map_err(|e| e.to_string())?;
    let mut lat = Vec::with_capacity(n);
    let start = Instant::now();
    for i in 0..n {
        let t = Instant::now();
        e.put(&format!("gc:k{i:05}"), &bench_value_sized(i, 60))
            .map_err(|e| format!("group-commit async put failed: {e}"))?;
        lat.push(t.elapsed().as_nanos() as u64);
    }
    let total = start.elapsed();
    let s = summarize(lat);
    println!(
        "    async (no fsync per write — NOT durable per write): {:>8.0} ops/s in {:.2}s  median {:>6.1} µs  p95 {:>6.1} µs  p99 {:>6.1} µs",
        n as f64 / total.as_secs_f64(),
        total.as_secs_f64(),
        s.median_us,
        s.p95_us,
        s.p99_us
    );
    drop(e);
    Ok(())
}

/// Background flush on/off: 5000 puts at memtable limit 64.
/// With the flush on the write path (V0.12 behaviour) the put
/// that fills the memtable pays the whole flush — the p99
/// spike. In the background the write returns at once and the
/// flush's cost shows up nowhere on the write path.
fn background_flush_section(dir: &Path) -> Result<(), String> {
    let n = 5000usize;
    println!("\n  background flush (n={n} puts, memtable limit 64 — p99 is the flush-stall cost)");
    for (label, background) in [
        ("background flush (V0.13)", true),
        ("sync flush on write path (V0.12)", false),
    ] {
        let sub = dir.join(if background { "bg-on" } else { "bg-off" });
        std::fs::create_dir_all(&sub).map_err(|e| e.to_string())?;
        let cfg = EngineConfig {
            memtable_limit_entries: 64,
            background_flush: background,
            ..Default::default()
        };
        let mut e = Engine::open_with_config(&sub, cfg).map_err(|e| e.to_string())?;
        let mut lat = Vec::with_capacity(n);
        let start = Instant::now();
        for i in 0..n {
            let t = Instant::now();
            e.put(&format!("bg:k{i:05}"), &bench_value_sized(i, 60))
                .map_err(|e| format!("background-flush put failed: {e}"))?;
            lat.push(t.elapsed().as_nanos() as u64);
        }
        let total = start.elapsed();
        let s = summarize(lat);
        // Settle before the spot check, so the check does not
        // depend on a background flush having finished.
        e.flush().map_err(|e| e.to_string())?;
        println!(
            "    {label:<34}: {:>8.0} ops/s in {:.2}s  median {:>6.1} µs  p95 {:>6.1} µs  p99 {:>6.1} µs  ({} background flushes)",
            n as f64 / total.as_secs_f64(),
            total.as_secs_f64(),
            s.median_us,
            s.p95_us,
            s.p99_us,
            e.stats().background_flushes
        );
        if e.get("bg:k04999").as_deref() != Some(bench_value_sized(4999, 60).as_str()) {
            return Err("background-flush spot check failed".to_string());
        }
        drop(e);
    }
    Ok(())
}

/// Build the policy workload: 3000 keys, a levelled compact
/// (so an L1 exists), then 1500 rewrites + 750 deletes and a
/// flush (so an L0 exists on top of the L1). Returns the
/// engine, ready for one compact under the chosen policy.
fn build_policy_workload(dir: &Path) -> Result<Engine, String> {
    let mut e = Engine::open(dir).map_err(|e| e.to_string())?;
    for i in 0..3000 {
        e.put(&format!("pol:k{i:05}"), &bench_value_sized(i, 100))
            .map_err(|e| format!("policy setup put failed: {e}"))?;
    }
    e.flush().map_err(|e| e.to_string())?;
    e.compact_with_policy(CompactionPolicy::Levelled)
        .map_err(|e| format!("policy setup compact failed: {e}"))?;
    for i in 0..1500 {
        e.put(
            &format!("pol:k{i:05}"),
            &bench_value_sized(i + 100_000, 100),
        )
        .map_err(|e| format!("policy rewrite failed: {e}"))?;
    }
    for i in (0..3000).step_by(4) {
        e.delete(&format!("pol:k{i:05}"))
            .map_err(|e| format!("policy delete failed: {e}"))?;
    }
    e.flush().map_err(|e| e.to_string())?;
    Ok(e)
}

/// Levelled vs tiered on the identical workload: compact
/// time, SSTables left, disk bytes, and sampled get latency
/// (500 random gets — the read-amplification proxy: more
/// tables to check means slower gets).
fn policies_section(dir: &Path) -> Result<(), String> {
    println!("\n  levelled vs tiered (identical workload: 3000 keys, 1500 rewrites, 750 deletes, L1 + L0)");
    let mut results = Vec::new();
    for policy in [CompactionPolicy::Levelled, CompactionPolicy::Tiered] {
        let label = match policy {
            CompactionPolicy::Levelled => "levelled",
            CompactionPolicy::Tiered => "tiered",
        };
        let sub = dir.join(format!("pol-{label}"));
        std::fs::create_dir_all(&sub).map_err(|e| e.to_string())?;
        let mut e = build_policy_workload(&sub)?;
        let bytes_before = dir_bytes(&sub);
        let start = Instant::now();
        let remaining = e
            .compact_with_policy(policy)
            .map_err(|e| format!("{label} compact failed: {e}"))?;
        let compact_total = start.elapsed();
        let bytes_after = dir_bytes(&sub);
        // Sampled reads after the compact.
        let order = shuffled_indices(3000, 0x901);
        let mut lat = Vec::with_capacity(500);
        for &i in order.iter().take(500) {
            let key = format!("pol:k{i:05}");
            let t = Instant::now();
            let got = e.get(&key);
            lat.push(t.elapsed().as_nanos() as u64);
            let want = if i % 4 == 0 {
                None
            } else if i < 1500 {
                Some(bench_value_sized(i + 100_000, 100))
            } else {
                Some(bench_value_sized(i, 100))
            };
            if got != want {
                return Err(format!("{label} compact read mismatch for {key}"));
            }
        }
        let get = summarize(lat);
        println!(
            "    {label:<9}: compact {:.2}s, {} SSTable(s) remain, dir {} -> {} bytes; sampled get (500 random): median {:>6.1} µs  p95 {:>6.1} µs  p99 {:>6.1} µs",
            compact_total.as_secs_f64(),
            remaining,
            bytes_before,
            bytes_after,
            get.median_us,
            get.p95_us,
            get.p99_us
        );
        results.push((label, remaining, bytes_after));
        drop(e);
    }
    let (l_label, l_tables, l_bytes) = results[0];
    let (t_label, t_tables, t_bytes) = results[1];
    println!(
        "    summary: {l_label} leaves {l_tables} table(s) and {l_bytes} bytes; {t_label} leaves {t_tables} table(s) and {t_bytes} bytes — tiered rewrites less (L1 untouched) but keeps more tables and more disk."
    );
    Ok(())
}

/// Streaming vs materialised compaction on 20,000 keys x 1 KiB
/// (~20 MB logical): compact time and peak-RSS growth. The
/// streaming compact runs FIRST so its growth is measured
/// against a clean peak; the materialised one runs second, and
/// its growth is measured against the streaming peak.
fn streaming_section(dir: &Path) -> Result<(), String> {
    let n = 20_000usize;
    let value_bytes = 1024usize;
    println!(
        "\n  streaming vs materialised compact (n={n} keys x {value_bytes} bytes, ~{} MB logical)",
        n * value_bytes / 1_000_000
    );
    let mut growths = Vec::new();
    for (label, streaming) in [("streaming (V0.13)", true), ("materialised (V0.12)", false)] {
        let sub = dir.join(if streaming { "stream" } else { "materialised" });
        std::fs::create_dir_all(&sub).map_err(|e| e.to_string())?;
        let mut e = Engine::open(&sub).map_err(|e| e.to_string())?;
        for chunk in (0..n).step_by(1000) {
            let writes: Vec<(String, String)> = (chunk..(chunk + 1000).min(n))
                .map(|i| (format!("st:k{i:05}"), bench_value_sized(i, value_bytes)))
                .collect();
            e.put_batch(&writes)
                .map_err(|e| format!("streaming setup put failed: {e}"))?;
        }
        e.flush().map_err(|e| e.to_string())?;
        let hwm_before = peak_rss_mib();
        let start = Instant::now();
        let remaining = if streaming {
            e.compact()
                .map_err(|e| format!("streaming compact failed: {e}"))?
        } else {
            e.compact_materialised(CompactionPolicy::Levelled)
                .map_err(|e| format!("materialised compact failed: {e}"))?
        };
        let compact_total = start.elapsed();
        let hwm_after = peak_rss_mib();
        let growth = match (hwm_before, hwm_after) {
            (Some(b), Some(a)) => a - b,
            _ => 0.0,
        };
        growths.push(growth);
        println!(
            "    {label:<22}: compact {:.2}s, {} SSTable(s) remain, peak RSS {:.1} -> {:.1} MiB (growth {:.1} MiB)",
            compact_total.as_secs_f64(),
            remaining,
            hwm_before.unwrap_or(0.0),
            hwm_after.unwrap_or(0.0),
            growth
        );
        if e.get("st:k10000").as_deref() != Some(bench_value_sized(10_000, value_bytes).as_str()) {
            return Err(format!("{label} compact spot check failed"));
        }
        drop(e);
    }
    println!(
        "    summary: streaming grew peak RSS by {:.1} MiB, materialised by {:.1} MiB, for the same ~{} MB dataset.",
        growths[0],
        growths[1],
        n * value_bytes / 1_000_000
    );
    Ok(())
}

/// Write amplification per policy, in isolation (same method
/// as the V0.12 section: fresh sub-dir, 20,000 x 1 KiB, flush,
/// compact, dir bytes / logical bytes).
fn write_amp_policies_section(dir: &Path) -> Result<(), String> {
    let n = 20_000usize;
    let value_bytes = 1024usize;
    let logical_bytes = (n as u64) * (format!("big:k{:05}", 0).len() as u64 + value_bytes as u64);
    println!("\n  write amplification per policy (isolated, n={n} keys x {value_bytes} bytes, logical {logical_bytes} bytes)");
    for policy in [CompactionPolicy::Levelled, CompactionPolicy::Tiered] {
        let label = match policy {
            CompactionPolicy::Levelled => "levelled",
            CompactionPolicy::Tiered => "tiered",
        };
        let sub = dir.join(format!("wa-{label}"));
        std::fs::create_dir_all(&sub).map_err(|e| e.to_string())?;
        {
            let mut e = Engine::open(&sub).map_err(|e| e.to_string())?;
            for i in 0..n {
                e.put(&format!("big:k{i:05}"), &bench_value_sized(i, value_bytes))
                    .map_err(|e| format!("write-amp {label} put failed: {e}"))?;
            }
            e.flush().map_err(|e| e.to_string())?;
            e.compact_with_policy(policy)
                .map_err(|e| format!("write-amp {label} compact failed: {e}"))?;
        }
        let wa_dir_bytes = dir_bytes(&sub);
        println!(
            "    {label:<9}: dir {wa_dir_bytes} bytes / logical {logical_bytes} bytes = {:.2}x",
            wa_dir_bytes as f64 / logical_bytes as f64
        );
    }
    Ok(())
}

/// Build the same entries twice (4 KiB vs 64 KiB blocks) and
/// time cold-cache random reads + a full scan of each. Returns
/// nothing; the numbers are the point — see
/// `docs/BENCHMARKS.md` for which size won and why.
fn block_size_comparison(dir: &Path) -> Result<(), String> {
    let n = 20_000usize;
    let entries: Vec<(String, Option<String>)> = (0..n)
        .map(|i| (format!("blk:k{i:05}"), Some(bench_value_sized(i, 200))))
        .collect();
    println!("\n  block size: 4 KiB vs 64 KiB (n={n} entries, ~200-byte values, cold cache)");
    for block_size in [4096usize, 65536usize] {
        let sub = dir.join(format!("blockcmp-{block_size}"));
        std::fs::create_dir_all(&sub).map_err(|e| e.to_string())?;
        let path = sstable_path(&sub, 1);
        SsTable::write_with_options(
            &path,
            1,
            &entries,
            WriteOptions {
                block_size,
                cache: None,
            },
        )
        .map_err(|e| format!("block-size write failed: {e}"))?;
        let file_len = std::fs::metadata(&path).map(|m| m.len()).unwrap_or(0);
        // Fresh open = cold cache (a new cache per open).
        let table = SsTable::open(&path, 1).map_err(|e| format!("block-size open failed: {e}"))?;
        let blocks = table.block_count();
        let order = shuffled_indices(n, 0xB10C);
        let reads = 2000usize;
        let mut lat = Vec::with_capacity(reads);
        let start = Instant::now();
        for &i in order.iter().take(reads) {
            let key = format!("blk:k{i:05}");
            let t = Instant::now();
            let got = table.get(&key).map_err(|e| e.to_string())?;
            lat.push(t.elapsed().as_nanos() as u64);
            if got != Some(Some(bench_value_sized(i, 200))) {
                return Err(format!("block-size get mismatch for {key}"));
            }
        }
        let get_total = start.elapsed();
        let get = summarize(lat);
        let start = Instant::now();
        let all = table.iter_entries().map_err(|e| e.to_string())?;
        let scan_total = start.elapsed();
        if all.len() != n {
            return Err(format!(
                "block-size scan: expected {n} entries, got {}",
                all.len()
            ));
        }
        println!(
            "    {block_size:>6}-byte blocks: {blocks} blocks, file {} bytes; random get (cold cache, {reads} reads): {:>8.0} ops/s median {:>6.1} µs p95 {:>6.1} µs p99 {:>6.1} µs; full scan: {:.1} ms",
            file_len,
            reads as f64 / get_total.as_secs_f64(),
            get.median_us,
            get.p95_us,
            get.p99_us,
            scan_total.as_secs_f64() * 1000.0
        );
    }
    println!(
        "    (default block size is {} bytes — see docs/BENCHMARKS.md for which size won)",
        crate::sstable::DEFAULT_BLOCK_SIZE
    );
    Ok(())
}

/// Recovery + compaction + memory on one bigger dataset.
/// Takes the engine by value (it must be dropped to release
/// the data-dir lock), reopens the same directory timing the
/// open, verifies a key, deletes 5,000 keys and times the
/// compaction, and reports memory / disk / write amplification.
/// Returns the reopened engine.
fn recovery_section(engine: Engine, dir: &Path) -> Result<Engine, String> {
    let n = 20_000usize;
    let value_bytes = 1024usize;
    let mut engine = engine;
    let logical_bytes: u64 = (0..n)
        .map(|i| format!("big:k{i:05}").len() as u64 + value_bytes as u64)
        .sum();
    let (io_r0, io_w0) = io_bytes();
    let start = Instant::now();
    for i in 0..n {
        let key = format!("big:k{i:05}");
        engine
            .put(&key, &bench_value_sized(i, value_bytes))
            .map_err(|e| format!("recovery write failed: {e}"))?;
    }
    let write_total = start.elapsed();
    engine.flush().map_err(|e| e.to_string())?;
    let dir_after_write = dir_bytes(dir);
    let (io_r1, io_w1) = io_bytes();
    println!(
        "\n  large dataset: {n} keys x {value_bytes} bytes ({:.1} MiB logical) written in {:.1}s, flushed; dir now {} bytes; process disk I/O this phase: read {} bytes / wrote {} bytes (per /proc/self/io)",
        logical_bytes as f64 / 1_048_576.0,
        write_total.as_secs_f64(),
        dir_after_write,
        io_r1 - io_r0,
        io_w1 - io_w0
    );

    // Recovery: drop the engine (its Drop saves meta.json) and
    // reopen the same directory, timing the open.
    let rss_before_reopen = rss_mib();
    drop(engine);
    let start = Instant::now();
    let mut engine = Engine::open(dir).map_err(|e| format!("cannot reopen bench dir: {e}"))?;
    let open_total = start.elapsed();
    let rss_after_reopen = rss_mib();
    let got = engine.get("big:k00000");
    if got.as_deref() != Some(bench_value_sized(0, value_bytes).as_str()) {
        return Err("recovery check: big:k00000 did not come back after reopen".to_string());
    }
    let stats = engine.stats();
    println!(
        "  recovery (reopen): open took {:.1} ms; RSS before reopen {:?} MiB, after {:?} MiB; SSTables {} ({} entries, {} bytes in memory vs {} bytes on disk); key big:k00000 verified after reopen",
        open_total.as_secs_f64() * 1000.0,
        rss_before_reopen,
        rss_after_reopen,
        stats.sstable_count,
        stats.sstable_entries,
        stats.sstable_memory_bytes,
        stats.sstable_disk_bytes
    );

    // Compaction: delete a quarter of the keys, then compact.
    let start = Instant::now();
    for i in (0..n).step_by(4) {
        engine
            .delete(&format!("big:k{i:05}"))
            .map_err(|e| format!("recovery delete failed: {e}"))?;
    }
    let delete_total = start.elapsed();
    let start = Instant::now();
    let remaining = engine.compact().map_err(|e| e.to_string())?;
    let compact_total = start.elapsed();
    let dir_after_compact = dir_bytes(dir);
    let stats = engine.stats();
    println!(
        "  compaction: deleted {} keys in {:.1}s, compact took {:.1}s ({} SSTable(s) remain, {} entries); dir {} bytes after compact",
        n / 4,
        delete_total.as_secs_f64(),
        compact_total.as_secs_f64(),
        remaining,
        stats.sstable_entries,
        dir_after_compact,
    );

    // Write amplification, measured in ISOLATION: a fresh
    // sub-directory holding only this phase's data. (The main
    // bench dir holds every earlier section's data too, so a
    // whole-dir ratio would blame this phase for all of it —
    // an earlier draft did exactly that and reported 2.90x.)
    // Method: write the same 20,000 x 1 KiB keys, flush,
    // compact, then dir bytes / logical key+value bytes.
    // The numerator holds the SSTable (values + envelopes +
    // Bloom + sparse index + block checksums), the WAL
    // (cleared by the flush, so ~0 after compact) and the
    // manifest + meta.json.
    let wa_dir = dir.join("write-amp");
    std::fs::create_dir_all(&wa_dir).map_err(|e| e.to_string())?;
    {
        let mut wa = Engine::open(&wa_dir).map_err(|e| e.to_string())?;
        for i in 0..n {
            let key = format!("big:k{i:05}");
            wa.put(&key, &bench_value_sized(i, value_bytes))
                .map_err(|e| format!("write-amp write failed: {e}"))?;
        }
        wa.flush().map_err(|e| e.to_string())?;
        wa.compact().map_err(|e| e.to_string())?;
    }
    let wa_dir_bytes = dir_bytes(&wa_dir);
    println!(
        "  write amplification (isolated): {n} keys x {value_bytes} bytes, dir {wa_dir_bytes} bytes / logical {logical_bytes} bytes = {:.2}x",
        wa_dir_bytes as f64 / logical_bytes as f64
    );
    Ok(engine)
}

/// Concurrency: N threads sharing one engine behind a Mutex,
/// each doing 2000 random gets over pre-written keys. Takes
/// the engine by value and returns it unwrapped afterwards.
fn concurrency_section(mut engine: Engine) -> Result<Engine, String> {
    let n = 5000usize;
    for i in 0..n {
        let key = format!("conc:k{i:05}");
        engine
            .put(&key, &bench_value(i))
            .map_err(|e| format!("concurrency setup put failed: {e}"))?;
    }
    engine.flush().map_err(|e| e.to_string())?;
    println!("\n  concurrent clients (threads sharing one engine behind a Mutex — measures lock contention, not true parallelism; each client does 2000 random gets)");
    for clients in [1usize, 4, 16] {
        // Move the engine into the Arc for this client count,
        // then take it back out after the join (all thread
        // clones are dropped by then, so `try_unwrap` works).
        let shared = Arc::new(Mutex::new(engine));
        let start = Instant::now();
        let mut handles = Vec::new();
        for _ in 0..clients {
            let shared = Arc::clone(&shared);
            handles.push(std::thread::spawn(move || {
                let order = shuffled_indices(n, 0xC11E);
                let mut mismatches = 0;
                for &i in order.iter().take(2000) {
                    let key = format!("conc:k{i:05}");
                    let got = shared.lock().unwrap().get(&key);
                    if got.as_deref() != Some(bench_value(i).as_str()) {
                        mismatches += 1;
                    }
                }
                mismatches
            }));
        }
        let mut mismatches = 0;
        for handle in handles {
            mismatches += handle
                .join()
                .map_err(|_| "concurrency thread panicked".to_string())?;
        }
        let total = start.elapsed();
        if mismatches != 0 {
            return Err(format!("concurrency: {mismatches} gets mismatched"));
        }
        let ops = clients as f64 * 2000.0 / total.as_secs_f64();
        println!(
            "    {clients:>2} client(s): {:>8.0} ops/s total ({:>7.0} ops/s per client) in {:.1} ms",
            ops,
            ops / clients as f64,
            total.as_secs_f64() * 1000.0
        );
        engine = Arc::try_unwrap(shared)
            .unwrap_or_else(|_| panic!("concurrency: engine Arc still shared after join"))
            .into_inner()
            .unwrap();
    }
    Ok(engine)
}

/// Deterministic ~60-byte value for row `i` (so `get` can verify it).
fn bench_value(i: usize) -> String {
    format!("v{i:06}-{}", "x".repeat(48))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn summarize_median_and_p95() {
        // 1..=100 µs in nanos: median 50.5 µs, p95 = 95 µs, p99 = 99 µs.
        let nanos: Vec<u64> = (1..=100).map(|v| v * 1000).collect();
        let s = summarize(nanos);
        assert!((s.median_us - 50.5).abs() < 1e-9, "median {}", s.median_us);
        assert!((s.p95_us - 95.0).abs() < 1e-9, "p95 {}", s.p95_us);
        assert!((s.p99_us - 99.0).abs() < 1e-9, "p99 {}", s.p99_us);
        assert!((s.mean_us - 50.5).abs() < 1e-9, "mean {}", s.mean_us);
    }

    #[test]
    fn shuffled_indices_is_a_permutation() {
        // Same seed, same order (reproducible); every index
        // appears exactly once.
        let a = shuffled_indices(500, 0x5EED);
        let b = shuffled_indices(500, 0x5EED);
        assert_eq!(a, b, "shuffled order must be deterministic");
        let mut sorted = a.clone();
        sorted.sort_unstable();
        assert_eq!(sorted, (0..500).collect::<Vec<_>>());
        assert_ne!(
            a,
            (0..500).collect::<Vec<_>>(),
            "order must actually shuffle"
        );
    }

    // V0.13: the two tests below both create/remove
    // `zeno-bench-<pid>-*` temp dirs in the SAME process, so
    // running them in parallel (the default) makes the
    // error-path test's before/after directory count race with
    // the quick test's dir. The mutex serialises them; it is a
    // test-only fix for a pre-existing flake, not a behaviour
    // change (the guard itself was already correct).
    static BENCH_TEST_MUTEX: std::sync::Mutex<()> = std::sync::Mutex::new(());

    #[test]
    fn run_quick_reports_numbers() {
        // `--quick` (V0.12): the basic row-count section runs
        // and succeeds on its own, without the extra sections.
        let _guard = BENCH_TEST_MUTEX.lock().unwrap();
        assert!(run_with_options(&[100], true).is_ok());
    }

    #[test]
    fn summarize_empty_is_zero() {
        let s = summarize(vec![]);
        assert_eq!(s.median_us, 0.0);
        assert_eq!(s.p95_us, 0.0);
    }

    #[test]
    fn parse_rows_accepts_and_rejects() {
        assert_eq!(parse_rows("100,1000").unwrap(), vec![100, 1000]);
        assert_eq!(parse_rows(" 100 ").unwrap(), vec![100]);
        assert!(parse_rows("0").is_err());
        assert!(parse_rows("100001").is_err());
        assert!(parse_rows("abc").is_err());
        assert!(parse_rows("").is_err());
    }

    #[test]
    fn parse_rows_rejects_duplicates() {
        // M2 (V0.8 review): `--rows 100,100` used to be accepted
        // and then failed mid-run on the duplicate `bench100`
        // table. The error must name the duplicate count.
        let err = parse_rows("100,100").unwrap_err();
        assert!(
            err.contains("duplicate"),
            "error must say duplicate, got: {err}"
        );
        assert!(err.contains("100"), "error must name the count, got: {err}");
        assert!(parse_rows("100,1000,100").is_err());
        assert_eq!(parse_rows("100,200,1000").unwrap(), vec![100, 200, 1000]);
    }

    #[test]
    fn median_of_runs_takes_middle_value_per_field() {
        let mk = |put_ops: f64| RunMetrics {
            put_ops,
            ..RunMetrics::default()
        };
        let m = median_of_runs(&[mk(10.0), mk(30.0), mk(20.0)]);
        assert_eq!(m.put_ops, 20.0);
        assert_eq!(m.get_ops, 0.0);
    }

    #[test]
    fn bench_temp_dir_guard_removes_on_drop() {
        // M3 (V0.8 review): the guard must remove the directory
        // when it drops, whatever happened before.
        let dir =
            std::env::temp_dir().join(format!("zeno-bench-guard-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("probe.txt"), "x").unwrap();
        {
            let _guard = BenchTempDir::new(dir.clone());
        }
        assert!(!dir.exists(), "guard must remove the temp dir on drop");
    }

    #[test]
    fn run_error_path_removes_temp_dir() {
        // M3 (V0.8 review): `run(&[100, 100])` fails at the second
        // iteration (table `bench100-r0` already exists) — the temp
        // dir it created must be gone afterwards anyway. The dir
        // name carries this process's pid, so other test processes
        // running a bench at the same time cannot confuse the
        // check.
        let _guard = BENCH_TEST_MUTEX.lock().unwrap();
        let pid = std::process::id();
        let prefix = format!("zeno-bench-{pid}-");
        let own_dirs = || -> Vec<String> {
            std::fs::read_dir(std::env::temp_dir())
                .unwrap()
                .flatten()
                .map(|e| e.file_name().to_string_lossy().into_owned())
                .filter(|name| name.starts_with(&prefix))
                .collect()
        };
        let before = own_dirs();
        let result = run(&[100, 100]);
        assert!(result.is_err(), "duplicate rows must fail, got {result:?}");
        assert_eq!(before, own_dirs(), "error path leaked a bench temp dir");
    }
}
