// measure_group_commit.rs — focused real-disk measurement for
// V0.13 (used for docs/BENCHMARKS.md, not part of `zeno bench`).
//
// The full `zeno bench` on this machine's real disk would take
// tens of minutes (one fsync here costs ~10 ms, and the bench
// does tens of thousands of autocommit puts). This example
// measures exactly the one thing the full bench cannot do
// cheaply on real disk: single puts (one fsync group each) vs
// `put_batch` (one fsync group per 64 records), same keys,
// same directory, back to back.
//
// Usage: measure_group_commit <dir> [n]
//   n = puts per arm (default 200). The memtable limit is set
//   huge so no flush runs during the measurement — the numbers
//   are the WAL fsync cost, not flush cost.

use std::time::Instant;
use zeno::config::EngineConfig;
use zeno::engine::Engine;

fn percentile(mut nanos: Vec<u64>, pct: u64) -> f64 {
    if nanos.is_empty() {
        return 0.0;
    }
    nanos.sort_unstable();
    let idx = (pct as usize * nanos.len() / 100).min(nanos.len() - 1);
    nanos[idx] as f64 / 1000.0
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let dir = args.get(1).map(|s| s.as_str()).unwrap_or("./gc-disk");
    let n: usize = args.get(2).and_then(|s| s.parse().ok()).unwrap_or(200);
    let cfg = EngineConfig {
        memtable_limit_entries: 1_000_000,
        ..Default::default()
    };
    let mut engine = Engine::open_with_config(std::path::Path::new(dir), cfg).expect("open engine");
    println!("group commit on real disk: {n} puts per arm, dir {dir}");
    println!("method: same keys, same dir, back to back; single puts = 1 fsync group each, put_batch (chunks of 100) = 1 group per 64 records; memtable limit huge, so no flush runs");

    // Arm 1: single puts.
    let mut lat = Vec::with_capacity(n);
    let start = Instant::now();
    for i in 0..n {
        let t = Instant::now();
        engine.put(&format!("gc:k{i:05}"), "v").expect("single put");
        lat.push(t.elapsed().as_nanos() as u64);
    }
    let total = start.elapsed();
    let groups_after_single = engine.stats().group_commit_groups;
    println!(
        "  single puts   : {:>8.0} ops/s in {:.2}s  median {:>8.1} µs  p95 {:>8.1} µs  ({} fsync groups)",
        n as f64 / total.as_secs_f64(),
        total.as_secs_f64(),
        percentile(lat.clone(), 50),
        percentile(lat, 95),
        groups_after_single
    );

    // Arm 2: batched puts (fresh keys, same count).
    let mut lat = Vec::with_capacity(n);
    let start = Instant::now();
    for chunk in (0..n).step_by(100) {
        let writes: Vec<(String, String)> = (chunk..(chunk + 100).min(n))
            .map(|i| (format!("gb:k{i:05}"), "v".to_string()))
            .collect();
        let t = Instant::now();
        engine.put_batch(&writes).expect("batch put");
        let per_put = t.elapsed().as_nanos() as u64 / writes.len() as u64;
        lat.extend(std::iter::repeat_n(per_put, writes.len()));
    }
    let total = start.elapsed();
    let groups_after_batch = engine.stats().group_commit_groups;
    println!(
        "  put_batch x100: {:>8.0} ops/s in {:.2}s  median {:>8.1} µs  p95 {:>8.1} µs  ({} fsync groups this arm)",
        n as f64 / total.as_secs_f64(),
        total.as_secs_f64(),
        percentile(lat.clone(), 50),
        percentile(lat, 95),
        groups_after_batch - groups_after_single
    );
    assert_eq!(
        engine.get("gc:k00000").as_deref(),
        Some("v"),
        "single-put spot check"
    );
    assert_eq!(
        engine.get("gb:k00000").as_deref(),
        Some("v"),
        "batch spot check"
    );
    println!("spot checks ok");
}
