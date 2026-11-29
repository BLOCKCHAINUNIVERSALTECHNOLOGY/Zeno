// gen_dataset: build a dataset of N keys with V-byte values, then
// flush + compact so it lives in one SSTable. Diagnostic tool for
// V0.12 memory measurements (open RSS vs SSTable size).
// Usage: gen_dataset <dir> <count> <value_bytes>
use std::env;
use zeno::engine::Engine;

fn main() {
    let args: Vec<String> = env::args().collect();
    let dir = args.get(1).cloned().unwrap_or_else(|| "bench-data".into());
    let count: usize = args.get(2).and_then(|s| s.parse().ok()).unwrap_or(10_000);
    let value_bytes: usize = args.get(3).and_then(|s| s.parse().ok()).unwrap_or(1024);
    let mut engine = Engine::open(std::path::Path::new(&dir)).expect("open engine");
    let value = "x".repeat(value_bytes);
    let start = std::time::Instant::now();
    for i in 0..count {
        let key = format!("big:k{i:07}");
        engine.put(&key, &value).expect("put");
        if i % 10_000 == 9_999 {
            eprintln!("  wrote {} keys in {:?}", i + 1, start.elapsed());
        }
    }
    eprintln!("puts done in {:?}", start.elapsed());
    let t = std::time::Instant::now();
    engine.compact().expect("compact");
    eprintln!("compact done in {:?}", t.elapsed());
    let s = engine.stats();
    eprintln!(
        "sstables={} entries={} flushes={}",
        s.sstable_count, s.sstable_entries, s.flushes
    );
}
