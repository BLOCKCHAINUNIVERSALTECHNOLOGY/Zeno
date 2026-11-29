// gen_big_sstable — build ONE large V2 SSTable directly, without
// 200,000 autocommit puts (on a real disk each put costs 2 WAL
// fsyncs, ~30/s here, so the put path would take over an hour).
// The table holds plain legacy values (no MVCC envelope), which
// decode as one xmin=0 version — visible to every snapshot — so
// an Engine opened over the directory reads them back normally.
// The directory is completed with a V0.11 manifest naming the
// table, so it is a normal engine directory; meta.json is left
// out on purpose (open tolerates a missing meta.json and resets
// the counters).
//
// Usage: gen_big_sstable <dir> <count> <value_bytes>
// Example: gen_big_sstable bench-data/big-200k 200000 4096
use std::env;
use std::path::PathBuf;
use std::time::Instant;
use zeno::sstable::{write_manifest, SsTable, WriteOptions};

fn main() {
    let args: Vec<String> = env::args().collect();
    if args.len() != 4 {
        eprintln!("usage: gen_big_sstable <dir> <count> <value_bytes>");
        std::process::exit(2);
    }
    let dir = PathBuf::from(&args[1]);
    let count: usize = args[2].parse().expect("count must be a number");
    let value_bytes: usize = args[3].parse().expect("value_bytes must be a number");
    std::fs::create_dir_all(&dir).expect("create dir");

    let t0 = Instant::now();
    // One shared value pattern, cloned per entry: a 4 KiB value
    // per key is ~800 MiB of strings for 200k keys — the example
    // holds them all at once, like the V2 write path does.
    let pattern = format!("val-{:06}-", 0);
    let mut value = String::with_capacity(value_bytes);
    while value.len() < value_bytes {
        value.push_str(&pattern);
    }
    value.truncate(value_bytes);
    let mut entries: Vec<(String, Option<String>)> = Vec::with_capacity(count);
    for i in 0..count {
        entries.push((format!("big:k{:06}", i), Some(value.clone())));
    }
    println!(
        "built {count} entries x {value_bytes} B in {:.1}s",
        t0.elapsed().as_secs_f64()
    );

    let t1 = Instant::now();
    let path = dir.join("sst-000001.sst");
    let table = SsTable::write_with_options(
        &path,
        1,
        &entries,
        WriteOptions {
            block_size: 4096,
            cache: None,
        },
    )
    .expect("write SSTable");
    println!(
        "wrote {} in {:.1}s: {} blocks, {} entries, {} bytes on disk, {} bytes held in memory (index + Bloom, no entries)",
        path.display(),
        t1.elapsed().as_secs_f64(),
        table.block_count(),
        count,
        table.file_len(),
        table.memory_bytes_no_cache()
    );
    write_manifest(&dir, &[1]).expect("write manifest");
    println!("manifest written (table 1 is the only live generation)");
    println!("total: {:.1}s", t0.elapsed().as_secs_f64());
}
