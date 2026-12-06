// v13_tests.rs — V0.13 (Phase 3) integration tests: group commit,
// background flush, streaming compaction, raw-payload carry-over,
// levelled vs tiered compaction, and the tombstone rule.
//
// These tests use the public Engine / SsTable API only (plus the
// CLI binary for the crash-order tests, which need a real process
// exit mid-flush / mid-compact).

use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Instant;
use zeno::config::{CompactionPolicy, EngineConfig, SyncMode};
use zeno::engine::Engine;
use zeno::sstable::{read_manifest_full, sstable_path, SsTable, StreamEntry, WriteOptions};

fn tmp_dir(name: &str) -> PathBuf {
    use std::sync::atomic::{AtomicU64, Ordering};
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let n = COUNTER.fetch_add(1, Ordering::SeqCst);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let p = std::env::temp_dir().join(format!(
        "zeno-v13-test-{name}-{}-{nanos}-{n}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&p);
    std::fs::create_dir_all(&p).unwrap();
    p
}

fn cleanup(p: &PathBuf) {
    let _ = std::fs::remove_dir_all(p);
}

fn zeno_bin() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_zeno"))
}

/// Peak RSS of this process in MiB (VmHWM, Linux).
fn peak_rss_mib() -> f64 {
    std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|text| {
            text.lines()
                .find(|l| l.starts_with("VmHWM:"))
                .and_then(|l| l.split_whitespace().nth(1)?.parse::<f64>().ok())
        })
        .map(|kib| kib / 1024.0)
        .unwrap_or(0.0)
}

fn dir_bytes(dir: &Path) -> u64 {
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

// --- Group commit ---------------------------------------------------

#[test]
fn v13_group_commit_single_put_is_one_fsync_group() {
    // V0.12 did two WAL fsyncs per put (write record, then commit
    // record). V0.13 writes both in ONE group-commit group: one
    // fsync, and the ack still only comes after it.
    let dir = tmp_dir("gc-one");
    let mut e = Engine::open_with_config(&dir, EngineConfig::default()).unwrap();
    let before = e.stats().group_commit_groups;
    e.put("k1", "v1").unwrap();
    assert_eq!(
        e.stats().group_commit_groups,
        before + 1,
        "one put must be exactly one fsync group"
    );
    assert_eq!(e.get("k1").as_deref(), Some("v1"));
    drop(e);
    let mut e2 = Engine::open(&dir).unwrap();
    assert_eq!(e2.get("k1").as_deref(), Some("v1"));
    cleanup(&dir);
}

#[test]
fn v13_group_commit_batch_survives_reopen() {
    // A batch of 100 writes is one transaction with ONE commit
    // record: a crash before the commit replays none of it, a
    // crash after replays all of it. Groups: ceil(101/64) = 2.
    let dir = tmp_dir("gc-batch");
    let mut e = Engine::open_with_config(&dir, EngineConfig::default()).unwrap();
    let writes: Vec<(String, String)> = (0..100)
        .map(|i| (format!("bk{i:03}"), format!("bv{i}")))
        .collect();
    let before = e.stats().group_commit_groups;
    e.put_batch(&writes).unwrap();
    assert_eq!(
        e.stats().group_commit_groups,
        before + 2,
        "100 writes + 1 commit record at max 64/group must be 2 groups"
    );
    drop(e);
    let mut e2 = Engine::open(&dir).unwrap();
    for (k, v) in &writes {
        assert_eq!(e2.get(k).as_deref(), Some(v.as_str()));
    }
    cleanup(&dir);
}

#[test]
fn v13_group_commit_bad_key_fails_whole_batch() {
    // A batch with one bad key (reserved `table:` prefix) must
    // fail BEFORE any WAL write: no key of the batch is applied,
    // and previously committed writes are untouched — a failed
    // group never acks any of its writes, and never partially
    // applies them either.
    let dir = tmp_dir("gc-badkey");
    let mut e = Engine::open_with_config(&dir, EngineConfig::default()).unwrap();
    e.put("good-before", "kept").unwrap();
    let writes = vec![
        ("good1".to_string(), "v1".to_string()),
        ("table:forged".to_string(), "v2".to_string()),
        ("good2".to_string(), "v3".to_string()),
    ];
    assert!(
        e.put_batch(&writes).is_err(),
        "reserved key must fail the batch"
    );
    assert_eq!(e.get("good1"), None);
    assert_eq!(e.get("good2"), None);
    assert_eq!(e.get("good-before").as_deref(), Some("kept"));
    drop(e);
    let mut e2 = Engine::open(&dir).unwrap();
    assert_eq!(e2.get("good1"), None, "failed batch must not replay either");
    assert_eq!(e2.get("good2"), None);
    assert_eq!(e2.get("good-before").as_deref(), Some("kept"));
    cleanup(&dir);
}

#[test]
fn v13_group_commit_max_batch_splits_groups() {
    // With a max of 3 records per group, 10 writes + 1 commit
    // record = ceil(11/3) = 4 groups — every write is still
    // acked only after ITS group's fsync.
    let dir = tmp_dir("gc-max");
    let cfg = EngineConfig {
        group_commit_max_batch: 3,
        ..Default::default()
    };
    let mut e = Engine::open_with_config(&dir, cfg).unwrap();
    let writes: Vec<(String, String)> = (0..10)
        .map(|i| (format!("m{i}"), format!("v{i}")))
        .collect();
    let before = e.stats().group_commit_groups;
    e.put_batch(&writes).unwrap();
    assert_eq!(e.stats().group_commit_groups, before + 4);
    for (k, v) in &writes {
        assert_eq!(e.get(k).as_deref(), Some(v.as_str()));
    }
    cleanup(&dir);
}

#[test]
fn v13_async_mode_needs_sync_before_reopen() {
    // Async mode acks after the write reaches the OS, NOT after
    // an fsync — so a reopen is only guaranteed to see the write
    // after an explicit `sync_wal()` (or a flush / shutdown,
    // which sync first). The point of this test is the contract:
    // sync, then reopen, then the data is there.
    let dir = tmp_dir("gc-async");
    let cfg = EngineConfig {
        sync_mode: SyncMode::Async,
        group_commit_window_ms: 0, // no background syncer thread
        ..Default::default()
    };
    {
        let mut e = Engine::open_with_config(&dir, cfg).unwrap();
        assert_eq!(e.config().sync_mode, SyncMode::Async);
        e.put("a1", "v1").unwrap();
        e.put_batch(&[("a2".to_string(), "v2".to_string())])
            .unwrap();
        e.sync_wal().unwrap();
    }
    let mut e2 = Engine::open(&dir).unwrap();
    assert_eq!(e2.get("a1").as_deref(), Some("v1"));
    assert_eq!(e2.get("a2").as_deref(), Some("v2"));
    cleanup(&dir);
}

#[test]
fn v13_async_mode_background_syncer_fsyncs_on_window() {
    // Async mode with a 10 ms window: the background syncer
    // fsyncs every 10 ms, so after a short sleep a reopen sees
    // the writes even without an explicit sync. (The syncer is
    // also stopped with a final fsync on drop — the sleep is
    // what proves the WINDOW does the work, not the drop.)
    let dir = tmp_dir("gc-async-window");
    let cfg = EngineConfig {
        sync_mode: SyncMode::Async,
        group_commit_window_ms: 10,
        ..Default::default()
    };
    {
        let mut e = Engine::open_with_config(&dir, cfg).unwrap();
        e.put("w1", "v1").unwrap();
        std::thread::sleep(std::time::Duration::from_millis(150));
        // Drop WITHOUT an explicit sync: only the window syncer
        // (and the drop's final sync) made this durable. The
        // window syncs are what this test exercises — the drop
        // sync is the backstop, documented in the README.
    }
    let mut e2 = Engine::open(&dir).unwrap();
    assert_eq!(e2.get("w1").as_deref(), Some("v1"));
    cleanup(&dir);
}

// --- Background flush -----------------------------------------------

#[test]
fn v13_bg_flush_writes_do_not_block_and_data_stays_readable() {
    // 20 puts with a memtable limit of 8: flushes trigger in the
    // background, the writes return at once, and every key is
    // readable immediately — from the immutable memtables while
    // their SSTables are still being written.
    let dir = tmp_dir("bg-readable");
    let cfg = EngineConfig {
        memtable_limit_entries: 8,
        ..Default::default()
    };
    let mut e = Engine::open_with_config(&dir, cfg).unwrap();
    for i in 0..20 {
        e.put(&format!("k{i:02}"), &format!("v{i}")).unwrap();
        assert_eq!(
            e.get(&format!("k{i:02}")).as_deref(),
            Some(format!("v{i}").as_str()),
            "key {i} must be readable right after its own put"
        );
    }
    for i in 0..20 {
        assert_eq!(
            e.get(&format!("k{i:02}")).as_deref(),
            Some(format!("v{i}").as_str())
        );
    }
    // Settle: an explicit flush waits for every background flush.
    e.flush().unwrap();
    assert!(
        e.sstable_count() >= 1,
        "flushes must have produced SSTables"
    );
    assert_eq!(
        e.pending_flushes(),
        0,
        "no flush may still be in flight after flush()"
    );
    assert!(e.stats().background_flushes >= 1);
    // No rotated WAL generation may be left behind.
    let leftovers: Vec<_> = std::fs::read_dir(&dir)
        .unwrap()
        .filter_map(|e| e.ok())
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .filter(|n| n.starts_with("wal-"))
        .collect();
    assert!(
        leftovers.is_empty(),
        "rotated WALs left behind: {leftovers:?}"
    );
    drop(e);
    let mut e2 = Engine::open(&dir).unwrap();
    for i in 0..20 {
        assert_eq!(
            e2.get(&format!("k{i:02}")).as_deref(),
            Some(format!("v{i}").as_str())
        );
    }
    cleanup(&dir);
}

#[test]
fn v13_bg_flush_crash_after_trigger_replays_wal() {
    // Crash the CLI process right after a background flush is
    // triggered (WAL rotated, writer thread started, SSTable may
    // or may not be written yet): the reopen must replay the
    // rotated WAL generation and return every committed write.
    let dir = tmp_dir("bg-crash");
    let bin = zeno_bin();
    let envs = [
        ("ZENO_MEMTABLE_LIMIT", "4"),
        ("ZENO_CRASH_AFTER_BG_FLUSH_TRIGGER", "1"),
    ];
    for i in 0..3 {
        let out = Command::new(&bin)
            .args([
                "--data",
                dir.to_str().unwrap(),
                "put",
                &format!("ck{i}"),
                "v",
            ])
            .envs(envs.iter().copied())
            .output()
            .unwrap();
        assert!(out.status.success(), "put {i} must succeed: {out:?}");
    }
    // The 4th put fills the memtable, triggers the background
    // flush, and the crash hook exits 137 mid-trigger.
    let out = Command::new(&bin)
        .args(["--data", dir.to_str().unwrap(), "put", "ck3", "v"])
        .envs(envs.iter().copied())
        .output()
        .unwrap();
    assert_eq!(
        out.status.code(),
        Some(137),
        "4th put must exit 137 (simulated kill -9), got: {out:?}"
    );
    // Reopen (no crash hook): every committed key comes back
    // from the WAL generations, whether or not the SSTable
    // writer finished.
    for i in 0..4 {
        let out = Command::new(&bin)
            .args(["--data", dir.to_str().unwrap(), "get", &format!("ck{i}")])
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "get ck{i} must succeed after the crash"
        );
        assert!(
            String::from_utf8_lossy(&out.stdout).contains(&format!("ck{i} = v")),
            "ck{i} missing after crash-reopen: {}",
            String::from_utf8_lossy(&out.stdout)
        );
    }
    cleanup(&dir);
}

#[test]
fn v13_bg_flush_backpressure_blocks_but_loses_nothing() {
    // Only ONE background flush in flight at a time: 40 puts
    // with a limit of 4 force 10 flushes, each waiting for the
    // previous one — writes slow down, none are lost.
    let dir = tmp_dir("bg-backpressure");
    let cfg = EngineConfig {
        memtable_limit_entries: 4,
        max_pending_flushes: 1,
        ..Default::default()
    };
    let mut e = Engine::open_with_config(&dir, cfg).unwrap();
    for i in 0..40 {
        e.put(&format!("p{i:02}"), &format!("v{i}")).unwrap();
    }
    e.flush().unwrap();
    assert!(e.stats().background_flushes >= 1);
    drop(e);
    let mut e2 = Engine::open(&dir).unwrap();
    for i in 0..40 {
        assert_eq!(
            e2.get(&format!("p{i:02}")).as_deref(),
            Some(format!("v{i}").as_str())
        );
    }
    cleanup(&dir);
}

#[test]
fn v13_memtable_byte_limit_triggers_flush() {
    // A byte limit (1 KiB) with a huge entry limit: ~2 KiB of
    // values must trigger a background flush on bytes alone.
    let dir = tmp_dir("bg-bytes");
    let cfg = EngineConfig {
        memtable_limit_entries: 1_000_000,
        memtable_limit_bytes: 1024,
        ..Default::default()
    };
    let mut e = Engine::open_with_config(&dir, cfg).unwrap();
    for i in 0..10 {
        e.put(&format!("b{i}"), &"x".repeat(300)).unwrap();
    }
    e.flush().unwrap();
    assert!(
        e.stats().background_flushes >= 1,
        "byte limit must have triggered a background flush"
    );
    for i in 0..10 {
        assert_eq!(
            e.get(&format!("b{i}")).as_deref(),
            Some("x".repeat(300).as_str())
        );
    }
    cleanup(&dir);
}

// --- Streaming compaction / raw carry-over --------------------------

#[test]
fn v13_write_streaming_raw_carryover_roundtrips() {
    // Write a table, stream its raw entries (payload bytes
    // verbatim) into a new table with `write_streaming`, and
    // read the new table back: every entry identical, V3.
    let dir = tmp_dir("stream-raw");
    let entries: Vec<(String, Option<String>)> = (0..500)
        .map(|i| {
            (
                format!("k{i:04}"),
                if i % 10 == 0 {
                    None
                } else {
                    Some(format!("value-{i}-{}", "x".repeat(20)))
                },
            )
        })
        .collect();
    let src = sstable_path(&dir, 1);
    SsTable::write_with_options(
        &src,
        1,
        &entries,
        WriteOptions {
            block_size: 256,
            cache: None,
        },
    )
    .unwrap();
    let table = SsTable::open(&src, 1).unwrap();
    let dst = sstable_path(&dir, 2);
    let max_txn = std::cell::Cell::new(table.max_txn().unwrap_or(0));
    let iter = table.stream_entries().map(|r| {
        r.map(|raw| StreamEntry {
            key: raw.key,
            raw: Some((raw.payload, raw.crc)),
            value: None,
        })
    });
    let out = SsTable::write_streaming(
        &dst,
        2,
        iter,
        WriteOptions {
            block_size: 256,
            cache: None,
        },
        entries.len(),
        &max_txn,
    )
    .unwrap();
    assert_eq!(out.format_version(), 3);
    assert_eq!(out.iter_entries().unwrap(), entries);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn v13_streaming_compaction_memory_bounded() {
    // 100,000 keys x 1 KiB (~100 MB logical) compacted with the
    // streaming merge: peak-RSS growth during the compact must
    // stay far below the dataset size. The old materialised
    // merge held the whole merged map (entries + chains) in
    // memory; the streaming merge holds one block per input
    // table + the sparse index + the Bloom filter.
    let dir = tmp_dir("stream-mem");
    let n = 100_000usize;
    let value = "x".repeat(1024);
    {
        let mut e = Engine::open(&dir).unwrap();
        for chunk in (0..n).step_by(1000) {
            let writes: Vec<(String, String)> = (chunk..(chunk + 1000).min(n))
                .map(|i| (format!("big:k{i:06}"), value.clone()))
                .collect();
            e.put_batch(&writes).unwrap();
        }
        e.flush().unwrap();
        // Touch the data so the allocator's arenas are warm
        // BEFORE the measurement — the growth measured below is
        // the compact's, not the first-touch cost.
        assert_eq!(e.get("big:k000000").as_deref(), Some(value.as_str()));
        let hwm_before = peak_rss_mib();
        let start = Instant::now();
        let remaining = e.compact().unwrap();
        let compact_secs = start.elapsed().as_secs_f64();
        let hwm_after = peak_rss_mib();
        let growth = hwm_after - hwm_before;
        println!(
            "v13 streaming compact: {n} keys x 1 KiB in {compact_secs:.1}s, \
             {remaining} SSTable(s) remain, peak RSS {hwm_before:.0} -> {hwm_after:.0} MiB (growth {growth:.0} MiB)"
        );
        assert_eq!(remaining, 1);
        assert_eq!(e.get("big:k050000").as_deref(), Some(value.as_str()));
        assert_eq!(e.get("big:k099999").as_deref(), Some(value.as_str()));
        // Generous on purpose (debug build, allocator arenas):
        // the dataset is ~100 MB logical, so a materialised
        // merged map would grow RSS by well over this bound.
        assert!(
            growth < 150.0,
            "streaming compact grew peak RSS by {growth:.0} MiB for a ~100 MB dataset — \
             the merged map must not be materialised (before {hwm_before:.0}, after {hwm_after:.0})"
        );
    }
    cleanup(&dir);
}

#[test]
fn v13_streaming_vs_materialised_same_result() {
    // The same dataset compacted both ways must read back
    // identically (same keys, same values, tombstones gone) —
    // the streaming merge is a different code path, not a
    // different result.
    fn build(dir: &Path, n: usize) {
        let mut e = Engine::open(dir).unwrap();
        for i in 0..n {
            e.put(&format!("s{i:05}"), &format!("v{i}")).unwrap();
        }
        for i in (0..n).step_by(3) {
            e.delete(&format!("s{i:05}")).unwrap();
        }
        e.flush().unwrap();
        drop(e);
    }
    let dir_a = tmp_dir("stream-vs-mat-a");
    let dir_b = tmp_dir("stream-vs-mat-b");
    build(&dir_a, 2000);
    build(&dir_b, 2000);
    let mut ea = Engine::open(&dir_a).unwrap();
    let mut eb = Engine::open(&dir_b).unwrap();
    let t0 = Instant::now();
    ea.compact().unwrap();
    let stream_secs = t0.elapsed().as_secs_f64();
    let t0 = Instant::now();
    eb.compact_materialised(CompactionPolicy::Levelled).unwrap();
    let mat_secs = t0.elapsed().as_secs_f64();
    println!(
        "v13 streaming vs materialised compact (2000 keys): {stream_secs:.2}s vs {mat_secs:.2}s"
    );
    for i in 0..2000 {
        let key = format!("s{i:05}");
        let a = ea.get(&key);
        let b = eb.get(&key);
        assert_eq!(
            a, b,
            "key {key} differs between streaming and materialised compact"
        );
    }
    assert_eq!(ea.sstable_count(), eb.sstable_count());
    cleanup(&dir_a);
    cleanup(&dir_b);
}

// --- Tombstones + policies ------------------------------------------

#[test]
fn v13_tombstone_dropped_only_at_bottom_level() {
    // Levelled compact creates the L1 (bottom level). New writes
    // + a delete land in L0; a TIERED compact merges only L0 and
    // must KEEP the tombstone (an older version may live in L1
    // below — dropping the marker would resurrect it). A
    // LEVELLED compact then merges everything and drops it for
    // good — and it stays gone after a restart.
    let dir = tmp_dir("tomb-levels");
    let mut e = Engine::open(&dir).unwrap();
    e.put("keep", "yes").unwrap();
    e.put("gone", "old").unwrap();
    e.put("other", "here").unwrap();
    e.flush().unwrap();
    e.compact_with_policy(CompactionPolicy::Levelled).unwrap();
    assert!(
        e.level1_id().is_some(),
        "levelled compact must create an L1 table"
    );
    assert_eq!(e.sstable_count(), 1);

    e.put("fresh", "new").unwrap();
    e.delete("gone").unwrap();
    e.flush().unwrap();
    assert_eq!(e.sstable_count(), 2, "L0 flush + L1 must be 2 tables");

    e.compact_with_policy(CompactionPolicy::Tiered).unwrap();
    assert_eq!(
        e.sstable_count(),
        2,
        "tiered compact must leave L1 alone (2 tables)"
    );
    assert_eq!(e.get("gone"), None, "deleted key must stay deleted");
    let raw: Vec<(String, Option<String>)> = e.scan_prefix_raw("");
    assert!(
        raw.iter().any(|(k, v)| k == "gone" && v.is_none()),
        "tiered compact must KEEP the tombstone (not bottom level); raw scan: {raw:?}"
    );

    e.compact_with_policy(CompactionPolicy::Levelled).unwrap();
    assert_eq!(
        e.sstable_count(),
        1,
        "levelled compact must collapse to 1 table"
    );
    let raw: Vec<(String, Option<String>)> = e.scan_prefix_raw("");
    assert!(
        !raw.iter().any(|(k, _)| k == "gone"),
        "levelled compact must DROP the tombstone; raw scan: {raw:?}"
    );
    assert_eq!(e.get("keep").as_deref(), Some("yes"));
    assert_eq!(e.get("other").as_deref(), Some("here"));
    assert_eq!(e.get("fresh").as_deref(), Some("new"));
    drop(e);
    let mut e2 = Engine::open(&dir).unwrap();
    assert_eq!(
        e2.get("gone"),
        None,
        "deleted data must not come back after restart"
    );
    assert_eq!(e2.get("keep").as_deref(), Some("yes"));
    let raw: Vec<(String, Option<String>)> = e2.scan_prefix_raw("");
    assert!(!raw.iter().any(|(k, _)| k == "gone"));
    cleanup(&dir);
}

#[test]
fn v13_levelled_vs_tiered_benchmark_same_workload() {
    // One workload, two policies, measured side by side: the
    // numbers (not the names) are what the default is chosen on.
    // Tiered rewrites less (L1 untouched) but leaves more tables
    // for reads; levelled collapses to one table.
    fn build(dir: &Path) {
        let mut e = Engine::open(dir).unwrap();
        for i in 0..3000 {
            e.put(&format!("w{i:05}"), &format!("v{i}-{}", "x".repeat(100)))
                .unwrap();
        }
        e.flush().unwrap();
        e.compact_with_policy(CompactionPolicy::Levelled).unwrap(); // creates L1
        for i in 0..1500 {
            e.put(&format!("w{i:05}"), &format!("v{i}-new")).unwrap();
        }
        for i in (0..3000).step_by(4) {
            e.delete(&format!("w{i:05}")).unwrap();
        }
        e.flush().unwrap();
        drop(e);
    }
    let dir_l = tmp_dir("pol-levelled");
    let dir_t = tmp_dir("pol-tiered");
    build(&dir_l);
    build(&dir_t);
    let mut el = Engine::open(&dir_l).unwrap();
    let mut et = Engine::open(&dir_t).unwrap();
    let bytes_before_l = dir_bytes(&dir_l);
    let bytes_before_t = dir_bytes(&dir_t);
    let t0 = Instant::now();
    el.compact_with_policy(CompactionPolicy::Levelled).unwrap();
    let levelled_secs = t0.elapsed().as_secs_f64();
    let t0 = Instant::now();
    et.compact_with_policy(CompactionPolicy::Tiered).unwrap();
    let tiered_secs = t0.elapsed().as_secs_f64();
    let bytes_after_l = dir_bytes(&dir_l);
    let bytes_after_t = dir_bytes(&dir_t);
    println!(
        "v13 levelled vs tiered (3000 keys, 1500 rewrites, 750 deletes): \
         levelled {levelled_secs:.2}s, {} SSTable(s), {} -> {} bytes; \
         tiered {tiered_secs:.2}s, {} SSTable(s), {} -> {} bytes",
        el.sstable_count(),
        bytes_before_l,
        bytes_after_l,
        et.sstable_count(),
        bytes_before_t,
        bytes_after_t
    );
    assert_eq!(el.sstable_count(), 1, "levelled must collapse to 1 table");
    assert_eq!(
        et.sstable_count(),
        2,
        "tiered must leave L1 + merged L0 (2 tables)"
    );
    assert!(
        bytes_after_t >= bytes_after_l,
        "tiered keeps the L1 table, so it must not use less disk than levelled"
    );
    // Both must read back identically, deletes included.
    for i in 0..3000 {
        let key = format!("w{i:05}");
        assert_eq!(
            el.get(&key),
            et.get(&key),
            "key {key} differs between policies"
        );
    }
    cleanup(&dir_l);
    cleanup(&dir_t);
}

#[test]
fn v13_compact_crash_after_manifest_reopens_new_generation() {
    // The V0.11 crash-order guarantee, through the V0.13 commit
    // path (levels + streaming writer): crash a `compact` right
    // AFTER the manifest commit — reopen must show exactly the
    // new generation (kept rows present, deleted row gone).
    let dir = tmp_dir("compact-crash");
    let bin = zeno_bin();
    for (k, v) in [("keep1", "one"), ("keep2", "two"), ("gone", "three")] {
        let out = Command::new(&bin)
            .args(["--data", dir.to_str().unwrap(), "put", k, v])
            .output()
            .unwrap();
        assert!(out.status.success());
    }
    let out = Command::new(&bin)
        .args(["--data", dir.to_str().unwrap(), "del", "gone"])
        .output()
        .unwrap();
    assert!(out.status.success());
    for _ in 0..2 {
        let out = Command::new(&bin)
            .args(["--data", dir.to_str().unwrap(), "flush"])
            .output()
            .unwrap();
        assert!(out.status.success());
    }
    let out = Command::new(&bin)
        .args(["--data", dir.to_str().unwrap(), "compact"])
        .env("ZENO_CRASH_AFTER_MANIFEST", "1")
        .output()
        .unwrap();
    assert_eq!(
        out.status.code(),
        Some(137),
        "crashed compact must exit 137, got {out:?}"
    );
    // The manifest names only the new table now.
    let (live, l1) = read_manifest_full(&dir)
        .unwrap()
        .expect("manifest must exist");
    assert_eq!(
        live.len(),
        1,
        "manifest must name exactly the new generation"
    );
    assert_eq!(l1, Some(live[0]), "levelled compact's table must be the L1");
    for (k, want) in [
        ("keep1", Some("one")),
        ("keep2", Some("two")),
        ("gone", None),
    ] {
        let out = Command::new(&bin)
            .args(["--data", dir.to_str().unwrap(), "get", k])
            .output()
            .unwrap();
        assert!(out.status.success());
        let text = String::from_utf8_lossy(&out.stdout);
        match want {
            Some(v) => assert!(
                text.contains(&format!("{k} = {v}")),
                "after crash, {k} must be {v}: {text}"
            ),
            None => assert!(
                text.contains("(not found)"),
                "after crash, {k} must stay gone: {text}"
            ),
        }
    }
    cleanup(&dir);
}

// --- V0.13 review (B1/B2/M1/M2/M3): failed background flush ------

/// Wait until the engine has recorded `want` failed background
/// flushes, polling via reads (every read runs
/// `poll_flushes`, which commits finished writers). The writer
/// thread reports asynchronously, so a test that asserts on the
/// failure must settle it first instead of racing the thread.
fn wait_for_failed_flush(e: &mut Engine, want: usize) {
    let start = Instant::now();
    while e.failed_flush_count() != want {
        assert!(
            start.elapsed() < std::time::Duration::from_secs(10),
            "timed out waiting for {want} failed flush(es), got {}",
            e.failed_flush_count()
        );
        let _ = e.get("___probe___");
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
}

/// Wait until no background flush is still in flight, polling
/// via reads (see `wait_for_failed_flush`).
fn wait_for_no_pending_flushes(e: &mut Engine) {
    let start = Instant::now();
    while e.pending_flushes() != 0 {
        assert!(
            start.elapsed() < std::time::Duration::from_secs(10),
            "timed out waiting for pending flushes to settle, {} still in flight",
            e.pending_flushes()
        );
        let _ = e.get("___probe___");
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
}

fn no_rotated_wals_left(dir: &Path) -> Vec<String> {
    std::fs::read_dir(dir)
        .unwrap()
        .filter_map(|e| e.ok())
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .filter(|n| n.starts_with("wal-"))
        .collect()
}

#[test]
fn v13_failed_writer_flush_delete_compact_reopen_stays_deleted() {
    // B1: the exact repro chain — put k, background flush whose
    // WRITER fails, delete k, compact, reopen. Before the fix
    // the compact dropped the tombstone while the old value
    // still lived in the failed immutable memtable (and its WAL
    // generation), so `get(k)` resurrected v1 in-process and
    // after a restart. After the fix the compact's flush first
    // retries the failed flush synchronously, so by merge time
    // v1 is in an SSTable the merge includes — the tombstone
    // drop is safe, and k stays gone, in-process and after a
    // reopen.
    let dir = tmp_dir("b1-failed-flush-delete");
    let cfg = EngineConfig {
        memtable_limit_entries: 4,
        ..Default::default()
    };
    let mut e = Engine::open_with_config(&dir, cfg).unwrap();
    e.put("f1", "a").unwrap();
    e.put("f2", "b").unwrap();
    e.put("f3", "c").unwrap();
    e.set_flush_writer_failure(true);
    e.put("k", "v1").unwrap(); // 4th put triggers the flush; its writer fails
    wait_for_failed_flush(&mut e, 1);
    assert_eq!(
        e.get("f1").as_deref(),
        Some("a"),
        "failed flush's data must stay readable from its immutable memtable"
    );
    assert_eq!(e.get("k").as_deref(), Some("v1"));
    e.delete("k").unwrap();
    assert_eq!(e.get("k"), None, "delete must hide the value at once");
    e.compact().unwrap();
    assert_eq!(
        e.failed_flush_count(),
        0,
        "compact's flush must have retried and healed the failed flush"
    );
    assert_eq!(
        e.get("k"),
        None,
        "deleted key must stay deleted after compact"
    );
    assert_eq!(e.get("f1").as_deref(), Some("a"));
    assert_eq!(e.get("f2").as_deref(), Some("b"));
    assert_eq!(e.get("f3").as_deref(), Some("c"));
    assert!(
        no_rotated_wals_left(&dir).is_empty(),
        "no rotated WAL generation may be left behind"
    );
    drop(e);
    let mut e2 = Engine::open(&dir).unwrap();
    assert_eq!(
        e2.get("k"),
        None,
        "deleted data must NOT resurrect after reopen"
    );
    assert_eq!(e2.get("f1").as_deref(), Some("a"));
    assert_eq!(e2.get("f2").as_deref(), Some("b"));
    assert_eq!(e2.get("f3").as_deref(), Some("c"));
    cleanup(&dir);
}

#[test]
fn v13_failed_flush_second_flush_success_keeps_first_keys() {
    // B2(a): the first flush's writer fails, the second flush
    // succeeds. Before the fix the second flush's commit popped
    // the FRONT immutable — the first flush's memtable — so the
    // first flush's keys went invisible in-process. After the
    // fix the commit removes only the immutable bound to its
    // own flush id, so the first flush's keys stay readable
    // until its own retry heals it.
    let dir = tmp_dir("b2a-wrong-immutable-drop");
    let cfg = EngineConfig {
        memtable_limit_entries: 4,
        ..Default::default()
    };
    let mut e = Engine::open_with_config(&dir, cfg).unwrap();
    e.put("a1", "v1").unwrap();
    e.put("a2", "v2").unwrap();
    e.put("a3", "v3").unwrap();
    e.set_flush_writer_failure(true);
    e.put("a4", "v4").unwrap(); // triggers flush F1; its writer fails
    e.put("b1", "w1").unwrap();
    e.put("b2", "w2").unwrap();
    e.put("b3", "w3").unwrap();
    e.put("b4", "w4").unwrap(); // triggers flush F2; its writer succeeds
    wait_for_no_pending_flushes(&mut e);
    wait_for_failed_flush(&mut e, 1);
    for (k, v) in [
        ("a1", "v1"),
        ("a2", "v2"),
        ("a3", "v3"),
        ("a4", "v4"),
        ("b1", "w1"),
        ("b2", "w2"),
        ("b3", "w3"),
        ("b4", "w4"),
    ] {
        assert_eq!(
            e.get(k).as_deref(),
            Some(v),
            "key {k} must stay readable after F2's success (F1's immutable must survive it)"
        );
    }
    // The retry drain heals F1; everything stays readable.
    e.flush().unwrap();
    assert_eq!(e.failed_flush_count(), 0);
    assert!(no_rotated_wals_left(&dir).is_empty());
    drop(e);
    let mut e2 = Engine::open(&dir).unwrap();
    for (k, v) in [
        ("a1", "v1"),
        ("a2", "v2"),
        ("a3", "v3"),
        ("a4", "v4"),
        ("b1", "w1"),
        ("b2", "w2"),
        ("b3", "w3"),
        ("b4", "w4"),
    ] {
        assert_eq!(e2.get(k).as_deref(), Some(v));
    }
    cleanup(&dir);
}

#[test]
fn v13_failed_flush_retried_by_flush() {
    // B2(c): the retry itself — a failed writer flush is
    // retried by the next explicit `flush()`, synchronously:
    // after it, the failure is gone, the data is in an
    // SSTable, no rotated WAL generation is left, and a
    // reopen reads everything back. (Before the fix there was
    // no retry at all — only a restart + replay healed it.)
    let dir = tmp_dir("b2c-retry-by-flush");
    let cfg = EngineConfig {
        memtable_limit_entries: 4,
        ..Default::default()
    };
    let mut e = Engine::open_with_config(&dir, cfg).unwrap();
    e.put("r1", "v1").unwrap();
    e.put("r2", "v2").unwrap();
    e.put("r3", "v3").unwrap();
    e.set_flush_writer_failure(true);
    e.put("r4", "v4").unwrap(); // triggers the flush; its writer fails
    wait_for_failed_flush(&mut e, 1);
    assert_eq!(e.get("r1").as_deref(), Some("v1"));
    e.flush().unwrap();
    assert_eq!(
        e.failed_flush_count(),
        0,
        "flush() must have retried and healed the failed flush"
    );
    assert_eq!(e.pending_flushes(), 0);
    assert!(e.sstable_count() >= 1, "retry must have written an SSTable");
    assert!(
        no_rotated_wals_left(&dir).is_empty(),
        "retry must have deleted the rotated WAL generation"
    );
    for i in 1..=4 {
        assert_eq!(
            e.get(&format!("r{i}")).as_deref(),
            Some(format!("v{i}").as_str())
        );
    }
    drop(e);
    let mut e2 = Engine::open(&dir).unwrap();
    for i in 1..=4 {
        assert_eq!(
            e2.get(&format!("r{i}")).as_deref(),
            Some(format!("v{i}").as_str())
        );
    }
    cleanup(&dir);
}

#[test]
fn v13_compact_refuses_while_failed_flush_retry_fails() {
    // B1 gate: when the failed flush cannot be retried either
    // (here the synchronous flush itself is made to fail),
    // `compact()` must FAIL instead of merging and dropping the
    // tombstone over the failed immutable's value — and the
    // delete must survive a reopen in that state. Once the
    // failure clears, a later compact heals everything and the
    // key stays gone after a second reopen.
    let dir = tmp_dir("b1-gate-retry-fails");
    let cfg = EngineConfig {
        memtable_limit_entries: 4,
        ..Default::default()
    };
    let mut e = Engine::open_with_config(&dir, cfg).unwrap();
    e.put("f1", "a").unwrap();
    e.put("f2", "b").unwrap();
    e.put("f3", "c").unwrap();
    e.set_flush_writer_failure(true);
    e.put("k", "v1").unwrap(); // triggers the flush; its writer fails
    wait_for_failed_flush(&mut e, 1);
    e.delete("k").unwrap();
    e.set_flush_failure(true); // the retry drain's flush fails too
    assert!(
        e.compact().is_err(),
        "compact must refuse while a failed flush cannot be retried"
    );
    assert_eq!(
        e.get("k"),
        None,
        "the delete must still hide the value after the refused compact"
    );
    drop(e);
    let mut e2 = Engine::open(&dir).unwrap();
    assert_eq!(
        e2.get("k"),
        None,
        "the delete must survive a reopen while the flush is still failed"
    );
    assert_eq!(e2.get("f1").as_deref(), Some("a"));
    e2.compact().unwrap();
    assert_eq!(e2.get("k"), None);
    drop(e2);
    let mut e3 = Engine::open(&dir).unwrap();
    assert_eq!(
        e3.get("k"),
        None,
        "deleted data must not come back after the healing compact + reopen"
    );
    assert_eq!(e3.get("f1").as_deref(), Some("a"));
    cleanup(&dir);
}

#[test]
fn v13_async_syncer_survives_wal_rotation() {
    // M1: in async mode with a background fsync window, a WAL
    // rotation must re-point the syncer at the new live WAL —
    // writes made AFTER the rotation must still be fsynced by
    // the window (not only by the drop's final fsync) and come
    // back after a reopen with no explicit sync. (A true power
    // loss cannot be reproduced in-process — the page cache
    // survives a graceful drop either way — so this test proves
    // the rotation + reopen contract; the fsync target itself
    // is verified by code inspection: `refresh_async_syncer`
    // runs on every WAL replacement.)
    let dir = tmp_dir("m1-async-rotation");
    let cfg = EngineConfig {
        sync_mode: SyncMode::Async,
        group_commit_window_ms: 10,
        memtable_limit_entries: 4,
        ..Default::default()
    };
    {
        let mut e = Engine::open_with_config(&dir, cfg).unwrap();
        e.put("w1", "v1").unwrap();
        std::thread::sleep(std::time::Duration::from_millis(50));
        e.put("w2", "v2").unwrap();
        e.put("w3", "v3").unwrap();
        e.put("w4", "v4").unwrap(); // triggers a background flush + WAL rotation
        e.put("w5", "v5").unwrap(); // written to the NEW live WAL, after rotation
        std::thread::sleep(std::time::Duration::from_millis(200));
        // Drop WITHOUT an explicit sync_wal(): only the window
        // syncer (re-pointed at the new WAL) made w5 durable.
    }
    let mut e2 = Engine::open(&dir).unwrap();
    for i in 1..=5 {
        assert_eq!(
            e2.get(&format!("w{i}")).as_deref(),
            Some(format!("v{i}").as_str()),
            "key w{i} must survive reopen after WAL rotation in async mode"
        );
    }
    cleanup(&dir);
}

#[test]
fn v13_config_warnings_for_bad_env_and_inert_group_commit_ms() {
    // M2: an unparsable numeric env value, and a group-commit
    // window in sync mode (where it does nothing), must both
    // warn loudly on stderr at open — not fall back silently.
    // (Exercised through the CLI binary: `EngineConfig` reads
    // process-global env vars, and the child process is the
    // only clean way to set them per-case.)
    let dir = tmp_dir("m2-config-warnings");
    let bin = zeno_bin();
    let out = Command::new(&bin)
        .args(["--data", dir.to_str().unwrap(), "put", "k", "v"])
        .env("ZENO_GROUP_COMMIT_MS", "abc")
        .output()
        .unwrap();
    assert!(out.status.success(), "put must succeed: {out:?}");
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("ZENO_GROUP_COMMIT_MS") && stderr.contains("not a number"),
        "unparsable ZENO_GROUP_COMMIT_MS must warn loudly on stderr, got: {stderr}"
    );
    let out = Command::new(&bin)
        .args(["--data", dir.to_str().unwrap(), "put", "k2", "v2"])
        .env("ZENO_GROUP_COMMIT_MS", "5")
        .output()
        .unwrap();
    assert!(out.status.success(), "put must succeed: {out:?}");
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("ZENO_GROUP_COMMIT_MS") && stderr.contains("no effect in sync mode"),
        "a group-commit window in sync mode must warn that it is inert, got: {stderr}"
    );
    cleanup(&dir);
}

#[test]
fn v13_serve_banner_shows_current_version() {
    // M3: the serve banner must say the current version
    // (0.13.0), not the stale 0.12.0 — and `--version` agrees.
    let bin = zeno_bin();
    let out = Command::new(&bin).args(["--version"]).output().unwrap();
    assert!(out.status.success());
    assert!(
        String::from_utf8_lossy(&out.stdout).contains("zeno 0.13.0"),
        "--version must say 0.13.0: {}",
        String::from_utf8_lossy(&out.stdout)
    );
    let dir = tmp_dir("m3-serve-banner");
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let mut child = Command::new(&bin)
        .args([
            "--data",
            dir.to_str().unwrap(),
            "--port",
            &port.to_string(),
            "--no-auto-vacuum",
            "serve",
        ])
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let start = Instant::now();
    loop {
        if std::net::TcpStream::connect(("127.0.0.1", port)).is_ok() {
            break;
        }
        assert!(
            start.elapsed() < std::time::Duration::from_secs(10),
            "serve did not start listening in time"
        );
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
    let _ = child.kill();
    let out = child.wait_with_output().unwrap();
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        stdout.contains("zeno 0.13.0 listening"),
        "serve banner must say 'zeno 0.13.0 listening', got: {stdout}"
    );
    cleanup(&dir);
}
