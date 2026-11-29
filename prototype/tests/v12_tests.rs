// v12_tests.rs — V0.12 (Phase 2) integration tests: disk-backed
// SSTable blocks/cache, V0.11 backward compatibility, and the
// recovery / compaction timing measurements.
//
// These tests use the public Engine / SsTable API only. The
// V0.11 data in `v12_v011_legacy_sstable_opens_and_migrates` is
// a hand-built V1 file in the exact V0.11 on-disk format
// (magic + Bloom hex + one JSON line per entry), because the
// V0.11 writer no longer exists in this build.

use std::path::PathBuf;
use std::time::Instant;
use zeno::bloom::BloomFilter;
use zeno::doc::DocStore;
use zeno::engine::Engine;
use zeno::sstable::{parse_sstable_id, read_manifest, sstable_path, SsTable};

fn tmp_dir(name: &str) -> PathBuf {
    use std::sync::atomic::{AtomicU64, Ordering};
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let n = COUNTER.fetch_add(1, Ordering::SeqCst);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let p = std::env::temp_dir().join(format!(
        "zeno-v12-test-{name}-{}-{nanos}-{n}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&p);
    std::fs::create_dir_all(&p).unwrap();
    p
}

fn cleanup(p: &PathBuf) {
    let _ = std::fs::remove_dir_all(p);
}

/// The SSTable files in `dir`, newest first (highest id first).
fn sstable_files(dir: &PathBuf) -> Vec<PathBuf> {
    let mut names: Vec<_> = std::fs::read_dir(dir)
        .unwrap()
        .filter_map(|e| e.ok())
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .filter(|n| n.starts_with("sst-") && n.ends_with(".sst"))
        .collect();
    names.sort();
    names.into_iter().map(|n| dir.join(n)).collect::<Vec<_>>()
}

#[test]
fn v12_v011_legacy_sstable_opens_and_migrates() {
    // A V0.11 directory: one V1 SSTable, no manifest (every
    // SSTable is live, as in V0.11). Plain values, no MVCC
    // envelopes — the engine must read them as legacy data.
    let dir = tmp_dir("legacy-migrate");
    let path = sstable_path(&dir, 1);
    let keys = ["a".to_string(), "b".to_string(), "c".to_string()];
    let filter = BloomFilter::from_keys(&keys);
    let mut text = String::new();
    text.push_str("ZENO-SSTABLE-1\n");
    text.push_str(&filter.to_hex());
    text.push('\n');
    text.push_str("{\"k\":\"a\",\"v\":\"apple\"}\n");
    text.push_str("{\"k\":\"b\",\"v\":null}\n");
    text.push_str("{\"k\":\"c\",\"v\":\"cherry\"}\n");
    std::fs::write(&path, &text).unwrap();

    {
        let mut e = Engine::open(&dir).unwrap();
        assert_eq!(e.get("a").as_deref(), Some("apple"));
        assert_eq!(e.get("b"), None, "tombstone must read as absent");
        assert_eq!(e.get("c").as_deref(), Some("cherry"));
        // A new write + flush: the new SSTable must be V3, and
        // the old V1 data must survive the migration.
        e.put("d", "date").unwrap();
        e.flush().unwrap();
    }
    {
        let mut e = Engine::open(&dir).unwrap();
        assert_eq!(e.get("a").as_deref(), Some("apple"));
        assert_eq!(e.get("d").as_deref(), Some("date"));
        // Compaction rewrites everything into V2: after it,
        // no V1 file may remain live.
        e.compact().unwrap();
        for file in sstable_files(&dir) {
            let id = parse_sstable_id(file.file_name().unwrap().to_str().unwrap()).unwrap();
            let table = SsTable::open(&file, id).unwrap();
            assert_eq!(
                table.format_version(),
                3,
                "after compaction every live SSTable must be V3, {} is V{}",
                file.display(),
                table.format_version()
            );
        }
        assert_eq!(e.get("a").as_deref(), Some("apple"));
        assert_eq!(e.get("c").as_deref(), Some("cherry"));
        assert_eq!(e.get("d").as_deref(), Some("date"));
    }
    cleanup(&dir);
}

#[test]
fn v12_large_dataset_open_holds_little_memory() {
    // 20,000 keys x 1 KiB, compacted into one SSTable (~20 MB
    // on disk). Reopening it must hold far less than the file
    // in memory (index + Bloom + cache only) and every sampled
    // key must still read back.
    let dir = tmp_dir("large-open");
    let n = 20_000usize;
    let value = "x".repeat(1024);
    {
        let mut e = Engine::open(&dir).unwrap();
        for i in 0..n {
            e.put(&format!("big:k{i:05}"), &value).unwrap();
        }
        e.compact().unwrap();
    }
    let start = Instant::now();
    let mut e = Engine::open(&dir).unwrap();
    let open_elapsed = start.elapsed();
    assert!(
        open_elapsed.as_secs() < 10,
        "open of a 20k-key SSTable took {open_elapsed:?} — too slow"
    );
    let stats = e.stats();
    assert_eq!(stats.sstable_entries, n);
    assert!(
        stats.sstable_disk_bytes > 10_000_000,
        "dataset too small to prove anything: {} disk bytes",
        stats.sstable_disk_bytes
    );
    assert!(
        (stats.sstable_memory_bytes as u64) * 5 < stats.sstable_disk_bytes,
        "open held {} bytes in memory for a {}-byte SSTable — entries must not be loaded",
        stats.sstable_memory_bytes,
        stats.sstable_disk_bytes
    );
    for i in [0, 1, 999, 5000, 12345, 19999] {
        assert_eq!(
            e.get(&format!("big:k{i:05}")).as_deref(),
            Some(value.as_str()),
            "key big:k{i:05} did not survive reopen"
        );
    }
    // A random (shuffled-order) read still works after reopen.
    assert_eq!(e.get("big:k17391").as_deref(), Some(value.as_str()));
    drop(e);
    cleanup(&dir);
}

#[test]
fn v12_corrupt_block_fails_checked_read_loudly() {
    let dir = tmp_dir("corrupt-engine");
    {
        let mut e = Engine::open(&dir).unwrap();
        for i in 0..100 {
            e.put(&format!("k{i:04}"), &format!("v{i}")).unwrap();
        }
        // Compact (not just flush): 100 puts auto-flush at 64
        // entries, so a plain flush would leave two SSTables.
        e.compact().unwrap();
    }
    // Corrupt one byte inside the first block: the blocks
    // start right after the two header lines.
    let files = sstable_files(&dir);
    assert_eq!(files.len(), 1, "expected exactly one SSTable after flush");
    let mut bytes = std::fs::read(&files[0]).unwrap();
    let first_nl = bytes.iter().position(|b| *b == b'\n').unwrap();
    let second_nl = bytes[first_nl + 1..]
        .iter()
        .position(|b| *b == b'\n')
        .unwrap()
        + first_nl
        + 1;
    bytes[second_nl + 20] ^= 0xFF;
    std::fs::write(&files[0], &bytes).unwrap();

    // The engine must still open (the WAL is empty after the
    // flush, and the header carries max_txn — no scan touches
    // the corrupt block at open time).
    let mut e = Engine::open(&dir).unwrap();
    let err = e.get_checked("k0000").unwrap_err();
    assert!(
        err.to_string().contains("checksum"),
        "a corrupt block must fail with a checksum error, got: {err}"
    );
    // The unchecked `get` never returns wrong data either: it
    // returns None and records the error for `stats`.
    assert_eq!(e.get("k0000"), None);
    assert!(
        e.sstable_read_error()
            .map(|m| m.contains("checksum"))
            .unwrap_or(false),
        "the read error must be recorded, got {:?}",
        e.sstable_read_error()
    );
    // A scan over the corrupt block errors too.
    assert!(e.scan_prefix_checked("k00").is_err());
    drop(e);
    cleanup(&dir);
}

#[test]
fn v12_recovery_and_compaction_time_measured() {
    // 5,000 keys, flush, reopen (timed), delete 1,000, compact
    // (timed): the data must survive both, and both operations
    // must finish inside generous bounds on this machine.
    let dir = tmp_dir("recovery-time");
    let n = 5000usize;
    {
        let mut e = Engine::open(&dir).unwrap();
        for i in 0..n {
            e.put(&format!("t:k{i:05}"), &"y".repeat(200)).unwrap();
        }
        e.flush().unwrap();
    }
    let start = Instant::now();
    let mut e = Engine::open(&dir).unwrap();
    let open_elapsed = start.elapsed();
    assert!(open_elapsed.as_secs() < 10, "reopen took {open_elapsed:?}");
    assert_eq!(e.get("t:k00000").as_deref(), Some("y".repeat(200).as_str()));
    for i in (0..1000).step_by(1) {
        e.delete(&format!("t:k{i:05}")).unwrap();
    }
    let start = Instant::now();
    e.compact().unwrap();
    let compact_elapsed = start.elapsed();
    assert!(
        compact_elapsed.as_secs() < 30,
        "compact took {compact_elapsed:?}"
    );
    assert_eq!(e.get("t:k00000"), None, "deleted key came back");
    assert_eq!(
        e.get("t:k04999").as_deref(),
        Some("y".repeat(200).as_str()),
        "surviving key lost in compaction"
    );
    drop(e);
    cleanup(&dir);
}

#[test]
fn v12_shared_cache_counted_once() {
    // Regression test for a real V0.12 bug found by the bench:
    // `sstable_memory_bytes` added the SHARED block cache once
    // PER table, so 1500 tables x a 33 MB cache reported 41 GB
    // "in memory". With many small SSTables and a 1 MiB cache,
    // the reported memory must stay far below the disk size.
    let dir = tmp_dir("cache-counted-once");
    let n = 20_000usize;
    let value = "x".repeat(1024);
    let mut e = Engine::open_with_block_cache(&dir, 1).unwrap();
    for i in 0..n {
        e.put(&format!("m:k{i:05}"), &value).unwrap();
    }
    // No compaction: ~313 small SSTables (flush every 64).
    for i in (0..n).step_by(13) {
        let _ = e.get(&format!("m:k{i:05}"));
    }
    let stats = e.stats();
    assert!(
        stats.sstable_count > 100,
        "expected many SSTables, got {}",
        stats.sstable_count
    );
    assert!(
        (stats.sstable_memory_bytes as u64) * 5 < stats.sstable_disk_bytes,
        "memory {} bytes for {} bytes on disk — the shared cache is being counted per table",
        stats.sstable_memory_bytes,
        stats.sstable_disk_bytes
    );
    drop(e);
    cleanup(&dir);
}

#[test]
fn v12_block_cache_limit_is_respected() {
    // A 1 MiB cache must report a 1 MiB limit and never hold
    // more than it; the default engine must report 32 MiB.
    let dir = tmp_dir("cache-limit");
    {
        let mut e = Engine::open_with_block_cache(&dir, 1).unwrap();
        for i in 0..2000 {
            e.put(&format!("c:k{i:04}"), &"z".repeat(100)).unwrap();
        }
        e.flush().unwrap();
        for i in (0..2000).step_by(7) {
            let _ = e.get(&format!("c:k{i:04}"));
        }
        let stats = e.stats();
        assert_eq!(stats.block_cache.limit_bytes, 1024 * 1024);
        assert!(
            stats.block_cache.bytes <= stats.block_cache.limit_bytes,
            "cache held {} bytes over a 1 MiB limit",
            stats.block_cache.bytes
        );
        assert!(stats.block_cache.misses > 0, "expected cache misses");
    }
    let dir2 = tmp_dir("cache-default");
    {
        let e = Engine::open(&dir2).unwrap();
        assert_eq!(
            e.block_cache_stats().limit_bytes,
            32 * 1024 * 1024,
            "default block cache must be 32 MiB"
        );
    }
    cleanup(&dir);
    cleanup(&dir2);
}

// ---------------------------------------------------------------------
// V0.12 review-fix regression tests (B1 / M2 / m1 / m3).
// ---------------------------------------------------------------------

#[test]
fn v12fix_doc_get_and_find_fail_loudly_on_corrupt_block() {
    // M2: `doc get` / `doc find` used the unchecked read paths
    // and answered "(not found)" on a corrupt block, while CLI
    // `get` failed loudly. Both must now be errors.
    let dir = tmp_dir("fix-doc-corrupt");
    {
        let mut e = Engine::open(&dir).unwrap();
        DocStore::put(
            &mut e,
            "profiles",
            "u1",
            r#"{"name":"Sanjay","city":"Delhi"}"#,
        )
        .unwrap();
        DocStore::put(
            &mut e,
            "profiles",
            "u2",
            r#"{"name":"Asha","city":"Mumbai"}"#,
        )
        .unwrap();
        e.compact().unwrap();
    }
    let files = sstable_files(&dir);
    assert_eq!(files.len(), 1, "expected exactly one SSTable after compact");
    let mut bytes = std::fs::read(&files[0]).unwrap();
    let first_nl = bytes.iter().position(|b| *b == b'\n').unwrap();
    let second_nl = bytes[first_nl + 1..]
        .iter()
        .position(|b| *b == b'\n')
        .unwrap()
        + first_nl
        + 1;
    bytes[second_nl + 20] ^= 0xFF;
    std::fs::write(&files[0], &bytes).unwrap();

    let mut e = Engine::open(&dir).unwrap();
    let err = DocStore::get(&mut e, "profiles", "u1").unwrap_err();
    assert!(
        err.contains("checksum"),
        "corrupt block must fail `doc get` with a checksum error, got: {err}"
    );
    let err = DocStore::find(&mut e, "profiles", "city", "Delhi").unwrap_err();
    assert!(
        err.contains("checksum"),
        "corrupt block must fail `doc find` with a checksum error, got: {err}"
    );
    drop(e);
    cleanup(&dir);
}

#[test]
fn v12fix_compact_and_vacuum_invalidate_dead_blocks_from_cache() {
    // m1: after compaction/vacuum the old tables are gone, so
    // their blocks must be gone from the shared cache too.
    let dir = tmp_dir("fix-cache-invalidate");
    let mut e = Engine::open(&dir).unwrap();
    for i in 0..200 {
        e.put(&format!("m1:k{i:04}"), &format!("v{i}")).unwrap();
    }
    for i in (0..200).step_by(10) {
        assert_eq!(
            e.get(&format!("m1:k{i:04}")).as_deref(),
            Some(format!("v{i}").as_str())
        );
    }
    assert!(
        e.stats().block_cache.blocks > 0,
        "reads must have populated the cache before compaction"
    );
    e.compact().unwrap();
    let after_compact = e.stats();
    assert_eq!(after_compact.sstable_count, 1);
    assert_eq!(
        after_compact.block_cache.blocks, 0,
        "dead blocks must leave the cache when their table is compacted away ({} blocks left)",
        after_compact.block_cache.blocks
    );
    assert_eq!(after_compact.block_cache.bytes, 0);
    assert_eq!(
        e.get("m1:k0042").as_deref(),
        Some("v42"),
        "data must still read after compaction"
    );
    // Vacuum with real pruning: delete half the keys, then
    // vacuum rewrites the table — the cache must be empty
    // again right after it returns.
    for i in 0..100 {
        e.delete(&format!("m1:k{i:04}")).unwrap();
    }
    let report = e.vacuum().unwrap();
    assert!(
        report.pruned_versions > 0,
        "vacuum must prune something here"
    );
    let after_vacuum = e.stats();
    assert_eq!(
        after_vacuum.block_cache.blocks, 0,
        "dead blocks must leave the cache when their table is vacuumed away ({} blocks left)",
        after_vacuum.block_cache.blocks
    );
    assert_eq!(e.get("m1:k0000"), None, "deleted key must stay deleted");
    assert_eq!(
        e.get("m1:k0150").as_deref(),
        Some("v150"),
        "surviving key must still read after vacuum"
    );
    drop(e);
    cleanup(&dir);
}

#[test]
fn v12fix_compact_delete_failure_keeps_manifest_and_memory_consistent() {
    // m3: if deleting the old SSTables fails AFTER the
    // manifest commit, the engine's in-memory live set must
    // already be the new generation — it must not keep
    // serving (and later re-committing) the old tables.
    // The failure is simulated by replacing one old SSTable
    // file with a directory: `remove_file` on it fails.
    let dir = tmp_dir("fix-delete-fail");
    let mut e = Engine::open(&dir).unwrap();
    for i in 0..10 {
        e.put(&format!("m3:k{i:02}"), &format!("v{i}")).unwrap();
    }
    e.flush().unwrap();
    for i in 10..20 {
        e.put(&format!("m3:k{i:02}"), &format!("v{i}")).unwrap();
    }
    e.flush().unwrap();
    assert_eq!(e.stats().sstable_count, 2);

    let old_path = sstable_path(&dir, 1);
    std::fs::remove_file(&old_path).unwrap();
    std::fs::create_dir(&old_path).unwrap();

    let result = e.compact();
    assert!(
        result.is_err(),
        "compact must report the failed delete instead of succeeding"
    );
    // The manifest already names only the new table...
    let live = read_manifest(&dir).unwrap().expect("manifest must exist");
    assert_eq!(live.len(), 1, "manifest must name exactly the new table");
    // ...and memory agrees with it: exactly one live table,
    // and every key still reads from the new generation.
    assert_eq!(e.stats().sstable_count, 1);
    for i in 0..20 {
        assert_eq!(
            e.get(&format!("m3:k{i:02}")).as_deref(),
            Some(format!("v{i}").as_str()),
            "key m3:k{i:02} must still read after the failed delete"
        );
    }
    // Remove the planted directory and reopen: the reopened
    // database is the new generation too, with all data.
    std::fs::remove_dir(&old_path).unwrap();
    drop(e);
    let mut e = Engine::open(&dir).unwrap();
    assert_eq!(e.stats().sstable_count, 1);
    for i in 0..20 {
        assert_eq!(
            e.get(&format!("m3:k{i:02}")).as_deref(),
            Some(format!("v{i}").as_str())
        );
    }
    drop(e);
    cleanup(&dir);
}

#[test]
fn v12fix_legacy_v2_directory_opens_and_compacts_to_v3() {
    // B1, legacy path at the engine level: build a V2 file by
    // downgrading a freshly written V3 file — strip the two
    // checksum fields, set version 2 and the V2 magic, and
    // shift every offset by the header shrinkage (fixed-point:
    // the index text changes with the offsets, so the header
    // length is re-derived until it stops moving). The result
    // is byte-for-byte the format the first V0.12 build wrote.
    // (The downgrade lives here, in the test, so the test does
    // not depend on `demo-data`, which `demo.sh` rewrites.)
    let dir = tmp_dir("fix-legacy-v2-dir");
    let entries: Vec<(String, Option<String>)> = (0..100)
        .map(|i| (format!("k{i:04}"), Some(format!("v{i}"))))
        .collect();
    let path = sstable_path(&dir, 1);
    SsTable::write(&path, 1, &entries).unwrap();
    let raw = std::fs::read(&path).unwrap();
    let first_nl = raw.iter().position(|b| *b == b'\n').unwrap();
    let second_nl = raw[first_nl + 1..]
        .iter()
        .position(|b| *b == b'\n')
        .unwrap()
        + first_nl
        + 1;
    let blocks_start = second_nl + 1;
    let mut header: serde_json::Value =
        serde_json::from_slice(&raw[first_nl + 1..second_nl]).unwrap();
    let obj = header.as_object_mut().unwrap();
    obj.remove("header_crc");
    obj.remove("index_crc");
    obj.insert("version".to_string(), serde_json::Value::from(2u64));
    let index_offset = header["index_offset"].as_u64().unwrap() as usize;
    let index_len = header["index_len"].as_u64().unwrap() as usize;
    let index_bytes = raw[index_offset..index_offset + index_len].to_vec();
    let block_bytes = raw[blocks_start..index_offset].to_vec();
    let mut index: Vec<serde_json::Value> = serde_json::from_slice(&index_bytes).unwrap();
    let magic_len = first_nl as u64 + 1;
    // Fixed-point: header length -> index offset -> index
    // text length -> header length ... until stable.
    let mut header_len = (serde_json::to_string(&header).unwrap().len() + 1) as u64;
    let mut cur_offset = index_offset as u64;
    let (header_text, index_text) = loop {
        let index_offset_new = magic_len + header_len + block_bytes.len() as u64;
        // Shift every block offset by the (small, either-way)
        // change since the last round — never by the total
        // shift from the original file, or a second round
        // would shift the already-shifted offsets again.
        let diff = index_offset_new as i64 - cur_offset as i64;
        for entry in index.iter_mut() {
            let off = entry["offset"].as_u64().unwrap() as i64 + diff;
            entry["offset"] = serde_json::Value::from(off as u64);
        }
        cur_offset = index_offset_new;
        let index_text = serde_json::to_string(&index).unwrap();
        let mut h = header.clone();
        h["index_offset"] = serde_json::Value::from(index_offset_new);
        h["index_len"] = serde_json::Value::from(index_text.len() as u64);
        let header_text = serde_json::to_string(&h).unwrap();
        let new_len = (header_text.len() + 1) as u64;
        if new_len == header_len {
            break (header_text, index_text);
        }
        header_len = new_len;
        header = h;
    };
    let mut v2 = Vec::new();
    v2.extend_from_slice(b"ZENO-SSTABLE-2\n");
    v2.extend_from_slice(header_text.as_bytes());
    v2.push(b'\n');
    v2.extend_from_slice(&block_bytes);
    v2.extend_from_slice(index_text.as_bytes());
    v2.push(b'\n');
    std::fs::write(&path, &v2).unwrap();

    let table = SsTable::open(&path, 1).unwrap();
    assert_eq!(
        table.format_version(),
        2,
        "the downgraded file must really read as pre-fix V2"
    );
    assert_eq!(table.get("k0042").unwrap(), Some(Some("v42".to_string())));
    {
        // No manifest: a legacy directory, every SSTable live.
        let mut e = Engine::open(&dir).unwrap();
        assert_eq!(e.stats().sstable_count, 1);
        assert_eq!(e.get("k0042").as_deref(), Some("v42"));
        e.compact().unwrap();
        assert_eq!(e.stats().sstable_count, 1);
        assert_eq!(e.get("k0042").as_deref(), Some("v42"));
    }
    for file in sstable_files(&dir) {
        let id = parse_sstable_id(file.file_name().unwrap().to_str().unwrap()).unwrap();
        let table = SsTable::open(&file, id).unwrap();
        assert_eq!(
            table.format_version(),
            3,
            "after compaction every live SSTable must be V3, {} is V{}",
            file.display(),
            table.format_version()
        );
    }
    cleanup(&dir);
}
