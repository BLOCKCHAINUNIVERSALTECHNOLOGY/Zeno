// engine.rs — the storage engine: WAL + memtable + SSTables + compaction.
//
// Write path:  WAL (fsync) -> memtable -> flush to SSTable when full.
// Read path:   memtable -> SSTables newest-to-oldest (Bloom filter skips
//              SSTables that definitely lack the key).
// A tombstone in a newer layer hides the same key in older layers.
//
// V0.6 MVCC (see txn.rs for the full design): every key's value slot
// holds a JSON envelope with a chain of versions (`xmin`/`xmax`).
// Reads resolve the chain against a snapshot; writes inside a
// transaction sit in a private buffer until COMMIT, when they are
// written to the WAL (tagged with the transaction id, plus one
// `commit` record) and applied as new versions. The plain
// `put`/`get`/`delete` API keeps its V0.5 meaning — each call is
// one autocommit transaction — so old callers are unaffected.
//
// What V0.6 does NOT do (honest limits, see README):
// - No background compaction thread; compaction runs only on command,
//   and refuses to run while a transaction is live (it prunes
//   version chains, which is only safe with no live snapshots).
//   The online alternative is `VACUUM` (SQL statement and CLI
//   command): it prunes only versions no live snapshot can see,
//   and prunes the committed-transaction set with them, so it is
//   safe while the server runs. Since V0.7 the server also runs
//   VACUUM by itself on a timer (auto-vacuum, see `pgwire.rs`);
//   the operator can still run VACUUM by hand.
// - No 2PC, DDL-in-transaction, or SERIALIZABLE. Savepoints exist
//   since V0.7 (see `txn_savepoint` below).

use crate::config::{CompactionPolicy, EngineConfig, SyncMode};
use crate::lock::DirLock;
use crate::memtable::MemTable;
use crate::sstable::{
    parse_sstable_id, read_manifest_full, sstable_path, sync_dir, write_manifest_with_level,
    BlockCache, BlockCacheStats, SsTable, StreamEntry, WriteOptions, DEFAULT_BLOCK_CACHE_MB,
};
use crate::txn::{
    decode_chain_limited, dedupe_chain, encode_chain, is_version_visible, looks_like_envelope,
    newest_version, resolve_visible, CommitError, Snapshot, Txn, TxnConflict, Version, LEGACY_XID,
};
use crate::wal::{Wal, WalRecord};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::mpsc::{channel, Receiver, Sender};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;

/// Cumulative counters, persisted in `meta.json` so `stats` reports
/// lifetime totals, not just this process's counts. Saved when the
/// engine is dropped (every CLI run ends by dropping it).
#[derive(Debug, Default, Serialize, Deserialize)]
struct EngineMeta {
    puts: u64,
    gets: u64,
    flushes: u64,
    compactions: u64,
    /// Deletes are counted separately from puts. `#[serde(default)]`
    /// keeps old `meta.json` files (written before this field existed)
    /// readable instead of falling back to all-zero counters.
    #[serde(default)]
    deletes: u64,
    /// Cumulative corrupt WAL lines skipped across ALL opens, not just
    /// this one. A flush clears the WAL file, which used to erase the
    /// history; persisting the total here keeps `stats` honest about
    /// lifetime corruption. Each corrupt line is counted ONCE: the two
    /// fields below track what the current WAL file already
    /// contributed, so replaying the same WAL on every open does not
    /// inflate the total (every CLI run reopens the engine). See
    /// `Engine::open` and `Engine::flush` for the bookkeeping.
    /// `#[serde(default)]` for old meta.json files.
    #[serde(default)]
    wal_corrupt_lines: u64,
    /// Corrupt lines in the CURRENT WAL file, as of the last open —
    /// the baseline the cumulative total was last updated from.
    #[serde(default)]
    wal_corrupt_lines_current: u64,
    /// Size in bytes of the WAL file at the last replay. Together
    /// with `wal_corrupt_lines_current` this tells a new generation
    /// (WAL replaced by a flush) apart from the same file replayed
    /// again; `flush()` also resets both fields in memory, and the
    /// reset is persisted when the engine is dropped.
    #[serde(default)]
    wal_size_seen: u64,
    /// Next transaction id to allocate (V0.6). Persisted so a
    /// restart never reuses an id that already appears in a
    /// version chain; the WAL/SSTable scan on open is the second
    /// line of defence (see `Engine::open`). `#[serde(default)]`
    /// with `1` keeps V0.5 meta.json files readable.
    #[serde(default = "default_next_txn_id")]
    next_txn_id: u64,
    /// Cumulative VACUUM runs (V0.6-fix). `#[serde(default)]`
    /// keeps old `meta.json` files readable.
    #[serde(default)]
    vacuums: u64,
    /// Cumulative background flushes completed (V0.13).
    #[serde(default)]
    background_flushes: u64,
    /// Cumulative WAL groups appended (V0.13 group commit): one
    /// per `append_batch` call. In sync mode each group is ONE
    /// fsync; in async mode the groups are fsynced later by the
    /// background syncer / flush / shutdown. A single `put` is
    /// one group; a `put_batch` of N writes is
    /// ceil((N + 1) / group_commit_max) groups.
    #[serde(default)]
    group_commit_groups: u64,
}

/// One background flush in flight (V0.13): the SSTable id it
/// will write, its WAL generation file, and the channel the
/// writer thread reports on. The thread writes the SSTable file;
/// the engine commits it (manifest + live set + WAL-generation
/// delete) when the report arrives — the commit itself still
/// happens on the engine, under the engine lock, so the manifest
/// protocol is unchanged.
///
/// The flush's immutable memtable is NOT stored here: it lives
/// in `Engine::immutable_memtables`, bound to this flush by the
/// SAME id (`ImmutableMemtable.id == PendingFlush.id`). The
/// binding is by id, never by position — the old code popped
/// the FRONT immutable on any flush's success, so a second
/// flush's success dropped the FIRST (still failed)
/// flush's memtable (B2). `commit_pending_flush` removes only
/// the immutable whose id matches the flush it commits, and
/// only after that flush's SSTable is durably committed.
struct PendingFlush {
    id: u64,
    wal_gen_path: PathBuf,
    rx: Receiver<std::io::Result<()>>,
    #[allow(dead_code)]
    handle: JoinHandle<()>,
}

/// One memtable swapped out for a background flush (V0.13),
/// bound to its flush by id (see `PendingFlush`): `id` is the
/// SSTable id the flush will write (and the id of the matching
/// `PendingFlush` / `FailedFlush`). It stays READABLE until its
/// flush commits — and, if the flush fails, it stays readable
/// until the flush is RETRIED successfully (see
/// `retry_failed_flushes`): the data is still only in the WAL
/// generation + this memtable, and dropping it early would make
/// committed data invisible in-process and, worse, would let a
/// later compaction drop the tombstone that hides it (B1).
struct ImmutableMemtable {
    id: u64,
    memtable: MemTable,
}

/// A background flush that FAILED (V0.13 review, B1/B2): its
/// writer thread errored, its SSTable could not be opened, or
/// its manifest commit failed. The immutable memtable and the
/// WAL generation are BOTH kept (see `ImmutableMemtable`).
/// The flush is retried — synchronously, in FIFO order — by
/// the next `flush()` (which `compact()`, `vacuum()` and
/// shutdown all call first): `retry_failed_flushes` rewrites
/// the SSTable from the immutable memtable, commits it, and
/// only then drops the immutable and deletes the generation.
/// Until that retry succeeds, `flush()` / `compact()` /
/// `vacuum()` return an error instead of clearing the live WAL
/// or dropping any tombstone — a delete recorded after the
/// failure can never be lost to a compaction that merges only
/// the newer layers. A failed flush is NEVER silently
/// forgotten: it sits in this queue, visible in
/// `failed_flush_count()`, until it is retried or the process
/// ends (in which case the next open replays its WAL
/// generation).
struct FailedFlush {
    id: u64,
    wal_gen_path: PathBuf,
}

fn default_next_txn_id() -> u64 {
    1
}

/// Spawn the async-mode background WAL syncer (V0.13): a thread
/// that fsyncs `file` every `window_ms`, with a final fsync when
/// told to stop (or when its stop channel disconnects). The
/// file must be a clone of the CURRENT live WAL file — a clone
/// taken before a WAL rotation points at the OLD generation,
/// and fsyncing it does nothing for the live WAL (M1, V0.13
/// review). Every place that replaces the live WAL file
/// (background-flush rotation, `flush()`'s clear + reopen)
/// therefore calls `Engine::refresh_async_syncer`, which stops
/// this thread and spawns a fresh one from the new file.
fn spawn_async_syncer(sync_file: std::fs::File, window_ms: u64) -> (Sender<()>, JoinHandle<()>) {
    let (stop_tx, stop_rx) = channel::<()>();
    let window = std::time::Duration::from_millis(window_ms);
    let handle = std::thread::spawn(move || loop {
        match stop_rx.recv_timeout(window) {
            Ok(()) | Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                let _ = sync_file.sync_all();
                break;
            }
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                let _ = sync_file.sync_all();
            }
        }
    });
    (stop_tx, handle)
}

pub struct Engine {
    dir: PathBuf,
    wal_path: PathBuf,
    meta_path: PathBuf,
    wal: Wal,
    memtable: MemTable,
    /// SSTables newest first (highest id first).
    sstables: Vec<SsTable>,
    next_sst_id: u64,
    /// Cumulative counters for `stats` (persisted in meta.json).
    meta: EngineMeta,
    /// Line numbers of the corrupt WAL lines skipped during THIS
    /// open's replay (1-based, file order). The count itself is
    /// cumulative in `meta.wal_corrupt_lines`; line numbers only make
    /// sense for the current WAL file, so they are not persisted.
    wal_corrupt_line_numbers: Vec<u64>,
    /// Transactions that committed in THIS process run, by id.
    /// Anything below `committed_watermark` counts as committed
    /// without being in this set (see below).
    committed: BTreeSet<u64>,
    /// Transactions that aborted in THIS process run, by id
    /// (ROLLBACK, or a COMMIT that failed with a conflict or an
    /// I/O error). Checked BEFORE the watermark in
    /// `is_committed`, so an id that aborted here never reads as
    /// committed even after `VACUUM` advances the watermark
    /// past it. Pruned together with `committed` by `vacuum()`.
    /// Invariant (see `is_committed`): no stored version ever
    /// references an aborted id, because aborted writes never
    /// reach a version chain — so on a restart, ids below the
    /// watermark that never committed have no versions to
    /// misread, and the watermark rule is safe.
    aborted: BTreeSet<u64>,
    /// Every transaction id below this one counts as committed.
    /// Set at open to `next_txn_id`: replay only ever applies
    /// committed transactions, so every id a loaded version chain
    /// can reference is either below the watermark or in
    /// `committed`. Ids at/above the watermark that are neither
    /// committed nor active are aborted.
    committed_watermark: u64,
    /// Bound for trusting an UNPREFIXED (pre-fix) version
    /// envelope found on disk (see `txn::decode_chain_limited`):
    /// `None` trusts any old envelope; `Some(n)` trusts one only
    /// when every id it carries is `< n`. Computed once at open
    /// from the provenance of the directory — a `meta.json` that
    /// exists, or a WAL with transactional records, proves the
    /// directory is a real V0.6 database; a directory with
    /// neither (a bare V0.5-style SSTable) trusts no old envelope
    /// at all (`Some(0)`), so a forged envelope-shaped value is
    /// read back as the plain data it is. New envelopes carry
    /// the `ZENO-MVCC2:` prefix and are unaffected by this bound.
    old_envelope_limit: Option<u64>,
    /// Fail the next `flush()` with an I/O error (test hook for
    /// the commit-flush-failure fix — see `set_flush_failure`).
    /// The flag is consumed by the failing flush.
    flush_fail_once: bool,
    /// Fail the next background-flush WRITER thread with an I/O
    /// error (V0.13 review, B1/B2 test hook — see
    /// `set_flush_writer_failure`). Unlike `flush_fail_once`,
    /// which fails the flush TRIGGER, this fails the writer
    /// AFTER the trigger: the WAL has rotated, the immutable
    /// memtable is swapped out, and the thread reports the
    /// error — the exact failure path `commit_pending_flush`
    /// must survive. The flag is consumed by the failing
    /// writer thread's spawn.
    flush_writer_fail_once: bool,
    /// Transactions discarded during THIS open's WAL replay
    /// because their commit record's write count did not match
    /// the writes actually buffered (M4: a torn line inside a
    /// committed transaction). Reported in `stats`.
    wal_discarded_txns: u64,
    /// Live transactions, by id. Their writes live only in their
    /// own `Txn.writes` buffers until COMMIT — never in the
    /// memtable, never in the WAL.
    active_txns: HashMap<u64, Txn>,
    /// The block cache shared by all of this engine's SSTables
    /// (V0.12). One cache for the whole engine, so the limit is
    /// a real limit on SSTable memory, not per-table.
    block_cache: Arc<Mutex<BlockCache>>,
    /// V0.13 configuration (env vars — see `config.rs`).
    config: EngineConfig,
    /// Id of the L1 (bottom-level) SSTable, if a levelled
    /// compact / vacuum has created one (V0.13). Persisted in
    /// the manifest; `None` means every live table is L0.
    level1_id: Option<u64>,
    /// Approximate bytes buffered in the memtable (key + value
    /// bytes of the buffered chains; envelope overhead not
    /// counted) — the byte half of the flush trigger (V0.13).
    memtable_bytes: usize,
    /// WAL generation counter (V0.13 rotation): the live WAL is
    /// always `wal.log`; a background flush renames it to
    /// `wal-{generation:06}.log` and opens a fresh `wal.log`.
    wal_generation: u64,
    /// Background flushes in flight (V0.13).
    pending_flushes: VecDeque<PendingFlush>,
    /// Memtables swapped out for background flushes, newest last
    /// (V0.13). An immutable memtable stays READABLE until its
    /// flush commits: the writer thread may not have finished
    /// yet, and a committed write must be readable the moment
    /// it is acked — it cannot wait for the SSTable. The read
    /// path (`chain_for`, `keys_with_prefix_checked`) consults
    /// these between the SSTables and the active memtable, in
    /// swap order. Each entry is bound to its flush by id (see
    /// `ImmutableMemtable`): `commit_pending_flush` drops only
    /// the entry whose id matches the flush it commits, and
    /// only after that flush's SSTable is durably committed —
    /// a failed flush keeps its immutable (see `FailedFlush`).
    immutable_memtables: VecDeque<ImmutableMemtable>,
    /// Background flushes that failed and are waiting for their
    /// synchronous retry (V0.13 review, B1/B2 — see
    /// `FailedFlush`). FIFO: `retry_failed_flushes` drains
    /// them oldest-first.
    failed_flushes: VecDeque<FailedFlush>,
    /// Rotated WAL generations replayed into the memtable at
    /// open (V0.13 review, B1 follow-up): a generation whose
    /// flush never committed survives on disk, and open replays
    /// it — but a later `flush()` used to clear only the live
    /// WAL, leaving the generation file behind. A compaction
    /// after that flush could then drop the tombstone hiding
    /// the generation's value, and the NEXT open replayed the
    /// generation and resurrected it. `flush()` therefore
    /// deletes these generations once their records are durable
    /// in an SSTable (see `delete_replayed_generations`), and
    /// a delete failure fails the flush instead of risking the
    /// resurrection. The list is in generation order; entries
    /// are removed as their files are deleted.
    replayed_wal_generations: Vec<PathBuf>,
    /// Corrupt lines seen in ROTATED WAL generations during
    /// this open's replay (V0.13). Unlike the live WAL's count
    /// they are NOT added to the cumulative total: a rotated
    /// generation can be replayed again after a crash before
    /// its flush commits, which would count the same line
    /// twice. They are warned about on open, and reported here.
    wal_rotated_corrupt_lines: u64,
    /// Async-mode background syncer (V0.13): the stop channel
    /// and the thread that fsyncs the WAL every
    /// `group_commit_window_ms`. `None` in sync mode, or in
    /// async mode with a zero window (fsync on flush/shutdown
    /// only).
    async_sync_stop: Option<Sender<()>>,
    async_sync_handle: Option<JoinHandle<()>>,
    /// The WAL file could not be reopened after a rotation
    /// failure (V0.13): writes fail loudly instead of being
    /// silently written to `/dev/null`.
    wal_broken: bool,
    /// The last SSTable read error seen on a path that cannot
    /// return one (V0.12: `get` / `scan_prefix` keep their old
    /// signatures, so a corrupt block is reported loudly on
    /// stderr AND recorded here, and `stats` shows it — the
    /// data is never silently returned wrong). Fallible paths
    /// (`txn_get`, `commit`, `flush`, `compact`, `vacuum`)
    /// return the error directly instead of recording it here.
    last_sstable_error: Option<String>,
    /// Held for the engine's whole lifetime; declared last so it is
    /// dropped last, after the meta.json write in `Drop`.
    #[allow(dead_code)]
    lock: DirLock,
}

pub struct Stats {
    pub memtable_entries: usize,
    pub sstable_count: usize,
    pub sstable_entries: usize,
    pub puts: u64,
    pub gets: u64,
    pub flushes: u64,
    pub compactions: u64,
    pub deletes: u64,
    pub next_sst_id: u64,
    /// WAL lines that were corrupt and skipped during open-time replay
    /// (V0.2: counted and reported, no longer silently hidden).
    /// CUMULATIVE across all opens, each corrupt line counted ONCE:
    /// a flush clears the WAL file but the lifetime total in
    /// `meta.json` is kept, so `stats` never forgets corruption that
    /// happened before a flush — and reopening the same WAL again
    /// does not count its corrupt lines a second time.
    pub wal_corrupt_lines: u64,
    /// 1-based line numbers of the corrupt WAL lines skipped during
    /// THIS open's replay (empty if this WAL file was clean). Only
    /// this open's lines — after a flush the WAL is a new file, so
    /// these reset while the cumulative count above does not.
    pub wal_corrupt_line_numbers: Vec<u64>,
    /// Next transaction id to be allocated (V0.6).
    pub next_txn_id: u64,
    /// Transactions live right now (V0.6).
    pub active_txns: usize,
    /// Transactions in the in-run committed set (V0.6-fix):
    /// `VACUUM` prunes this, so it stays bounded by the number
    /// of transactions since the last VACUUM (plus the live
    /// ones). Ids below the watermark are committed without
    /// being in this set.
    pub committed_txns: usize,
    /// Cumulative VACUUM runs (V0.6-fix).
    pub vacuums: u64,
    /// Transactions discarded during this open's WAL replay
    /// because their commit record's write count did not match
    /// the writes buffered (M4).
    pub wal_discarded_txns: u64,
    /// Block-cache statistics (V0.12): hits / misses /
    /// evictions / bytes held / limit — the cache is what
    /// keeps hot SSTable blocks in memory.
    pub block_cache: BlockCacheStats,
    /// Bytes all SSTables currently hold in memory (V0.12):
    /// Bloom filters + sparse indexes + cached blocks. For a
    /// V1 (legacy) table this is its entries, as before.
    pub sstable_memory_bytes: usize,
    /// Bytes all SSTables occupy on disk (V0.12).
    pub sstable_disk_bytes: u64,
    /// Last SSTable read error on a path that cannot return
    /// one (V0.12; see `Engine::last_sstable_error`).
    pub sstable_read_error: Option<String>,
    /// V0.13 configuration, as one line (see `EngineConfig::describe`).
    pub config: String,
    /// Id of the L1 (bottom-level) SSTable, if one exists.
    pub level1_sstable: Option<u64>,
    /// Approximate bytes buffered in the memtable.
    pub memtable_bytes: usize,
    /// Background flushes currently in flight.
    pub pending_flushes: usize,
    /// Cumulative background flushes completed.
    pub background_flushes: u64,
    /// Cumulative WAL fsync groups (group commit).
    pub group_commit_groups: u64,
    /// Corrupt lines in rotated WAL generations this open.
    pub wal_rotated_corrupt_lines: u64,
}

/// The result of a `VACUUM`: how many old versions were pruned,
/// how many SSTables remain, and how many committed ids left the
/// in-memory committed set.
pub struct VacuumReport {
    pub pruned_versions: usize,
    pub sstables: usize,
    pub committed_pruned: usize,
}

impl Engine {
    /// Open (or create) a database in `dir`. Replays the WAL so data
    /// written before a crash comes back. Configuration comes
    /// from the environment (see `config.rs`); the block-cache
    /// limit comes from `ZENO_BLOCK_CACHE_MB` (default
    /// `DEFAULT_BLOCK_CACHE_MB`).
    pub fn open(dir: &Path) -> std::io::Result<Self> {
        Self::open_with_config(dir, EngineConfig::from_env())
    }

    /// Open with an explicit V0.13 configuration (tests use this
    /// instead of environment variables — env vars are
    /// process-global, and tests run in parallel in one process).
    pub fn open_with_config(dir: &Path, config: EngineConfig) -> std::io::Result<Self> {
        Self::open_with_config_and_cache(
            dir,
            config,
            Arc::new(Mutex::new(BlockCache::new(
                block_cache_mb_from_env().clamp(1, 1024) * 1024 * 1024,
            ))),
        )
    }

    /// Block-cache limit in MiB from `ZENO_BLOCK_CACHE_MB`
    /// (V0.12). Missing, unparsable or zero means the default;
    /// the value is clamped to 1..=1024 MiB.
    pub fn open_with_block_cache(dir: &Path, block_cache_mb: usize) -> std::io::Result<Self> {
        Self::open_with_config_and_cache(
            dir,
            EngineConfig::from_env(),
            Arc::new(Mutex::new(BlockCache::new(
                block_cache_mb.clamp(1, 1024) * 1024 * 1024,
            ))),
        )
    }

    fn open_with_config_and_cache(
        dir: &Path,
        config: EngineConfig,
        block_cache: Arc<Mutex<BlockCache>>,
    ) -> std::io::Result<Self> {
        // Lock FIRST, before touching any other file: a second process
        // must fail here, before it can read or rewrite shared state.
        let lock = DirLock::acquire(dir)?;
        let wal_path = dir.join("wal.log");
        let meta_path = dir.join("meta.json");

        // A leftover meta.json.tmp is a half-written meta from a crash
        // mid-save; the atomic rename never reached the final name, so
        // the old meta.json (if any) is still the good one.
        let _ = fs::remove_file(dir.join("meta.json.tmp"));

        // Load cumulative counters (missing file = first run). A corrupt
        // meta.json is quarantined to `meta.json.corrupt.1` (numbered,
        // never overwritten — see quarantine.rs) and counters restart
        // from zero — the DATA is unaffected: it lives in the WAL and
        // SSTables, not in meta.json. Only the lifetime `stats`
        // counters are lost.
        let mut meta_existed = false;
        let mut meta = match fs::read_to_string(&meta_path) {
            Ok(text) => match serde_json::from_str::<EngineMeta>(&text) {
                Ok(meta) => {
                    meta_existed = true;
                    meta
                }
                Err(e) => {
                    match crate::quarantine::quarantine_file(dir, &meta_path) {
                        Ok(quarantine) => eprintln!(
                            "warning: corrupt meta.json quarantined to {} ({e}); \
                             stats counters reset to zero, data is unaffected",
                            quarantine.display()
                        ),
                        Err(rename_err) => eprintln!(
                            "warning: corrupt meta.json could not be quarantined \
                             ({e}; rename failed: {rename_err}); stats counters reset \
                             to zero, data is unaffected"
                        ),
                    }
                    EngineMeta::default()
                }
            },
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => EngineMeta::default(),
            Err(e) => {
                eprintln!("warning: could not read meta.json ({e}); stats counters reset");
                EngineMeta::default()
            }
        };

        // Load existing SSTables, newest first. Leftover `*.tmp` files
        // are half-written SSTables from a crash mid-flush: the atomic
        // rename in `SsTable::write` means the final name was never
        // reached, so they are safe to delete. (This also removes a
        // leftover `sst-manifest.json.tmp` — a half-written manifest
        // from a crash mid-commit — and a `*.tmp.blocks` scratch file
        // from a crashed streaming compaction, V0.13.)
        let mut ids: Vec<u64> = Vec::new();
        for entry in fs::read_dir(dir)? {
            let entry = entry?;
            let name = entry.file_name();
            let Some(name) = name.to_str() else {
                continue;
            };
            if name.starts_with("sst-") && name.ends_with(".tmp") || name.ends_with(".tmp.blocks") {
                let _ = fs::remove_file(entry.path());
                continue;
            }
            if let Some(id) = parse_sstable_id(name) {
                ids.push(id);
            }
        }
        ids.sort_unstable();
        let next_sst_id = ids.last().map_or(1, |id| id + 1);
        // V0.11 manifest (review finding 1): when a manifest exists,
        // ONLY the ids it names are live. Every other `sst-*.sst`
        // file on disk is an orphan — a new table from a compaction
        // that crashed before its manifest commit, or an old table
        // from one that crashed after it — and is ignored, never
        // loaded, so a deleted key can never come back through it.
        // No manifest = a pre-V0.11 directory: every SSTable is
        // live, as before. The id bound for `next_sst_id` above
        // still counts orphans, so an id is never reused.
        let (live_ids, mut level1_id): (Option<BTreeSet<u64>>, Option<u64>) =
            match read_manifest_full(dir)? {
                Some((live, l1)) => (Some(live.into_iter().collect()), l1),
                None => (None, None),
            };
        // V0.13: the manifest also names the L1 table, if one
        // exists. A stale L1 (named but not live — e.g. a
        // hand-edited manifest; the atomic manifest write cannot
        // produce one) is warned about and forgotten, never trusted.
        if let Some(l1) = level1_id {
            let live = live_ids.as_ref();
            if live.is_some_and(|set| !set.contains(&l1)) {
                eprintln!(
                    "warning: SSTable manifest names sst-{l1:06}.sst as the L1 table but it is \
                     not in the live set; forgetting the L1 level (all live tables are L0)"
                );
                level1_id = None;
            }
        }
        if let Some(live) = &live_ids {
            for id in live {
                if !ids.contains(id) {
                    // A manifest-listed file that is gone is a
                    // damaged generation, not a reason to refuse
                    // the whole open: the quarantine policy below
                    // is "a bad SSTable must never wedge the
                    // database", and this is the same case (the
                    // file may have been quarantined away by an
                    // earlier open — its data is unavailable
                    // either way). Warn loudly and carry on with
                    // the tables that are there.
                    eprintln!(
                        "warning: SSTable manifest names sst-{id:06}.sst but the file is missing \
                         in {}; its data is unavailable, opening with the remaining tables",
                        dir.display()
                    );
                }
            }
        }
        let mut sstables = Vec::new();
        for id in ids.iter().rev() {
            let is_orphan = live_ids.as_ref().is_some_and(|live| !live.contains(id));
            let path = sstable_path(dir, *id);
            match SsTable::open_with_cache(&path, *id, Arc::clone(&block_cache)) {
                Ok(table) => {
                    if is_orphan {
                        // A well-formed orphan: a compaction that
                        // crashed before its manifest commit (or
                        // after it, for an old table). Its data is
                        // already in the live generation (or was
                        // never committed), so drop it — never
                        // load it, or a deleted key could come
                        // back through it.
                        eprintln!(
                            "warning: ignoring orphan SSTable {} (not in the manifest — left by \
                             a crashed compaction); its data is not loaded",
                            path.display()
                        );
                    } else {
                        sstables.push(table);
                    }
                }
                // A corrupt SSTable must not make the whole database
                // unopenable. Quarantine it (rename to a numbered
                // `.corrupt.N`, so it is never re-parsed as a live
                // table, its id is never reused, and an earlier
                // quarantine is never overwritten) and keep going: the
                // WAL and the other SSTables are still recoverable.
                // The quarantined file is kept on disk for inspection,
                // not deleted. This applies to orphans too: a corrupt
                // file sitting in the data directory is quarantined
                // rather than silently ignored, so it can be
                // inspected instead of rotting unnoticed.
                Err(e) => match crate::quarantine::quarantine_file(dir, &path) {
                    Ok(quarantine) => eprintln!(
                        "warning: quarantined corrupt SSTable {} to {} ({e}); \
                             data in it is unavailable, other data recovered",
                        path.display(),
                        quarantine.display()
                    ),
                    Err(rename_err) => eprintln!(
                        "warning: corrupt SSTable {} could not be quarantined \
                             ({e}; rename failed: {rename_err}); skipping it",
                        path.display()
                    ),
                },
            }
        }

        // Replay the WAL into a fresh memtable. Corrupt lines are
        // counted, not hidden: warn on open (naming the exact line
        // numbers) and keep the count in `stats` (see wal.rs for what
        // happens to lines after a corrupt one — they are still
        // replayed). The count is CUMULATIVE in meta.json: this open
        // adds only the corrupt lines it sees for the FIRST time. The
        // WAL is append-only, so for the same file the replayed count
        // only grows — the growth over the last open's baseline is the
        // new corruption. A smaller file than last time means the WAL
        // was replaced (a flush cleared it): that is a new generation,
        // so its corrupt lines are all new. `flush()` also resets the
        // baseline in memory, which covers the case where the new WAL
        // has already grown past the old file's size.
        // V0.13 WAL rotation: a background flush renames the live
        // WAL to `wal-{generation:06}.log` and opens a fresh
        // `wal.log`. Generations replay OLDEST first, then the
        // live WAL — a generation's records predate everything
        // in the live WAL, and its transaction commit markers
        // live in the same file as its writes, so per-file
        // replay order is exactly the write order.
        let mut gen_paths: Vec<(u64, PathBuf)> = Vec::new();
        if let Ok(entries) = fs::read_dir(dir) {
            for entry in entries.flatten() {
                let name = entry.file_name();
                let Some(name) = name.to_str() else {
                    continue;
                };
                if let Some(gen) = name
                    .strip_prefix("wal-")
                    .and_then(|n| n.strip_suffix(".log"))
                    .and_then(|n| n.parse::<u64>().ok())
                {
                    gen_paths.push((gen, entry.path()));
                }
            }
        }
        gen_paths.sort();
        let wal_generation = gen_paths.last().map_or(0, |(g, _)| *g) + 1;
        let gen_replay =
            Wal::replay_many(&gen_paths.iter().map(|(_, p)| p.clone()).collect::<Vec<_>>());
        let live_replay = Wal::replay_reported(&wal_path);
        // Rotated generations' corrupt lines are reported, but
        // NOT added to the cumulative total (see the
        // `wal_rotated_corrupt_lines` field docs): a generation
        // can be replayed twice after a crash before its flush
        // commits, which would count the same line twice.
        let wal_rotated_corrupt_lines = gen_replay.corrupt_lines;
        if wal_rotated_corrupt_lines > 0 {
            eprintln!(
                "warning: WAL replay: {} corrupt line(s) skipped in {} rotated WAL generation(s); \
                 the affected write(s) are lost, later valid records were still replayed",
                wal_rotated_corrupt_lines,
                gen_paths.len()
            );
        }
        let mut replay_records = gen_replay.records;
        let live_corrupt_lines = live_replay.corrupt_lines;
        let wal_corrupt_line_numbers = live_replay.corrupt_line_numbers;
        replay_records.extend(live_replay.records);
        let wal_len = fs::metadata(&wal_path).map(|m| m.len()).unwrap_or(0);
        if wal_len < meta.wal_size_seen {
            // New WAL generation (flush replaced the file).
            meta.wal_corrupt_lines += live_corrupt_lines;
            meta.wal_corrupt_lines_current = live_corrupt_lines;
        } else if live_corrupt_lines > meta.wal_corrupt_lines_current {
            // Same WAL file, new corrupt line(s) appended since last open.
            meta.wal_corrupt_lines += live_corrupt_lines - meta.wal_corrupt_lines_current;
            meta.wal_corrupt_lines_current = live_corrupt_lines;
        }
        // Else: same WAL, nothing new — replaying it again must NOT
        // count the same corrupt lines a second time.
        meta.wal_size_seen = wal_len;
        if live_corrupt_lines > 0 {
            eprintln!(
                "warning: WAL replay: {} corrupt line(s) skipped in {}; \
                 corrupt line number(s): {:?} (lifetime total: {}); \
                 the affected write(s) are lost, later valid records were still replayed",
                live_corrupt_lines,
                wal_path.display(),
                wal_corrupt_line_numbers,
                meta.wal_corrupt_lines
            );
        }

        // V0.6 MVCC replay: the WAL holds versioned writes, not
        // plain values. A record WITHOUT a txn id is a V0.5 record:
        // applied at once as a version with xmin 0 (committed before
        // the beginning of time). A record WITH a txn id is buffered
        // per transaction and applied ONLY when that transaction's
        // `commit` record appears later in the file; a transaction
        // with no commit record (crash before commit, or abort)
        // is discarded — its writes never reach the memtable.
        // Within one transaction, only the LAST write per key is
        // kept (intermediate versions were never visible to anyone).
        // `next_txn_id` must end up above every id any loaded
        // version references: the WAL scan gives the ids in the
        // WAL, the SSTable scan gives the ids already flushed
        // (a kill -9 after a flush but before the meta save could
        // otherwise reuse an id that an SSTable envelope already
        // carries — and that id would then read as "aborted").
        if meta.next_txn_id < 1 {
            meta.next_txn_id = 1;
        }
        // Bound for trusting unprefixed (pre-fix) envelopes found
        // in the SSTables (M1 — see the `old_envelope_limit`
        // field docs). A real V0.6 database proves itself with a
        // `meta.json` (bound: its `next_txn_id`, widened by any
        // transaction id the WAL still carries) or with a WAL
        // that holds transactional records at all (then old
        // envelopes are trusted — a forged WAL + SSTable pair is
        // outside this fix's threat model). A directory with
        // neither — a bare V0.5-style SSTable, the reviewer's M1
        // repro — trusts NO old envelope: every envelope-shaped
        // value in it reads back as the plain data it is.
        let wal_max_txn: u64 = replay_records
            .iter()
            .filter_map(|r| r.txn)
            .max()
            .unwrap_or(0);
        let wal_has_txn_records = replay_records.iter().any(|r| r.txn.is_some());
        let old_envelope_limit: Option<u64> = if meta_existed {
            Some(meta.next_txn_id.max(wal_max_txn.saturating_add(1)))
        } else if wal_has_txn_records {
            None
        } else {
            Some(0)
        };
        let mut max_txn_seen: u64 = 0;
        for table in &sstables {
            // V0.12: a V2 table carries its highest transaction
            // id in its header, so open needs NO scan of its
            // entries at all — open loads only header + Bloom +
            // sparse index, whatever the table's size. Only V1
            // (legacy) tables, which have no such header, get
            // the streaming scan (one block at a time — V1
            // entries are already in memory from `open`, so
            // this reads nothing extra from disk). The
            // envelope-shape warning below only applies to
            // that V1 scan: V2 values are always proper
            // envelopes (or plain legacy values) written by
            // V0.12+, so there is nothing to warn about.
            if let Some(max_here) = table.max_txn() {
                max_txn_seen = max_txn_seen.max(max_here);
                continue;
            }
            let limit = old_envelope_limit;
            let mut max_here: u64 = 0;
            let mut warnings: Vec<(String, String)> = Vec::new();
            table
                .for_each_entry(&mut |key, stored| {
                    let chain = decode_chain_limited(stored, limit);
                    // Loud warning when an envelope-shaped value
                    // was REJECTED as an envelope and is being
                    // read back as plain data (M1): an operator
                    // must see that the value in this SSTable is
                    // not what it looks like.
                    if let Some(text) = stored {
                        if looks_like_envelope(text)
                            && chain.len() == 1
                            && chain[0].xmin == LEGACY_XID
                            && chain[0].value.as_deref() == Some(text)
                        {
                            warnings.push((key.to_string(), format!("{limit:?}")));
                        }
                    }
                    for version in chain {
                        max_here = max_here.max(version.xmin);
                        if let Some(xmax) = version.xmax {
                            max_here = max_here.max(xmax);
                        }
                    }
                    Ok(())
                })
                .map_err(|e| {
                    std::io::Error::new(
                        e.kind(),
                        format!(
                            "cannot scan SSTable {} during open: {e}",
                            table.path.display()
                        ),
                    )
                })?;
            for (key, bound) in warnings {
                eprintln!(
                    "warning: SSTable {} key '{key}': value looks like a version \
                     envelope but its transaction ids are not plausible for this \
                     database (old-envelope bound: {bound}); treating \
                     it as plain V0.5 data instead",
                    table.path.display()
                );
            }
            max_txn_seen = max_txn_seen.max(max_here);
        }
        let mut chains: BTreeMap<String, Vec<Version>> = BTreeMap::new();
        let mut pending: HashMap<u64, BTreeMap<String, Option<String>>> = HashMap::new();
        let mut discarded_writes: u64 = 0;
        let mut discarded_txns: BTreeSet<u64> = BTreeSet::new();
        // Transactions whose commit record's write count did not
        // match the writes actually buffered (M4): a torn line
        // inside a committed transaction.
        let mut count_discarded_txns: BTreeSet<u64> = BTreeSet::new();
        for record in replay_records {
            if let Some(txn) = record.txn {
                max_txn_seen = max_txn_seen.max(txn);
            }
            match record.op.as_str() {
                "commit" => {
                    // `is_valid` guarantees a commit record has a txn id.
                    let txn = record.txn.unwrap_or(0);
                    // M4: the commit record carries how many writes
                    // this transaction had. If the buffered count
                    // disagrees, a write line was torn or lost on
                    // the way here — the transaction can no longer
                    // be trusted as whole, so discard ALL of it
                    // (never a silent partial commit). A commit
                    // record with no count (written before the fix)
                    // falls back to the old rule: apply whatever
                    // was buffered.
                    let writes = pending.remove(&txn);
                    let buffered = writes.as_ref().map(|w| w.len() as u64).unwrap_or(0);
                    if let Some(expected) = record.count {
                        if buffered != expected {
                            count_discarded_txns.insert(txn);
                            discarded_writes += buffered;
                            discarded_txns.insert(txn);
                            eprintln!(
                                "warning: WAL replay: DISCARDING transaction {txn}: its commit \
                                 record says {expected} write(s) but only {buffered} survived in \
                                 the WAL (a torn/corrupt line inside the transaction) — the \
                                 transaction is not applied at all, not partially"
                            );
                            continue;
                        }
                    }
                    if let Some(writes) = writes {
                        for (key, value) in writes {
                            apply_write(
                                &mut chains,
                                &sstables,
                                &key,
                                txn,
                                value,
                                old_envelope_limit,
                            )?;
                        }
                    }
                }
                "put" | "del" => {
                    let value = if record.op == "put" {
                        record.value.clone()
                    } else {
                        None
                    };
                    match record.txn {
                        // V0.5 record: immediate, xmin 0.
                        None => apply_write(
                            &mut chains,
                            &sstables,
                            &record.key,
                            LEGACY_XID,
                            value,
                            old_envelope_limit,
                        )?,
                        Some(txn) => {
                            pending.entry(txn).or_default().insert(record.key, value);
                        }
                    }
                }
                _ => {}
            }
        }
        // Whatever is still pending never committed: discard it.
        for (txn, writes) in pending {
            discarded_writes += writes.len() as u64;
            discarded_txns.insert(txn);
        }
        if !discarded_txns.is_empty() {
            eprintln!(
                "warning: WAL replay: discarded {discarded_writes} write(s) from \
                 {} uncommitted transaction(s) {:?} in {}; those writes never \
                 committed, so they are gone — only committed data was recovered",
                discarded_txns.len(),
                discarded_txns,
                wal_path.display()
            );
        }
        meta.next_txn_id = meta.next_txn_id.max(max_txn_seen.saturating_add(1));
        let committed_watermark = meta.next_txn_id;
        let mut memtable = MemTable::new();
        let mut memtable_bytes: usize = 0;
        for (key, chain) in &chains {
            let encoded = encode_chain(chain);
            memtable_bytes += key.len() + encoded.len();
            memtable.put(key, &encoded);
        }

        let wal = Wal::open_with_mode(&wal_path, config.sync_mode == SyncMode::Sync)?;
        // V0.13 async mode: when a fsync window is configured, a
        // background thread fsyncs the WAL every window — that is
        // what makes async-acked writes durable eventually. With
        // a zero window there is no thread: the WAL is fsynced
        // only on flush / shutdown. The thread owns a cloned
        // file handle (same file, independent position) and a
        // stop channel; it is stopped in `shutdown_persist` and
        // in `Drop`, with a final fsync before it exits.
        let (async_sync_stop, async_sync_handle) =
            if config.sync_mode == SyncMode::Async && config.group_commit_window_ms > 0 {
                match wal.try_clone_file() {
                    Ok(sync_file) => {
                        let window = config.group_commit_window_ms;
                        let (stop_tx, handle) = spawn_async_syncer(sync_file, window);
                        (Some(stop_tx), Some(handle))
                    }
                    Err(e) => {
                        eprintln!(
                        "warning: async mode: could not start the background WAL syncer ({e}); \
                             the WAL will be fsynced only on flush/shutdown"
                    );
                        (None, None)
                    }
                }
            } else {
                (None, None)
            };
        Ok(Self {
            dir: dir.to_path_buf(),
            wal_path,
            meta_path,
            wal,
            memtable,
            sstables,
            next_sst_id,
            meta,
            wal_corrupt_line_numbers,
            committed: BTreeSet::new(),
            aborted: BTreeSet::new(),
            committed_watermark,
            old_envelope_limit,
            flush_fail_once: false,
            flush_writer_fail_once: false,
            wal_discarded_txns: count_discarded_txns.len() as u64,
            active_txns: HashMap::new(),
            block_cache,
            last_sstable_error: None,
            config,
            level1_id,
            memtable_bytes,
            wal_generation,
            pending_flushes: VecDeque::new(),
            immutable_memtables: VecDeque::new(),
            failed_flushes: VecDeque::new(),
            // B1 follow-up: the generations replayed above live
            // in the memtable now; `flush()` deletes their files
            // once the memtable's records are durable in an
            // SSTable, so a later compaction + reopen cannot
            // resurrect their values.
            replayed_wal_generations: gen_paths.iter().map(|(_, p)| p.clone()).collect(),
            wal_rotated_corrupt_lines,
            async_sync_stop,
            async_sync_handle,
            wal_broken: false,
            lock,
        })
    }

    /// The V0.13 configuration this engine runs with.
    pub fn config(&self) -> EngineConfig {
        self.config
    }

    /// Id of the L1 (bottom-level) SSTable, if one exists.
    pub fn level1_id(&self) -> Option<u64> {
        self.level1_id
    }

    /// Background flushes currently in flight.
    pub fn pending_flushes(&self) -> usize {
        self.pending_flushes.len()
    }

    /// Stop the async background WAL syncer, if one runs, with a
    /// final fsync (V0.13). Best effort: a thread that already
    /// exited is fine; the join is bounded by one sync.
    fn stop_async_syncer(&mut self) {
        if let Some(stop) = self.async_sync_stop.take() {
            let _ = stop.send(());
        }
        if let Some(handle) = self.async_sync_handle.take() {
            let _ = handle.join();
        }
    }

    /// Re-point the async background WAL syncer at the CURRENT
    /// live WAL file (M1, V0.13 review): stop the running
    /// syncer (final fsync of the old file) and spawn a fresh
    /// one from a clone of `self.wal`. Called after every
    /// replacement of the live WAL file — the background-flush
    /// rotation and `flush()`'s clear + reopen — so the window
    /// fsyncs always land on the live generation, never on a
    /// rotated (or deleted) one. No-op when no syncer runs:
    /// in sync mode, in async mode with a zero window, when the
    /// syncer failed to start at open — and after
    /// `shutdown_persist` stopped it, so a shutdown flush
    /// cannot resurrect it.
    fn refresh_async_syncer(&mut self) {
        if self.async_sync_handle.is_none() {
            return;
        }
        self.stop_async_syncer();
        if self.config.sync_mode == SyncMode::Async && self.config.group_commit_window_ms > 0 {
            match self.wal.try_clone_file() {
                Ok(sync_file) => {
                    let (stop_tx, handle) =
                        spawn_async_syncer(sync_file, self.config.group_commit_window_ms);
                    self.async_sync_stop = Some(stop_tx);
                    self.async_sync_handle = Some(handle);
                }
                Err(e) => {
                    eprintln!(
                        "warning: async mode: could not restart the background WAL syncer \
                         after a WAL replacement ({e}); the WAL will be fsynced only on \
                         flush/shutdown until the next open"
                    );
                }
            }
        }
    }

    pub fn put(&mut self, key: &str, value: &str) -> std::io::Result<()> {
        check_key_not_reserved(key)?;
        self.put_internal(key, value)
    }

    /// The internal write path, used by the table and document
    /// stores for their own `table:` / `doc:` keys (m2: those
    /// prefixes are reserved — a raw KV `put` of a `table:` key
    /// used to forge table rows straight past the registry).
    pub(crate) fn put_internal(&mut self, key: &str, value: &str) -> std::io::Result<()> {
        // Autocommit: one statement, one transaction. The write
        // gets a fresh txn id (so a snapshot taken before this
        // statement cannot see it — an xmin of 0 would be visible
        // to every snapshot, which would break snapshot
        // isolation), then the WAL gets the write record PLUS a
        // commit record in ONE group-commit group: one fsync per
        // put in V0.13 (V0.6–V0.12 did two fsyncs — one per
        // record). The ack rule is unchanged: the caller only
        // hears success after the group's fsync returns.
        self.poll_flushes();
        let txn = self.alloc_txn_id();
        let records = [
            WalRecord::put_txn(txn, key, value),
            WalRecord::commit_count(txn, 1),
        ];
        self.append_grouped(&records)?;
        self.apply_committed_write(key, txn, Some(value.to_string()))?;
        self.committed.insert(txn);
        self.meta.puts += 1;
        // M3: the write is durable in the WAL already; a flush
        // failure here must not report the put as failed.
        self.swallow_flush_error("put");
        Ok(())
    }

    /// Group commit (V0.13): append `records` to the WAL in
    /// groups of at most `group_commit_max_batch` records, ONE
    /// fsync per group (sync mode). The caller acks only after
    /// ALL groups return — a failed group fails the whole call
    /// BEFORE anything is applied to the memtable, so no write
    /// is ever acked without its fsync. Callers put the commit
    /// record LAST, so a crash mid-group leaves the transaction
    /// uncommitted on replay (its earlier groups have no commit
    /// marker and are discarded). In async mode the fsyncs are
    /// skipped (same rule as `Wal::append` — see `config.rs`).
    fn append_grouped(&mut self, records: &[WalRecord]) -> std::io::Result<()> {
        if self.wal_broken {
            return Err(std::io::Error::other(
                "WAL is unusable after a failed WAL rotation (see the earlier error) — \
                 restart the engine; committed data is safe in the rotated WAL generation",
            ));
        }
        if records.is_empty() {
            return Ok(());
        }
        let max = self.config.group_commit_max_batch.max(1);
        let groups = records.len().div_ceil(max);
        for chunk in records.chunks(max) {
            self.wal.append_batch(chunk)?;
        }
        self.meta.group_commit_groups += groups as u64;
        Ok(())
    }

    /// Write several keys as ONE autocommit transaction, with
    /// ONE fsync per group of at most `group_commit_max_batch`
    /// records (V0.13 group commit). Every key is validated
    /// BEFORE any WAL write, so a bad key (e.g. a reserved
    /// `table:` prefix) fails the whole batch with nothing
    /// applied — never a partial batch. Every write in the
    /// batch is acked only after its group's fsync returns; a
    /// failed fsync fails the whole batch, and the commit
    /// record (last in the last group) is what makes the batch
    /// durable — a crash before it replays none of the batch.
    pub fn put_batch(&mut self, writes: &[(String, String)]) -> std::io::Result<()> {
        for (key, _) in writes {
            check_key_not_reserved(key)?;
        }
        if writes.is_empty() {
            return Ok(());
        }
        self.poll_flushes();
        let txn = self.alloc_txn_id();
        let mut records: Vec<WalRecord> = Vec::with_capacity(writes.len() + 1);
        for (key, value) in writes {
            records.push(WalRecord::put_txn(txn, key, value));
        }
        records.push(WalRecord::commit_count(txn, writes.len() as u64));
        self.append_grouped(&records)?;
        for (key, value) in writes {
            self.apply_committed_write(key, txn, Some(value.clone()))?;
            self.meta.puts += 1;
        }
        self.committed.insert(txn);
        self.swallow_flush_error("put_batch");
        Ok(())
    }

    /// fsync the WAL now (V0.13): the durability point for
    /// async mode — writes acked in async mode become durable
    /// here. In sync mode every append already fsynced, so this
    /// is a no-op in effect. Used by `flush()` / shutdown and
    /// by tests that need async writes to survive a reopen.
    ///
    /// What it covers (M1, V0.13 review): the live WAL file
    /// AND every rotated WAL generation still on disk — the
    /// generations of background flushes still in flight
    /// (`pending_flushes`) and of flushes that failed and are
    /// waiting for their retry (`failed_flushes`). A rotated
    /// generation is a separate file from the live WAL, so
    /// fsyncing only the live file would leave it un-fsynced;
    /// in async mode its acked writes would then NOT be
    /// durable at this call. Generations already deleted (their
    /// flush committed) need no fsync — their data is in an
    /// SSTable. A generation's fsync failure is warned about
    /// but does not fail the call (the live WAL's fsync error
    /// does propagate); a missing generation file is skipped
    /// (it was deleted by a flush that committed concurrently
    /// — the data is in the SSTable then).
    pub fn sync_wal(&mut self) -> std::io::Result<()> {
        self.wal.sync()?;
        let mut generations: Vec<PathBuf> = self
            .pending_flushes
            .iter()
            .map(|p| p.wal_gen_path.clone())
            .collect();
        generations.extend(self.failed_flushes.iter().map(|f| f.wal_gen_path.clone()));
        for gen_path in generations {
            match fs::File::open(&gen_path) {
                Ok(file) => {
                    if let Err(e) = file.sync_all() {
                        eprintln!(
                            "warning: sync_wal: could not fsync rotated WAL generation {} \
                             ({e}); its writes may not be durable yet",
                            gen_path.display()
                        );
                    }
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => {
                    eprintln!(
                        "warning: sync_wal: could not open rotated WAL generation {} \
                         to fsync it ({e})",
                        gen_path.display()
                    );
                }
            }
        }
        Ok(())
    }

    /// Apply several writes as ONE autocommit transaction (M6):
    /// one txn id, one WAL record per write, ONE commit record —
    /// so a crash mid-way replays either all of them or none of
    /// them (the commit marker is what makes them durable), and a
    /// multi-row UPDATE/DELETE is a single transaction in the
    /// WAL instead of one transaction per row. Used by the table
    /// store's autocommit UPDATE/DELETE; the single-row `put` /
    /// `delete` above are the one-write case of the same shape.
    pub(crate) fn autocommit_writes(
        &mut self,
        writes: &[(String, Option<String>)],
    ) -> std::io::Result<()> {
        if writes.is_empty() {
            return Ok(());
        }
        self.poll_flushes();
        let txn = self.alloc_txn_id();
        let mut records: Vec<WalRecord> = Vec::with_capacity(writes.len() + 1);
        for (key, value) in writes {
            match value {
                Some(v) => records.push(WalRecord::put_txn(txn, key, v)),
                None => records.push(WalRecord::del_txn(txn, key)),
            }
        }
        records.push(WalRecord::commit_count(txn, writes.len() as u64));
        // V0.13: one fsync per group, commit record last — the
        // whole multi-write is one group (or a few, when it is
        // bigger than the group cap), applied only after all
        // groups succeed.
        self.append_grouped(&records)?;
        for (key, value) in writes {
            self.apply_committed_write(key, txn, value.clone())?;
            match value {
                Some(_) => self.meta.puts += 1,
                None => self.meta.deletes += 1,
            }
        }
        self.committed.insert(txn);
        self.swallow_flush_error("autocommit multi-write");
        Ok(())
    }

    /// A flush failure after the WAL write must never report the
    /// write as failed (M3): the data is durable in the WAL, and
    /// the next write retries the flush (the memtable is still
    /// full). Log it loudly instead of returning the error.
    /// "Retried" here means precisely this (V0.13 review, B2):
    /// a failed BACKGROUND flush is retried synchronously by
    /// the next `flush()` / `compact()` / `vacuum()` (see
    /// `retry_failed_flushes`) — until then its data stays
    /// readable from its immutable memtable and its WAL
    /// generation, and no tombstone is dropped while it is
    /// outstanding. A failed SYNCHRONOUS flush trigger is
    /// retried by the next write that finds the memtable still
    /// full (the memtable and WAL are untouched by the
    /// failure). Neither retry is a background re-queue: there
    /// is no thread that re-flushes on its own.
    fn swallow_flush_error(&mut self, what: &str) {
        if let Err(e) = self.maybe_flush() {
            eprintln!(
                "warning: {what}: the write is durable in the WAL, but the memtable flush \
                 failed ({e}); data is safe, the flush will be retried by the next \
                 flush()/compact()/vacuum()"
            );
        }
    }

    pub fn delete(&mut self, key: &str) -> std::io::Result<()> {
        check_key_not_reserved(key)?;
        self.delete_internal(key)
    }

    /// Internal delete path for the table/document stores (m2 —
    /// see `put_internal`).
    pub(crate) fn delete_internal(&mut self, key: &str) -> std::io::Result<()> {
        // Autocommit delete: same two-record pattern as `put`
        // (write + commit), one group-commit group (V0.13).
        self.poll_flushes();
        let txn = self.alloc_txn_id();
        let records = [
            WalRecord::del_txn(txn, key),
            WalRecord::commit_count(txn, 1),
        ];
        self.append_grouped(&records)?;
        self.apply_committed_write(key, txn, None)?;
        self.committed.insert(txn);
        self.meta.deletes += 1;
        // M3: see `swallow_flush_error`.
        self.swallow_flush_error("delete");
        Ok(())
    }

    /// Test/diagnostic hook (M3): make the next `flush()` fail
    /// with an I/O error instead of writing an SSTable. The flag
    /// is consumed by that failing flush, so a test can prove a
    /// commit (or put) still succeeds when its flush fails.
    pub fn set_flush_failure(&mut self, fail: bool) {
        self.flush_fail_once = fail;
    }

    /// Test hook (V0.13 review, B1/B2): make the next
    /// background-flush WRITER thread fail with an I/O error
    /// instead of writing its SSTable — the trigger itself
    /// succeeds (WAL rotated, immutable swapped out), only the
    /// writer fails, so the test exercises the real failure
    /// path: `commit_pending_flush`'s error branch, the failed
    /// queue, and the retry drain in `flush()`. The flag is
    /// consumed when the writer thread is spawned. This is
    /// deliberately separate from `set_flush_failure`, which
    /// fails only the trigger / synchronous flush, never the
    /// writer thread.
    pub fn set_flush_writer_failure(&mut self, fail: bool) {
        self.flush_writer_fail_once = fail;
    }

    /// Background flushes that failed and are waiting for their
    /// synchronous retry in `flush()` (V0.13 review, B1/B2).
    /// Zero in the normal case; non-zero means a writer, open
    /// or manifest-commit failure happened and the data is
    /// currently readable only from its immutable memtable +
    /// WAL generation. `flush()` / `compact()` / `vacuum()`
    /// refuse to proceed while this is non-zero and the retry
    /// fails.
    pub fn failed_flush_count(&self) -> usize {
        self.failed_flushes.len()
    }

    /// Length of the version chain for `key` (B1 regression
    /// hook): the number of versions the read path actually
    /// merges across all layers, after dedupe. A key written 5
    /// times and flushed after each write must report 5, however
    /// many flushes happened. A corrupt SSTable reports 0 and
    /// logs loudly (see `get`).
    pub fn version_chain_len(&self, key: &str) -> usize {
        self.chain_for_or_warn(key).len()
    }

    /// Read the latest COMMITTED value of a key (a fresh snapshot:
    /// every statement outside a transaction sees the newest
    /// committed data). Snapshot reads use `txn_get` /
    /// `txn_scan_prefix` instead.
    ///
    /// V0.12: a corrupt SSTable block is reported loudly on
    /// stderr and recorded for `stats` (see `get_checked`),
    /// and this returns `None` — it never returns a wrong
    /// value. Callers that can return an error should use
    /// `get_checked` instead.
    pub fn get(&mut self, key: &str) -> Option<String> {
        self.meta.gets += 1;
        match self.get_checked(key) {
            Ok(value) => value,
            Err(e) => {
                eprintln!("warning: get '{key}' failed: SSTable read error: {e}");
                self.last_sstable_error = Some(e.to_string());
                None
            }
        }
    }

    /// Like `get`, but a corrupt SSTable block is an error.
    pub fn get_checked(&mut self, key: &str) -> std::io::Result<Option<String>> {
        // Commit any background flush that already finished, so
        // its SSTable is visible (and its immutable memtable can
        // go). Reads never wait for a flush still running — the
        // immutable memtables keep that data readable meanwhile.
        self.poll_flushes();
        let snapshot = self.current_snapshot();
        let chain = self.chain_for(key)?;
        Ok(resolve_visible(&chain, &snapshot, None, &|xid| {
            self.is_committed(xid)
        }))
    }

    /// The last SSTable read error seen on a path that cannot
    /// return one (`get` / `scan_prefix`), if any.
    pub fn sstable_read_error(&self) -> Option<&str> {
        self.last_sstable_error.as_deref()
    }

    /// Bytes all SSTables currently hold in memory (V0.12):
    /// Bloom filters + sparse indexes per table, plus the
    /// shared block cache counted ONCE (it is shared by all
    /// tables — see `SsTable::memory_bytes_no_cache`).
    pub fn sstable_memory_bytes(&self) -> usize {
        self.sstables
            .iter()
            .map(SsTable::memory_bytes_no_cache)
            .sum::<usize>()
            + self.block_cache_stats().bytes
    }

    /// Statistics of the shared block cache (V0.12).
    pub fn block_cache_stats(&self) -> BlockCacheStats {
        self.block_cache
            .lock()
            .map(|c| c.stats())
            .unwrap_or_default()
    }

    /// Flush the memtable to a new SSTable (also used by `maybe_flush`).
    /// After the flush the WAL is safe to discard: every record is in
    /// the SSTable now.
    ///
    /// B1: the flush writes only the DELTA — only versions the
    /// SSTables do not already hold (matched by `xmin`). The old
    /// code wrote the memtable's whole envelope (the full chain)
    /// into every new SSTable while the old SSTable kept its own
    /// copy of the chain, so the chain length doubled on every
    /// flush (2, 3, 6, 12, 24 entries for 5 versions). With the
    /// delta, one version is stored once, in exactly one SSTable
    /// — and `chain_for` dedupes by `xmin` as well, so SSTables
    /// written by the old code (which already hold duplicated
    /// chains) still read correctly.
    pub fn flush(&mut self) -> std::io::Result<()> {
        if self.flush_fail_once {
            // Test hook (M3): consume the flag and fail, without
            // touching the memtable or the WAL.
            self.flush_fail_once = false;
            return Err(std::io::Error::other(
                "injected flush failure (test hook: set_flush_failure)",
            ));
        }
        if self.wal_broken {
            // The WAL could not be reopened after a rotation
            // failure (M4): this engine can no longer write.
            // Refuse the flush outright instead of clearing a
            // WAL that is not really there — the data is safe
            // in the rotated generation + immutable memtables,
            // and the next open replays it.
            return Err(std::io::Error::other(
                "WAL is unusable after a failed WAL rotation (see the earlier error) — \
                 restart the engine; committed data is safe in the rotated WAL generation",
            ));
        }
        // V0.13: a synchronous flush first waits for every
        // background flush to commit — only then is the WAL
        // known to hold nothing but this memtable's records, so
        // only then is it safe to clear it. (An explicit
        // `flush` also drains pending flushes when the memtable
        // itself is empty.)
        self.wait_for_flushes();
        // V0.13 review (B1/B2): drain failed background flushes
        // BEFORE anything else — before the empty-memtable early
        // return, before the live WAL is cleared, and therefore
        // before any caller (`compact()`, `vacuum()`) merges
        // SSTables and drops tombstones. The retry rewrites each
        // failed flush's SSTable from its immutable memtable
        // and commits it; only then is its immutable dropped.
        // If the retry itself fails, this flush fails with the
        // WAL and the memtables untouched: the delete that
        // hides the failed flush's data stays in the live WAL,
        // and no compaction may run until the retry succeeds.
        // The memtable-empty early return below must NOT skip
        // this drain — a compact after a failed flush has an
        // empty active memtable and would otherwise merge and
        // drop the tombstone while the old value still lives
        // in the failed immutable.
        self.retry_failed_flushes()?;
        if self.memtable.is_empty() {
            // B1 follow-up: even with nothing to flush, the
            // generations replayed at open must be deleted once
            // their records are durable (after the drain above
            // they are — in SSTables, or the generations held
            // no committed records at all). Without this, a
            // compact after this flush could drop a tombstone
            // and the next open would replay the stale
            // generation and resurrect the value.
            self.delete_replayed_generations()?;
            return Ok(());
        }
        let delta = self.delta_for_entries(self.memtable.entries())?;
        if delta.is_empty() {
            // Everything in the memtable was already durable in an
            // SSTable (e.g. a flush right after open, when the
            // memtable was seeded from the SSTables): no new
            // SSTable is needed, but the memtable and the WAL can
            // still be cleared — every WAL record is already in
            // an SSTable too.
            self.memtable.clear();
            self.memtable_bytes = 0;
            self.wal.clear()?; // old WAL records are now durable in the SSTable
            self.wal = Wal::open_with_mode(&self.wal_path, self.wal_syncs_on_append())?; // fresh empty WAL
                                                                                         // B1 follow-up: the memtable just cleared held the
                                                                                         // records replayed from rotated generations at open
                                                                                         // — their files are redundant now (see
                                                                                         // `delete_replayed_generations`); a later compact
                                                                                         // must not run while one is still on disk.
            self.delete_replayed_generations()?;
            // M1: the WAL file was replaced — re-point the async
            // syncer at the new file (no-op unless one runs).
            self.refresh_async_syncer();
            self.meta.wal_corrupt_lines_current = 0;
            self.meta.wal_size_seen = 0;
            self.meta.flushes += 1;
            return Ok(());
        }
        let id = self.next_sst_id;
        self.next_sst_id += 1;
        let path = sstable_path(&self.dir, id);
        // V0.12: the new table joins the engine's shared block
        // cache (it is written in the V2 blocked format).
        let table = SsTable::write_with_options(
            &path,
            id,
            &delta,
            WriteOptions {
                block_size: crate::sstable::DEFAULT_BLOCK_SIZE,
                cache: Some(Arc::clone(&self.block_cache)),
            },
        )?;
        // V0.11 (review finding 1): commit the new table in the
        // manifest BEFORE the WAL is cleared and the memtable is
        // dropped. If this write fails, the flush fails with the
        // WAL and memtable untouched — the new SSTable is an
        // orphan on disk (ignored on the next open, or loaded
        // harmlessly in a legacy directory: the flush delta is
        // deduped by `xmin`, so replaying the WAL over it cannot
        // duplicate a version).
        let mut live: Vec<u64> = self.sstables.iter().map(|t| t.id).collect();
        live.push(id);
        write_manifest_with_level(&self.dir, &live, self.level1_id)?;
        self.sstables.insert(0, table); // newest first
        self.memtable.clear();
        self.memtable_bytes = 0;
        self.wal.clear()?; // old WAL records are now durable in the SSTable
        self.wal = Wal::open_with_mode(&self.wal_path, self.wal_syncs_on_append())?; // fresh empty WAL
                                                                                     // B1 follow-up: see the empty-delta path above.
        self.delete_replayed_generations()?;
        // M1: the WAL file was replaced — re-point the async
        // syncer at the new file (no-op unless one runs).
        self.refresh_async_syncer();
        // The WAL file is now a NEW generation: reset the corrupt-line
        // baseline so the next open counts the new file's corrupt lines
        // from zero instead of comparing them against the old file's
        // count. The cumulative lifetime total above is NOT reset —
        // that is the point of persisting it in meta.json (saved on
        // drop). `wal_corrupt_line_numbers` is this open's only, and
        // is left alone: it describes the WAL this engine opened with.
        self.meta.wal_corrupt_lines_current = 0;
        self.meta.wal_size_seen = 0;
        self.meta.flushes += 1;
        Ok(())
    }

    /// Does this engine's WAL fsync on append (sync mode)?
    fn wal_syncs_on_append(&self) -> bool {
        self.config.sync_mode == SyncMode::Sync
    }

    /// The flush delta for `entries` (V0.13, shared by the
    /// synchronous flush and the background flush): only
    /// versions the SSTables do not already hold (matched by
    /// `xmin`) are written — see the B1 note in `flush()`'s
    /// original body. A version superseded in the memtable (its
    /// `xmax` set there) is NOT re-written: the superseding
    /// version sits in a newer layer, and the read path scans
    /// newest-first, so the stale `xmax: null` on the old copy
    /// can never hide the newer version or resurrect the old
    /// one. Re-writing it would store every version twice.
    fn delta_for_entries(
        &self,
        entries: Vec<(String, Option<String>)>,
    ) -> std::io::Result<Vec<(String, Option<String>)>> {
        let mut delta: Vec<(String, Option<String>)> = Vec::new();
        for (key, stored) in entries {
            let Some(value) = stored else {
                // A legacy tombstone (no envelope): pass through.
                delta.push((key, None));
                continue;
            };
            let chain = self.decode_stored(Some(&value));
            let mut flushed: BTreeSet<u64> = BTreeSet::new();
            for table in &self.sstables {
                if let Some(found) = table.get(&key)? {
                    for version in self.decode_stored(found.as_deref()) {
                        flushed.insert(version.xmin);
                    }
                }
            }
            let new_versions: Vec<Version> = chain
                .into_iter()
                .filter(|v| !flushed.contains(&v.xmin))
                .collect();
            if new_versions.is_empty() {
                continue;
            }
            delta.push((key, Some(encode_chain(&new_versions))));
        }
        Ok(delta)
    }

    /// Is the memtable over either of its limits (V0.13)?
    fn memtable_over_limit(&self) -> bool {
        if self.memtable.len() >= self.config.memtable_limit_entries {
            return true;
        }
        self.config.memtable_limit_bytes > 0
            && self.memtable_bytes >= self.config.memtable_limit_bytes
    }

    /// Background flush (V0.13): swap the full memtable out for
    /// a fresh one, rotate the WAL, and hand the old memtable to
    /// a writer thread — the write that filled the memtable
    /// returns at once, instead of blocking on the SSTable
    /// write + fsync + manifest commit (the V0.12 p99 spikes).
    /// Backpressure: when `max_pending_flushes` flushes are
    /// already in flight, this waits for one to finish first —
    /// writes slow down, they are never dropped. A crash after
    /// the WAL rotation replays the rotated generation on open,
    /// so no committed data is lost even if the writer thread
    /// never finishes (see the crash-hook test
    /// `v13_bg_flush_crash_after_trigger_replays_wal`).
    /// A WRITER failure is not a crash: the immutable memtable
    /// and the WAL generation stay, the flush is recorded in
    /// `failed_flushes`, and the next `flush()` /
    /// `compact()` / `vacuum()` retries it synchronously
    /// (see `retry_failed_flushes`) — it is never dropped and
    /// never silently forgotten (B1/B2, V0.13 review). This
    /// trigger itself does NOT retry failed flushes: the write
    /// path stays non-blocking, and the retry happens where a
    /// tombstone could be dropped, i.e. in `flush()`.
    fn trigger_background_flush(&mut self) -> std::io::Result<()> {
        if self.flush_fail_once {
            // Test hook (M3), same as `flush()`: consume the flag
            // and fail, without touching the memtable or the WAL.
            // The caller (`swallow_flush_error`) logs it and the
            // write still succeeds — the data is durable in the
            // WAL, and the next write retries the flush (the
            // memtable is still full).
            self.flush_fail_once = false;
            return Err(std::io::Error::other(
                "injected flush failure (test hook: set_flush_failure)",
            ));
        }
        if self.pending_flushes.len() >= self.config.max_pending_flushes {
            // Backpressure: too many flushes in flight — wait
            // for the oldest one to commit before starting
            // another. The memtable is still full, so the next
            // write will trigger again; nothing is lost.
            self.wait_for_one_flush();
        }
        if self.memtable.is_empty() {
            return Ok(());
        }
        let entries = self.memtable.entries();
        let delta = self.delta_for_entries(entries)?;
        // The SSTable id is assigned BEFORE the swap, so the
        // immutable memtable can be bound to its flush by id
        // from the start (see `ImmutableMemtable`): if anything
        // below fails after the swap, the retry / restore paths
        // know exactly which immutable belongs to this flush.
        let id = self.next_sst_id;
        self.next_sst_id += 1;
        // Swap the memtable out for a fresh one — but keep the
        // old one readable (see the `immutable_memtables` field
        // docs): its entries are committed data, and they must
        // stay visible until the flush's SSTable commits.
        let old_memtable = std::mem::take(&mut self.memtable);
        self.immutable_memtables.push_back(ImmutableMemtable {
            id,
            memtable: old_memtable,
        });
        self.memtable_bytes = 0;
        // Rotate the WAL FIRST: close the live file, rename it
        // to its generation name, sync the directory, open a
        // fresh live WAL. New writes go to the fresh WAL from
        // here on; the old generation is deleted only when its
        // flush commits (see `commit_pending_flush`).
        let gen = self.wal_generation;
        self.wal_generation += 1;
        let gen_path = self.dir.join(format!("wal-{gen:06}.log"));
        self.wal.close()?;
        let rotated = (|| -> std::io::Result<()> {
            fs::rename(&self.wal_path, &gen_path)?;
            sync_dir(&self.dir)?;
            Ok(())
        })();
        if let Err(e) = rotated {
            // The rename failed: the live WAL is still at its
            // old path — reopen it and report the error. The
            // memtable was already swapped, but its entries are
            // still in the live WAL, so nothing is lost: put the
            // swapped memtable back as the active one, and the
            // next write retries the flush.
            //
            // M4 (V0.13 review): this is a production path, so
            // a failed reopen must be a returned error, never a
            // `panic!`. If even the plain reopen fails, the
            // engine keeps an inert placeholder WAL (opened on
            // `/dev/null`) and marks the WAL broken, so every
            // later write fails loudly in `append_grouped`
            // instead of vanishing — and `flush()` refuses to
            // run at all while `wal_broken` is set.
            match Wal::open_with_mode(&self.wal_path, self.wal_syncs_on_append()) {
                Ok(wal) => self.wal = wal,
                Err(reopen_err) => {
                    self.wal_broken = true;
                    match Wal::open(&self.wal_path) {
                        Ok(wal) => self.wal = wal,
                        Err(_) => {
                            if let Ok(null_wal) = Wal::open(std::path::Path::new("/dev/null")) {
                                self.wal = null_wal;
                            }
                            // If even /dev/null cannot be opened,
                            // `self.wal` stays the closed handle
                            // from `close()` — appends to it fail,
                            // and `wal_broken` blocks `flush()`,
                            // so no write can be silently lost.
                        }
                    }
                    eprintln!(
                        "warning: WAL rotation failed ({e}); the live WAL could not be \
                         reopened either ({reopen_err}) — the WAL is marked broken, \
                         restart the engine; committed data is safe in the WAL file"
                    );
                }
            }
            if let Some(old) = self.immutable_memtables.pop_back() {
                // The popped entry must be THIS flush's
                // immutable: it was just pushed, so it is the
                // back — but verify the id rather than trusting
                // the position, so a future reorder cannot
                // silently restore the wrong memtable.
                debug_assert_eq!(old.id, id);
                self.memtable_bytes = old
                    .memtable
                    .entries()
                    .iter()
                    .map(|(k, v)| k.len() + v.as_ref().map_or(0, String::len))
                    .sum();
                self.memtable = old.memtable;
            }
            return Err(e);
        }
        match Wal::open_with_mode(&self.wal_path, self.wal_syncs_on_append()) {
            Ok(fresh) => {
                self.wal = fresh;
                // M1: the live WAL file was replaced by the
                // rotation — re-point the async syncer at the
                // new file (no-op unless one runs).
                self.refresh_async_syncer();
            }
            Err(e) => {
                // The generation file holds every record; a
                // reopen replays it. But this engine can no
                // longer write — fail loudly instead of
                // silently dropping writes. The immutable and
                // the generation are NOT lost: record the flush
                // as failed, so the next `flush()` retries it
                // (its SSTable id is already reserved) instead
                // of leaving it orphaned with no record.
                self.wal_broken = true;
                self.failed_flushes.push_back(FailedFlush {
                    id,
                    wal_gen_path: gen_path.clone(),
                });
                return Err(e);
            }
        }
        let path = sstable_path(&self.dir, id);
        let cache = Arc::clone(&self.block_cache);
        let (tx, rx) = channel::<std::io::Result<()>>();
        // The writer thread owns ONLY the delta and the path:
        // it writes the SSTable file (atomic rename + fsync
        // inside `write_with_options`) and reports. It never
        // touches the manifest, the live set or the WAL — the
        // engine commits those when the report arrives, under
        // the engine lock, so the V0.11 commit order is
        // unchanged. An empty delta writes no SSTable at all.
        // The writer-failure test hook (`set_flush_writer_failure`)
        // is consumed here, at spawn: when set, the thread
        // reports an error without writing anything.
        let writer_fail = std::mem::take(&mut self.flush_writer_fail_once);
        let handle = std::thread::spawn(move || {
            let result = if writer_fail {
                Err(std::io::Error::other(
                    "injected writer failure (test hook: set_flush_writer_failure)",
                ))
            } else if delta.is_empty() {
                Ok(())
            } else {
                SsTable::write_with_options(
                    &path,
                    id,
                    &delta,
                    WriteOptions {
                        block_size: crate::sstable::DEFAULT_BLOCK_SIZE,
                        cache: Some(cache),
                    },
                )
                .map(|_| ())
            };
            let _ = tx.send(result);
        });
        self.pending_flushes.push_back(PendingFlush {
            id,
            wal_gen_path: gen_path,
            rx,
            handle,
        });
        Self::crash_hook("ZENO_CRASH_AFTER_BG_FLUSH_TRIGGER");
        Ok(())
    }

    /// Commit one finished background flush (V0.13): the writer
    /// thread's SSTable is now on disk, so it joins the live
    /// set in the manifest (preserving the L1 level), and only
    /// then is its WAL generation deleted — a crash before the
    /// manifest commit replays the generation instead, a crash
    /// after it replays nothing (the data is in the SSTable).
    ///
    /// V0.13 review (B1/B2) — the commit order is the whole
    /// fix, so it is stated exactly:
    /// * The immutable memtable is removed ONLY by id (never
    ///   by position — the old code popped the FRONT immutable
    ///   on any flush's success, so a second flush's success
    ///   dropped the FIRST flush's memtable) and ONLY after
    ///   the flush's data is durable in an SSTable (manifest
    ///   committed, or empty delta — the data was already in
    ///   the SSTables then). A manifest-commit or open failure
    ///   leaves the immutable in place.
    /// * A failed flush (writer error, unopenable SSTable,
    ///   manifest-commit failure) is recorded in
    ///   `failed_flushes` for a synchronous retry by the next
    ///   `flush()` — the old warning claimed "the flush will
    ///   be retried by the next flush" while no retry existed
    ///   at all. Until the retry succeeds, the immutable stays
    ///   readable and `flush()` / `compact()` / `vacuum()`
    ///   refuse to proceed (see `retry_failed_flushes`), so a
    ///   delete recorded after the failure can never be
    ///   compacted away while the old value still lives in
    ///   the failed immutable (B1).
    fn commit_pending_flush(&mut self, pending: PendingFlush, result: std::io::Result<()>) {
        match result {
            Err(e) => {
                eprintln!(
                    "warning: background flush of SSTable {} failed ({e}); its WAL generation {} \
                     stays on disk and its immutable memtable stays readable — data is safe, \
                     the flush will be retried by the next flush()/compact()/vacuum() \
                     (see retry_failed_flushes); until the retry succeeds, flush/compact/vacuum \
                     refuse to proceed rather than risk dropping a tombstone over it",
                    pending.id,
                    pending.wal_gen_path.display()
                );
                // The immutable memtable stays readable: the data
                // is still only in the WAL generation + this
                // memtable. Record the failure for the retry —
                // never silently forget it.
                self.failed_flushes.push_back(FailedFlush {
                    id: pending.id,
                    wal_gen_path: pending.wal_gen_path,
                });
            }
            Ok(()) => {
                let path = sstable_path(&self.dir, pending.id);
                if !path.exists() {
                    // Empty delta: no SSTable was written, but
                    // the WAL generation is fully durable in the
                    // live SSTables already (that is why the
                    // delta was empty) — delete the generation,
                    // then drop the immutable: its data is in
                    // the SSTables, so no read can lose it.
                    if let Err(e) = fs::remove_file(&pending.wal_gen_path) {
                        eprintln!(
                            "warning: background flush: could not delete WAL generation {} ({e}); \
                             it will be replayed (idempotently) on the next open",
                            pending.wal_gen_path.display()
                        );
                    } else {
                        let _ = sync_dir(&self.dir);
                    }
                    self.remove_immutable(pending.id);
                    self.meta.background_flushes += 1;
                    return;
                }
                match SsTable::open_with_cache(&path, pending.id, Arc::clone(&self.block_cache)) {
                    Ok(table) => {
                        let mut live: Vec<u64> = self.sstables.iter().map(|t| t.id).collect();
                        live.push(pending.id);
                        match write_manifest_with_level(&self.dir, &live, self.level1_id) {
                            Ok(()) => {
                                self.sstables.push(table);
                                // Newest first (highest id first).
                                self.sstables.sort_by_key(|t| std::cmp::Reverse(t.id));
                                if let Err(e) = fs::remove_file(&pending.wal_gen_path) {
                                    eprintln!(
                                        "warning: background flush: SSTable {} committed, but its WAL \
                                         generation {} could not be deleted ({e}); it will be replayed \
                                         (idempotently) on the next open",
                                        pending.id,
                                        pending.wal_gen_path.display()
                                    );
                                } else {
                                    let _ = sync_dir(&self.dir);
                                }
                                // Only NOW, with the manifest
                                // committed, is the immutable
                                // memtable no longer needed for
                                // reads (B2: by id, after the
                                // commit — never before it).
                                self.remove_immutable(pending.id);
                                self.meta.flushes += 1;
                                self.meta.background_flushes += 1;
                            }
                            Err(e) => {
                                eprintln!(
                                    "warning: background flush: SSTable {} written but the manifest \
                                     commit failed ({e}); the table stays an orphan and its WAL \
                                     generation {} will be replayed on the next open — data is safe, \
                                     the flush will be retried by the next flush()/compact()/vacuum()",
                                    pending.id,
                                    pending.wal_gen_path.display()
                                );
                                // The immutable stays: the data
                                // is NOT durably committed, and
                                // dropping it would make it
                                // invisible in-process (B2b).
                                // Record the failure for retry —
                                // the retry rewrites the same
                                // SSTable id and commits it.
                                self.failed_flushes.push_back(FailedFlush {
                                    id: pending.id,
                                    wal_gen_path: pending.wal_gen_path,
                                });
                            }
                        }
                    }
                    Err(e) => {
                        eprintln!(
                            "warning: background flush: SSTable {} was written but cannot be opened \
                             ({e}); its WAL generation {} will be replayed on the next open — data is safe, \
                             the flush will be retried by the next flush()/compact()/vacuum()",
                            pending.id,
                            pending.wal_gen_path.display()
                        );
                        // The immutable stays (B2b): the data is
                        // not durably committed. Record the
                        // failure for retry.
                        self.failed_flushes.push_back(FailedFlush {
                            id: pending.id,
                            wal_gen_path: pending.wal_gen_path,
                        });
                    }
                }
            }
        }
    }

    /// Drop the immutable memtable bound to flush `id`, if it
    /// is still there (B2: by id, never by position — several
    /// flushes may be in flight, and a failed one's immutable
    /// must survive a later flush's success).
    fn remove_immutable(&mut self, id: u64) {
        self.immutable_memtables.retain(|m| m.id != id);
    }

    /// Delete the WAL generations replayed at open, now that
    /// their records are durable in an SSTable (B1 follow-up —
    /// see the `replayed_wal_generations` field docs). Only
    /// call this once the memtable those records were replayed
    /// into has been flushed (or drained through the failed
    /// queue): `flush()` calls it after `wait_for_flushes` +
    /// `retry_failed_flushes`, so by then every replayed
    /// record is either in an SSTable or still in the live
    /// memtable — and the live-memtable case cannot reach here,
    /// because this runs only on the paths where the memtable
    /// was just cleared (or was already empty, which means the
    /// generations held no committed records at all). A
    /// missing file is fine (already deleted); any other
    /// delete error FAILS the flush — leaving the file behind
    /// would let the next open replay it and resurrect a value
    /// a compaction has since dropped. Files that failed to
    /// delete stay in the list, so the next flush retries them.
    fn delete_replayed_generations(&mut self) -> std::io::Result<()> {
        if self.replayed_wal_generations.is_empty() {
            return Ok(());
        }
        let mut first_err: Option<std::io::Error> = None;
        let mut remaining: Vec<PathBuf> = Vec::new();
        let mut deleted_any = false;
        for gen_path in self.replayed_wal_generations.drain(..) {
            match fs::remove_file(&gen_path) {
                Ok(()) => deleted_any = true,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => {
                    eprintln!(
                        "warning: could not delete replayed WAL generation {} ({e}); \
                         it will be retried by the next flush — compaction is blocked \
                         until it is gone, so its values cannot resurrect",
                        gen_path.display()
                    );
                    if first_err.is_none() {
                        first_err = Some(e);
                    }
                    remaining.push(gen_path);
                }
            }
        }
        self.replayed_wal_generations = remaining;
        if deleted_any {
            // Sync the directory so the deletions survive a crash.
            let _ = sync_dir(&self.dir);
        }
        match first_err {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }

    /// Retry every failed background flush, oldest first, in
    /// the foreground (V0.13 review, B1/B2): for each failed
    /// flush, recompute its delta from its immutable memtable
    /// (versions already durable in an SSTable since the
    /// failure are excluded by `delta_for_entries`, so a
    /// retry never duplicates a version), write the SSTable
    /// synchronously under the SAME id (the writer is
    /// atomic: tmp file + fsync + rename, so rewriting the
    /// orphan of a failed manifest commit is safe), commit
    /// it in the manifest, delete its WAL generation, and
    /// only then drop its immutable memtable. An empty delta
    /// (everything already durable) deletes the generation
    /// and drops the immutable with no SSTable write.
    ///
    /// Called at the top of `flush()` — which `compact()`,
    /// `vacuum()` and shutdown all call first — so a failed
    /// flush is retried before the live WAL is cleared or any
    /// tombstone is dropped. On the FIRST error the drain
    /// stops and the error propagates, with the failed flush
    /// and its immutable still in place: the caller
    /// (`flush()`) then fails too, so no compaction may run
    /// while a failed flush is outstanding. This is the
    /// retry the old warning claimed existed but did not.
    fn retry_failed_flushes(&mut self) -> std::io::Result<()> {
        while let Some(failed) = self.failed_flushes.front() {
            let id = failed.id;
            let gen_path = failed.wal_gen_path.clone();
            let Some(pos) = self.immutable_memtables.iter().position(|m| m.id == id) else {
                // The immutable is gone but the failure record
                // survived (should not happen — the two are
                // dropped together): the WAL generation still
                // replays on the next open, so dropping the
                // stale record is safe. Warn, drop it, move on.
                eprintln!(
                    "warning: retry of failed background flush {id}: its immutable memtable \
                     is already gone; dropping the stale failure record (its WAL generation {} \
                     still replays on the next open)",
                    gen_path.display()
                );
                self.failed_flushes.pop_front();
                continue;
            };
            let entries = self.immutable_memtables[pos].memtable.entries();
            let delta = self.delta_for_entries(entries)?;
            if delta.is_empty() {
                if let Err(e) = fs::remove_file(&gen_path) {
                    eprintln!(
                        "warning: retry of failed background flush {id}: could not delete WAL \
                         generation {} ({e}); it will be replayed (idempotently) on the next open",
                        gen_path.display()
                    );
                } else {
                    let _ = sync_dir(&self.dir);
                }
                self.remove_immutable(id);
                self.failed_flushes.pop_front();
                self.meta.background_flushes += 1;
                continue;
            }
            let path = sstable_path(&self.dir, id);
            SsTable::write_with_options(
                &path,
                id,
                &delta,
                WriteOptions {
                    block_size: crate::sstable::DEFAULT_BLOCK_SIZE,
                    cache: Some(Arc::clone(&self.block_cache)),
                },
            )?;
            let table = SsTable::open_with_cache(&path, id, Arc::clone(&self.block_cache))?;
            let mut live: Vec<u64> = self.sstables.iter().map(|t| t.id).collect();
            live.push(id);
            write_manifest_with_level(&self.dir, &live, self.level1_id)?;
            self.sstables.push(table);
            self.sstables.sort_by_key(|t| std::cmp::Reverse(t.id));
            if let Err(e) = fs::remove_file(&gen_path) {
                eprintln!(
                    "warning: retry of failed background flush {id}: SSTable committed, but its WAL \
                     generation {} could not be deleted ({e}); it will be replayed \
                     (idempotently) on the next open",
                    gen_path.display()
                );
            } else {
                let _ = sync_dir(&self.dir);
            }
            // Only now — manifest committed — drop the immutable.
            self.remove_immutable(id);
            self.failed_flushes.pop_front();
            self.meta.flushes += 1;
            self.meta.background_flushes += 1;
        }
        Ok(())
    }

    /// Poll finished background flushes and commit them, without
    /// blocking (V0.13). Called at the top of every write path:
    /// a flush that finished while other work was happening is
    /// committed promptly, so its WAL generation does not linger
    /// and its SSTable becomes visible to reads.
    fn poll_flushes(&mut self) {
        loop {
            let Some(front) = self.pending_flushes.front() else {
                return;
            };
            match front.rx.try_recv() {
                Ok(result) => {
                    let pending = self.pending_flushes.pop_front().expect("front was checked");
                    self.commit_pending_flush(pending, result);
                }
                Err(std::sync::mpsc::TryRecvError::Empty) => return,
                Err(std::sync::mpsc::TryRecvError::Disconnected) => {
                    // The writer thread died without reporting
                    // (panic): treat it as a failed flush — the
                    // WAL generation stays and replays on open.
                    let pending = self.pending_flushes.pop_front().expect("front was checked");
                    self.commit_pending_flush(
                        pending,
                        Err(std::io::Error::other(
                            "background flush thread ended without reporting",
                        )),
                    );
                }
            }
        }
    }

    /// Wait for the OLDEST background flush to finish and commit
    /// it (V0.13 backpressure). Blocks until that one flush
    /// reports (or its thread disconnects).
    fn wait_for_one_flush(&mut self) {
        let Some(pending) = self.pending_flushes.pop_front() else {
            return;
        };
        let result = pending.rx.recv().unwrap_or_else(|_| {
            Err(std::io::Error::other(
                "background flush thread ended without reporting",
            ))
        });
        self.commit_pending_flush(pending, result);
    }

    /// Wait for ALL background flushes to finish and commit them
    /// (V0.13). Used by `flush()`, `compact()`, `vacuum()` and
    /// shutdown: those operations need a single, settled
    /// generation before they rewrite the WAL or the manifest.
    fn wait_for_flushes(&mut self) {
        while !self.pending_flushes.is_empty() {
            self.wait_for_one_flush();
        }
    }

    /// Graceful shutdown (V0.8): flush the memtable to an SSTable
    /// (which also clears the WAL — its records are durable in the
    /// SSTable now) and persist `meta.json` with the fresh counters.
    /// The flush runs first even if the meta save then fails, and
    /// vice versa: both are attempted, the first error is reported.
    /// Committed data is durable in the WAL even without this call
    /// (every commit fsyncs), so a failure here loses nothing —
    /// the next open replays the WAL. `Drop` also saves meta, but
    /// this is the explicit shutdown path, with a real error.
    pub(crate) fn shutdown_persist(&mut self) -> std::io::Result<()> {
        // V0.13: in async mode, fsync the WAL before flushing
        // (the flush clears it — un-fsynced async writes must be
        // durable in the SSTable first, which the flush does —
        // but the sync here also covers the case where the
        // memtable is empty and there is nothing to flush).
        // The async syncer thread is stopped first, so it cannot
        // fsync a file the flush is about to clear.
        self.stop_async_syncer();
        let _ = self.wal.sync();
        let flush_result = self.flush();
        let meta_result = self.save_meta();
        flush_result.and(meta_result)
    }

    fn maybe_flush(&mut self) -> std::io::Result<()> {
        if self.memtable_over_limit() {
            if self.config.background_flush {
                // The write that fills the memtable returns at
                // once; the SSTable write happens on the
                // background thread (see `trigger_background_flush`).
                // A failure here (rotation / spawn) IS reported:
                // unlike a synchronous flush failure, the data is
                // still only in the WAL + memtable, and the next
                // write retries — but the caller must know the
                // trigger failed, so it is not swallowed.
                self.trigger_background_flush()?;
            } else {
                self.flush()?;
            }
        }
        Ok(())
    }

    /// Test-only crash hook (V0.11, review finding 1): if the
    /// environment variable named here is set to `"1"`, exit at
    /// once with code 137 — exactly as if the process had been
    /// killed with SIGKILL: no destructors run, no `Drop`, no
    /// meta save, files stay exactly as they are at this stage.
    /// The crash-order integration tests set
    /// `ZENO_CRASH_AFTER_NEW_TABLE` (crash after the merged
    /// SSTable is written + synced, before the manifest commit)
    /// or `ZENO_CRASH_AFTER_MANIFEST` (crash after the manifest
    /// commit, before the old files are deleted) around a CLI
    /// `compact` / `vacuum` and then reopen: either way the
    /// reopened database is exactly one generation — committed
    /// data present, deleted data gone. Never set in production;
    /// the hook is inert unless the variable is set.
    fn crash_hook(var: &str) {
        if std::env::var(var).map(|v| v == "1").unwrap_or(false) {
            eprintln!("zeno: test crash hook {var} set — exiting 137 now (simulated kill -9)");
            std::process::exit(137);
        }
    }

    /// Delete every SSTable file in the data directory except
    /// the ids in `keep`. This is the delete pass of
    /// compaction/vacuum (V0.11, review finding 1): it removes
    /// the old generation AND any orphan files an earlier crashed
    /// compaction left behind — the delete list comes from the
    /// directory, not from the in-memory table list, because the
    /// in-memory list never saw the orphans. Every unlink error
    /// propagates: a leftover old file must be reported, never
    /// silently kept. (Keeping one would still be harmless while
    /// the manifest excludes it, but the operator must know the
    /// cleanup did not finish.) The engine holds the data-dir
    /// lock, so no other process can be writing SSTables here.
    /// V0.13: `keep` is a LIST — a tiered compact keeps the L1
    /// table's file, so the delete pass must not remove it.
    fn delete_sstables_except(&self, keep: &[u64]) -> std::io::Result<()> {
        for entry in fs::read_dir(&self.dir)? {
            let entry = entry?;
            let name = entry.file_name();
            let Some(name) = name.to_str() else {
                continue;
            };
            if let Some(id) = parse_sstable_id(name) {
                if !keep.contains(&id) {
                    fs::remove_file(entry.path())?;
                }
            }
        }
        Ok(())
    }

    /// Merge SSTables into fewer, dropping overwritten values and
    /// tombstones. After this, a deleted key is physically gone — a
    /// read can no longer find it in any older layer.
    ///
    /// V0.6: the merge is over VERSION CHAINS, not plain values.
    /// Each key's chain is concatenated oldest-first across all
    /// layers, then pruned to its NEWEST version only — and a key
    /// whose newest version is a delete is dropped entirely.
    /// Pruning is safe ONLY because there is no live snapshot to
    /// protect: compaction refuses to run while any transaction
    /// is active (the server never calls it; the CLI runs it in a
    /// one-shot process with no transactions at all).
    ///
    /// V0.11 durable commit protocol (review finding 1): the new
    /// table is written + synced, then the manifest is committed
    /// to name ONLY the new table, and ONLY then are the old
    /// files deleted — every unlink error and the final directory
    /// sync propagate as the compaction's error instead of being
    /// discarded. A crash at any stage reopens to exactly one
    /// generation (see `crash_hook` and the manifest docs in
    /// `sstable.rs`).
    ///
    /// V0.13 policies (see `config.rs` / README): `compact()`
    /// uses the configured policy — levelled (default) merges
    /// EVERY live table into one new L1 table and drops
    /// tombstones; tiered merges only the L0 tables into one new
    /// L0 table, leaves L1 alone, and KEEPS tombstones (an older
    /// version may still live in L1 below — dropping the marker
    /// would resurrect it). The merge itself streams (see
    /// `compact_streaming_inputs`): one block per input table in
    /// memory at a time, raw payloads carried over unchanged
    /// where the entry is untouched — the old materialised merge
    /// survives as `compact_materialised`, for the bench
    /// comparison only.
    pub fn compact(&mut self) -> std::io::Result<usize> {
        self.compact_with_policy(self.config.compaction_policy)
    }

    /// Compact with an explicit policy (V0.13), streaming merge.
    pub fn compact_with_policy(&mut self, policy: CompactionPolicy) -> std::io::Result<usize> {
        self.compact_with_policy_streaming(policy, true)
    }

    /// Compact with an explicit policy using the OLD materialised
    /// merge (V0.12: the whole merged map in memory). Kept for
    /// the bench comparison (streaming vs materialised, same
    /// workload) — `compact()` itself streams. Same policies,
    /// same tombstone rules, same commit protocol.
    pub fn compact_materialised(&mut self, policy: CompactionPolicy) -> std::io::Result<usize> {
        self.compact_with_policy_streaming(policy, false)
    }

    /// Which tables a compact merges, whether tombstones may be
    /// dropped, and whether the result becomes the new L1.
    /// Levelled: every live table, tombstones dropped, result is
    /// the new L1. Tiered: only the L0 tables; tombstones dropped
    /// only when there is no L1 below (merging all L0 IS the
    /// bottom then, and the result becomes L1); with an L1 below,
    /// tombstones are kept and the L1 is untouched. When the only
    /// live table is the L1 itself, it merges alone and stays L1.
    fn compaction_plan(&self, policy: CompactionPolicy) -> (Vec<u64>, bool, bool) {
        let all: Vec<u64> = self.sstables.iter().map(|t| t.id).collect();
        let l0: Vec<u64> = self
            .sstables
            .iter()
            .map(|t| t.id)
            .filter(|id| Some(*id) != self.level1_id)
            .collect();
        match policy {
            CompactionPolicy::Levelled => (all, true, true),
            CompactionPolicy::Tiered => {
                if !l0.is_empty() {
                    if self.level1_id.is_none() {
                        (l0, true, true)
                    } else {
                        (l0, false, false)
                    }
                } else {
                    // Only the L1 table is live.
                    (all, true, true)
                }
            }
        }
    }

    fn compact_with_policy_streaming(
        &mut self,
        policy: CompactionPolicy,
        streaming: bool,
    ) -> std::io::Result<usize> {
        if !self.active_txns.is_empty() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "cannot compact while a transaction is active: compaction \
                 prunes old row versions, which a live snapshot may still need",
            ));
        }
        self.flush()?; // move memtable data into an SSTable first
        if self.sstables.is_empty() {
            // Nothing to merge — and this is not a compaction performed,
            // so do not count it.
            return Ok(0);
        }
        let (inputs, drop_tombstones, new_l1_is_new) = self.compaction_plan(policy);
        let id = self.next_sst_id;
        self.next_sst_id += 1;
        let path = sstable_path(&self.dir, id);
        let new_table = if streaming {
            self.compact_streaming_write(&path, id, &inputs, drop_tombstones)?
        } else {
            self.compact_materialised_write(&path, id, &inputs, drop_tombstones)?
        };
        self.commit_compacted(new_table, &inputs, new_l1_is_new)
    }

    /// The materialised merge (V0.12 shape, V0.13 plan): build
    /// the merged map for the INPUT tables only, then write it
    /// with the ordinary writer. Used by `compact_materialised`
    /// (bench comparison) — not by `compact()`.
    fn compact_materialised_write(
        &self,
        path: &Path,
        id: u64,
        inputs: &[u64],
        drop_tombstones: bool,
    ) -> std::io::Result<SsTable> {
        // Oldest layer first, so each key's versions concatenate in
        // chain order (oldest -> newest); `dedupe_chain` collapses
        // any version the old flush bug stored twice (B1).
        let mut merged: BTreeMap<String, Vec<Version>> = BTreeMap::new();
        for table in self.sstables.iter().rev() {
            if !inputs.contains(&table.id) {
                continue;
            }
            for (k, v) in table.iter_entries()? {
                merged
                    .entry(k)
                    .or_default()
                    .extend(self.decode_stored(v.as_deref()));
            }
        }
        let live: Vec<(String, Option<String>)> = merged
            .into_iter()
            .map(|(k, chain)| (k, dedupe_chain(vec![chain])))
            .filter_map(|(k, chain)| {
                let newest = newest_version(&chain)?;
                if newest.value.is_none() && drop_tombstones {
                    // Newest version is a delete, and this merge
                    // is the bottom level: drop the key entirely.
                    return None;
                }
                // Prune the chain to its newest version only.
                Some((k, Some(encode_chain(std::slice::from_ref(newest)))))
            })
            .collect();
        SsTable::write_with_options(
            path,
            id,
            &live,
            WriteOptions {
                block_size: crate::sstable::DEFAULT_BLOCK_SIZE,
                cache: Some(Arc::clone(&self.block_cache)),
            },
        )
    }

    /// The streaming merge (V0.13): k-way merge over one
    /// `EntryStream` per input table (oldest first), one block
    /// per table in memory at a time, writing through
    /// `SsTable::write_streaming`. Memory is O(blocks + index),
    /// not O(the dataset). Entries whose stored value is already
    /// exactly the merged result (one version, from one table)
    /// carry their raw payload bytes over unchanged — no JSON
    /// re-encode (see `MergeIter`).
    fn compact_streaming_write(
        &self,
        path: &Path,
        id: u64,
        inputs: &[u64],
        drop_tombstones: bool,
    ) -> std::io::Result<SsTable> {
        // Input tables, oldest first (lowest id first).
        let tables: Vec<&SsTable> = {
            let mut ts: Vec<&SsTable> = self
                .sstables
                .iter()
                .filter(|t| inputs.contains(&t.id))
                .collect();
            ts.sort_by_key(|t| t.id);
            ts
        };
        let expected_entries: usize = tables.iter().map(|t| t.len()).sum();
        let max_txn_seen = std::rc::Rc::new(std::cell::Cell::new(
            tables.iter().filter_map(|t| t.max_txn()).max().unwrap_or(0),
        ));
        let iter = MergeIter::new(
            tables,
            drop_tombstones,
            self.old_envelope_limit,
            std::rc::Rc::clone(&max_txn_seen),
        );
        let table = SsTable::write_streaming(
            path,
            id,
            iter,
            WriteOptions {
                block_size: crate::sstable::DEFAULT_BLOCK_SIZE,
                cache: Some(Arc::clone(&self.block_cache)),
            },
            expected_entries,
            &max_txn_seen,
        )?;
        Ok(table)
    }

    /// Commit a freshly written compacted table (V0.11 protocol,
    /// V0.13 levels): the manifest is committed to name the kept
    /// tables plus the new one (with the new L1, when this compact
    /// creates one), and ONLY then are the merged tables' files
    /// deleted — every unlink error and the final directory sync
    /// propagate as the compaction's error. The manifest commit is
    /// the point of no return: after it, a crash leaves the old
    /// files on disk but out of the manifest, so the next open
    /// ignores them; before it, a crash leaves the new file
    /// orphaned and the old generation live. The in-memory live
    /// set switches immediately after the manifest commit, before
    /// the deletes (m3, V0.12 fix), so a failed delete can never
    /// leave memory disagreeing with the manifest.
    fn commit_compacted(
        &mut self,
        new_table: SsTable,
        merged_ids: &[u64],
        new_l1_is_new: bool,
    ) -> std::io::Result<usize> {
        let new_id = new_table.id;
        Self::crash_hook("ZENO_CRASH_AFTER_NEW_TABLE");
        let new_l1 = if new_l1_is_new {
            Some(new_id)
        } else {
            self.level1_id
        };
        let kept_ids: Vec<u64> = self
            .sstables
            .iter()
            .map(|t| t.id)
            .filter(|id| !merged_ids.contains(id))
            .collect();
        let mut live = kept_ids.clone();
        live.push(new_id);
        write_manifest_with_level(&self.dir, &live, new_l1)?;
        // Switch the in-memory live set HERE, before deleting.
        let old_tables = std::mem::take(&mut self.sstables);
        let mut kept_tables: Vec<SsTable> = Vec::new();
        for table in old_tables {
            if !merged_ids.contains(&table.id) {
                kept_tables.push(table);
            }
        }
        kept_tables.push(new_table);
        kept_tables.sort_by_key(|t| std::cmp::Reverse(t.id));
        self.sstables = kept_tables;
        self.level1_id = new_l1;
        // m1: the merged tables' blocks must leave the shared
        // cache with their files — dead blocks must not survive
        // the table they came from.
        if let Ok(mut cache) = self.block_cache.lock() {
            for old_id in merged_ids {
                cache.invalidate_table(*old_id);
            }
        }
        Self::crash_hook("ZENO_CRASH_AFTER_MANIFEST");
        let mut keep = kept_ids.clone();
        keep.push(new_id);
        self.delete_sstables_except(&keep)?;
        sync_dir(&self.dir)?;
        // No transaction is live (checked above), so every id
        // below `next_txn_id` is covered by the watermark now:
        // the committed/aborted sets can be emptied (M5).
        self.committed_watermark = self.meta.next_txn_id;
        self.committed.clear();
        self.aborted.clear();
        self.meta.compactions += 1;
        Ok(self.sstables.len())
    }

    /// Online VACUUM (M5): prune version chains and the
    /// committed set while the server is running, without
    /// disturbing any live snapshot.
    ///
    /// The watermark is the oldest live snapshot's `next_xid`
    /// (or `next_txn_id` when no transaction is live). A version
    /// is kept when it is (a) the newest version of its key
    /// (conflict checks read the newest version), (b) created
    /// at/after the watermark (`xmin >= watermark` — it may
    /// still become visible to a future snapshot), or (c) the
    /// newest version visible to some live snapshot. Everything
    /// else is invisible to every live snapshot and to every
    /// future one, so it can go. The committed set is pruned to
    /// ids `>= watermark` and the watermark itself advances to
    /// cover the pruned ids (see `is_committed` for the
    /// invariant that makes that safe). A key whose newest kept
    /// version is a delete is dropped entirely, but only when
    /// no live snapshot exists — with a live snapshot the delete
    /// version stays, so older versions stay hidden from it.
    ///
    /// Unlike `compact()`, this runs WITH live transactions:
    /// the server exposes it as the `VACUUM` SQL statement and
    /// the `vacuum` CLI command, so a long-running server can
    /// be vacuumed periodically instead of waiting for a
    /// (refused) CLI compaction.
    pub fn vacuum(&mut self) -> std::io::Result<VacuumReport> {
        let snapshots: Vec<Snapshot> = self
            .active_txns
            .values()
            .map(|t| t.snapshot.clone())
            .collect();
        let watermark = snapshots
            .iter()
            .map(|s| s.next_xid)
            .min()
            .unwrap_or(self.meta.next_txn_id);
        let committed_before = self.committed.len();
        self.committed.retain(|id| *id >= watermark);
        self.aborted.retain(|id| *id >= watermark);
        let committed_pruned = committed_before - self.committed.len();
        self.committed_watermark = self.committed_watermark.max(watermark);
        self.flush()?; // move memtable data into an SSTable first
        if self.sstables.is_empty() {
            return Ok(VacuumReport {
                pruned_versions: 0,
                sstables: 0,
                committed_pruned,
            });
        }
        let mut merged: BTreeMap<String, Vec<Version>> = BTreeMap::new();
        for table in self.sstables.iter().rev() {
            for (k, v) in table.iter_entries()? {
                merged
                    .entry(k)
                    .or_default()
                    .extend(self.decode_stored(v.as_deref()));
            }
        }
        let mut pruned = 0usize;
        let mut live: Vec<(String, Option<String>)> = Vec::new();
        for (k, chain) in merged {
            let chain = dedupe_chain(vec![chain]);
            let total = chain.len();
            let keep = self.vacuum_keep_indices(&chain, watermark, &snapshots);
            pruned += total - keep.len();
            if keep.is_empty() {
                continue;
            }
            let kept: Vec<Version> = keep.iter().map(|&i| chain[i].clone()).collect();
            let newest = kept.last().expect("keep is non-empty");
            if newest.value.is_none() && snapshots.is_empty() {
                // Newest kept version is a delete and no live
                // snapshot needs it: drop the key entirely.
                pruned += kept.len();
                continue;
            }
            live.push((k, Some(encode_chain(&kept))));
        }
        if pruned == 0 {
            // M3 (V0.7 review): nothing was pruned, so rewriting
            // every SSTable into a fresh one would be a byte-for-
            // byte copy that only burns a new SSTable id (and a
            // full rewrite on every auto-vacuum tick). Skip the
            // rewrite: the live data is already durable exactly
            // as it is, in the existing SSTables. The vacuum
            // still counts as a run (the committed set above was
            // pruned), and a flush that just moved memtable data
            // into a new SSTable is untouched by this skip.
            self.meta.vacuums += 1;
            return Ok(VacuumReport {
                pruned_versions: 0,
                sstables: self.sstables.len(),
                committed_pruned,
            });
        }
        let id = self.next_sst_id;
        self.next_sst_id += 1;
        let path = sstable_path(&self.dir, id);
        // V0.12: the merged table is V2 and joins the shared cache.
        let new_table = SsTable::write_with_options(
            &path,
            id,
            &live,
            WriteOptions {
                block_size: crate::sstable::DEFAULT_BLOCK_SIZE,
                cache: Some(Arc::clone(&self.block_cache)),
            },
        )?;
        Self::crash_hook("ZENO_CRASH_AFTER_NEW_TABLE");
        // V0.13: a vacuum merges EVERYTHING, so the result is
        // the new bottom level (L1) — same rule as a levelled
        // compact.
        write_manifest_with_level(&self.dir, &[id], Some(id))?;
        // m3 (V0.12 fix — see `compact`): switch the
        // in-memory live set to the new generation
        // immediately after the manifest commit, before the
        // old files are deleted, so a failed delete/sync
        // cannot leave memory disagreeing with the manifest.
        let old_ids: Vec<u64> = self.sstables.iter().map(|t| t.id).collect();
        self.sstables = vec![new_table];
        self.level1_id = Some(id);
        // m1: drop the old tables' blocks from the cache.
        if let Ok(mut cache) = self.block_cache.lock() {
            for old_id in &old_ids {
                cache.invalidate_table(*old_id);
            }
        }
        Self::crash_hook("ZENO_CRASH_AFTER_MANIFEST");
        self.delete_sstables_except(&[id])?;
        sync_dir(&self.dir)?;
        self.meta.vacuums += 1;
        Ok(VacuumReport {
            pruned_versions: pruned,
            sstables: self.sstables.len(),
            committed_pruned,
        })
    }

    /// Indices of the versions of `chain` a VACUUM must keep
    /// (see `vacuum` for the rule).
    fn vacuum_keep_indices(
        &self,
        chain: &[Version],
        watermark: u64,
        snapshots: &[Snapshot],
    ) -> Vec<usize> {
        let mut keep: BTreeSet<usize> = BTreeSet::new();
        // (a) the newest version overall.
        if let Some(last) = chain.len().checked_sub(1) {
            keep.insert(last);
        }
        // (b) versions created at/after the watermark.
        for (i, v) in chain.iter().enumerate() {
            if v.xmin >= watermark {
                keep.insert(i);
            }
        }
        // (c) the newest version visible to each live snapshot.
        for snapshot in snapshots {
            for (i, v) in chain.iter().enumerate().rev() {
                if is_version_visible(v, snapshot, None, &|xid| self.is_committed(xid)) {
                    keep.insert(i);
                    break;
                }
            }
        }
        keep.into_iter().collect()
    }

    /// All live (non-deleted) entries whose key starts with `prefix`,
    /// newest COMMITTED value per key, in sorted key order. A fresh
    /// snapshot: this is the autocommit read path. Snapshot reads
    /// use `txn_scan_prefix` instead.
    ///
    /// V0.12: a corrupt SSTable block is reported loudly and
    /// recorded (see `get`); the scan then returns the rows it
    /// could read. Callers that can return an error should use
    /// `scan_prefix_checked` instead — that is what the table
    /// store (and therefore SQL `SELECT`) uses.
    pub fn scan_prefix(&mut self, prefix: &str) -> Vec<(String, String)> {
        match self.scan_prefix_checked(prefix) {
            Ok(rows) => rows,
            Err(e) => {
                eprintln!("warning: scan_prefix '{prefix}' failed: SSTable read error: {e}");
                self.last_sstable_error = Some(e.to_string());
                Vec::new()
            }
        }
    }

    /// Like `scan_prefix`, but a corrupt SSTable block is an error.
    pub fn scan_prefix_checked(&mut self, prefix: &str) -> std::io::Result<Vec<(String, String)>> {
        self.poll_flushes();
        let snapshot = self.current_snapshot();
        let mut out = Vec::new();
        for key in self.keys_with_prefix_checked(prefix)? {
            let chain = self.chain_for(&key)?;
            if let Some(value) =
                resolve_visible(&chain, &snapshot, None, &|xid| self.is_committed(xid))
            {
                out.push((key, value));
            }
        }
        Ok(out)
    }

    /// Raw scan including deleted keys (used by tests to verify a
    /// deleted key is physically gone after compaction). Returns
    /// each key's NEWEST version — `None` when the newest version
    /// is a delete — regardless of snapshots. Same merge rules as
    /// `scan_prefix`, but keeps `None` values.
    pub fn scan_prefix_raw(&self, prefix: &str) -> Vec<(String, Option<String>)> {
        let mut out = Vec::new();
        for key in self.keys_with_prefix(prefix) {
            let chain = self.chain_for_or_warn(&key);
            if let Some(newest) = newest_version(&chain) {
                out.push((key, newest.value.clone()));
            }
        }
        out
    }

    /// Every key with `prefix` in any layer (memtable + SSTables),
    /// deduplicated, in sorted order. The layers hold version
    /// envelopes, not plain values, so this only collects keys —
    /// callers resolve each key's chain themselves. A corrupt
    /// SSTable block is reported loudly and that table is
    /// skipped (see `scan_prefix`); `keys_with_prefix_checked`
    /// returns the error instead.
    fn keys_with_prefix(&self, prefix: &str) -> Vec<String> {
        match self.keys_with_prefix_checked(prefix) {
            Ok(keys) => keys,
            Err(e) => {
                eprintln!("warning: keys_with_prefix '{prefix}' failed: SSTable read error: {e}");
                Vec::new()
            }
        }
    }

    /// Like `keys_with_prefix`, but a corrupt SSTable block is an error.
    fn keys_with_prefix_checked(&self, prefix: &str) -> std::io::Result<Vec<String>> {
        let mut keys: BTreeSet<String> = BTreeSet::new();
        for (k, _) in self.memtable.scan_prefix(prefix) {
            keys.insert(k);
        }
        // V0.13: immutable memtables hold keys whose flush has
        // not committed yet — scans must see them too.
        for mem in &self.immutable_memtables {
            for (k, _) in mem.memtable.scan_prefix(prefix) {
                keys.insert(k);
            }
        }
        for table in &self.sstables {
            for (k, _) in table.scan_prefix(prefix)? {
                keys.insert(k);
            }
        }
        Ok(keys.into_iter().collect())
    }

    pub fn stats(&self) -> Stats {
        Stats {
            memtable_entries: self.memtable.len(),
            sstable_count: self.sstables.len(),
            sstable_entries: self.sstables.iter().map(SsTable::len).sum(),
            puts: self.meta.puts,
            gets: self.meta.gets,
            flushes: self.meta.flushes,
            compactions: self.meta.compactions,
            deletes: self.meta.deletes,
            next_sst_id: self.next_sst_id,
            wal_corrupt_lines: self.meta.wal_corrupt_lines,
            wal_corrupt_line_numbers: self.wal_corrupt_line_numbers.clone(),
            next_txn_id: self.meta.next_txn_id,
            active_txns: self.active_txns.len(),
            committed_txns: self.committed.len(),
            vacuums: self.meta.vacuums,
            wal_discarded_txns: self.wal_discarded_txns,
            block_cache: self.block_cache_stats(),
            sstable_memory_bytes: self.sstable_memory_bytes(),
            sstable_disk_bytes: self.sstables.iter().map(SsTable::file_len).sum(),
            sstable_read_error: self.last_sstable_error.clone(),
            config: self.config.describe(),
            level1_sstable: self.level1_id,
            memtable_bytes: self.memtable_bytes,
            pending_flushes: self.pending_flushes.len(),
            background_flushes: self.meta.background_flushes,
            group_commit_groups: self.meta.group_commit_groups,
            wal_rotated_corrupt_lines: self.wal_rotated_corrupt_lines,
        }
    }

    /// Cumulative number of corrupt WAL lines skipped across all opens
    /// (persisted in meta.json; a flush does not reset it).
    pub fn wal_corrupt_lines(&self) -> u64 {
        self.meta.wal_corrupt_lines
    }

    /// 1-based line numbers of the corrupt WAL lines skipped during
    /// this open's replay (empty if this WAL file was clean).
    pub fn wal_corrupt_line_numbers(&self) -> &[u64] {
        &self.wal_corrupt_line_numbers
    }

    pub fn memtable_len(&self) -> usize {
        self.memtable.len()
    }

    pub fn sstable_count(&self) -> usize {
        self.sstables.len()
    }

    /// Next transaction id to be allocated (V0.6; also in `stats`).
    pub fn next_txn_id(&self) -> u64 {
        self.meta.next_txn_id
    }
}

// ---------------------------------------------------------------------
// MVCC transactions (V0.6). See txn.rs for the design.
// ---------------------------------------------------------------------

impl Engine {
    /// Allocate a fresh transaction id. Persisted in `meta.json`
    /// on drop, and recovered from the WAL/SSTables on open, so an
    /// id that reached disk is never reused.
    fn alloc_txn_id(&mut self) -> u64 {
        let id = self.meta.next_txn_id;
        self.meta.next_txn_id = self.meta.next_txn_id.saturating_add(1);
        id
    }

    /// Is `xid` committed? Id 0 (pre-MVCC data) always is; ids
    /// below the watermark count as committed (replay only ever
    /// applies committed transactions, and `VACUUM` only advances
    /// the watermark past ids no stored version can reference —
    /// see the `aborted` field docs); otherwise the in-run
    /// committed set decides. Active and aborted ids are NOT
    /// committed — the aborted set is checked BEFORE the
    /// watermark, so an id that aborted in this run never reads
    /// as committed even after the watermark passes it.
    fn is_committed(&self, xid: u64) -> bool {
        if xid == LEGACY_XID {
            return true;
        }
        if self.aborted.contains(&xid) {
            return false;
        }
        xid < self.committed_watermark || self.committed.contains(&xid)
    }

    /// Decode one stored value with this engine's envelope bound
    /// (M1): prefixed envelopes are always trusted, unprefixed
    /// old envelopes only within `old_envelope_limit`, and
    /// anything else is a plain legacy value.
    fn decode_stored(&self, stored: Option<&str>) -> Vec<Version> {
        decode_chain_limited(stored, self.old_envelope_limit)
    }

    /// A snapshot of "right now": the next id to allocate, and
    /// the transactions currently active. Autocommit reads use
    /// this; `begin` builds the same shape for its own snapshot.
    fn current_snapshot(&self) -> Snapshot {
        Snapshot {
            next_xid: self.meta.next_txn_id,
            active: self.active_txns.keys().copied().collect(),
        }
    }

    /// The full version chain for a key, oldest-first: SSTable
    /// envelopes oldest-to-newest, then the memtable envelope.
    /// Layers are deduped by `xmin` (B1): a version stored twice
    /// — by the old flush bug, or by a delta flush re-writing a
    /// version whose `xmax` changed — appears once, with the
    /// newest layer's copy winning.
    /// A corrupt SSTable block is an error (V0.12).
    fn chain_for(&self, key: &str) -> std::io::Result<Vec<Version>> {
        let mut layers = Vec::new();
        for table in self.sstables.iter().rev() {
            if let Some(found) = table.get(key)? {
                layers.push(self.decode_stored(found.as_deref()));
            }
        }
        // V0.13: immutable memtables, oldest first — they hold
        // committed writes whose SSTable has not committed yet.
        for mem in &self.immutable_memtables {
            if let Some(found) = mem.memtable.get(key) {
                layers.push(self.decode_stored(found.as_deref()));
            }
        }
        if let Some(found) = self.memtable.get(key) {
            layers.push(self.decode_stored(found.as_deref()));
        }
        Ok(dedupe_chain(layers))
    }

    /// Like `chain_for`, for callers that cannot return an
    /// error (`get`, `scan_prefix_raw`, `version_chain_len`):
    /// a corrupt block is reported loudly and the chain comes
    /// back empty — never a wrong value.
    fn chain_for_or_warn(&self, key: &str) -> Vec<Version> {
        match self.chain_for(key) {
            Ok(chain) => chain,
            Err(e) => {
                eprintln!("warning: chain_for '{key}' failed: SSTable read error: {e}");
                Vec::new()
            }
        }
    }

    /// Append a committed version to a key's chain in the
    /// memtable: the previous newest version gets `xmax = xmin`,
    /// then the new version is pushed and the whole chain is
    /// re-encoded as the key's envelope value.
    fn apply_committed_write(
        &mut self,
        key: &str,
        xmin: u64,
        value: Option<String>,
    ) -> std::io::Result<()> {
        let mut chain = self.chain_for(key)?;
        if let Some(last) = chain.last_mut() {
            if last.xmax.is_none() {
                last.xmax = Some(xmin);
            }
        }
        chain.push(Version::new(xmin, value));
        let encoded = encode_chain(&chain);
        // V0.13: track the memtable's approximate buffered bytes
        // (the byte half of the flush trigger). The delta is the
        // new chain's size minus the old one — approximated by
        // the new encoded length when the chain grew, which is
        // exact enough for a trigger (it is a limit, not an
        // accounting ledger).
        self.memtable_bytes = self
            .memtable_bytes
            .saturating_add(key.len() + encoded.len());
        self.memtable.put(key, &encoded);
        Ok(())
    }

    /// BEGIN: allocate an id and take its snapshot (the next id to
    /// be allocated, plus the transactions active right now).
    /// The transaction's writes will live only in its buffer
    /// until COMMIT.
    pub fn begin(&mut self) -> u64 {
        self.poll_flushes();
        let id = self.alloc_txn_id();
        let snapshot = self.current_snapshot();
        self.active_txns.insert(id, Txn::new(id, snapshot));
        id
    }

    /// Is `txn` still active?
    pub fn txn_active(&self, txn: u64) -> bool {
        self.active_txns.contains_key(&txn)
    }

    fn no_such_txn(txn: u64) -> String {
        format!(
            "no active transaction {txn} (it may have committed, rolled back, \
             or never begun — run BEGIN first)"
        )
    }

    /// Buffer a write in the transaction. Nothing touches the
    /// WAL or the memtable until COMMIT.
    pub fn txn_put(&mut self, txn: u64, key: &str, value: &str) -> Result<(), String> {
        let t = self
            .active_txns
            .get_mut(&txn)
            .ok_or_else(|| Self::no_such_txn(txn))?;
        t.writes.insert(key.to_string(), Some(value.to_string()));
        Ok(())
    }

    /// Buffer a delete in the transaction.
    pub fn txn_delete(&mut self, txn: u64, key: &str) -> Result<(), String> {
        let t = self
            .active_txns
            .get_mut(&txn)
            .ok_or_else(|| Self::no_such_txn(txn))?;
        t.writes.insert(key.to_string(), None);
        Ok(())
    }

    /// Read a key as this transaction sees it: its own buffered
    /// write first, otherwise its BEGIN snapshot.
    pub fn txn_get(&mut self, txn: u64, key: &str) -> Result<Option<String>, String> {
        let snapshot = {
            let t = self
                .active_txns
                .get(&txn)
                .ok_or_else(|| Self::no_such_txn(txn))?;
            if let Some(value) = t.writes.get(key) {
                return Ok(value.clone());
            }
            t.snapshot.clone()
        };
        let chain = self.chain_for(key).map_err(|e| e.to_string())?;
        Ok(resolve_visible(&chain, &snapshot, Some(txn), &|xid| {
            self.is_committed(xid)
        }))
    }

    /// Scan a prefix as this transaction sees it: its BEGIN
    /// snapshot, overlaid with its own buffered writes (a
    /// buffered delete hides the row; a buffered put shows the
    /// new value even for a key the snapshot never had).
    pub fn txn_scan_prefix(
        &mut self,
        txn: u64,
        prefix: &str,
    ) -> Result<Vec<(String, String)>, String> {
        let (snapshot, buffered) = {
            let t = self
                .active_txns
                .get(&txn)
                .ok_or_else(|| Self::no_such_txn(txn))?;
            (
                t.snapshot.clone(),
                t.writes
                    .range(prefix.to_string()..)
                    .take_while(|(k, _)| k.starts_with(prefix))
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect::<BTreeMap<String, Option<String>>>(),
            )
        };
        let mut out = Vec::new();
        let layer_keys = self
            .keys_with_prefix_checked(prefix)
            .map_err(|e| e.to_string())?;
        for key in &layer_keys {
            if let Some(value) = buffered.get(key) {
                if let Some(value) = value {
                    out.push((key.clone(), value.clone()));
                }
                continue;
            }
            let chain = self.chain_for(key).map_err(|e| e.to_string())?;
            if let Some(value) =
                resolve_visible(&chain, &snapshot, Some(txn), &|xid| self.is_committed(xid))
            {
                out.push((key.clone(), value));
            }
        }
        // Buffered keys the snapshot never had (brand-new rows):
        // they are not in any layer's key set yet.
        for (key, value) in buffered {
            if !layer_keys.contains(&key) {
                if let Some(value) = value {
                    out.push((key, value));
                }
            }
        }
        // The overlay loop above pushed snapshot rows in sorted
        // key order; the buffered-new rows appended here may be
        // out of order — sort so callers always see sorted rows.
        out.sort();
        Ok(out)
    }

    /// COMMIT: first-committer-wins. For each key this
    /// transaction wrote, if the newest committed version was
    /// created by a transaction that committed AFTER this
    /// transaction's snapshot began, the commit fails with a
    /// conflict and the transaction is aborted (its buffer is
    /// dropped — nothing was ever written to disk for it).
    /// Otherwise the writes go to the WAL (one record per write,
    /// each tagged with the txn id, then ONE commit record
    /// carrying the write count (M4) — fsynced in order, so a
    /// crash before the commit record leaves the transaction
    /// uncommitted on replay) and are applied to the memtable
    /// as new versions.
    pub fn commit(&mut self, txn: u64) -> Result<(), CommitError> {
        let txn_data = self
            .active_txns
            .remove(&txn)
            .ok_or_else(|| CommitError::Unknown(Self::no_such_txn(txn)))?;
        for key in txn_data.writes.keys() {
            let chain = self.chain_for(key).map_err(CommitError::Io)?;
            if let Some(newest) = newest_version(&chain) {
                let xmin = newest.xmin;
                if xmin != LEGACY_XID
                    && self.is_committed(xmin)
                    && (xmin >= txn_data.snapshot.next_xid
                        || txn_data.snapshot.active.contains(&xmin))
                {
                    // The transaction is aborted: remember the id
                    // explicitly (m4), so it never reads as
                    // committed via the watermark later.
                    self.aborted.insert(txn);
                    return Err(CommitError::Conflict(TxnConflict { key: key.clone() }));
                }
            }
        }
        let write_count = txn_data.writes.len() as u64;
        // V0.13: the whole commit is one group (or a few groups,
        // when it is bigger than the group cap), commit record
        // last — so a crash mid-commit replays either all of it
        // or none of it, exactly as before, with one fsync per
        // group instead of one per record.
        let mut records: Vec<WalRecord> = Vec::with_capacity(txn_data.writes.len() + 1);
        for (key, value) in &txn_data.writes {
            match value {
                Some(v) => records.push(WalRecord::put_txn(txn, key, v)),
                None => records.push(WalRecord::del_txn(txn, key)),
            }
        }
        records.push(WalRecord::commit_count(txn, write_count));
        if let Err(e) = self.append_grouped(&records) {
            self.aborted.insert(txn);
            return Err(CommitError::Io(e));
        }
        for (key, value) in &txn_data.writes {
            if let Err(e) = self.apply_committed_write(key, txn, value.clone()) {
                self.aborted.insert(txn);
                return Err(CommitError::Io(e));
            }
            match value {
                Some(_) => self.meta.puts += 1,
                None => self.meta.deletes += 1,
            }
        }
        self.committed.insert(txn);
        // M3: the commit is durable in the WAL already; a flush
        // failure here must not report the commit as failed (the
        // old code did exactly that, against its own comment).
        // Log it and return Ok — the retry rule is the one in
        // `swallow_flush_error` (a failed background flush is
        // retried by the next flush()/compact()/vacuum(), a
        // failed trigger by the next write that finds the
        // memtable still full). (In practice the memtable only
        // flushes at 64 entries.)
        self.swallow_flush_error("commit");
        Ok(())
    }

    /// ROLLBACK: drop the write buffer. Nothing was ever written
    /// to the WAL or the memtable for this transaction, so there
    /// is nothing to undo on disk. The id is remembered in the
    /// aborted set (m4).
    pub fn rollback(&mut self, txn: u64) -> Result<(), String> {
        match self.active_txns.remove(&txn) {
            Some(_) => {
                self.aborted.insert(txn);
                Ok(())
            }
            None => Err(Self::no_such_txn(txn)),
        }
    }

    /// SAVEPOINT (V0.7): remember the transaction's write buffer
    /// under `name`, so a later ROLLBACK TO can restore it. A
    /// savepoint with the same name does NOT delete the earlier
    /// one: the new savepoint hides the old one (PostgreSQL
    /// behaviour, M1 of the V0.7 review — the old code dropped
    /// the earlier savepoint, so `RELEASE` of the new one made
    /// `ROLLBACK TO` fail with 3B001 instead of rolling back to
    /// the first savepoint). `RELEASE` removes only the newest
    /// savepoint of that name and reveals the older one again;
    /// `ROLLBACK TO` addresses the newest one.
    pub fn txn_savepoint(&mut self, txn: u64, name: &str, clock: u64) -> Result<(), String> {
        let t = self
            .active_txns
            .get_mut(&txn)
            .ok_or_else(|| Self::no_such_txn(txn))?;
        t.savepoints.push(crate::txn::Savepoint {
            name: name.to_string(),
            writes: t.writes.clone(),
            clock,
        });
        Ok(())
    }

    /// ROLLBACK TO SAVEPOINT (V0.7): restore the write buffer to
    /// the buffer the named savepoint captured, dropping every
    /// write made after it. The named savepoint itself STAYS, so
    /// rolling back to it again still works; savepoints made
    /// after it are gone (they described a buffer state that no
    /// longer exists). Unknown name: 3B001 at the SQL layer.
    /// Returns the named savepoint's clock (V0.8): the caller
    /// closes every portal / prepared statement whose clock is
    /// HIGHER than it — those were created after the savepoint
    /// (PostgreSQL behaviour).
    pub fn txn_rollback_to_savepoint(&mut self, txn: u64, name: &str) -> Result<u64, String> {
        let t = self
            .active_txns
            .get_mut(&txn)
            .ok_or_else(|| Self::no_such_txn(txn))?;
        let pos = t
            .savepoints
            .iter()
            .rposition(|s| s.name == name)
            .ok_or_else(|| format!("no such savepoint '{name}'"))?;
        let saved = t.savepoints[pos].writes.clone();
        let clock = t.savepoints[pos].clock;
        t.writes = saved;
        t.savepoints.truncate(pos + 1);
        Ok(clock)
    }

    /// RELEASE SAVEPOINT (V0.7): forget the NEWEST savepoint of
    /// the name — and every savepoint made after it, which only
    /// made sense on top of it. When the same name was used
    /// twice, releasing the newest reveals the older one again,
    /// so a later ROLLBACK TO that name rolls back to the older
    /// savepoint (PostgreSQL behaviour). Only when no savepoint
    /// of that name is left does a later ROLLBACK TO fail with
    /// 3B001 (at the SQL layer).
    pub fn txn_release_savepoint(&mut self, txn: u64, name: &str) -> Result<(), String> {
        let t = self
            .active_txns
            .get_mut(&txn)
            .ok_or_else(|| Self::no_such_txn(txn))?;
        let pos = t
            .savepoints
            .iter()
            .rposition(|s| s.name == name)
            .ok_or_else(|| format!("no such savepoint '{name}'"))?;
        t.savepoints.truncate(pos);
        Ok(())
    }
}

/// K-way merge iterator for streaming compaction (V0.13).
/// Holds one `EntryStream` per input table (oldest first) and
/// yields one merged `StreamEntry` per distinct key, in sorted
/// order. Per key: the tables' stored values are decoded and
/// concatenated oldest-first, deduped by `xmin`, pruned to the
/// newest version; a newest-delete is dropped when
/// `drop_tombstones` (this merge is the bottom level) and kept
/// as a single delete version otherwise. Raw carry-over: when a
/// key comes from exactly one table and its stored value decodes
/// to exactly one version — i.e. the stored bytes ARE the merged
/// result — the stored payload bytes + CRC are carried over
/// verbatim instead of re-encoding the value. The highest
/// transaction id seen in any decoded chain is recorded in
/// `max_txn_seen` (shared with the writer, which reads it after
/// the iterator is exhausted — see `write_streaming`).
struct MergeIter<'a> {
    streams: Vec<crate::sstable::EntryStream<'a>>,
    heads: Vec<Option<crate::sstable::RawEntry>>,
    drop_tombstones: bool,
    old_envelope_limit: Option<u64>,
    max_txn_seen: std::rc::Rc<std::cell::Cell<u64>>,
    /// A stream read error that arrived while advancing a head:
    /// it is reported on the next `next()` call, in order.
    error: Option<std::io::Error>,
}

impl<'a> MergeIter<'a> {
    fn new(
        tables: Vec<&'a SsTable>,
        drop_tombstones: bool,
        old_envelope_limit: Option<u64>,
        max_txn_seen: std::rc::Rc<std::cell::Cell<u64>>,
    ) -> Self {
        let mut streams = Vec::with_capacity(tables.len());
        let mut heads = Vec::with_capacity(tables.len());
        let mut error = None;
        for table in tables {
            let mut stream = table.stream_entries();
            match stream.next() {
                Some(Ok(entry)) => heads.push(Some(entry)),
                Some(Err(e)) => {
                    if error.is_none() {
                        error = Some(e);
                    }
                    heads.push(None);
                }
                None => heads.push(None),
            }
            streams.push(stream);
        }
        Self {
            streams,
            heads,
            drop_tombstones,
            old_envelope_limit,
            max_txn_seen,
            error,
        }
    }
}

impl<'a> Iterator for MergeIter<'a> {
    type Item = std::io::Result<StreamEntry>;

    fn next(&mut self) -> Option<Self::Item> {
        if let Some(e) = self.error.take() {
            return Some(Err(e));
        }
        loop {
            let min_key = self
                .heads
                .iter()
                .flatten()
                .map(|h| h.key.as_str())
                .min()?
                .to_string();
            // Collect every table's copy of this key, advancing
            // each stream that contributed one.
            let mut candidates: Vec<crate::sstable::RawEntry> = Vec::new();
            for i in 0..self.heads.len() {
                let Some(head) = self.heads[i].take() else {
                    continue;
                };
                if head.key == min_key {
                    candidates.push(head);
                    match self.streams[i].next() {
                        Some(Ok(entry)) => self.heads[i] = Some(entry),
                        // First stream error wins; later ones are
                        // swallowed (the merge stops at the first
                        // error anyway).
                        Some(Err(e)) => {
                            self.error.get_or_insert(e);
                        }
                        None => {}
                    }
                } else {
                    self.heads[i] = Some(head);
                }
            }
            let mut chains: Vec<Vec<Version>> = Vec::with_capacity(candidates.len());
            for raw in &candidates {
                let chain = decode_chain_limited(raw.value.as_deref(), self.old_envelope_limit);
                for version in &chain {
                    let mut m = self.max_txn_seen.get().max(version.xmin);
                    if let Some(xmax) = version.xmax {
                        m = m.max(xmax);
                    }
                    self.max_txn_seen.set(m);
                }
                chains.push(chain);
            }
            let chain = dedupe_chain(chains);
            let Some(newest) = newest_version(&chain) else {
                continue;
            };
            if newest.value.is_none() {
                if self.drop_tombstones {
                    // Bottom level: the delete and everything
                    // below it are physically gone.
                    continue;
                }
                // Not the bottom level: keep one delete version
                // so older versions in the tables below stay
                // hidden behind it.
                return Some(Ok(StreamEntry {
                    key: min_key,
                    raw: None,
                    value: Some(encode_chain(std::slice::from_ref(newest))),
                }));
            }
            if candidates.len() == 1 && chain.len() == 1 {
                // Raw carry-over: this key's stored bytes decode
                // to exactly the merged result — copy them
                // verbatim, no re-encode.
                let raw = candidates.into_iter().next().expect("one candidate");
                return Some(Ok(StreamEntry {
                    key: min_key,
                    raw: Some((raw.payload, raw.crc)),
                    value: None,
                }));
            }
            return Some(Ok(StreamEntry {
                key: min_key,
                raw: None,
                value: Some(encode_chain(std::slice::from_ref(newest))),
            }));
        }
    }
}

/// Reject a raw KV key whose prefix belongs to the table or
/// document stores (m2). Those stores write `table:` / `doc:`
/// keys through `put_internal` / `delete_internal` /
/// `autocommit_writes`; the public `put` / `delete` (and the
/// CLI) must not be able to forge rows or documents past the
/// registry.
fn check_key_not_reserved(key: &str) -> std::io::Result<()> {
    for prefix in ["table:", "doc:"] {
        if key.starts_with(prefix) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!(
                    "key prefix '{prefix}' is reserved for internal table/document storage — \
                     use the table or doc commands instead of a raw put"
                ),
            ));
        }
    }
    Ok(())
}

/// Append one committed version to a key's chain during WAL
/// replay (a free function so `Engine::open` can use it while
/// building its first memtable). The chain is seeded from the
/// SSTables when the key is first touched; the previous newest
/// version gets `xmax = xmin`, then the new version is pushed.
/// The seeded chain is deduped by `xmin` (B1), so SSTables
/// written by the old flush bug do not duplicate versions on
/// replay either.
fn apply_write(
    chains: &mut BTreeMap<String, Vec<Version>>,
    sstables: &[SsTable],
    key: &str,
    xmin: u64,
    value: Option<String>,
    old_envelope_limit: Option<u64>,
) -> std::io::Result<()> {
    if !chains.contains_key(key) {
        let mut chain = Vec::new();
        for table in sstables.iter().rev() {
            // V0.12: a corrupt block while seeding a chain
            // must not wedge the whole open (the V0.11
            // quarantine policy: a bad SSTable never blocks
            // the database). Warn loudly, seed nothing from
            // that table for this key — the WAL's own versions
            // still apply below — and let later reads of the
            // key fail with the checksum error, so the
            // corruption is never silent.
            match table.get(key) {
                Ok(Some(found)) => {
                    chain.extend(decode_chain_limited(found.as_deref(), old_envelope_limit));
                }
                Ok(None) => {}
                Err(e) => {
                    eprintln!(
                        "warning: WAL replay: cannot seed key '{key}' from SSTable {} ({e}); \
                         the SSTable's versions of this key are unavailable, WAL versions still apply",
                        table.path.display()
                    );
                }
            }
        }
        chains.insert(key.to_string(), dedupe_chain(vec![chain]));
    }
    let chain = chains.get_mut(key).expect("key was just inserted");
    // Idempotent replay: a crash between the SSTable write of a
    // flush and the WAL clear leaves the same version in both
    // places. If this (non-legacy) `xmin` is already in the
    // chain, the write is already durable — pushing it again
    // would duplicate the `xmin` (and the re-encoded chain would
    // fail the well-formedness check), so skip it. Legacy
    // (`xmin = 0`) records are exempt: several V0.5 records for
    // one key legitimately share `xmin 0`, each superseding the
    // previous — `dedupe_chain` keeps the last of them.
    if xmin != LEGACY_XID && chain.iter().any(|v| v.xmin == xmin) {
        return Ok(());
    }
    if let Some(last) = chain.last_mut() {
        if last.xmax.is_none() {
            last.xmax = Some(xmin);
        }
    }
    chain.push(Version::new(xmin, value));
    Ok(())
}

/// Block-cache limit in MiB from `ZENO_BLOCK_CACHE_MB` (V0.12):
/// missing, unparsable or zero means the default; clamped to
/// 1..=1024 MiB. The `serve`/`bench` CLIs set the same value
/// with `--block-cache-mb`, which takes precedence over the
/// environment (see `main.rs` / `pgwire.rs`).
fn block_cache_mb_from_env() -> usize {
    std::env::var("ZENO_BLOCK_CACHE_MB")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .filter(|v| *v > 0)
        .unwrap_or(DEFAULT_BLOCK_CACHE_MB)
        .clamp(1, 1024)
}

impl Engine {
    /// Persist the cumulative counters atomically: write to
    /// `meta.json.tmp`, fsync the file, rename onto `meta.json`, fsync
    /// the directory — the same pattern as SSTable writes and
    /// `TableStore::save`. A crash mid-save therefore leaves either
    /// the old complete meta.json or the new complete one, never a
    /// half-written file at the final name.
    fn save_meta(&self) -> std::io::Result<()> {
        let text = serde_json::to_string_pretty(&self.meta)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
        let tmp_path = self.meta_path.with_extension("json.tmp");
        fs::write(&tmp_path, &text)?;
        {
            let f = fs::OpenOptions::new().write(true).open(&tmp_path)?;
            f.sync_all()?;
        }
        fs::rename(&tmp_path, &self.meta_path)?;
        if let Some(parent) = self.meta_path.parent() {
            sync_dir(parent)?;
        }
        Ok(())
    }
}

impl Drop for Engine {
    fn drop(&mut self) {
        // V0.13: settle background work before the process goes
        // away — stop the async WAL syncer (final fsync), wait
        // for in-flight background flushes to commit (their
        // SSTables join the manifest; their WAL generations are
        // deleted), then persist the counters. Best effort
        // throughout: a failure here must not lose data, it only
        // makes `stats` less complete — uncommitted flush data
        // is still in its WAL generation and replays on the next
        // open. The WAL itself is deliberately NOT touched here:
        // it must survive process exit and be replayed on the
        // next open. It is only cleared inside `flush()`, once
        // its records are safely inside an SSTable.
        self.stop_async_syncer();
        self.wait_for_flushes();
        let _ = self.save_meta();
    }
}
