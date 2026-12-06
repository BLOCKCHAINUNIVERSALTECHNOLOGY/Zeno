// sstable.rs — Sorted String Table: an immutable, sorted file on disk.
//
// Two formats exist:
//
// * V1 (V0.1–V0.11, plain text, one line per record):
//     line 1:  ZENO-SSTABLE-1
//     line 2:  hex-encoded Bloom filter bits (see bloom.rs)
//     line 3+: {"k":"<key>","v":"<value>"}   or {"k":"<key>","v":null} for a tombstone
//   V1 files are still READ (see `open_legacy`); they are never
//   written any more. A V1 file is loaded whole into memory on
//   open, exactly as before — that is the documented V0.11 limit
//   the V2 format removes.
//
// * V2 (V0.12, blocked — the format `write` produced until the
//   V0.12 review fix): same layout as V3 below, but the header
//   and the sparse index carry NO checksum of their own, and
//   `open` did not validate the index. A flipped Bloom bit, a
//   flipped index `first` key or a flipped `max_txn` therefore
//   read back as a silent "not found" / wrong `next_txn_id`
//   instead of an error (V0.12 review, BLOCKER B1). V2 files
//   are still READ (`open_v2`, legacy path) — the V0.12
//   builder, `bench-data/big-200k` and `demo-data` all wrote
//   them — but with only structural validation (sorted index,
//   contiguous blocks); a tampered V2 routing field can still
//   slip through, which is why V2 is legacy: the next
//   flush/compaction rewrites the table as V3.
//
// * V3 (V0.12 fix, blocked — the format `write` produces now):
//     line 1:  ZENO-SSTABLE-3
//     line 2:  JSON header {"version":3,"block_size":4096,
//              "blocks":N,"entries":M,"bloom":"<hex>",
//              "index_offset":O,"index_len":L,
//              "max_txn":T,
//              "header_crc":"<8 hex>","index_crc":"<8 hex>"}
//     bytes:   N blocks back to back, then the sparse index
//              (one JSON line, L bytes at offset O).
//   `header_crc` is CRC32 of the header serialised with
//   `header_crc` set to `"00000000"` (fixed 8 hex chars, so
//   the checksum value itself never changes the header's
//   length — the fixed-point layout loop still converges),
//   and `index_crc` is CRC32 of the sparse-index bytes.
//   Together they cover the Bloom filter, `max_txn` and every
//   index entry (first key, offset, length, block CRC), so a
//   flipped routing field fails `open` loudly instead of
//   returning "not found". `open_v2` additionally validates
//   the index structurally for both V2 and V3: `first` keys
//   strictly sorted, block offsets contiguous starting right
//   after the header, the last block ending exactly at
//   `index_offset`, and `index_offset + index_len + 1` (the
//   trailing newline) equal to the file length.
//   A block is a run of records, each
//     [u32 LE payload_len][u32 LE crc32(payload)][payload bytes]
//   where the payload is the same JSON `{"k":...,"v":...}` as V1.
//   The sparse index is one entry per block:
//     {"first":"<first key in block>","offset":O,"len":L,"crc":C}
//   with C = crc32 of the whole block's bytes. So a block has TWO
//   checksums (whole-block in the index, per-record inside it):
//   a corrupt byte is caught on read and reported as an I/O
//   error — never silently returned as wrong data.
//
//   Open loads ONLY the header, the Bloom filter and the sparse
//   index into memory. A point read binary-searches the index,
//   loads exactly one block (through the block cache, below),
//   and binary-searches inside it. A scan loads blocks one at a
//   time, in order. `memory_bytes()` reports what open actually
//   holds (index + Bloom + cached blocks) so the saving over V1
//   is measurable, not claimed.
//
// Block cache: blocks that were read recently stay in a shared,
// bounded LRU cache (`BlockCache`, one per engine, default 32 MiB
// — see `DEFAULT_BLOCK_CACHE_MB`; `--block-cache-mb` /
// `ZENO_BLOCK_CACHE_MB` override it). A block bigger than the
// whole cache is never stored (it would evict everything for one
// read). Cache statistics (hits / misses / evictions / bytes)
// are in `Engine::stats`.
//
// Block size: the default (4 KiB) was CHOSEN by measurement, not
// guessed — `zeno bench` builds the same table at 4 KiB and
// 64 KiB and times cold-cache random reads and full scans; see
// `docs/BENCHMARKS.md` for the numbers. `write_with_options`
// takes any size (1 byte..=1 MiB); a single record bigger than
// the target still gets its own block, so no record is ever split.
//
// Durability (unchanged from V0.11): `write` is atomic — the
// file is written to `<path>.tmp`, fsynced, renamed onto the
// final name, and the directory is fsynced. The manifest
// protocol in `engine.rs` (commit the manifest naming the new
// table BEFORE deleting the old ones) is untouched: V2 changes
// only what is inside an SSTable file, never the commit order
// around it.

use crate::bloom::BloomFilter;
use crate::txn::decode_chain_limited;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::fs::{self, File};
use std::io::{BufRead, BufReader, BufWriter, Write};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

/// Magic line of the V3 blocked format (written since the V0.12 fix).
pub const MAGIC: &str = "ZENO-SSTABLE-3";
/// Magic line of the V2 blocked format (written by the first V0.12
/// build; read-only since the V0.12 fix — see `open_v2`).
const V2_MAGIC: &str = "ZENO-SSTABLE-2";
/// Magic line of the V1 text format (read-only since V0.12).
const LEGACY_MAGIC: &str = "ZENO-SSTABLE-1";
/// Format version written into every V3 header.
pub const FORMAT_VERSION: u32 = 3;
/// Format version of legacy V2 files (read, never written).
pub const LEGACY_V2_VERSION: u32 = 2;
/// Default block size in bytes — chosen by `zeno bench`
/// (4 KiB vs 64 KiB cold-cache random reads; see
/// `docs/BENCHMARKS.md`).
pub const DEFAULT_BLOCK_SIZE: usize = 4096;
/// Largest block size `write_with_options` accepts.
pub const MAX_BLOCK_SIZE: usize = 1024 * 1024;
/// Default block-cache limit in MiB (see `BlockCache`).
pub const DEFAULT_BLOCK_CACHE_MB: usize = 32;

#[derive(Debug, Serialize, Deserialize)]
struct SstEntry {
    k: String,
    v: Option<String>,
}

/// One entry of the V2 sparse index: the first key of a block,
/// where the block lives in the file, and its whole-block CRC.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct BlockIndexEntry {
    first: String,
    offset: u64,
    len: u64,
    crc: u32,
}

/// The V2/V3 header (line 2 of the file, JSON).
#[derive(Debug, Clone, Serialize, Deserialize)]
struct HeaderV2 {
    version: u32,
    block_size: usize,
    blocks: usize,
    entries: usize,
    bloom: String,
    index_offset: u64,
    index_len: u64,
    /// Highest transaction id (`xmin`/`xmax`) in any version
    /// stored in this table, so `Engine::open` can recover
    /// `next_txn_id` from the header alone — without reading
    /// every block. `None` (old V2 files, or a table with no
    /// versions) means the open falls back to a streaming scan.
    #[serde(default)]
    max_txn: Option<u64>,
    /// V3 only (B1): CRC32 of the header serialised with this
    /// field set to `"00000000"`, as 8 lowercase hex chars.
    /// Covers the Bloom filter, `max_txn`, `index_offset` /
    /// `index_len` and `index_crc` — i.e. every routing field
    /// a read trusts without touching a block. `None` on V2
    /// files, which were written without it.
    #[serde(default)]
    header_crc: Option<String>,
    /// V3 only (B1): CRC32 of the sparse-index bytes, as 8
    /// lowercase hex chars. Covers every index entry's `first`
    /// key, offset, length and block CRC. `None` on V2 files.
    #[serde(default)]
    index_crc: Option<String>,
}

/// CRC-32 (IEEE 802.3, polynomial 0xEDB88320), table-driven —
/// no new dependency for one checksum. The table is built once
/// (the bitwise version this replaced made compaction of a
/// 55 MB SSTable take 2.7 s instead of 0.5 s — CRC was the
/// whole difference). Used per record and per block.
pub(crate) fn crc32(data: &[u8]) -> u32 {
    use std::sync::OnceLock;
    static TABLE: OnceLock<[u32; 256]> = OnceLock::new();
    let table = TABLE.get_or_init(|| {
        let mut table = [0u32; 256];
        for (i, entry) in table.iter_mut().enumerate() {
            let mut crc = i as u32;
            for _ in 0..8 {
                crc = if crc & 1 != 0 {
                    (crc >> 1) ^ 0xEDB8_8320
                } else {
                    crc >> 1
                };
            }
            *entry = crc;
        }
        table
    });
    let mut crc: u32 = 0xFFFF_FFFF;
    for &b in data {
        crc = table[((crc ^ u32::from(b)) & 0xFF) as usize] ^ (crc >> 8);
    }
    !crc
}

fn invalid_data(msg: String) -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::InvalidData, msg)
}

/// Statistics of one block cache (see `BlockCache`).
#[derive(Debug, Clone, Copy, Default)]
pub struct BlockCacheStats {
    pub hits: u64,
    pub misses: u64,
    pub evictions: u64,
    /// Bytes currently held in cached blocks.
    pub bytes: usize,
    /// Blocks currently held.
    pub blocks: usize,
    pub limit_bytes: usize,
}

/// One decoded block: its entries in sorted key order.
type BlockEntries = Vec<(String, Option<String>)>;
/// A block's identity in the cache: (SSTable id, block index).
type BlockKey = (u64, u32);

/// A bounded LRU cache of decoded SSTable blocks, shared by all
/// of one engine's SSTables. The key is (SSTable id, block
/// index); the value is the block's decoded entries. `bytes`
/// counts key + value bytes plus a small per-entry overhead, so
/// the limit is honest about what a block costs in RAM. When a
/// new block would push the cache over its limit, the
/// least-recently-used blocks are evicted first; a single block
/// bigger than the whole limit is never cached at all (caching
/// it would evict everything else for one read).
#[derive(Debug)]
pub struct BlockCache {
    limit_bytes: usize,
    bytes: usize,
    map: HashMap<BlockKey, Arc<BlockEntries>>,
    /// LRU order: front = least recently used.
    order: VecDeque<(u64, u32)>,
    hits: u64,
    misses: u64,
    evictions: u64,
}

impl BlockCache {
    pub fn new(limit_bytes: usize) -> Self {
        Self {
            limit_bytes,
            bytes: 0,
            map: HashMap::new(),
            order: VecDeque::new(),
            hits: 0,
            misses: 0,
            evictions: 0,
        }
    }

    /// Cache limit in bytes.
    pub fn limit_bytes(&self) -> usize {
        self.limit_bytes
    }

    fn block_bytes(entries: &[(String, Option<String>)]) -> usize {
        entries
            .iter()
            .map(|(k, v)| k.len() + v.as_ref().map_or(0, String::len) + 32)
            .sum()
    }

    /// Look a block up. A hit moves it to the most-recent end.
    pub fn get(&mut self, key: BlockKey) -> Option<Arc<BlockEntries>> {
        match self.map.get(&key) {
            Some(entries) => {
                self.hits += 1;
                if let Some(pos) = self.order.iter().position(|k| *k == key) {
                    self.order.remove(pos);
                }
                self.order.push_back(key);
                Some(Arc::clone(entries))
            }
            None => {
                self.misses += 1;
                None
            }
        }
    }

    /// Store a block, evicting least-recently-used blocks while
    /// over the limit. A block bigger than the limit is not
    /// stored (and does not count as an eviction). Returns the
    /// stored block (or a fresh `Arc` when it was too big to
    /// store), so the caller never clones the entries twice.
    pub fn put(&mut self, key: BlockKey, entries: BlockEntries) -> Arc<BlockEntries> {
        let size = Self::block_bytes(&entries);
        if size > self.limit_bytes {
            return Arc::new(entries);
        }
        if let Some(old) = self.map.remove(&key) {
            self.bytes -= Self::block_bytes(&old);
            if let Some(pos) = self.order.iter().position(|k| *k == key) {
                self.order.remove(pos);
            }
        }
        while self.bytes + size > self.limit_bytes {
            let Some(oldest) = self.order.pop_front() else {
                break;
            };
            if let Some(evicted) = self.map.remove(&oldest) {
                self.bytes -= Self::block_bytes(&evicted);
                self.evictions += 1;
            }
        }
        self.bytes += size;
        let stored = Arc::new(entries);
        self.map.insert(key, Arc::clone(&stored));
        self.order.push_back(key);
        stored
    }

    /// Drop every cached block of one SSTable (V0.12 fix, m1):
    /// compaction / vacuum delete that table's file, so its
    /// blocks must not stay in the cache afterwards — a later
    /// table reusing the same id would otherwise read stale
    /// blocks, and dead blocks would hold memory for a file
    /// that no longer exists. Returns how many blocks were
    /// dropped. Not counted as evictions (nothing was evicted
    /// for space — the table is gone).
    pub fn invalidate_table(&mut self, table_id: u64) -> usize {
        let mut dropped = 0usize;
        self.order.retain(|(id, _)| *id != table_id);
        let stale: Vec<BlockKey> = self
            .map
            .keys()
            .copied()
            .filter(|(id, _)| *id == table_id)
            .collect();
        for key in stale {
            if let Some(entries) = self.map.remove(&key) {
                self.bytes -= Self::block_bytes(&entries);
                dropped += 1;
            }
        }
        dropped
    }

    pub fn stats(&self) -> BlockCacheStats {
        BlockCacheStats {
            hits: self.hits,
            misses: self.misses,
            evictions: self.evictions,
            bytes: self.bytes,
            blocks: self.map.len(),
            limit_bytes: self.limit_bytes,
        }
    }
}

/// Options for `SsTable::write_with_options`.
#[derive(Debug, Clone)]
pub struct WriteOptions {
    /// Target block size in bytes (1..=`MAX_BLOCK_SIZE`).
    pub block_size: usize,
    /// Block cache the new table shares (`None` = a fresh
    /// default-size cache, only for this table).
    pub cache: Option<Arc<Mutex<BlockCache>>>,
}

impl Default for WriteOptions {
    fn default() -> Self {
        Self {
            block_size: DEFAULT_BLOCK_SIZE,
            cache: None,
        }
    }
}

/// One SSTable file on disk.
///
/// V2 tables hold only their header, Bloom filter, sparse index
/// and block cache in memory — entries are read from disk one
/// block at a time. V1 tables (read-only legacy) hold all their
/// entries in memory, as they always did.
pub struct SsTable {
    pub path: PathBuf,
    pub id: u64,
    pub filter: BloomFilter,
    format_version: u32,
    block_size: usize,
    entry_count: usize,
    /// Highest transaction id in this table (V2 header;
    /// `None` for V1, which has no header for it).
    max_txn: Option<u64>,
    /// Sparse index (V2 only; empty for V1).
    index: Vec<BlockIndexEntry>,
    /// All entries, V1 only (`None` for V2).
    legacy_entries: Option<BTreeMap<String, Option<String>>>,
    /// Open file handle (V2 reads blocks with `read_at`).
    file: Option<File>,
    file_len: u64,
    cache: Arc<Mutex<BlockCache>>,
}

impl std::fmt::Debug for SsTable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SsTable")
            .field("path", &self.path)
            .field("id", &self.id)
            .field("format_version", &self.format_version)
            .field("entries", &self.entry_count)
            .field("blocks", &self.index.len())
            .finish()
    }
}

/// fsync a directory so a rename inside it survives a crash.
/// Best effort on platforms where opening a directory fails; callers
/// that need the guarantee propagate the error, others ignore it.
pub(crate) fn sync_dir(dir: &Path) -> std::io::Result<()> {
    File::open(dir)?.sync_all()
}

/// The SSTable manifest (V0.11, review finding 1): the single
/// commit point for which SSTable files are LIVE.
///
/// File `sst-manifest.json` in the data directory, JSON:
///   {"live":[3,4]}
/// meaning only `sst-000003.sst` and `sst-000004.sst` are part of
/// the database. Written atomically — tmp file + fsync + rename +
/// directory fsync, exactly like `save_meta` — so a crash leaves
/// either the old complete manifest or the new complete one, never
/// a half-written file.
///
/// Why this exists: before V0.11, `compact`/`vacuum` wrote the
/// merged SSTable and then deleted the old files with their errors
/// discarded (`let _ =`). A crash (or a failed unlink) between the
/// new file and the deletions left BOTH generations on disk, and
/// the next open loaded both — a deleted key's old value came back
/// to life, or an old version shadowed the new one. Now the order
/// is: (1) write + sync the new SSTable, (2) atomically commit the
/// manifest naming ONLY the new table, (3) delete the old files,
/// propagating every error, (4) sync the directory, propagating
/// the error. A crash before step 2 reopens the OLD generation
/// (the new file is an orphan, ignored); a crash after step 2
/// reopens the NEW generation (old files still on disk are
/// ignored, because they are not in the manifest). Either way the
/// reopened state is exactly one generation — never a mixture.
///
/// A directory with NO manifest is a pre-V0.11 (legacy) database:
/// every `sst-*.sst` file is live, as before. The first flush /
/// compaction / vacuum after the upgrade writes a manifest, and
/// from then on the manifest rules. Orphan SSTable files (not in
/// the manifest) are ignored on open, never loaded; they waste
/// disk until a later compaction's delete pass, which is safe
/// because nothing references them.
///
/// V0.12 note: the manifest protocol is UNCHANGED — only the
/// bytes inside an SSTable file changed (V1 text → V2/V3 blocks).
/// The crash-order tests
/// (`v11_compact_crash_after_new_table_reopens_old_generation`
/// etc.) still pass against V2 files.
const MANIFEST_FILE: &str = "sst-manifest.json";

#[derive(Debug, Serialize, Deserialize)]
struct SstManifest {
    live: Vec<u64>,
    /// V0.13: the id of the levelled-compaction (L1) table, if
    /// one exists. `None` = no L1 yet (every live table is L0,
    /// as in all pre-V0.13 manifests). `#[serde(default)]` keeps
    /// old manifests readable. The L1 table is the bottom
    /// level: it is the only table a levelled compact merges
    /// into, and the only place tombstones may be dropped.
    /// Tiered compaction never touches it.
    #[serde(default)]
    l1: Option<u64>,
}

/// Path of the manifest file inside `dir`.
pub fn manifest_path(dir: &Path) -> PathBuf {
    dir.join(MANIFEST_FILE)
}

/// Read the manifest, if one exists. `Ok(None)` = no manifest
/// (legacy directory — every SSTable is live). A manifest that
/// exists but does not parse is an ERROR, not a silent fallback
/// to "load everything": falling back would resurrect exactly the
/// deleted data the manifest exists to keep dead.
pub fn read_manifest(dir: &Path) -> std::io::Result<Option<Vec<u64>>> {
    Ok(read_manifest_full(dir)?.map(|(live, _l1)| live))
}

/// Like `read_manifest`, but also returns the L1 table id
/// (V0.13 compaction levels). `Ok(None)` = no manifest at all;
/// the second element is `None` when no L1 table exists.
pub fn read_manifest_full(dir: &Path) -> std::io::Result<Option<(Vec<u64>, Option<u64>)>> {
    let path = manifest_path(dir);
    let text = match fs::read_to_string(&path) {
        Ok(text) => text,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e),
    };
    let manifest: SstManifest = serde_json::from_str(&text).map_err(|e| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("corrupt SSTable manifest {}: {e}", path.display()),
        )
    })?;
    Ok(Some((manifest.live, manifest.l1)))
}

/// Atomically commit a new live set. Errors propagate: the caller
/// must NOT delete old files (or clear the WAL) until this has
/// succeeded — this write IS the commit point.
pub fn write_manifest(dir: &Path, live: &[u64]) -> std::io::Result<()> {
    write_manifest_with_level(dir, live, None)
}

/// Like `write_manifest`, but also records which live table (if
/// any) is the L1 (bottom-level) table (V0.13). A flush passes
/// the engine's current L1 through unchanged; a levelled
/// compact / vacuum passes the new L1 id; a tiered compact
/// passes the old one.
pub fn write_manifest_with_level(dir: &Path, live: &[u64], l1: Option<u64>) -> std::io::Result<()> {
    let path = manifest_path(dir);
    let tmp_path = PathBuf::from(format!("{}.tmp", path.display()));
    let text = serde_json::to_string(&SstManifest {
        live: live.to_vec(),
        l1,
    })
    .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
    fs::write(&tmp_path, &text)?;
    {
        let f = fs::OpenOptions::new().write(true).open(&tmp_path)?;
        f.sync_all()?;
    }
    fs::rename(&tmp_path, &path)?;
    sync_dir(dir)?;
    Ok(())
}

/// Split sorted `entries` into blocks of at most `block_size`
/// bytes. Returns the blocks plus each block's first key (the
/// sparse index). A single record bigger than the target still
/// gets a block of its own — records are never split.
fn build_blocks(
    entries: &[(String, Option<String>)],
    block_size: usize,
) -> std::io::Result<(Vec<Vec<u8>>, Vec<String>)> {
    let mut blocks: Vec<Vec<u8>> = Vec::new();
    let mut firsts: Vec<String> = Vec::new();
    let mut current: Vec<u8> = Vec::new();
    let mut current_first: Option<String> = None;
    for (k, v) in entries {
        let payload = serde_json::to_vec(&SstEntry {
            k: k.clone(),
            v: v.clone(),
        })
        .map_err(|e| invalid_data(format!("cannot serialise SSTable entry '{k}': {e}")))?;
        let mut record = Vec::with_capacity(payload.len() + 8);
        record.extend_from_slice(&(payload.len() as u32).to_le_bytes());
        record.extend_from_slice(&crc32(&payload).to_le_bytes());
        record.extend_from_slice(&payload);
        if !current.is_empty() && current.len() + record.len() > block_size {
            blocks.push(std::mem::take(&mut current));
            firsts.push(
                current_first
                    .take()
                    .expect("non-empty block has a first key"),
            );
        }
        if current_first.is_none() {
            current_first = Some(k.clone());
        }
        current.extend_from_slice(&record);
    }
    if !current.is_empty() || blocks.is_empty() {
        // An empty table still gets one (empty) block, so the
        // index is never empty and `get` needs no special case.
        blocks.push(current);
        firsts.push(current_first.unwrap_or_default());
    }
    Ok((blocks, firsts))
}

/// Decode one block's bytes into its entries, verifying the
/// per-record checksums. Any bad length, bad checksum or bad
/// JSON is an error — a corrupt block never yields wrong data.
fn parse_block(bytes: &[u8], path: &Path) -> std::io::Result<Vec<(String, Option<String>)>> {
    let mut entries = Vec::new();
    let mut pos = 0usize;
    while pos < bytes.len() {
        if bytes.len() - pos < 8 {
            return Err(invalid_data(format!(
                "truncated record header in SSTable block of {}",
                path.display()
            )));
        }
        let len = u32::from_le_bytes(bytes[pos..pos + 4].try_into().unwrap()) as usize;
        let want_crc = u32::from_le_bytes(bytes[pos + 4..pos + 8].try_into().unwrap());
        let start = pos + 8;
        let end = start.checked_add(len).ok_or_else(|| {
            invalid_data(format!(
                "record length overflow in SSTable block of {}",
                path.display()
            ))
        })?;
        if end > bytes.len() {
            return Err(invalid_data(format!(
                "truncated record payload in SSTable block of {}",
                path.display()
            )));
        }
        let payload = &bytes[start..end];
        if crc32(payload) != want_crc {
            return Err(invalid_data(format!(
                "record checksum mismatch in SSTable block of {} (key bytes start at block offset {pos})",
                path.display()
            )));
        }
        let entry: SstEntry = serde_json::from_slice(payload).map_err(|e| {
            invalid_data(format!(
                "bad record JSON in SSTable block of {}: {e}",
                path.display()
            ))
        })?;
        entries.push((entry.k, entry.v));
        pos = end;
    }
    Ok(entries)
}

/// One entry read from a block, WITH its stored payload bytes
/// (V0.13 raw-payload carry-over): `payload` is the exact JSON
/// bytes `{"k":...,"v":...}` as stored on disk, and `crc` is the
/// CRC32 stored with the record. A streaming compaction can copy
/// `payload` + `crc` straight into the output block when the
/// entry is unchanged — no JSON decode of the value, no
/// re-serialisation — instead of parsing it and building a new
/// record. The `key` / `value` are still decoded (the merge has
/// to know the key, and the caller decodes the value's version
/// chain to decide whether the entry is live at all); what is
/// skipped is the re-encode, not the decision.
#[derive(Debug, Clone)]
pub struct RawEntry {
    pub key: String,
    pub value: Option<String>,
    pub payload: Vec<u8>,
    pub crc: u32,
}

/// Like `parse_block`, but each entry also keeps its raw payload
/// bytes and stored CRC, for the streaming compactor.
fn parse_block_raw(bytes: &[u8], path: &Path) -> std::io::Result<Vec<RawEntry>> {
    let mut entries = Vec::new();
    let mut pos = 0usize;
    while pos < bytes.len() {
        if bytes.len() - pos < 8 {
            return Err(invalid_data(format!(
                "truncated record header in SSTable block of {}",
                path.display()
            )));
        }
        let len = u32::from_le_bytes(bytes[pos..pos + 4].try_into().unwrap()) as usize;
        let want_crc = u32::from_le_bytes(bytes[pos + 4..pos + 8].try_into().unwrap());
        let start = pos + 8;
        let end = start.checked_add(len).ok_or_else(|| {
            invalid_data(format!(
                "record length overflow in SSTable block of {}",
                path.display()
            ))
        })?;
        if end > bytes.len() {
            return Err(invalid_data(format!(
                "truncated record payload in SSTable block of {}",
                path.display()
            )));
        }
        let payload = &bytes[start..end];
        if crc32(payload) != want_crc {
            return Err(invalid_data(format!(
                "record checksum mismatch in SSTable block of {} (key bytes start at block offset {pos})",
                path.display()
            )));
        }
        let entry: SstEntry = serde_json::from_slice(payload).map_err(|e| {
            invalid_data(format!(
                "bad record JSON in SSTable block of {}: {e}",
                path.display()
            ))
        })?;
        entries.push(RawEntry {
            key: entry.k,
            value: entry.v,
            payload: payload.to_vec(),
            crc: want_crc,
        });
        pos = end;
    }
    Ok(entries)
}

/// One entry handed to the streaming SSTable writer (V0.13).
/// Either `raw` carries the entry's stored payload bytes (plus
/// their CRC) to be copied verbatim into the output block, or
/// `value` is serialised fresh. `raw` wins when present; the
/// caller is responsible for having decided, from the decoded
/// value, that this entry is live and unchanged.
#[derive(Debug, Clone)]
pub struct StreamEntry {
    pub key: String,
    pub raw: Option<(Vec<u8>, u32)>,
    pub value: Option<String>,
}

/// A streaming, block-at-a-time iterator over one SSTable's
/// entries, in sorted key order (V0.13). Unlike `iter_entries`
/// it never holds more than one block in memory — this is what
/// lets a streaming compaction merge multi-gigabyte tables
/// without a multi-gigabyte merged map. Blocks are read straight
/// from disk (NOT through the shared block cache: compaction
/// input is read once and thrown away, so caching it would only
/// evict live data). A corrupt block is an error on the next
/// `next()` call, never wrong data.
pub struct EntryStream<'a> {
    table: &'a SsTable,
    block_idx: usize,
    entries: Vec<RawEntry>,
    pos: usize,
    /// Legacy V1 tables hold all entries in memory already;
    /// this flag makes the iterator walk that map instead.
    legacy_keys: Option<Vec<String>>,
    legacy_pos: usize,
}

impl<'a> EntryStream<'a> {
    fn new(table: &'a SsTable) -> Self {
        let legacy_keys = table
            .legacy_entries
            .as_ref()
            .map(|entries| entries.keys().cloned().collect::<Vec<String>>());
        Self {
            table,
            block_idx: 0,
            entries: Vec::new(),
            pos: 0,
            legacy_keys,
            legacy_pos: 0,
        }
    }

    /// Load the next block's raw entries into `self.entries`.
    /// Returns `Ok(false)` when there are no more blocks.
    fn load_next_block(&mut self) -> std::io::Result<bool> {
        if self.table.legacy_entries.is_some() {
            return Ok(false);
        }
        if self.block_idx >= self.table.index.len() {
            return Ok(false);
        }
        let entry = &self.table.index[self.block_idx];
        let file = self.table.file.as_ref().ok_or_else(|| {
            invalid_data(format!(
                "V2 SSTable {} has no open file",
                self.table.path.display()
            ))
        })?;
        let mut bytes = vec![0u8; entry.len as usize];
        file.read_at(&mut bytes, entry.offset)?;
        if crc32(&bytes) != entry.crc {
            return Err(invalid_data(format!(
                "block checksum mismatch in {} (block {}, first key '{}'): \
                 the block is corrupt on disk — refusing to return data from it",
                self.table.path.display(),
                self.block_idx,
                entry.first
            )));
        }
        self.entries = parse_block_raw(&bytes, &self.table.path)?;
        self.pos = 0;
        self.block_idx += 1;
        Ok(true)
    }
}

impl<'a> Iterator for EntryStream<'a> {
    type Item = std::io::Result<RawEntry>;

    fn next(&mut self) -> Option<Self::Item> {
        // Legacy V1 path: entries are already in memory.
        if let Some(keys) = &self.legacy_keys {
            if self.legacy_pos >= keys.len() {
                return None;
            }
            let key = keys[self.legacy_pos].clone();
            self.legacy_pos += 1;
            let value = self
                .table
                .legacy_entries
                .as_ref()
                .and_then(|e| e.get(&key).cloned())
                .flatten();
            // V1 has no stored payload bytes: re-serialise the
            // entry (this is the legacy path only — V2/V3 tables
            // carry their real payloads, see `load_next_block`).
            let payload = match serde_json::to_vec(&SstEntry {
                k: key.clone(),
                v: value.clone(),
            }) {
                Ok(p) => p,
                Err(e) => {
                    return Some(Err(invalid_data(format!(
                        "cannot serialise legacy SSTable entry '{key}': {e}"
                    ))));
                }
            };
            let crc = crc32(&payload);
            return Some(Ok(RawEntry {
                key,
                value,
                payload,
                crc,
            }));
        }
        loop {
            if self.pos < self.entries.len() {
                let entry = self.entries[self.pos].clone();
                self.pos += 1;
                return Some(Ok(entry));
            }
            match self.load_next_block() {
                Ok(true) => continue,
                Ok(false) => return None,
                Err(e) => return Some(Err(e)),
            }
        }
    }
}

impl SsTable {
    /// Write `entries` (already sorted) to a new SSTable file in
    /// the V2 blocked format, with the default block size and a
    /// fresh block cache.
    ///
    /// Atomic: the file is written to `<path>.tmp`, fsynced, renamed
    /// onto the final name, and the directory is fsynced. A crash
    /// mid-write therefore leaves either no file or a complete file —
    /// never a truncated SSTable at the final name. A leftover `.tmp`
    /// file is ignored/deleted by `Engine::open`.
    pub fn write(
        path: &Path,
        id: u64,
        entries: &[(String, Option<String>)],
    ) -> std::io::Result<Self> {
        Self::write_with_options(path, id, entries, WriteOptions::default())
    }

    /// Like `write`, with an explicit block size and block cache
    /// (the engine passes its shared cache here, so a freshly
    /// flushed table joins the cache instead of starting a new one).
    pub fn write_with_options(
        path: &Path,
        id: u64,
        entries: &[(String, Option<String>)],
        options: WriteOptions,
    ) -> std::io::Result<Self> {
        let block_size = options.block_size.clamp(1, MAX_BLOCK_SIZE);
        let tmp_path = PathBuf::from(format!("{}.tmp", path.display()));
        match Self::write_inner(&tmp_path, id, entries, block_size) {
            Ok(mut table) => {
                // Rename, then sync the directory. EITHER step
                // can fail, and the cleanup is the same for both
                // (m4): remove the `.tmp` file if it is still
                // there. After a successful rename there is
                // nothing left at the tmp path — the file is at
                // the final name — so the remove is a harmless
                // no-op; after a failed rename it deletes the
                // leftover tmp. The final file itself is NOT
                // removed on a `sync_dir` failure: it is complete
                // and fsynced, only its directory entry is not
                // yet durable — exactly the state a crash after
                // the rename would leave, and the manifest
                // protocol treats it as an uncommitted orphan
                // until a later commit names it.
                let committed = (|| -> std::io::Result<()> {
                    fs::rename(&tmp_path, path)?;
                    if let Some(parent) = path.parent() {
                        sync_dir(parent)?;
                    }
                    Ok(())
                })();
                if let Err(e) = committed {
                    let _ = fs::remove_file(&tmp_path);
                    return Err(e);
                }
                table.path = path.to_path_buf();
                if let Some(cache) = options.cache {
                    table.cache = cache;
                }
                Ok(table)
            }
            Err(e) => {
                let _ = fs::remove_file(&tmp_path);
                Err(e)
            }
        }
    }

    /// Streaming write (V0.13): build a V3 SSTable from an
    /// iterator of entries, ONE BLOCK at a time, without ever
    /// holding all entries (or all blocks) in memory. This is
    /// the writer half of streaming compaction: the caller
    /// merges its input tables with `EntryStream` and hands
    /// each merged entry here; memory stays O(one block + the
    /// sparse index + the Bloom filter), not O(the dataset).
    /// The sparse index IS still held in memory (one entry per
    /// block, ~45 bytes each — for a 200,000-block table that
    /// is ~9 MB, the same index `open` holds anyway), and the
    /// Bloom filter is sized from `expected_entries` (pass the
    /// input tables' entry total; an underestimate only raises
    /// the false-positive rate, it never loses data).
    ///
    /// How it stays streaming despite the header coming first:
    /// blocks are written to a scratch file as they fill, in
    /// order; only their (first key, length, CRC) triples are
    /// kept. Once the iterator ends, the header + index are
    /// computed (same fixed-point loop as `write_inner`) and
    /// the final file is assembled by streaming the scratch
    /// blocks straight into it. The scratch file is deleted
    /// afterwards; a crash leaves a `.tmp` / `.blocks` file
    /// that `Engine::open` ignores and deletes, exactly like a
    /// crashed `write_inner`.
    ///
    /// Atomicity is the same as `write`: the final file is
    /// written to `<path>.tmp`, fsynced, renamed onto the final
    /// name, and the directory is fsynced. `max_txn` is the
    /// highest transaction id in any input version (the caller
    /// passes the max of its inputs' headers — the output holds
    /// a subset of the inputs' versions, so that max is exact).
    /// It is a shared `Cell` because the merge iterator may
    /// discover a HIGHER id while it runs (a V1 input table has
    /// no header max — its ids only surface when its chains are
    /// decoded); the header reads the cell AFTER the iterator is
    /// exhausted, so the discovered max is the one recorded.
    pub fn write_streaming(
        path: &Path,
        id: u64,
        entries: impl Iterator<Item = std::io::Result<StreamEntry>>,
        options: WriteOptions,
        expected_entries: usize,
        max_txn: &std::cell::Cell<u64>,
    ) -> std::io::Result<Self> {
        let block_size = options.block_size.clamp(1, MAX_BLOCK_SIZE);
        let tmp_path = PathBuf::from(format!("{}.tmp", path.display()));
        let scratch_path = PathBuf::from(format!("{}.blocks", tmp_path.display()));
        let result = Self::write_streaming_inner(
            &tmp_path,
            &scratch_path,
            id,
            entries,
            block_size,
            expected_entries,
            max_txn,
        );
        match result {
            Ok(()) => {
                let committed = (|| -> std::io::Result<()> {
                    fs::rename(&tmp_path, path)?;
                    if let Some(parent) = path.parent() {
                        sync_dir(parent)?;
                    }
                    Ok(())
                })();
                let _ = fs::remove_file(&scratch_path);
                if let Err(e) = committed {
                    let _ = fs::remove_file(&tmp_path);
                    return Err(e);
                }
                Self::open_with_cache(
                    path,
                    id,
                    options.cache.unwrap_or_else(|| {
                        Arc::new(Mutex::new(BlockCache::new(
                            DEFAULT_BLOCK_CACHE_MB * 1024 * 1024,
                        )))
                    }),
                )
            }
            Err(e) => {
                let _ = fs::remove_file(&tmp_path);
                let _ = fs::remove_file(&scratch_path);
                Err(e)
            }
        }
    }

    fn write_streaming_inner(
        tmp_path: &Path,
        scratch_path: &Path,
        id: u64,
        entries: impl Iterator<Item = std::io::Result<StreamEntry>>,
        block_size: usize,
        expected_entries: usize,
        max_txn: &std::cell::Cell<u64>,
    ) -> std::io::Result<()> {
        let _ = id; // the id lives in the caller's path, not the file
        let mut filter = BloomFilter::with_capacity(expected_entries);
        // (first key, length, CRC) per block, in order — the
        // only per-block state kept in memory.
        let mut blocks_meta: Vec<(String, u64, u32)> = Vec::new();
        let mut blocks_len: u64 = 0;
        let mut entry_count: usize = 0;
        let mut current: Vec<u8> = Vec::new();
        let mut current_first: Option<String> = None;
        {
            let scratch = File::create(scratch_path)?;
            let mut w = BufWriter::new(scratch);
            for item in entries {
                let entry = item?;
                filter.add(&entry.key);
                entry_count += 1;
                // Raw carry-over (V0.13): copy the stored record
                // bytes verbatim — length, stored CRC, payload —
                // instead of building a fresh record from the
                // decoded value. Fresh entries serialise as usual.
                let record: Vec<u8> = match entry.raw {
                    Some((payload, crc)) => {
                        let mut r = Vec::with_capacity(payload.len() + 8);
                        r.extend_from_slice(&(payload.len() as u32).to_le_bytes());
                        r.extend_from_slice(&crc.to_le_bytes());
                        r.extend_from_slice(&payload);
                        r
                    }
                    None => {
                        let payload = serde_json::to_vec(&SstEntry {
                            k: entry.key.clone(),
                            v: entry.value.clone(),
                        })
                        .map_err(|e| {
                            invalid_data(format!(
                                "cannot serialise SSTable entry '{}': {e}",
                                entry.key
                            ))
                        })?;
                        let mut r = Vec::with_capacity(payload.len() + 8);
                        r.extend_from_slice(&(payload.len() as u32).to_le_bytes());
                        r.extend_from_slice(&crc32(&payload).to_le_bytes());
                        r.extend_from_slice(&payload);
                        r
                    }
                };
                if !current.is_empty() && current.len() + record.len() > block_size {
                    blocks_meta.push((
                        current_first
                            .take()
                            .expect("non-empty block has a first key"),
                        current.len() as u64,
                        crc32(&current),
                    ));
                    blocks_len += current.len() as u64;
                    w.write_all(&current)?;
                    current.clear();
                }
                if current_first.is_none() {
                    current_first = Some(entry.key.clone());
                }
                current.extend_from_slice(&record);
            }
            // Last block — and an empty table still gets one
            // (empty) block, exactly like `build_blocks`.
            blocks_meta.push((
                current_first.unwrap_or_default(),
                current.len() as u64,
                crc32(&current),
            ));
            blocks_len += current.len() as u64;
            w.write_all(&current)?;
            w.flush()?;
            w.get_ref().sync_all()?;
        }
        let magic_len = (MAGIC.len() + 1) as u64;
        let mut header_len: u64 = 128;
        let (header, index) = loop {
            let mut index_entries: Vec<BlockIndexEntry> = Vec::with_capacity(blocks_meta.len());
            let mut offset = magic_len + header_len;
            for (first, len, crc) in &blocks_meta {
                index_entries.push(BlockIndexEntry {
                    first: first.clone(),
                    offset,
                    len: *len,
                    crc: *crc,
                });
                offset += len;
            }
            let index_text = serde_json::to_string(&index_entries)
                .map_err(|e| invalid_data(format!("cannot serialise SSTable index: {e}")))?;
            let index_offset = magic_len + header_len + blocks_len;
            let index_crc = format!("{:08x}", crc32(index_text.as_bytes()));
            let header_zero = HeaderV2 {
                version: FORMAT_VERSION,
                block_size,
                blocks: blocks_meta.len(),
                entries: entry_count,
                bloom: filter.to_hex(),
                index_offset,
                index_len: index_text.len() as u64,
                max_txn: Some(max_txn.get()),
                header_crc: Some("00000000".to_string()),
                index_crc: Some(index_crc.clone()),
            };
            let header_zero_text = serde_json::to_string(&header_zero)
                .map_err(|e| invalid_data(format!("cannot serialise SSTable header: {e}")))?;
            let header_crc = format!("{:08x}", crc32(header_zero_text.as_bytes()));
            let header_candidate = HeaderV2 {
                version: FORMAT_VERSION,
                block_size,
                blocks: blocks_meta.len(),
                entries: entry_count,
                bloom: filter.to_hex(),
                index_offset,
                index_len: index_text.len() as u64,
                max_txn: Some(max_txn.get()),
                header_crc: Some(header_crc),
                index_crc: Some(index_crc),
            };
            let header_text = serde_json::to_string(&header_candidate)
                .map_err(|e| invalid_data(format!("cannot serialise SSTable header: {e}")))?;
            let new_len = (header_text.len() + 1) as u64;
            if new_len == header_len {
                break (header_text, index_text);
            }
            header_len = new_len;
        };
        let file = File::create(tmp_path)?;
        let mut w = BufWriter::new(file);
        writeln!(w, "{MAGIC}")?;
        writeln!(w, "{header}")?;
        let mut scratch = File::open(scratch_path)?;
        std::io::copy(&mut scratch, &mut w)?;
        writeln!(w, "{index}")?;
        w.flush()?;
        w.get_ref().sync_all()?;
        Ok(())
    }

    /// Build the whole V2 file image in memory and write it out.
    /// (The write path still assembles the file in memory — only
    /// the READ path is disk-backed. A flush holds at most one
    /// memtable's worth of entries, 64 by default, so this is
    /// small; compaction holds the merged map, as before.)
    fn write_inner(
        tmp_path: &Path,
        id: u64,
        entries: &[(String, Option<String>)],
        block_size: usize,
    ) -> std::io::Result<Self> {
        let keys: Vec<String> = entries.iter().map(|(k, _)| k.clone()).collect();
        let filter = BloomFilter::from_keys(&keys);
        // Highest transaction id in any stored version (for the
        // header — see `HeaderV2::max_txn`): decode every
        // entry's chain once, here, at write time.
        let mut max_txn: u64 = 0;
        for (_, v) in entries {
            for version in decode_chain_limited(v.as_deref(), None) {
                max_txn = max_txn.max(version.xmin);
                if let Some(xmax) = version.xmax {
                    max_txn = max_txn.max(xmax);
                }
            }
        }
        let (blocks, firsts) = build_blocks(entries, block_size)?;
        let blocks_len: u64 = blocks.iter().map(|b| b.len() as u64).sum();
        let magic_len = (MAGIC.len() + 1) as u64; // magic line + '\n'

        // Fixed point: the header line carries `index_offset`,
        // which depends on the header line's own length (the
        // block offsets in the index are absolute, so they depend
        // on it too). Iterate until the length stops changing —
        // it only moves when a digit count changes, so this
        // converges in one or two rounds.
        let mut header_len: u64 = 128; // first guess; corrected below
        let (header, index) = loop {
            let mut index_entries: Vec<BlockIndexEntry> = Vec::with_capacity(blocks.len());
            let mut offset = magic_len + header_len;
            for (i, block) in blocks.iter().enumerate() {
                index_entries.push(BlockIndexEntry {
                    first: firsts[i].clone(),
                    offset,
                    len: block.len() as u64,
                    crc: crc32(block),
                });
                offset += block.len() as u64;
            }
            let index_text = serde_json::to_string(&index_entries)
                .map_err(|e| invalid_data(format!("cannot serialise SSTable index: {e}")))?;
            let index_offset = magic_len + header_len + blocks_len;
            // V3 (B1): the sparse index gets a CRC, and the
            // header gets a CRC over itself with a fixed-width
            // `"00000000"` placeholder — the placeholder is 8
            // hex chars, exactly the width of a real CRC, so
            // the checksum value never changes the header's
            // length and the fixed-point loop below still
            // converges exactly as before.
            let index_crc = format!("{:08x}", crc32(index_text.as_bytes()));
            let header_zero = HeaderV2 {
                version: FORMAT_VERSION,
                block_size,
                blocks: blocks.len(),
                entries: entries.len(),
                bloom: filter.to_hex(),
                index_offset,
                index_len: index_text.len() as u64,
                max_txn: Some(max_txn),
                header_crc: Some("00000000".to_string()),
                index_crc: Some(index_crc.clone()),
            };
            let header_zero_text = serde_json::to_string(&header_zero)
                .map_err(|e| invalid_data(format!("cannot serialise SSTable header: {e}")))?;
            let header_crc = format!("{:08x}", crc32(header_zero_text.as_bytes()));
            let header_candidate = HeaderV2 {
                version: FORMAT_VERSION,
                block_size,
                blocks: blocks.len(),
                entries: entries.len(),
                bloom: filter.to_hex(),
                index_offset,
                index_len: index_text.len() as u64,
                max_txn: Some(max_txn),
                header_crc: Some(header_crc),
                index_crc: Some(index_crc),
            };
            let header_text = serde_json::to_string(&header_candidate)
                .map_err(|e| invalid_data(format!("cannot serialise SSTable header: {e}")))?;
            let new_len = (header_text.len() + 1) as u64; // + '\n'
            if new_len == header_len {
                break (header_text, index_text);
            }
            header_len = new_len;
        };

        let file = File::create(tmp_path)?;
        let mut w = BufWriter::new(file);
        writeln!(w, "{MAGIC}")?;
        writeln!(w, "{header}")?;
        for block in &blocks {
            w.write_all(block)?;
        }
        writeln!(w, "{index}")?;
        w.flush()?;
        w.get_ref().sync_all()?;
        let file_len =
            magic_len + (header.len() + 1) as u64 + blocks_len + (index.len() + 1) as u64;
        let index_entries: Vec<BlockIndexEntry> = serde_json::from_str(&index)
            .map_err(|e| invalid_data(format!("cannot re-parse SSTable index: {e}")))?;
        Ok(Self {
            path: tmp_path.to_path_buf(),
            id,
            filter,
            format_version: FORMAT_VERSION,
            block_size,
            entry_count: entries.len(),
            max_txn: Some(max_txn),
            index: index_entries,
            legacy_entries: None,
            file: Some(File::open(tmp_path)?),
            file_len,
            cache: Arc::new(Mutex::new(BlockCache::new(
                DEFAULT_BLOCK_CACHE_MB * 1024 * 1024,
            ))),
        })
    }

    /// Open an existing SSTable file. V2 files load only the
    /// header, Bloom filter and sparse index; V1 files load all
    /// their entries (the old behaviour — V1 has no index).
    pub fn open(path: &Path, id: u64) -> std::io::Result<Self> {
        Self::open_with_cache(
            path,
            id,
            Arc::new(Mutex::new(BlockCache::new(
                DEFAULT_BLOCK_CACHE_MB * 1024 * 1024,
            ))),
        )
    }

    /// Like `open`, sharing the engine's block cache.
    pub fn open_with_cache(
        path: &Path,
        id: u64,
        cache: Arc<Mutex<BlockCache>>,
    ) -> std::io::Result<Self> {
        let file = File::open(path)?;
        let file_len = file.metadata()?.len();
        let mut reader = BufReader::new(file.try_clone()?);
        let mut line = String::new();
        reader.read_line(&mut line)?;
        match line.trim() {
            MAGIC | V2_MAGIC => Self::open_v2(path, id, file, file_len, reader, cache),
            LEGACY_MAGIC => Self::open_legacy(path, id, reader, cache),
            other => Err(invalid_data(format!(
                "bad SSTable magic in {} (got '{other}')",
                path.display()
            ))),
        }
    }

    /// Open a V2 or V3 blocked file. V3 headers/indexes are
    /// checksum-verified (B1); V2 files predate those checksums
    /// and are read on the legacy path, with structural
    /// validation only — the next flush/compaction rewrites
    /// them as V3. Either way a corrupt or crafted header is
    /// an error, never a panic and never silent wrong data
    /// (M1: every offset/length addition here is checked, and
    /// every header number is bounded against the real file
    /// size before it is used to allocate or index anything).
    fn open_v2(
        path: &Path,
        id: u64,
        file: File,
        file_len: u64,
        mut reader: BufReader<File>,
        cache: Arc<Mutex<BlockCache>>,
    ) -> std::io::Result<Self> {
        let mut line = String::new();
        reader.read_line(&mut line)?;
        let header_len = line.len() as u64;
        let header: HeaderV2 = serde_json::from_str(line.trim())
            .map_err(|e| invalid_data(format!("bad SSTable header in {}: {e}", path.display())))?;
        if header.version != FORMAT_VERSION && header.version != LEGACY_V2_VERSION {
            return Err(invalid_data(format!(
                "unsupported SSTable format version {} in {} (this build reads versions {FORMAT_VERSION} and {LEGACY_V2_VERSION}, and legacy V1)",
                header.version,
                path.display()
            )));
        }
        let is_v3 = header.version == FORMAT_VERSION;
        if header.block_size == 0 || header.block_size > MAX_BLOCK_SIZE {
            return Err(invalid_data(format!(
                "bad block size {} in SSTable header of {}",
                header.block_size,
                path.display()
            )));
        }
        if header.blocks == 0 {
            return Err(invalid_data(format!(
                "SSTable header of {} names zero blocks",
                path.display()
            )));
        }
        // Sane bounds before any header number is used: a
        // block count or entry count larger than the file
        // itself cannot be real (every block/entry occupies
        // at least one byte of the file).
        if header.blocks as u64 > file_len || header.entries as u64 > file_len {
            return Err(invalid_data(format!(
                "SSTable header of {} names {} blocks / {} entries for a {}-byte file",
                path.display(),
                header.blocks,
                header.entries,
                file_len
            )));
        }
        // V3 (B1): verify the header checksum BEFORE trusting
        // anything in the header — the Bloom filter, `max_txn`
        // and the index location all live here. The checksum
        // is over the header serialised with `header_crc`
        // zeroed, exactly as the writer computed it.
        if is_v3 {
            let want = header.header_crc.as_deref().ok_or_else(|| {
                invalid_data(format!(
                    "V3 SSTable header in {} is missing its header checksum",
                    path.display()
                ))
            })?;
            if header.index_crc.is_none() {
                return Err(invalid_data(format!(
                    "V3 SSTable header in {} is missing its index checksum",
                    path.display()
                )));
            }
            let mut zeroed = header.clone();
            zeroed.header_crc = Some("00000000".to_string());
            let zero_text = serde_json::to_string(&zeroed).map_err(|e| {
                invalid_data(format!(
                    "cannot re-serialise SSTable header in {}: {e}",
                    path.display()
                ))
            })?;
            if format!("{:08x}", crc32(zero_text.as_bytes())) != want {
                return Err(invalid_data(format!(
                    "SSTable header checksum mismatch in {}: the header (Bloom filter, max_txn, index location) is corrupt or tampered with — refusing to open it",
                    path.display()
                )));
            }
        }
        // Checked arithmetic (M1): a crafted `index_offset` /
        // `index_len` must error, never overflow (debug panic)
        // or wrap (release) into a bogus in-bounds range.
        let index_end = header
            .index_offset
            .checked_add(header.index_len)
            .ok_or_else(|| {
                invalid_data(format!(
                    "SSTable index offset + length overflows in {} (offset {} + len {})",
                    path.display(),
                    header.index_offset,
                    header.index_len
                ))
            })?;
        // The index is the last line of the file: it must end
        // exactly one byte (its trailing newline) before EOF.
        // This pins `index_offset`/`index_len` to the real
        // file layout, not just to "inside the file".
        let file_end = file_len.checked_sub(1).ok_or_else(|| {
            invalid_data(format!(
                "SSTable {} is empty but claims a V{} header",
                path.display(),
                header.version
            ))
        })?;
        if index_end != file_end {
            return Err(invalid_data(format!(
                "SSTable index in {} does not end at the end of the file (offset {} + len {} = {}, file len {})",
                path.display(),
                header.index_offset,
                header.index_len,
                index_end,
                file_len
            )));
        }
        let filter = BloomFilter::from_hex(header.bloom.trim())
            .ok_or_else(|| invalid_data(format!("bad Bloom filter in {}", path.display())))?;
        // The sparse index lives at a known offset: read exactly
        // those bytes, nothing else — entries stay on disk.
        // `index_len` is bounded by the file length (checked
        // above), so this allocation is bounded by the real
        // file size, never by an untrusted header number alone.
        let mut index_bytes = vec![0u8; header.index_len as usize];
        file.read_at(&mut index_bytes, header.index_offset)?;
        if is_v3 {
            let want = header.index_crc.as_deref().unwrap_or("");
            if format!("{:08x}", crc32(&index_bytes)) != want {
                return Err(invalid_data(format!(
                    "SSTable sparse-index checksum mismatch in {}: the index (first keys, block offsets) is corrupt or tampered with — refusing to open it",
                    path.display()
                )));
            }
        }
        let index: Vec<BlockIndexEntry> = serde_json::from_slice(&index_bytes)
            .map_err(|e| invalid_data(format!("bad SSTable index in {}: {e}", path.display())))?;
        if index.len() != header.blocks {
            return Err(invalid_data(format!(
                "SSTable index in {} has {} entries but the header names {} blocks",
                path.display(),
                index.len(),
                header.blocks
            )));
        }
        // Structural validation (B1, both V2 and V3): the
        // index must describe the file as it actually is —
        // first keys strictly sorted, blocks contiguous from
        // the byte right after the header line, the last block
        // ending exactly at `index_offset`. A flipped `first`
        // key or offset that survives the V2 legacy path (no
        // checksum there) still has to pass this to be trusted.
        let mut expected_offset = (MAGIC.len() as u64 + 1) + header_len;
        let mut prev_first: Option<&str> = None;
        for entry in &index {
            if let Some(prev) = prev_first {
                if entry.first.as_str() <= prev {
                    return Err(invalid_data(format!(
                        "SSTable index in {} is not sorted: block first key '{}' follows '{}'",
                        path.display(),
                        entry.first,
                        prev
                    )));
                }
            }
            prev_first = Some(entry.first.as_str());
            if entry.offset != expected_offset {
                return Err(invalid_data(format!(
                    "SSTable index in {} is not contiguous: block '{}' starts at {} but the previous block ends at {}",
                    path.display(),
                    entry.first,
                    entry.offset,
                    expected_offset
                )));
            }
            expected_offset = entry.offset.checked_add(entry.len).ok_or_else(|| {
                invalid_data(format!(
                    "SSTable block '{}' offset + length overflows in {}",
                    entry.first,
                    path.display()
                ))
            })?;
            if expected_offset > header.index_offset {
                return Err(invalid_data(format!(
                    "SSTable block '{}' in {} runs past the index (ends at {}, index starts at {})",
                    entry.first,
                    path.display(),
                    expected_offset,
                    header.index_offset
                )));
            }
        }
        if expected_offset != header.index_offset {
            return Err(invalid_data(format!(
                "SSTable blocks in {} end at {} but the index starts at {}",
                path.display(),
                expected_offset,
                header.index_offset
            )));
        }
        Ok(Self {
            path: path.to_path_buf(),
            id,
            filter,
            format_version: header.version,
            block_size: header.block_size,
            entry_count: header.entries,
            max_txn: header.max_txn,
            index,
            legacy_entries: None,
            file: Some(file),
            file_len,
            cache,
        })
    }

    fn open_legacy(
        path: &Path,
        id: u64,
        mut reader: BufReader<File>,
        cache: Arc<Mutex<BlockCache>>,
    ) -> std::io::Result<Self> {
        let mut line = String::new();
        reader.read_line(&mut line)?;
        let filter = BloomFilter::from_hex(line.trim())
            .ok_or_else(|| invalid_data(format!("bad Bloom filter in {}", path.display())))?;
        let mut entries = BTreeMap::new();
        for line in reader.lines() {
            let line = line?;
            if line.trim().is_empty() {
                continue;
            }
            let entry: SstEntry = serde_json::from_str(&line).map_err(|e| {
                invalid_data(format!(
                    "bad entry in legacy SSTable {}: {e}",
                    path.display()
                ))
            })?;
            entries.insert(entry.k, entry.v);
        }
        let entry_count = entries.len();
        Ok(Self {
            path: path.to_path_buf(),
            id,
            filter,
            format_version: 1,
            block_size: 0,
            entry_count,
            max_txn: None,
            index: Vec::new(),
            legacy_entries: Some(entries),
            file: None,
            file_len: 0,
            cache,
        })
    }

    /// Format version of this file: 1 (legacy text), 2 (V0.12
    /// blocked, read-only legacy) or 3 (blocked, current).
    pub fn format_version(&self) -> u32 {
        self.format_version
    }

    /// Target block size in bytes (V2 only; 0 for V1).
    pub fn block_size(&self) -> usize {
        self.block_size
    }

    /// Highest transaction id in this table, from the V2
    /// header (`None` for V1 — those need a streaming scan).
    pub fn max_txn(&self) -> Option<u64> {
        self.max_txn
    }

    /// Number of blocks in the sparse index (V2 only; 0 for V1).
    pub fn block_count(&self) -> usize {
        self.index.len()
    }

    /// First key of every block, in order (V2 only) — the sparse
    /// index itself, for tests and diagnostics.
    pub fn index_first_keys(&self) -> Vec<String> {
        self.index.iter().map(|e| e.first.clone()).collect()
    }

    /// Bytes this table currently holds in memory. For a V2
    /// file that is the Bloom filter, the sparse index and the
    /// cached blocks; for a V1 file it is all its entries. The
    /// V1-vs-V2 saving is this number against the file size.
    pub fn memory_bytes(&self) -> usize {
        self.memory_bytes_no_cache() + self.cache.lock().map(|c| c.stats().bytes).unwrap_or(0)
    }

    /// Like `memory_bytes`, without the shared block cache:
    /// the cache is shared by ALL of an engine's tables, so
    /// counting it once per table would multiply it by the
    /// table count (a 33 MB cache over 1500 tables once read
    /// as 41 GB). `Engine::sstable_memory_bytes` sums this
    /// per table and adds the cache bytes once.
    pub fn memory_bytes_no_cache(&self) -> usize {
        let bloom = self.filter.num_bits() / 8;
        let index: usize = self.index.iter().map(|e| e.first.len() + 32).sum::<usize>();
        let legacy: usize = self
            .legacy_entries
            .as_ref()
            .map(|entries| {
                entries
                    .iter()
                    .map(|(k, v)| k.len() + v.as_ref().map_or(0, String::len) + 32)
                    .sum()
            })
            .unwrap_or(0);
        bloom + index + legacy + 256
    }

    /// On-disk size of this SSTable file in bytes (0 for V1
    /// files opened before this build recorded it — V1 opens
    /// still report the real size via the file, see `file_len`).
    pub fn file_len(&self) -> u64 {
        if self.file_len > 0 {
            return self.file_len;
        }
        std::fs::metadata(&self.path).map(|m| m.len()).unwrap_or(0)
    }

    /// Statistics of the block cache this table shares.
    pub fn cache_stats(&self) -> BlockCacheStats {
        self.cache.lock().map(|c| c.stats()).unwrap_or_default()
    }

    /// Share a different block cache (the engine calls this
    /// after `write`, so a freshly flushed table joins the
    /// engine's cache instead of keeping a private one).
    pub fn with_cache(mut self, cache: Arc<Mutex<BlockCache>>) -> Self {
        self.cache = cache;
        self
    }

    /// Index of the block that may hold `key`: the last block
    /// whose first key is `<= key`. `None` when `key` sorts
    /// before every block's first key.
    fn block_for_key(&self, key: &str) -> Option<usize> {
        let n = self.index.partition_point(|e| e.first.as_str() <= key);
        if n == 0 {
            None
        } else {
            Some(n - 1)
        }
    }

    /// Load one block's entries (V2): from the cache on a hit,
    /// otherwise from disk with both checksums verified, then
    /// cached. A checksum failure is an error, never wrong data.
    fn load_block(&self, block_idx: usize) -> std::io::Result<Arc<BlockEntries>> {
        let key = (self.id, block_idx as u32);
        if let Some(hit) = self.cache.lock().map(|mut c| c.get(key)).unwrap_or(None) {
            return Ok(hit);
        }
        let entry = self.index.get(block_idx).ok_or_else(|| {
            invalid_data(format!("no block {block_idx} in {}", self.path.display()))
        })?;
        let file = self.file.as_ref().ok_or_else(|| {
            invalid_data(format!(
                "V2 SSTable {} has no open file",
                self.path.display()
            ))
        })?;
        let mut bytes = vec![0u8; entry.len as usize];
        file.read_at(&mut bytes, entry.offset)?;
        if crc32(&bytes) != entry.crc {
            return Err(invalid_data(format!(
                "block checksum mismatch in {} (block {block_idx}, first key '{}'): \
                 the block is corrupt on disk — refusing to return data from it",
                self.path.display(),
                entry.first
            )));
        }
        let entries = parse_block(&bytes, &self.path)?;
        if let Ok(mut cache) = self.cache.lock() {
            return Ok(cache.put(key, entries));
        }
        Ok(Arc::new(entries))
    }

    /// Look up a key. The Bloom filter lets us skip the read
    /// entirely when the key is definitely absent.
    /// Returns `Some(Some(value))`, `Some(None)` (tombstone), or `None`
    /// (not in this SSTable) — same meaning as `MemTable::get`.
    /// A corrupt block is an `Err`, not a silent `None`.
    pub fn get(&self, key: &str) -> std::io::Result<Option<Option<String>>> {
        if !self.filter.may_contain(key) {
            return Ok(None);
        }
        if let Some(entries) = &self.legacy_entries {
            return Ok(entries.get(key).cloned());
        }
        let Some(block_idx) = self.block_for_key(key) else {
            return Ok(None);
        };
        let block = self.load_block(block_idx)?;
        Ok(block
            .binary_search_by(|(k, _)| k.as_str().cmp(key))
            .ok()
            .map(|i| block[i].1.clone()))
    }

    /// All live entries whose key starts with `prefix`, in sorted order.
    /// Tombstones are included (as `None`) so the caller can tell a
    /// deleted key apart from an absent one. Loads blocks one at a
    /// time and stops as soon as the sorted order passes the prefix.
    pub fn scan_prefix(&self, prefix: &str) -> std::io::Result<Vec<(String, Option<String>)>> {
        if let Some(entries) = &self.legacy_entries {
            return Ok(entries
                .range(prefix.to_string()..)
                .take_while(|(k, _)| k.starts_with(prefix))
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect());
        }
        let mut out = Vec::new();
        let start = self
            .index
            .partition_point(|e| e.first.as_str() <= prefix)
            .saturating_sub(1);
        for block_idx in start..self.index.len() {
            let block = self.load_block(block_idx)?;
            let mut passed = false;
            for (k, v) in block.iter() {
                if k.starts_with(prefix) {
                    out.push((k.clone(), v.clone()));
                } else if k.as_str() > prefix {
                    // Sorted order has passed the prefix range.
                    passed = true;
                    break;
                }
            }
            if passed {
                break;
            }
        }
        Ok(out)
    }

    /// A streaming, block-at-a-time iterator over this table's
    /// entries, in sorted key order (V0.13 — see `EntryStream`).
    /// The streaming compactor merges these, one block at a
    /// time, instead of loading every table's entries.
    pub fn stream_entries(&self) -> EntryStream<'_> {
        EntryStream::new(self)
    }

    /// Every entry in the table, in sorted key order. Loads one
    /// block at a time (used by compaction / vacuum, which build
    /// a merged map anyway).
    pub fn iter_entries(&self) -> std::io::Result<Vec<(String, Option<String>)>> {
        // M1: `entry_count` comes from an untrusted header, so
        // never pre-allocate that many slots blindly — a
        // crafted count of billions would try to allocate
        // gigabytes before a single entry is read. Cap the
        // reservation at what the file could possibly hold
        // (one record needs at least its 8-byte length+CRC
        // prefix); the vector still grows past the cap if the
        // table genuinely holds more.
        let cap = self.entry_count.min((self.file_len / 8) as usize);
        let mut out = Vec::with_capacity(cap);
        self.for_each_entry(&mut |k, v| {
            out.push((k.to_string(), v.map(str::to_string)));
            Ok(())
        })?;
        Ok(out)
    }

    /// Call `f` for every entry, in sorted key order, one block
    /// at a time — so a caller that only needs a summary (the
    /// open-time max-transaction-id scan) never holds all
    /// entries in memory at once.
    pub fn for_each_entry(
        &self,
        f: &mut dyn FnMut(&str, Option<&str>) -> std::io::Result<()>,
    ) -> std::io::Result<()> {
        if let Some(entries) = &self.legacy_entries {
            for (k, v) in entries {
                f(k, v.as_deref())?;
            }
            return Ok(());
        }
        for block_idx in 0..self.index.len() {
            let block = self.load_block(block_idx)?;
            for (k, v) in block.iter() {
                f(k, v.as_deref())?;
            }
        }
        Ok(())
    }

    pub fn len(&self) -> usize {
        self.entry_count
    }

    pub fn is_empty(&self) -> bool {
        self.entry_count == 0
    }
}

/// File name for SSTable `id` inside a data directory.
pub fn sstable_path(dir: &Path, id: u64) -> PathBuf {
    dir.join(format!("sst-{id:06}.sst"))
}

/// Extract the numeric id from a file name like `sst-000003.sst`.
pub fn parse_sstable_id(file_name: &str) -> Option<u64> {
    file_name
        .strip_prefix("sst-")?
        .strip_suffix(".sst")?
        .parse::<u64>()
        .ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tmp_dir(name: &str) -> PathBuf {
        crate::unique_test_dir(&format!("zeno-sst-test-{name}"))
    }

    #[test]
    fn write_then_read_back() {
        let dir = tmp_dir("basic");
        let path = sstable_path(&dir, 1);
        let entries = vec![
            ("a".to_string(), Some("1".to_string())),
            ("b".to_string(), None), // tombstone
            ("c".to_string(), Some("3".to_string())),
        ];
        SsTable::write(&path, 1, &entries).unwrap();
        let table = SsTable::open(&path, 1).unwrap();
        assert_eq!(table.format_version(), 3);
        assert_eq!(table.get("a").unwrap(), Some(Some("1".to_string())));
        assert_eq!(table.get("b").unwrap(), Some(None));
        assert_eq!(table.get("c").unwrap(), Some(Some("3".to_string())));
        assert_eq!(table.get("nope").unwrap(), None);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn bloom_skips_absent_keys() {
        let dir = tmp_dir("bloom");
        let path = sstable_path(&dir, 1);
        let entries = vec![("only-key".to_string(), Some("v".to_string()))];
        let table = SsTable::write(&path, 1, &entries).unwrap();
        assert!(!table.filter.may_contain("something-else-entirely"));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn crc32_matches_known_vector() {
        // CRC-32 of "123456789" is the standard check value.
        assert_eq!(crc32(b"123456789"), 0xCBF4_3926);
        assert_eq!(crc32(b""), 0);
    }

    #[test]
    fn v12_block_format_roundtrip_many_blocks() {
        // Enough entries at a small block size to force several
        // blocks; every key must come back, tombstones included.
        let dir = tmp_dir("blocks");
        let path = sstable_path(&dir, 1);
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
        let opts = WriteOptions {
            block_size: 256,
            cache: None,
        };
        SsTable::write_with_options(&path, 1, &entries, opts).unwrap();
        let table = SsTable::open(&path, 1).unwrap();
        assert_eq!(table.format_version(), 3);
        assert!(
            table.block_count() > 1,
            "256-byte blocks must split 500 entries"
        );
        assert_eq!(table.len(), 500);
        for (k, v) in &entries {
            assert_eq!(
                table.get(k).unwrap(),
                Some(v.clone()),
                "key {k} did not round-trip"
            );
        }
        assert_eq!(table.iter_entries().unwrap(), entries);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn v12_sparse_index_finds_the_right_block() {
        let dir = tmp_dir("sparse");
        let path = sstable_path(&dir, 1);
        let entries: Vec<(String, Option<String>)> = (0..300)
            .map(|i| (format!("k{i:04}"), Some(format!("v{i}"))))
            .collect();
        SsTable::write_with_options(
            &path,
            1,
            &entries,
            WriteOptions {
                block_size: 256,
                cache: None,
            },
        )
        .unwrap();
        let table = SsTable::open(&path, 1).unwrap();
        let firsts = table.index_first_keys();
        assert!(firsts.len() > 1);
        // First keys are sorted and each is a real entry key.
        let mut sorted = firsts.clone();
        sorted.sort();
        assert_eq!(firsts, sorted);
        for first in &firsts {
            assert!(entries.iter().any(|(k, _)| k == first));
        }
        // A key in the middle resolves through its own block.
        assert_eq!(table.get("k0150").unwrap(), Some(Some("v150".to_string())));
        // A key before the first block's first key is absent
        // without reading any block.
        assert_eq!(table.get("0-before-everything").unwrap(), None);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn v12_block_cache_hit_miss_and_eviction() {
        let dir = tmp_dir("cache");
        let path = sstable_path(&dir, 1);
        let entries: Vec<(String, Option<String>)> = (0..200)
            .map(|i| (format!("k{i:04}"), Some(format!("v{i}-{}", "y".repeat(30)))))
            .collect();
        // A tiny cache (one small block's worth) forces eviction.
        let cache = Arc::new(Mutex::new(BlockCache::new(512)));
        SsTable::write_with_options(
            &path,
            1,
            &entries,
            WriteOptions {
                block_size: 256,
                cache: Some(Arc::clone(&cache)),
            },
        )
        .unwrap();
        let table = SsTable::open_with_cache(&path, 1, Arc::clone(&cache)).unwrap();
        assert_eq!(
            table.get("k0000").unwrap(),
            Some(Some(format!("v0-{}", "y".repeat(30))))
        );
        let s1 = table.cache_stats();
        assert_eq!(s1.misses, 1, "first read of a block must miss");
        assert_eq!(
            table.get("k0000").unwrap(),
            Some(Some(format!("v0-{}", "y".repeat(30))))
        );
        let s2 = table.cache_stats();
        assert_eq!(s2.hits, 1, "second read of the same block must hit");
        // Read many other blocks: the tiny cache must evict.
        for i in (0..200).step_by(20) {
            let _ = table.get(&format!("k{i:04}")).unwrap();
        }
        let s3 = table.cache_stats();
        assert!(
            s3.evictions > 0,
            "a 512-byte cache holding 256-byte blocks must evict, got {s3:?}"
        );
        assert!(
            s3.bytes <= s3.limit_bytes,
            "cache over its limit: {} > {}",
            s3.bytes,
            s3.limit_bytes
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn v12_corrupt_block_is_a_checksum_error_not_wrong_data() {
        let dir = tmp_dir("corrupt");
        let path = sstable_path(&dir, 1);
        let entries: Vec<(String, Option<String>)> = (0..100)
            .map(|i| (format!("k{i:04}"), Some(format!("v{i}"))))
            .collect();
        SsTable::write(&path, 1, &entries).unwrap();
        // Flip one byte inside the first block's payload area:
        // find the blocks (they start after the two header lines).
        let mut bytes = std::fs::read(&path).unwrap();
        let first_nl = bytes.iter().position(|b| *b == b'\n').unwrap();
        let second_nl = bytes[first_nl + 1..]
            .iter()
            .position(|b| *b == b'\n')
            .unwrap()
            + first_nl
            + 1;
        let flip_at = second_nl + 20;
        bytes[flip_at] ^= 0xFF;
        std::fs::write(&path, &bytes).unwrap();
        let table = SsTable::open(&path, 1).unwrap();
        let err = table.get("k0000").unwrap_err();
        assert!(
            err.to_string().contains("checksum"),
            "corrupt block must report a checksum error, got: {err}"
        );
        // And a scan over the corrupt block errors too.
        assert!(table.scan_prefix("k00").is_err());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn v12_legacy_v1_file_still_opens() {
        // A hand-built V1 file (the exact V0.11 format): magic,
        // Bloom hex, one JSON line per entry.
        let dir = tmp_dir("legacy");
        let path = sstable_path(&dir, 1);
        let keys = ["a".to_string(), "b".to_string(), "c".to_string()];
        let filter = BloomFilter::from_keys(&keys);
        let mut text = String::new();
        text.push_str("ZENO-SSTABLE-1\n");
        text.push_str(&filter.to_hex());
        text.push('\n');
        text.push_str("{\"k\":\"a\",\"v\":\"1\"}\n");
        text.push_str("{\"k\":\"b\",\"v\":null}\n");
        text.push_str("{\"k\":\"c\",\"v\":\"3\"}\n");
        std::fs::write(&path, &text).unwrap();
        let table = SsTable::open(&path, 1).unwrap();
        assert_eq!(table.format_version(), 1);
        assert_eq!(table.get("a").unwrap(), Some(Some("1".to_string())));
        assert_eq!(table.get("b").unwrap(), Some(None));
        assert_eq!(table.get("c").unwrap(), Some(Some("3".to_string())));
        assert_eq!(table.get("nope").unwrap(), None);
        assert_eq!(table.len(), 3);
        assert_eq!(
            table.scan_prefix("").unwrap().len(),
            3,
            "legacy scan must see all entries"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn v12_open_holds_index_not_entries() {
        // 5000 entries of ~200 bytes: the file is ~1 MB, but
        // open must hold only index + Bloom + (empty) cache.
        let dir = tmp_dir("mem");
        let path = sstable_path(&dir, 1);
        let entries: Vec<(String, Option<String>)> = (0..5000)
            .map(|i| (format!("k{i:05}"), Some("v".repeat(200))))
            .collect();
        SsTable::write(&path, 1, &entries).unwrap();
        let file_len = std::fs::metadata(&path).unwrap().len();
        let table = SsTable::open(&path, 1).unwrap();
        let held = table.memory_bytes() as u64;
        assert!(
            held * 10 < file_len,
            "open held {held} bytes for a {file_len}-byte file — entries must not be loaded"
        );
        assert_eq!(table.get("k04242").unwrap(), Some(Some("v".repeat(200))));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn v12_empty_table_roundtrips() {
        let dir = tmp_dir("empty");
        let path = sstable_path(&dir, 1);
        SsTable::write(&path, 1, &[]).unwrap();
        let table = SsTable::open(&path, 1).unwrap();
        assert_eq!(table.format_version(), 3);
        assert_eq!(table.len(), 0);
        assert!(table.is_empty());
        assert_eq!(table.get("anything").unwrap(), None);
        assert!(table.iter_entries().unwrap().is_empty());
        let _ = std::fs::remove_dir_all(&dir);
    }

    // --- V0.12 review-fix (B1/M1) regression tests ----------------
    //
    // The reviewer proved, by flipping one byte at a time in a
    // V2 file, that the Bloom filter, the sparse index and
    // `max_txn` were unprotected routing metadata: each flip
    // read back as a silent "not found" (or a wrong next txn
    // id). The same flips in a V3 file must fail `open` loudly.

    /// Write a small V3 table and return its raw file bytes.
    fn v3_bytes(entries: &[(String, Option<String>)]) -> (PathBuf, PathBuf, Vec<u8>) {
        let dir = tmp_dir("fix-flip");
        let path = sstable_path(&dir, 1);
        SsTable::write(&path, 1, entries).unwrap();
        let bytes = std::fs::read(&path).unwrap();
        (dir, path, bytes)
    }

    fn sample_entries() -> Vec<(String, Option<String>)> {
        (0..100)
            .map(|i| (format!("k{i:04}"), Some(format!("v{i}"))))
            .collect()
    }

    /// Flip one hex digit inside the JSON string value that
    /// follows `marker` in the header line (line 2). Returns
    /// the byte offset flipped.
    fn flip_header_hex(bytes: &mut [u8], marker: &[u8]) -> usize {
        let start = bytes
            .windows(marker.len())
            .position(|w| w == marker)
            .expect("marker not found in header");
        let at = start + marker.len();
        // The value's first character must be a hex digit (a
        // Bloom hex char, or a digit of max_txn).
        assert!(
            bytes[at].is_ascii_hexdigit(),
            "expected a hex digit after marker, got {}",
            bytes[at] as char
        );
        bytes[at] = if bytes[at] == b'0' { b'1' } else { b'0' };
        at
    }

    #[test]
    fn v12fix_flipped_bloom_bit_fails_open_loudly() {
        let (dir, path, mut bytes) = v3_bytes(&sample_entries());
        // Bloom hex is the value of "bloom":"..." in the header.
        flip_header_hex(&mut bytes, b"\"bloom\":\"");
        std::fs::write(&path, &bytes).unwrap();
        let err = SsTable::open(&path, 1).unwrap_err();
        assert!(
            err.to_string().contains("header checksum"),
            "flipped Bloom bit must fail open with a header-checksum error, got: {err}"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn v12fix_flipped_max_txn_fails_open_loudly() {
        let (dir, path, mut bytes) = v3_bytes(&sample_entries());
        flip_header_hex(&mut bytes, b"\"max_txn\":");
        std::fs::write(&path, &bytes).unwrap();
        let err = SsTable::open(&path, 1).unwrap_err();
        assert!(
            err.to_string().contains("header checksum"),
            "flipped max_txn must fail open with a header-checksum error, got: {err}"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn v12fix_flipped_index_first_key_fails_open_loudly() {
        let (dir, path, mut bytes) = v3_bytes(&sample_entries());
        // The sparse index is the last line: flip the first
        // block's `first` key ('k' -> 'j' keeps it a valid
        // JSON string, so only the index CRC can catch it).
        let pos = bytes
            .windows(b"\"first\":\"".len())
            .rposition(|w| w == b"\"first\":\"")
            .expect("index first key not found");
        let at = pos + b"\"first\":\"".len();
        assert_eq!(bytes[at], b'k');
        bytes[at] = b'j';
        std::fs::write(&path, &bytes).unwrap();
        let err = SsTable::open(&path, 1).unwrap_err();
        assert!(
            err.to_string().contains("index checksum"),
            "flipped index first key must fail open with an index-checksum error, got: {err}"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn v12fix_crafted_header_overflow_is_error_not_panic() {
        // Reviewer M1 repro: index_offset=100,
        // index_len=u64::MAX-... — debug must not panic on the
        // addition, release must not wrap, and neither may
        // try to allocate index_len bytes. Built on a legacy
        // V2 file so no header checksum stands between the
        // crafted numbers and the checked addition.
        let dir = tmp_dir("fix-overflow");
        let entries = sample_entries();
        let path = write_legacy_v2_file(&dir, 1, &entries);
        let bytes = std::fs::read(&path).unwrap();
        // Rewrite the header line with the crafted numbers,
        // keeping the magic line and the rest of the file.
        let first_nl = bytes.iter().position(|b| *b == b'\n').unwrap();
        let second_nl = bytes[first_nl + 1..]
            .iter()
            .position(|b| *b == b'\n')
            .unwrap()
            + first_nl
            + 1;
        let header: serde_json::Value =
            serde_json::from_slice(&bytes[first_nl + 1..second_nl]).unwrap();
        let mut obj = header.as_object().unwrap().clone();
        obj.insert("index_offset".to_string(), serde_json::Value::from(100u64));
        obj.insert(
            "index_len".to_string(),
            serde_json::Value::from(18446744073709551565u64),
        );
        let new_header = serde_json::to_string(&obj).unwrap();
        let mut crafted = bytes[..=first_nl].to_vec();
        crafted.extend_from_slice(new_header.as_bytes());
        crafted.extend_from_slice(&bytes[second_nl..]);
        std::fs::write(&path, &crafted).unwrap();
        // Must be an Err (overflow), not a panic (exit 101)
        // and not a successful open.
        let err = SsTable::open(&path, 1).unwrap_err();
        assert!(
            err.to_string().contains("overflow"),
            "crafted header must error on the overflowing addition, got: {err}"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn v12fix_huge_entry_count_is_error_not_huge_alloc() {
        // Same M1 family: `entries` in the header claims
        // billions of entries in a 3 KiB file. Open must
        // reject the header instead of pre-allocating for it
        // (see `iter_entries`' capped reservation too).
        let dir = tmp_dir("fix-huge-count");
        let path = sstable_path(&dir, 1);
        SsTable::write(&path, 1, &sample_entries()).unwrap();
        let bytes = std::fs::read(&path).unwrap();
        let first_nl = bytes.iter().position(|b| *b == b'\n').unwrap();
        let second_nl = bytes[first_nl + 1..]
            .iter()
            .position(|b| *b == b'\n')
            .unwrap()
            + first_nl
            + 1;
        let header: serde_json::Value =
            serde_json::from_slice(&bytes[first_nl + 1..second_nl]).unwrap();
        let mut obj = header.as_object().unwrap().clone();
        obj.insert(
            "entries".to_string(),
            serde_json::Value::from(18446744073709551615u64),
        );
        // The header checksum would also fail — but the
        // count bound is checked first, so the error must
        // name the impossible count, not the checksum.
        let new_header = serde_json::to_string(&obj).unwrap();
        let mut crafted = bytes[..=first_nl].to_vec();
        crafted.extend_from_slice(new_header.as_bytes());
        crafted.extend_from_slice(&bytes[second_nl..]);
        std::fs::write(&path, &crafted).unwrap();
        let err = SsTable::open(&path, 1).unwrap_err();
        assert!(
            err.to_string().contains("entries"),
            "huge entry count must be rejected as impossible, got: {err}"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Assemble a V2 file (the exact format the first V0.12
    /// build wrote: magic `ZENO-SSTABLE-2`, header version 2,
    /// NO header/index checksums) from `entries`, using the
    /// same block builder the writer uses.
    fn write_legacy_v2_file(dir: &Path, id: u64, entries: &[(String, Option<String>)]) -> PathBuf {
        let path = sstable_path(dir, id);
        let keys: Vec<String> = entries.iter().map(|(k, _)| k.clone()).collect();
        let filter = BloomFilter::from_keys(&keys);
        let (blocks, firsts) = build_blocks(entries, DEFAULT_BLOCK_SIZE).unwrap();
        let blocks_len: u64 = blocks.iter().map(|b| b.len() as u64).sum();
        let magic_len = (V2_MAGIC.len() + 1) as u64;
        let mut header_len: u64 = 128;
        let (header, index) = loop {
            let mut index_entries: Vec<BlockIndexEntry> = Vec::with_capacity(blocks.len());
            let mut offset = magic_len + header_len;
            for (i, block) in blocks.iter().enumerate() {
                index_entries.push(BlockIndexEntry {
                    first: firsts[i].clone(),
                    offset,
                    len: block.len() as u64,
                    crc: crc32(block),
                });
                offset += block.len() as u64;
            }
            let index_text = serde_json::to_string(&index_entries).unwrap();
            let header_candidate = HeaderV2 {
                version: LEGACY_V2_VERSION,
                block_size: DEFAULT_BLOCK_SIZE,
                blocks: blocks.len(),
                entries: entries.len(),
                bloom: filter.to_hex(),
                index_offset: magic_len + header_len + blocks_len,
                index_len: index_text.len() as u64,
                max_txn: Some(0),
                header_crc: None,
                index_crc: None,
            };
            let header_text = serde_json::to_string(&header_candidate).unwrap();
            let new_len = (header_text.len() + 1) as u64;
            if new_len == header_len {
                break (header_text, index_text);
            }
            header_len = new_len;
        };
        let mut out = Vec::new();
        out.extend_from_slice(format!("{V2_MAGIC}\n").as_bytes());
        out.extend_from_slice(format!("{header}\n").as_bytes());
        for block in &blocks {
            out.extend_from_slice(block);
        }
        out.extend_from_slice(format!("{index}\n").as_bytes());
        std::fs::write(&path, &out).unwrap();
        path
    }

    #[test]
    fn v12fix_legacy_v2_file_still_opens() {
        // A V2 file written by the first V0.12 build (no
        // header/index checksums) must still open and read —
        // the V3 format change does not strand V0.12 data.
        // Its `max_txn` is trusted only structurally (no
        // checksum covers it), which the docs state plainly.
        let dir = tmp_dir("fix-legacy-v2");
        let entries = sample_entries();
        let path = write_legacy_v2_file(&dir, 1, &entries);
        let table = SsTable::open(&path, 1).unwrap();
        assert_eq!(table.format_version(), 2);
        assert_eq!(table.get("k0042").unwrap(), Some(Some("v42".to_string())));
        assert_eq!(table.get("k9999").unwrap(), None);
        assert_eq!(table.iter_entries().unwrap(), entries);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn v12fix_legacy_v2_unsorted_index_is_rejected() {
        // Structural validation applies to V2 too: swap two
        // blocks' `first` keys in the index (keeping the JSON
        // valid) and open must refuse the file.
        let dir = tmp_dir("fix-legacy-v2-unsorted");
        let entries: Vec<(String, Option<String>)> = (0..500)
            .map(|i| (format!("k{i:04}"), Some(format!("v{i}"))))
            .collect();
        let path = write_legacy_v2_file(&dir, 1, &entries);
        let mut bytes = std::fs::read(&path).unwrap();
        // The index starts at the header's `index_offset`
        // (blocks hold binary data, so no newline search can
        // find the index line — it may contain 0x0A bytes).
        let first_nl = bytes.iter().position(|b| *b == b'\n').unwrap();
        let second_nl = bytes[first_nl + 1..]
            .iter()
            .position(|b| *b == b'\n')
            .unwrap()
            + first_nl
            + 1;
        let header: serde_json::Value =
            serde_json::from_slice(&bytes[first_nl + 1..second_nl]).unwrap();
        let index_offset = header["index_offset"].as_u64().unwrap() as usize;
        let index_len = header["index_len"].as_u64().unwrap() as usize;
        let index_line =
            String::from_utf8(bytes[index_offset..index_offset + index_len].to_vec()).unwrap();
        let mut idx: Vec<serde_json::Value> = serde_json::from_str(&index_line).unwrap();
        assert!(idx.len() > 1, "need >1 block for this test");
        let first0 = idx[0]["first"].as_str().unwrap().to_string();
        let first1 = idx[1]["first"].as_str().unwrap().to_string();
        idx[0]["first"] = serde_json::Value::String(first1);
        idx[1]["first"] = serde_json::Value::String(first0);
        let new_index = serde_json::to_string(&idx).unwrap();
        // Keep the byte length identical so offsets stay
        // valid: the two first keys have the same length
        // ("k0000" vs "k01xx" — both 5 chars).
        assert_eq!(new_index.len(), index_line.len());
        bytes.splice(index_offset..index_offset + index_len, new_index.bytes());
        std::fs::write(&path, &bytes).unwrap();
        let err = SsTable::open(&path, 1).unwrap_err();
        assert!(
            err.to_string().contains("not sorted"),
            "unsorted legacy V2 index must be rejected, got: {err}"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn v12fix_write_rename_failure_removes_tmp() {
        // m4: if the rename onto the final name fails, no
        // `.tmp` file may be left behind. Renaming a file
        // onto an existing (empty) directory fails on Linux,
        // which is the failure this test drives.
        let dir = tmp_dir("fix-rename-fail");
        let path = sstable_path(&dir, 1);
        std::fs::create_dir(&path).unwrap();
        let tmp_path = PathBuf::from(format!("{}.tmp", path.display()));
        let err = SsTable::write(&path, 1, &sample_entries()).unwrap_err();
        assert!(
            !tmp_path.exists(),
            "a failed rename must not leave {tmp_path:?} behind (write failed with: {err})"
        );
        // And the directory at the final name is untouched.
        assert!(path.is_dir());
        let _ = std::fs::remove_dir_all(&dir);
    }
}
