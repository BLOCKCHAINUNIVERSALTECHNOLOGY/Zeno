# Zeno benchmarks — versioned baseline

This file is the versioned record of Zeno's own measurements.
Every number here was measured by `zeno bench` (release build)
on the machine below, with the exact command given. A later
version re-runs the same command on the same kind of machine
and compares against THESE numbers — if the numbers move, the
question is always "did Zeno get faster, or did the setup
change?", and this file exists so the answer is checkable.

No number here is a claim about any other database. There is
no PostgreSQL / MongoDB comparison in this file, because
neither is installed in this sandbox (see "Comparison" below).
Any comparison number would be invented.

## V3 format note (V0.12 review fix)

The numbers below were measured with the first V0.12 format
(V2, `ZENO-SSTABLE-2`). After review, the writer was changed
to V3 (`ZENO-SSTABLE-3`): one CRC32 over the header and one
over the sparse index, verified at open. The bench was NOT
re-run after that change, and no number here was updated to
claim otherwise: the added cost is two CRC32 passes over the
header + index bytes at open (kilobytes for ordinary tables;
~9 MB of index for the 200,000-block table below), which is
small next to the measured open times, but it was not
measured, so it is stated as unmeasured, not as zero. V2
files still open (legacy path) and are rewritten as V3 by
the next flush/compaction — see README "SSTable format".

## Machine and method

- Machine (both runs): Linux x86_64, AMD EPYC 9D25 126-Core
  Processor, 4 CPUs available to the sandbox, 7.7 GiB RAM
  (cgroup limit ~6 GiB), `/home` on a 150 GB disk.
- **`/tmp` is a 512 MB tmpfs (RAM-backed).** `zeno bench`
  uses a fresh temp dir under `/tmp`, so the basic bench
  numbers below are **tmpfs numbers, not real-disk numbers**:
  `fsync` on tmpfs is nearly free, which is why an autocommit
  `put` (2 WAL fsyncs) still measures tens of thousands of
  ops/s. The big-dataset section deliberately lives on the
  real disk (`bench-data/`, under `/home`) instead.
  `/proc/self/io` reported `read 0 / wrote 0` during the
  large-write phase — the kernel had not written back the
  page cache in that window — so those counters are reported
  as observed, not as a per-operation disk cost.
- Build: `cargo build --release` (opt-level 2), Zeno 0.12.0
  (and 0.11.0 for the baseline table).
- Command: `./target/release/zeno bench --rows 100,1000,10000`
  (full run — the V0.12 sections included). `--quick` runs
  only the row-count section.
- Method: warmup 100 puts + 100 gets, then 3 measured runs
  per row count; the reported numbers are the median of the
  3 runs. Latencies are per-operation (`Instant` around each
  call), reported as median / p95 / p99 / mean — never an
  average alone. Random orders use a fixed seed (xorshift64),
  so the "random" workloads are reproducible run to run.
- `mmap` is NOT used: reads are plain file I/O (`read_at`
  on the SSTable file). No mmap experiment was run — the
  task asked not to assume mmap is faster, and it was not
  tried at all, so there is nothing to report about it.

## Comparison with PostgreSQL / MongoDB

Not run. Checked 2026-11-16 in this sandbox:

- `which psql postgres mongod mongo` finds nothing.
- `ls /usr/lib/postgresql` — no such directory.

No install was attempted (per the task). Zeno-only numbers
follow; no comparison is claimed anywhere.

## V0.11 baseline (2026-11-16, same machine, release)

`zeno bench --rows 100,1000,10000`, Zeno 0.11.0 (V1 text
SSTables, fully loaded into memory on open). No p99 was
reported in V0.11 — the bench did not measure it yet.

| workload | rows | ops/s | median µs | p95 µs | mean µs |
|---|---|---|---|---|---|
| KV put | 100 | 82,893 | 6.8 | 9.3 | 11.7 |
| KV get | 100 | 511,472 | 1.6 | 1.8 | 1.6 |
| table insert | 100 | 29,275 | 25.2 | 42.1 | 34.0 |
| KV put | 1000 | 63,031 | 8.1 | 12.6 | 15.5 |
| KV get | 1000 | 296,154 | 2.7 | 5.0 | 3.0 |
| table insert | 1000 | 25,048 | 29.0 | 47.8 | 39.8 |
| KV put | 10000 | 27,902 | 18.1 | 29.6 | 35.5 |
| KV get | 10000 | 68,667 | 13.1 | 19.2 | 14.2 |
| table insert | 10000 | 8,051 | 66.3 | 129.9 | 124.0 |

Full scans (V0.11): 100 rows in 0.3 ms (3.3 µs/row);
1000 rows in 7.3 ms (7.3 µs/row); 10000 rows in 501.3 ms
(50.1 µs/row).

## V0.12 numbers (2026-11-16, same machine, release)

Second of two runs (see "Run-to-run variance" — the first
run's small-put throughput differed; medians were stable).

| workload | rows | ops/s | median µs | p95 µs | p99 µs | mean µs |
|---|---|---|---|---|---|---|
| KV put | 100 | 60,660 | 7.1 | 11.3 | 63.7 | 16.1 |
| KV get | 100 | 235,311 | 1.8 | 3.5 | 58.9 | 3.8 |
| table insert | 100 | 25,203 | 25.6 | 38.9 | 599.7 | 39.5 |
| KV put | 1000 | 45,601 | 8.4 | 19.0 | 623.8 | 21.4 |
| KV get | 1000 | 144,789 | 3.4 | 21.2 | 61.8 | 6.5 |
| table insert | 1000 | 22,476 | 28.9 | 47.9 | 812.7 | 44.3 |
| KV put | 10000 | 19,568 | 20.4 | 38.0 | 1,346.2 | 50.7 |
| KV get | 10000 | 42,826 | 17.5 | 53.3 | 96.9 | 22.8 |
| table insert | 10000 | 8,317 | 66.5 | 108.7 | 3,035.2 | 120.1 |

Full scans (V0.12): 100 rows in 0.7 ms (7.0 µs/row);
1000 rows in 11.0 ms (11.0 µs/row); 10000 rows in 507.2 ms
(50.7 µs/row).

**V0.11 vs V0.12, read honestly:** medians are close
(put 18.1 → 20.4 µs at 10,000 rows; get 13.1 → 17.5 µs),
but throughput is lower (put 27,902 → 19,568 ops/s; get
68,667 → 42,826 ops/s at 10,000 rows) and p99 is much
worse (put p99 1,346 µs, insert p99 3,035 µs). The p99
spikes are memtable-flush stalls: the memtable flushes
every 64 entries, and a V2 flush costs more than a V1
flush (block assembly + two CRC32 passes + sparse-index
JSON + fsync). V0.12 trades raw small-op throughput for
bounded open memory and checksums — the memory win is
below; the throughput cost is here, not hidden.

## V0.12 sections (same run as the table above)

### Value sizes (n=5000, shuffled order)

| workload | ops/s | median µs | p95 µs | p99 µs |
|---|---|---|---|---|
| put random, ~60 B values | 13,872 | 33.1 | 47.7 | 2,256.0 |
| get random, ~60 B values | 26,578 | 33.3 | 66.2 | 102.2 |
| put random, 4 KiB values | 6,257 | 45.3 | 71.3 | 7,083.9 |
| get random, 4 KiB values | 11,578 | 82.7 | 101.6 | 123.1 |

### Sequential vs random reads (n=5000, small values)

| workload | ops/s | median µs | p95 µs | p99 µs |
|---|---|---|---|---|
| get sequential | 25,180 | 38.2 | 56.1 | 67.5 |
| get random | 25,245 | 38.1 | 58.8 | 67.3 |

Sequential and random read identically here. That is not a
mistake in the measurement: the cost is dominated by the
per-SSTable Bloom-filter checks (the bench dir holds ~1500
tiny SSTables by this point — one per 64-entry flush), not
by block locality. Compaction collapses them (see the
concurrency numbers below, which run after a compaction).

### Mixed read/write (80% get / 20% put, n=5000 ops)

**21,249 ops/s, median 39.2 µs, p95 60.1 µs, p99 70.4 µs.**

### Full scan (prefix scan, 5000 rows)

5000 rows in 218.7 ms (43.7 µs/row).

### Block size: 4 KiB vs 64 KiB (n=20000, ~200-byte values)

Cold cache (a fresh cache per table), 2000 random reads,
plus a full scan of each table.

| block size | blocks | file bytes | random get ops/s | median µs | p95 µs | p99 µs | full scan |
|---|---|---|---|---|---|---|---|
| 4 KiB | 1177 | 4,819,641 | 45,011 | 2.6 | 48.4 | 57.3 | 13.8 ms |
| 64 KiB | 72 | 4,745,068 | 39,737 | 1.5 | 3.1 | 651.3 | 6.0 ms |

**Verdict: the default stays 4 KiB.** The 64 KiB table wins
median (1.5 vs 2.6 µs), p95 (3.1 vs 48.4 µs) and the full
scan (6.0 vs 13.8 ms) — one 64 KiB block load serves ~300
entries, so after the first ~72 loads nearly every read
hits the cache. But a COLD 64 KiB block load costs ~650 µs
(p99) and reads 16x more bytes than a small point read
needs, so 4 KiB wins throughput (45,011 vs 39,737 ops/s)
and p99 (57.3 vs 651.3 µs) on point reads. The default
(`DEFAULT_BLOCK_SIZE = 4096` in `src/sstable.rs`) was
chosen on these numbers, not guessed; the file sizes are
nearly identical (the 64 KiB file is 1.6% smaller).
Run 1 agreed (4 KiB: 45,453 ops/s, p99 54.0 µs; 64 KiB:
34,281 ops/s, p99 647.9 µs).

### Recovery and compaction (20,000 keys x 1 KiB)

- Write: 20,000 keys x 1 KiB (19.7 MiB logical) in 1.8 s,
  flushed; dir 73,417,278 bytes (includes all earlier
  sections' data, not just this phase).
- **Recovery (reopen): open took 25.0 ms** for 1540
  SSTables / 98,516 entries / 63,844,789 disk bytes; RSS
  before reopen 59.1 MiB, after reopen 59.1 MiB (flat);
  key `big:k00000` verified after reopen. Open loads only
  headers + Bloom filters + sparse indexes (2,737,779
  bytes in memory vs 63,844,789 on disk).
- **Compaction: deleted 5,000 keys in 0.6 s, compact took
  1.9 s** (1 SSTable remains, 69,300 entries); dir
  59,936,605 bytes after compact. For comparison, V0.11
  compacted the same-shaped 55 MB dataset in ~0.6 s —
  V0.12 compaction is ~3x slower (checksums + block
  assembly; the first build's bitwise CRC32 was worse at
  2.7 s, the table-driven CRC in this build is 1.9 s).

### Write amplification (isolated)

20,000 keys x 1 KiB, fresh directory, flush + compact:
dir 23,484,394 bytes / logical 20,680,000 bytes = **1.14x**.
Method note: the numerator holds the SSTable (values +
MVCC envelopes + Bloom filter + sparse index + block
checksums) plus manifest + meta.json; the WAL is cleared
by the flush, so ~0 after compact. An earlier draft
measured this against the whole bench dir and reported
2.90x — that was wrong (it blamed this phase for every
earlier section's data) and was fixed by isolating the
measurement.

### Concurrent clients (threads sharing one engine)

Each client does 2000 random gets; the engine sits behind
one Mutex, so this measures lock contention, not true
parallelism.

| clients | total ops/s | per-client ops/s |
|---|---|---|
| 1 | 59,759 | 59,759 |
| 4 | 66,276 | 16,569 |
| 16 | 78,427 | 4,902 |

Total throughput is flat (59.8k → 78.4k) while
per-client throughput collapses — exactly what a single
global lock predicts. (Run 1: 61,350 / 74,288 / 73,316.)

## Open memory: before vs after (same logical data)

Same dataset both times: 50,000 keys x 1 KiB values,
compacted into one ~55–59 MB SSTable; measured with
`zeno get` / `zeno stats` in a fresh process
(`resource.getrusage`, max RSS), release build.

| | V0.11 (V1 text SSTable) | V0.12 (V2 blocked SSTable) |
|---|---|---|
| open + `get` time | 0.24 s | 0.010 s |
| process max RSS | 65.2 MiB | 11.1–11.5 MiB |
| SSTable bytes in memory (`stats`) | ~55 MB (whole table) | 833,604 bytes |
| SSTable bytes on disk | 57,338,910 | 58,865,096 |

V0.11 loaded the whole SSTable on open; V0.12 loads the
header + Bloom filter + sparse index (833 KiB here) and
one 4 KiB block per read through the 32 MiB block cache.
The V0.12 dataset was regenerated with the same logical
data (the V0.11 binary no longer exists in this build, so
the V0.11 file itself could not be re-measured — the
V0.11 row above is the number measured before the change,
same keys, same value size, same machine).

## Biggest dataset measured (real disk)

200,000 keys x 4 KiB values, one V2 SSTable, built directly
with `examples/gen_big_sstable.rs` (see the method note
below), on the real disk under `bench-data/big-200k`:

- **Logical data: 819,200,000 bytes** (200,000 x 4,096).
- **On disk: 840,922,112 bytes** (~802 MiB), 1 SSTable,
  200,000 blocks (a 4 KiB value fills a 4 KiB block, so one
  record per block here), built in **24.4 s** total
  (1.3 s to build the entries, 23.0 s to write the file).
- **Open: `zeno stats` in 114 ms wall, child max RSS
  34.1 MiB** (fresh process, release build, includes
  process start). `stats` reports **9,000,256 bytes held
  in memory (sparse index + Bloom) vs 840,922,112 bytes
  on disk — 93x smaller.**
- **Point reads** (fresh process each, open included):
  first key `big:k000000` 120 ms, middle `big:k100000`
  117 ms, last `big:k199999` 118 ms — all correct 4 KiB
  values; a missing key (`big:k999999`) correctly reports
  not found. The ~115 ms is dominated by the open (parsing
  the 200,000-entry JSON sparse index + Bloom filter);
  the block read itself is one 4 KiB read.
- **What V0.11 would have needed:** by construction V0.11
  loaded the whole SSTable on open — ~841 MB of values
  plus per-entry overhead, over 1 GiB RSS for this table.
  That was not re-measured (no V0.11 binary exists in
  this build), so it is stated as a construction fact,
  not a measurement. The measured V0.11-vs-V0.12
  comparison is the 55 MB one above (65.2 MiB vs
  11.1–11.5 MiB RSS).

**Method note — why the table was built directly:** the
first attempt wrote 200,000 keys through the normal
autocommit `put` path and was stopped after ~6 minutes
at ~12,000 keys: on this real disk each autocommit put
costs 2 WAL fsyncs at ~30 ms each (~33 puts/s), so the
put path alone would have taken over an hour. The direct
write uses `SsTable::write_with_options` once (one file,
one fsync) with plain legacy values, which decode as one
`xmin = 0` version and read back normally through the
engine — verified above by the three `get` runs. The
directory is completed with a real `sst-manifest.json`
naming the table. What this does NOT measure: put
throughput on a real disk at this size, and a compaction
of an 841 MB table (compaction still materialises the
merged map in memory — a pre-existing limit).

> **Still not larger than RAM.** The sandbox has ~6 GiB
> of RAM (cgroup limit) and this dataset is 841 MB, so
> no true >RAM dataset was measured. The open-memory
> property it proves (open loads index + Bloom + cache,
> not entries) does not depend on the dataset being
> bigger than RAM — the 55 MB and 841 MB measurements
> both show memory flat while the file grows — but the
> honest statement is: **no >RAM dataset was measured.**

## Run-to-run variance

The same command twice, back to back:

- KV put, rows=100: 37,488 ops/s (run 1) vs 60,660 (run 2).
- KV put, rows=1000: 41,220 vs 45,601. KV put, rows=10000:
  22,853 vs 19,568.
- Random put, small values: 7,839 vs 13,872 ops/s.
- Medians were stable (put rows=10000: 19.6 vs 20.4 µs;
  get rows=10000: 17.2 vs 17.5 µs); throughput varies
  ~2x run to run on this shared-CPU sandbox. Treat any
  single throughput number as ±2x; medians are the
  stabler comparison.

## What is NOT in this file

- No PostgreSQL / MongoDB numbers (not installed, not
  attempted — see above).
- No mmap numbers (not tried).
- No claim that V0.12 is "faster": on small ops it is
  measurably slower than V0.11 (see the comparison table),
  and compaction is ~3x slower. What V0.12 is, measurably,
  is: open memory is ~70x smaller for a 55 MB SSTable,
  reopen takes 25 ms for 1540 SSTables, and every block
  read is checksum-verified.
