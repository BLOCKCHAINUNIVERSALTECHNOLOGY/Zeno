// config.rs — V0.13 engine configuration.
//
// Every V0.13 knob is an environment variable (and, where the CLI
// offers one, a flag that sets the same variable before the engine
// opens — see `main.rs`). Defaults are always the SAFE choice:
// sync durability, background flush on, levelled compaction.
// Nothing here is a speed claim: the numbers each knob produces
// are in `docs/BENCHMARKS.md`, measured, not promised.
//
//   ZENO_SYNC_MODE            "sync" (default) or "async"
//   ZENO_GROUP_COMMIT_MS      group-commit window, milliseconds (default 0)
//   ZENO_GROUP_COMMIT_MAX     max records per fsync group (default 64)
//   ZENO_MEMTABLE_LIMIT       memtable entries before a flush (default 64)
//   ZENO_MEMTABLE_MB          memtable bytes before a flush (default 0 = off)
//   ZENO_BACKGROUND_FLUSH     "1" (default) or "0"
//   ZENO_MAX_PENDING_FLUSHES  backpressure: background flushes allowed
//                             in flight at once (default 2)
//   ZENO_COMPACTION_POLICY    "levelled" (default) or "tiered"
//
// What each knob actually does — and what it does NOT do — is in
// the README "V0.13" section. The short version:
// * sync mode acks a write only after its WAL fsync. Async mode
//   acks after the write reaches the OS page cache and fsyncs in
//   the background every ZENO_GROUP_COMMIT_MS (default: on flush
//   / shutdown only when the window is 0); a process crash can
//   lose async-acked writes. Never use async for data you care
//   about.
// * Group commit, in this version, batches the records of ONE
//   call into ONE fsync: a single `put` writes its write record
//   + commit record and fsyncs once (V0.12 did two fsyncs), and
//   `put_batch` / a multi-row autocommit writes N writes + one
//   commit record and fsyncs once for the whole group. The window
//   does NOT batch across concurrent clients yet: the engine
//   still sits behind one global lock, so two clients' puts can
//   never be in flight at the same time for a window to collect
//   them (see README "Group commit" — the limit is stated there,
//   not hidden). Cross-client window batching needs the lock
//   rework listed as V1 work in `docs/V1-READINESS.md`.
// * ZENO_GROUP_COMMIT_MAX caps how many records one fsync group
//   may hold: a `put_batch` larger than the cap is split into
//   several groups, each fsynced separately, and every write is
//   acked only after ITS group's fsync returns.

/// Durability of a write acknowledgement (V0.13).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SyncMode {
    /// Ack only after the write's WAL fsync. Default, always safe.
    Sync,
    /// Ack after the write reaches the OS; fsync happens in the
    /// background (every `group_commit_window_ms`, or on flush /
    /// shutdown when the window is 0). A crash can lose acked
    /// writes. Documented in the README; never the default.
    Async,
}

/// Which compaction strategy `compact()` uses (V0.13).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompactionPolicy {
    /// Merge every live SSTable (L0 + L1) into one new L1 table.
    /// Tombstones are dropped: this is the bottom level, so no
    /// older version survives below. Default — chosen on the
    /// measured numbers in `docs/BENCHMARKS.md`.
    Levelled,
    /// Merge only the L0 tables into one new L0 table; the L1
    /// table is left alone. Tombstones are KEPT (an older version
    /// may still live in L1 below), so a tiered compact rewrites
    /// less but leaves more tables behind for reads to check.
    Tiered,
}

/// The whole V0.13 configuration, in one place.
#[derive(Debug, Clone, Copy)]
pub struct EngineConfig {
    pub sync_mode: SyncMode,
    /// Group-commit window in milliseconds. Real effect today:
    /// the async-mode background fsync interval (0 = fsync only
    /// on flush / shutdown). In sync mode the window does not
    /// collect across clients (one global lock — see the module
    /// docs); a non-zero value in sync mode warns loudly on
    /// stderr at open, because it does nothing there at all.
    pub group_commit_window_ms: u64,
    /// Max WAL records in one fsync group (default 64). A larger
    /// `put_batch` is split into groups of at most this size.
    pub group_commit_max_batch: usize,
    /// Memtable entries that trigger a (background) flush.
    pub memtable_limit_entries: usize,
    /// Memtable bytes that trigger a (background) flush, counted
    /// as key + value bytes of the buffered chains (approximate:
    /// envelope overhead is not counted). 0 = no byte limit.
    pub memtable_limit_bytes: usize,
    /// Flush the memtable in a background thread (default true).
    /// False restores the V0.12 behaviour: the write that fills
    /// the memtable blocks until the flush finishes.
    pub background_flush: bool,
    /// How many background flushes may be in flight at once
    /// before a write blocks waiting for one to finish
    /// (backpressure — data is never dropped, only slowed).
    pub max_pending_flushes: usize,
    /// Compaction strategy for `compact()`.
    pub compaction_policy: CompactionPolicy,
}

impl Default for EngineConfig {
    fn default() -> Self {
        Self {
            sync_mode: SyncMode::Sync,
            group_commit_window_ms: 0,
            group_commit_max_batch: 64,
            memtable_limit_entries: crate::memtable::FLUSH_THRESHOLD,
            memtable_limit_bytes: 0,
            background_flush: true,
            max_pending_flushes: 2,
            compaction_policy: CompactionPolicy::Levelled,
        }
    }
}

fn env_usize(name: &str, default: usize) -> usize {
    match std::env::var(name) {
        Ok(v) => match v.parse::<usize>() {
            Ok(n) if n > 0 => n,
            Ok(_) => {
                eprintln!(
                    "warning: {name}={v:?} must be a number greater than 0; using default {default}"
                );
                default
            }
            Err(_) => {
                eprintln!("warning: {name}={v:?} is not a number; using default {default}");
                default
            }
        },
        Err(_) => default,
    }
}

fn env_u64(name: &str, default: u64) -> u64 {
    match std::env::var(name) {
        Ok(v) => match v.parse::<u64>() {
            Ok(n) => n,
            Err(_) => {
                eprintln!("warning: {name}={v:?} is not a number; using default {default}");
                default
            }
        },
        Err(_) => default,
    }
}

impl EngineConfig {
    /// Read the configuration from the environment (see the
    /// module docs for the variable names). Unparsable values
    /// fall back to the default — loudly, on stderr, so a typo
    /// is visible instead of silently changing durability.
    pub fn from_env() -> Self {
        let mut cfg = Self::default();
        if let Ok(v) = std::env::var("ZENO_SYNC_MODE") {
            match v.to_ascii_lowercase().as_str() {
                "sync" => cfg.sync_mode = SyncMode::Sync,
                "async" => cfg.sync_mode = SyncMode::Async,
                other => eprintln!(
                    "warning: ZENO_SYNC_MODE={other:?} is not 'sync' or 'async'; using 'sync' (the safe default)"
                ),
            }
        }
        cfg.group_commit_window_ms = env_u64("ZENO_GROUP_COMMIT_MS", 0);
        // M2 (V0.13 review): in sync mode the window is inert —
        // it only sets the async-mode background fsync interval,
        // and sync mode fsyncs every group already — so a
        // non-zero value here is almost certainly a typo or a
        // misunderstanding, and it must be said loudly instead
        // of silently accepted.
        if cfg.sync_mode == SyncMode::Sync && cfg.group_commit_window_ms > 0 {
            eprintln!(
                "warning: ZENO_GROUP_COMMIT_MS={} has no effect in sync mode \
                 (sync mode fsyncs every group already; the window is only the \
                 async-mode background fsync interval) — ignoring it",
                cfg.group_commit_window_ms
            );
        }
        cfg.group_commit_max_batch = env_usize("ZENO_GROUP_COMMIT_MAX", 64);
        cfg.memtable_limit_entries =
            env_usize("ZENO_MEMTABLE_LIMIT", crate::memtable::FLUSH_THRESHOLD);
        cfg.memtable_limit_bytes = match std::env::var("ZENO_MEMTABLE_MB") {
            Ok(v) => match v.parse::<usize>() {
                Ok(mb) => mb.saturating_mul(1024 * 1024),
                Err(_) => {
                    eprintln!(
                        "warning: ZENO_MEMTABLE_MB={v:?} is not a number; using no byte limit (0)"
                    );
                    0
                }
            },
            Err(_) => 0,
        };
        if let Ok(v) = std::env::var("ZENO_BACKGROUND_FLUSH") {
            match v.as_str() {
                "0" | "false" | "off" => cfg.background_flush = false,
                "1" | "true" | "on" => cfg.background_flush = true,
                other => eprintln!(
                    "warning: ZENO_BACKGROUND_FLUSH={other:?} is not 0/1; using background flush (the default)"
                ),
            }
        }
        cfg.max_pending_flushes = env_usize("ZENO_MAX_PENDING_FLUSHES", 2);
        if let Ok(v) = std::env::var("ZENO_COMPACTION_POLICY") {
            match v.to_ascii_lowercase().as_str() {
                "levelled" => cfg.compaction_policy = CompactionPolicy::Levelled,
                "tiered" => cfg.compaction_policy = CompactionPolicy::Tiered,
                other => eprintln!(
                    "warning: ZENO_COMPACTION_POLICY={other:?} is not 'levelled' or 'tiered'; using 'levelled' (the default)"
                ),
            }
        }
        cfg
    }

    /// One line describing the effective configuration, for
    /// `stats` and the bench header — so a number is never
    /// separated from the config that produced it.
    pub fn describe(&self) -> String {
        format!(
            "sync_mode={} group_commit_ms={} group_commit_max={} memtable_limit={} entries / {} bytes background_flush={} max_pending_flushes={} compaction={}",
            match self.sync_mode {
                SyncMode::Sync => "sync",
                SyncMode::Async => "async",
            },
            self.group_commit_window_ms,
            self.group_commit_max_batch,
            self.memtable_limit_entries,
            self.memtable_limit_bytes,
            self.background_flush,
            self.max_pending_flushes,
            match self.compaction_policy {
                CompactionPolicy::Levelled => "levelled",
                CompactionPolicy::Tiered => "tiered",
            },
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_are_the_safe_choice() {
        let cfg = EngineConfig::default();
        assert_eq!(cfg.sync_mode, SyncMode::Sync);
        assert!(cfg.background_flush);
        assert_eq!(cfg.compaction_policy, CompactionPolicy::Levelled);
        assert_eq!(cfg.group_commit_max_batch, 64);
        assert_eq!(cfg.max_pending_flushes, 2);
    }

    #[test]
    fn describe_names_every_knob() {
        let text = EngineConfig::default().describe();
        for knob in [
            "sync_mode=sync",
            "group_commit_ms=0",
            "compaction=levelled",
            "background_flush=true",
        ] {
            assert!(text.contains(knob), "describe() missing {knob}: {text}");
        }
    }
}
