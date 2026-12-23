use std::cmp::Ordering;

use crate::error::{Error, Result};

/// Configuration options for opening a [`crate::Engine`].
#[derive(Debug, Clone)]
pub struct Options {
    /// Target MemTable size in bytes before flushing to an L0 SSTable.
    pub memtable_max_bytes: usize,
    /// Target SSTable data block size in bytes.
    pub block_size_bytes: usize,
    /// Bloom filter bits allocated per key (10 bits/key yields ~1% false positives).
    pub bloom_bits_per_key: usize,
    /// Number of L0 SSTables that triggers L0 → L1 compaction.
    pub l0_compaction_trigger: usize,
    /// Target total byte budget for L1. Subsequent levels scale by `level_size_multiplier`.
    pub level_base_bytes: u64,
    /// Size growth multiplier between consecutive levels (L2 = L1 * multiplier, etc.).
    pub level_size_multiplier: u64,
    /// Maximum number of LSM levels (including L0).
    pub max_levels: usize,
    /// Target file size for compacted SSTables in L1+.
    pub target_sstable_bytes: u64,
    /// Fsync the WAL on every write for strict crash durability.
    pub sync_writes: bool,
    /// Automatically trigger compaction when thresholds are exceeded.
    pub auto_compact: bool,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            memtable_max_bytes: 256 * 1024,
            block_size_bytes: 4 * 1024,
            bloom_bits_per_key: 10,
            l0_compaction_trigger: 4,
            level_base_bytes: 1024 * 1024,
            level_size_multiplier: 10,
            max_levels: 4,
            target_sstable_bytes: 512 * 1024,
            sync_writes: false,
            auto_compact: true,
        }
    }
}

impl Options {
    /// Strict durability profile that calls `sync_data` on every WAL append.
    pub fn durable() -> Self {
        Self {
            sync_writes: true,
            ..Self::default()
        }
    }

    /// Validate option ranges before opening the database.
    pub fn validate(&self) -> Result<()> {
        if self.memtable_max_bytes == 0 {
            return Err(Error::invalid_input("memtable_max_bytes must be > 0"));
        }
        if self.block_size_bytes < 64 {
            return Err(Error::invalid_input("block_size_bytes must be >= 64"));
        }
        if self.l0_compaction_trigger < 2 {
            return Err(Error::invalid_input("l0_compaction_trigger must be >= 2"));
        }
        if self.max_levels < 2 {
            return Err(Error::invalid_input("max_levels must be >= 2"));
        }
        if self.level_base_bytes == 0 {
            return Err(Error::invalid_input("level_base_bytes must be > 0"));
        }
        if self.level_size_multiplier < 2 {
            return Err(Error::invalid_input("level_size_multiplier must be >= 2"));
        }
        if self.target_sstable_bytes == 0 {
            return Err(Error::invalid_input("target_sstable_bytes must be > 0"));
        }
        Ok(())
    }

    /// Maximum allowed total bytes for a given level `level >= 1`.
    pub fn max_bytes_for_level(&self, level: usize) -> u64 {
        let mut budget = self.level_base_bytes;
        for _ in 1..level {
            budget = budget.saturating_mul(self.level_size_multiplier);
        }
        budget
    }
}

/// Stored mutation payload for a single internal key version.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ValueEntry {
    Put(Vec<u8>),
    Delete,
}

impl ValueEntry {
    pub fn kind_byte(&self) -> u8 {
        match self {
            Self::Put(_) => 0,
            Self::Delete => 1,
        }
    }

    pub fn encoded_value_len(&self) -> usize {
        match self {
            Self::Put(v) => v.len(),
            Self::Delete => 0,
        }
    }
}

/// MVCC internal key ordered by `user_key` ascending and `seq` descending.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InternalKey {
    pub user_key: Vec<u8>,
    pub seq: u64,
}

impl InternalKey {
    pub fn new(user_key: impl Into<Vec<u8>>, seq: u64) -> Self {
        Self {
            user_key: user_key.into(),
            seq,
        }
    }
}

impl Ord for InternalKey {
    fn cmp(&self, other: &Self) -> Ordering {
        match self.user_key.cmp(&other.user_key) {
            Ordering::Equal => other.seq.cmp(&self.seq),
            ord => ord,
        }
    }
}

impl PartialOrd for InternalKey {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// Single operation inside a [`WriteBatch`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BatchOp {
    Put { key: Vec<u8>, value: Vec<u8> },
    Delete { key: Vec<u8> },
}

/// Atomic group of `put` and `delete` operations committed together in a single WAL frame.
#[derive(Debug, Clone, Default)]
pub struct WriteBatch {
    pub(crate) ops: Vec<BatchOp>,
}

impl WriteBatch {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn put(&mut self, key: impl Into<Vec<u8>>, value: impl Into<Vec<u8>>) -> &mut Self {
        self.ops.push(BatchOp::Put {
            key: key.into(),
            value: value.into(),
        });
        self
    }

    pub fn delete(&mut self, key: impl Into<Vec<u8>>) -> &mut Self {
        self.ops.push(BatchOp::Delete { key: key.into() });
        self
    }

    pub fn len(&self) -> usize {
        self.ops.len()
    }

    pub fn is_empty(&self) -> bool {
        self.ops.is_empty()
    }

    pub fn clear(&mut self) {
        self.ops.clear();
    }
}

/// Per-level SSTable summary inside [`EngineStats`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LevelStats {
    pub level: usize,
    pub table_count: usize,
    pub total_bytes: u64,
    pub entry_count: u64,
}

/// Runtime telemetry and storage engine metrics.
#[derive(Debug, Clone, PartialEq)]
pub struct EngineStats {
    pub seq: u64,
    pub memtable_entries: usize,
    pub memtable_bytes: usize,
    pub wal_bytes: u64,
    pub active_snapshots: usize,
    pub total_sst_bytes: u64,
    pub total_sst_tables: usize,
    pub levels: Vec<LevelStats>,
    pub flushes: u64,
    pub compactions: u64,
    pub bytes_written_user: u64,
    pub bytes_written_disk: u64,
    pub bloom_checks: u64,
    pub bloom_skips: u64,
    pub bloom_false_positives: u64,
    pub wal_truncated_bytes: u64,
}

impl EngineStats {
    /// Disk bytes written per user byte written (1.0 is ideal lower bound).
    pub fn write_amplification(&self) -> f64 {
        if self.bytes_written_user == 0 {
            0.0
        } else {
            self.bytes_written_disk as f64 / self.bytes_written_user as f64
        }
    }

    /// Fraction of negative/candidate SSTable checks filtered out without reading data blocks.
    pub fn bloom_skip_rate(&self) -> f64 {
        if self.bloom_checks == 0 {
            0.0
        } else {
            self.bloom_skips as f64 / self.bloom_checks as f64
        }
    }

    /// Observed false-positive rate `FP / (FP + TN)` across negative SSTable probes.
    pub fn bloom_false_positive_rate(&self) -> f64 {
        let negatives = self.bloom_false_positives + self.bloom_skips;
        if negatives == 0 {
            0.0
        } else {
            self.bloom_false_positives as f64 / negatives as f64
        }
    }
}

/// Verification finding reported by [`crate::Engine::verify`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifyReport {
    pub tables_checked: usize,
    pub blocks_checked: usize,
    pub entries_checked: u64,
    pub wal_frames_checked: u64,
    pub errors: Vec<String>,
}

impl VerifyReport {
    pub fn is_ok(&self) -> bool {
        self.errors.is_empty()
    }
}

/// Persistent metadata describing an immutable SSTable file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableMeta {
    pub file_id: u64,
    pub level: usize,
    pub file_size: u64,
    pub entry_count: u64,
    pub min_seq: u64,
    pub max_seq: u64,
    pub min_key: Vec<u8>,
    pub max_key: Vec<u8>,
}

impl TableMeta {
    pub fn overlaps_key(&self, key: &[u8]) -> bool {
        key >= self.min_key.as_slice() && key <= self.max_key.as_slice()
    }

    pub fn overlaps_range(&self, min_key: &[u8], max_key: &[u8]) -> bool {
        self.min_key.as_slice() <= max_key && self.max_key.as_slice() >= min_key
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn internal_key_orders_user_asc_seq_desc() {
        let a5 = InternalKey::new(b"a", 5);
        let a3 = InternalKey::new(b"a", 3);
        let b1 = InternalKey::new(b"b", 1);
        assert!(a5 < a3);
        assert!(a3 < b1);
    }

    #[test]
    fn level_budget_scales_exponentially() {
        let opts = Options::default();
        assert_eq!(opts.max_bytes_for_level(1), 1024 * 1024);
        assert_eq!(opts.max_bytes_for_level(2), 10 * 1024 * 1024);
        assert_eq!(opts.max_bytes_for_level(3), 100 * 1024 * 1024);
    }
}
