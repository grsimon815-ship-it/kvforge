//! Core LSM-Tree storage engine with MVCC snapshots, WAL recovery, and leveled compaction.

use std::collections::{BTreeMap, HashSet};
use std::fs;
use std::ops::Bound;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};

use crate::error::{Error, Result};
use crate::manifest::Manifest;
use crate::merge::{EntryIter, MergeIter};
use crate::sstable::{SsTable, SsTableBuilder, TableLookup};
use crate::types::{
    BatchOp, EngineStats, InternalKey, LevelStats, Options, TableMeta, ValueEntry, VerifyReport,
    WriteBatch,
};
use crate::wal::{recover_wal, verify_wal, WalWriter};

/// Thread-safe embedded LSM-Tree key-value database handle.
///
/// Cloning an [`Engine`] is cheap and shares the same underlying database state.
#[derive(Clone)]
pub struct Engine {
    inner: Arc<EngineInner>,
}

struct EngineInner {
    dir: PathBuf,
    options: Options,
    state: RwLock<EngineState>,
    bloom_checks: AtomicU64,
    bloom_skips: AtomicU64,
    bloom_false_positives: AtomicU64,
    wal_truncated_bytes: u64,
}

struct EngineState {
    seq: u64,
    flushed_seq: u64,
    next_file_id: u64,
    active_wal_id: u64,
    wal: WalWriter,
    memtable: BTreeMap<InternalKey, ValueEntry>,
    memtable_bytes: usize,
    levels: Vec<Vec<Arc<SsTable>>>,
    active_snapshots: BTreeMap<u64, usize>,
    flushes: u64,
    compactions: u64,
    bytes_written_user: u64,
    bytes_written_disk: u64,
}

/// Consistent point-in-time read view pinned to an MVCC sequence number.
///
/// While a `Snapshot` is alive, compaction preserves all versions visible to it.
pub struct Snapshot {
    inner: Arc<EngineInner>,
    seq: u64,
}

impl Snapshot {
    /// Sequence number pinned by this snapshot.
    pub fn sequence(&self) -> u64 {
        self.seq
    }

    /// Look up `key` as it existed when this snapshot was created.
    pub fn get(&self, key: impl AsRef<[u8]>) -> Result<Option<Vec<u8>>> {
        get_at(&self.inner, key.as_ref(), self.seq)
    }

    /// Scan entries with keys in `[start, end)` as of this snapshot.
    pub fn scan(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        limit: Option<usize>,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        scan_at(&self.inner, start, end, self.seq, limit)
    }

    /// Scan entries whose key starts with `prefix` as of this snapshot.
    pub fn scan_prefix(
        &self,
        prefix: &[u8],
        limit: Option<usize>,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let end = next_prefix_bound(prefix);
        scan_at(&self.inner, Some(prefix), end.as_deref(), self.seq, limit)
    }
}

impl Drop for Snapshot {
    fn drop(&mut self) {
        if let Ok(mut state) = self.inner.state.write() {
            if let Some(count) = state.active_snapshots.get_mut(&self.seq) {
                *count -= 1;
                if *count == 0 {
                    state.active_snapshots.remove(&self.seq);
                }
            }
        }
    }
}

impl Engine {
    /// Open or create a database in `dir` with default [`Options`].
    pub fn open_default(dir: impl AsRef<Path>) -> Result<Self> {
        Self::open(dir, Options::default())
    }

    /// Open or create a database in `dir` with custom [`Options`].
    pub fn open(dir: impl AsRef<Path>, options: Options) -> Result<Self> {
        options.validate()?;
        let dir = dir.as_ref().to_path_buf();
        fs::create_dir_all(&dir)?;

        // Clean leftover temporary files and discover highest on-disk numeric ID.
        let mut max_seen_id = 0u64;
        let mut wal_files: Vec<(u64, PathBuf)> = Vec::new();
        let mut sst_files_on_disk: Vec<(u64, PathBuf)> = Vec::new();

        for entry in fs::read_dir(&dir)? {
            let entry = entry?;
            let path = entry.path();
            if !path.is_file() {
                continue;
            }
            let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
                continue;
            };
            if name.ends_with(".tmp") {
                let _ = fs::remove_file(&path);
                continue;
            }
            if let Some(id) = parse_wal_id(name) {
                max_seen_id = max_seen_id.max(id);
                wal_files.push((id, path));
            } else if let Some(id) = parse_sst_id(name) {
                max_seen_id = max_seen_id.max(id);
                sst_files_on_disk.push((id, path));
            }
        }

        let manifest = Manifest::load(&dir)?.unwrap_or_default();
        let mut levels: Vec<Vec<Arc<SsTable>>> = vec![Vec::new(); options.max_levels];
        let mut referenced_ids = HashSet::new();
        let mut max_seq = manifest.flushed_seq;

        for meta in manifest.tables {
            if meta.level >= levels.len() {
                return Err(Error::corruption(format!(
                    "MANIFEST references level {} beyond configured max_levels {}",
                    meta.level, options.max_levels
                )));
            }
            let path = sst_path(&dir, meta.file_id);
            let table = Arc::new(SsTable::open(&path, meta)?);
            max_seq = max_seq.max(table.meta().max_seq);
            referenced_ids.insert(table.meta().file_id);
            levels[table.meta().level].push(table);
        }

        // L0 sorted newest-first (descending file_id); L1+ sorted ascending by min_key.
        levels[0].sort_by_key(|a| std::cmp::Reverse(a.meta().file_id));
        for level in levels.iter_mut().skip(1) {
            level.sort_by(|a, b| a.meta().min_key.cmp(&b.meta().min_key));
        }

        // Remove orphan SSTables not referenced by the committed MANIFEST.
        for (id, path) in sst_files_on_disk {
            if !referenced_ids.contains(&id) {
                let _ = fs::remove_file(path);
            }
        }

        // Replay WAL segments at or above the manifest's active WAL ID in order.
        wal_files.sort_by_key(|(id, _)| *id);
        let mut memtable = BTreeMap::new();
        let mut memtable_bytes = 0usize;
        let mut wal_truncated_bytes = 0u64;
        let mut latest_wal_id = manifest.active_wal_id;

        for (id, path) in &wal_files {
            if *id < manifest.active_wal_id {
                let _ = fs::remove_file(path);
                continue;
            }
            latest_wal_id = latest_wal_id.max(*id);
            let rec = recover_wal(path, true)?;
            wal_truncated_bytes += rec.truncated_bytes;
            for record in rec.records {
                for (idx, op) in record.ops.into_iter().enumerate() {
                    let seq = record.base_seq + idx as u64;
                    max_seq = max_seq.max(seq);
                    if seq <= manifest.flushed_seq {
                        continue;
                    }
                    let (key, value) = match op {
                        BatchOp::Put { key, value } => (key, ValueEntry::Put(value)),
                        BatchOp::Delete { key } => (key, ValueEntry::Delete),
                    };
                    memtable_bytes += key.len() + value.encoded_value_len() + 16;
                    memtable.insert(InternalKey::new(key, seq), value);
                }
            }
        }

        let next_file_id = manifest
            .next_file_id
            .max(max_seen_id + 1)
            .max(latest_wal_id + 1);
        let wal = WalWriter::open(wal_path(&dir, latest_wal_id), options.sync_writes)?;

        let inner = Arc::new(EngineInner {
            dir,
            options,
            state: RwLock::new(EngineState {
                seq: max_seq,
                flushed_seq: manifest.flushed_seq,
                next_file_id,
                active_wal_id: latest_wal_id,
                wal,
                memtable,
                memtable_bytes,
                levels,
                active_snapshots: BTreeMap::new(),
                flushes: 0,
                compactions: 0,
                bytes_written_user: 0,
                bytes_written_disk: 0,
            }),
            bloom_checks: AtomicU64::new(0),
            bloom_skips: AtomicU64::new(0),
            bloom_false_positives: AtomicU64::new(0),
            wal_truncated_bytes,
        });

        Ok(Self { inner })
    }

    /// Insert or overwrite `key` with `value`.
    pub fn put(&self, key: impl Into<Vec<u8>>, value: impl Into<Vec<u8>>) -> Result<()> {
        let mut batch = WriteBatch::new();
        batch.put(key, value);
        self.write(batch)
    }

    /// Remove `key` by writing an MVCC tombstone.
    pub fn delete(&self, key: impl Into<Vec<u8>>) -> Result<()> {
        let mut batch = WriteBatch::new();
        batch.delete(key);
        self.write(batch)
    }

    /// Atomically apply all operations in `batch`.
    pub fn write(&self, batch: WriteBatch) -> Result<()> {
        if batch.is_empty() {
            return Ok(());
        }
        let mut state = self
            .inner
            .state
            .write()
            .map_err(|_| Error::corruption("engine lock poisoned"))?;

        let base_seq = state.seq + 1;
        let wal_bytes = state.wal.append(base_seq, &batch)?;
        state.bytes_written_disk += wal_bytes;

        for (idx, op) in batch.ops.into_iter().enumerate() {
            let seq = base_seq + idx as u64;
            let (key, value) = match op {
                BatchOp::Put { key, value } => (key, ValueEntry::Put(value)),
                BatchOp::Delete { key } => (key, ValueEntry::Delete),
            };
            let user_bytes = key.len() + value.encoded_value_len();
            state.bytes_written_user += user_bytes as u64;
            state.memtable_bytes += user_bytes + 16;
            state.memtable.insert(InternalKey::new(key, seq), value);
            state.seq = seq;
        }

        if state.memtable_bytes >= self.inner.options.memtable_max_bytes {
            flush_locked(&self.inner, &mut state)?;
            if self.inner.options.auto_compact {
                maybe_compact_locked(&self.inner, &mut state)?;
            }
        }
        Ok(())
    }

    /// Retrieve the latest value associated with `key`, or `None` if absent/deleted.
    pub fn get(&self, key: impl AsRef<[u8]>) -> Result<Option<Vec<u8>>> {
        let seq = self
            .inner
            .state
            .read()
            .map_err(|_| Error::corruption("engine lock poisoned"))?
            .seq;
        get_at(&self.inner, key.as_ref(), seq)
    }

    /// Return a consistent read-only [`Snapshot`] at the current sequence number.
    pub fn snapshot(&self) -> Result<Snapshot> {
        let mut state = self
            .inner
            .state
            .write()
            .map_err(|_| Error::corruption("engine lock poisoned"))?;
        let seq = state.seq;
        *state.active_snapshots.entry(seq).or_insert(0) += 1;
        Ok(Snapshot {
            inner: Arc::clone(&self.inner),
            seq,
        })
    }

    /// Return sorted live key-value pairs with keys in `[start, end)`.
    pub fn scan(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        limit: Option<usize>,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let seq = self
            .inner
            .state
            .read()
            .map_err(|_| Error::corruption("engine lock poisoned"))?
            .seq;
        scan_at(&self.inner, start, end, seq, limit)
    }

    /// Return sorted live key-value pairs whose keys begin with `prefix`.
    pub fn scan_prefix(
        &self,
        prefix: &[u8],
        limit: Option<usize>,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let end = next_prefix_bound(prefix);
        self.scan(Some(prefix), end.as_deref(), limit)
    }

    /// Force flushing the current MemTable to an L0 SSTable and syncing the WAL.
    pub fn flush(&self) -> Result<()> {
        let mut state = self
            .inner
            .state
            .write()
            .map_err(|_| Error::corruption("engine lock poisoned"))?;
        if state.memtable.is_empty() {
            state.wal.sync()?;
            return Ok(());
        }
        flush_locked(&self.inner, &mut state)?;
        if self.inner.options.auto_compact {
            maybe_compact_locked(&self.inner, &mut state)?;
        }
        Ok(())
    }

    /// Flush the MemTable and compact all eligible levels down as far as possible.
    pub fn compact_all(&self) -> Result<()> {
        let mut state = self
            .inner
            .state
            .write()
            .map_err(|_| Error::corruption("engine lock poisoned"))?;
        if !state.memtable.is_empty() {
            flush_locked(&self.inner, &mut state)?;
        }
        while let Some(level) = pick_compaction_level(&self.inner.options, &state.levels, true) {
            compact_level_locked(&self.inner, &mut state, level)?;
        }
        Ok(())
    }

    /// Return current storage layout and runtime metrics.
    pub fn stats(&self) -> Result<EngineStats> {
        let state = self
            .inner
            .state
            .read()
            .map_err(|_| Error::corruption("engine lock poisoned"))?;
        let mut levels = Vec::with_capacity(state.levels.len());
        let mut total_sst_bytes = 0u64;
        let mut total_sst_tables = 0usize;

        for (lvl, tables) in state.levels.iter().enumerate() {
            let bytes: u64 = tables.iter().map(|t| t.meta().file_size).sum();
            let entries: u64 = tables.iter().map(|t| t.meta().entry_count).sum();
            total_sst_bytes += bytes;
            total_sst_tables += tables.len();
            levels.push(LevelStats {
                level: lvl,
                table_count: tables.len(),
                total_bytes: bytes,
                entry_count: entries,
            });
        }

        Ok(EngineStats {
            seq: state.seq,
            memtable_entries: state.memtable.len(),
            memtable_bytes: state.memtable_bytes,
            wal_bytes: state.wal.bytes_written(),
            active_snapshots: state.active_snapshots.values().sum(),
            total_sst_bytes,
            total_sst_tables,
            levels,
            flushes: state.flushes,
            compactions: state.compactions,
            bytes_written_user: state.bytes_written_user,
            bytes_written_disk: state.bytes_written_disk,
            bloom_checks: self.inner.bloom_checks.load(Ordering::Relaxed),
            bloom_skips: self.inner.bloom_skips.load(Ordering::Relaxed),
            bloom_false_positives: self.inner.bloom_false_positives.load(Ordering::Relaxed),
            wal_truncated_bytes: self.inner.wal_truncated_bytes,
        })
    }

    /// Strictly verify MANIFEST, active WAL frames, SSTable checksums, key ordering, and level invariants.
    pub fn verify(&self) -> Result<VerifyReport> {
        let (active_wal_id, levels) = {
            let state = self
                .inner
                .state
                .read()
                .map_err(|_| Error::corruption("engine lock poisoned"))?;
            (state.active_wal_id, state.levels.clone())
        };

        let mut report = VerifyReport {
            tables_checked: 0,
            blocks_checked: 0,
            entries_checked: 0,
            wal_frames_checked: 0,
            errors: Vec::new(),
        };

        if let Err(err) = Manifest::load(&self.inner.dir) {
            report.errors.push(format!("MANIFEST: {err}"));
        }

        match verify_wal(&wal_path(&self.inner.dir, active_wal_id)) {
            Ok(frames) => report.wal_frames_checked += frames,
            Err(err) => report.errors.push(format!("WAL: {err}")),
        }

        for (lvl, tables) in levels.iter().enumerate() {
            if lvl >= 1 {
                for pair in tables.windows(2) {
                    if pair[0].meta().max_key >= pair[1].meta().min_key {
                        report.errors.push(format!(
                            "L{lvl} overlap between SST {:06} and {:06}",
                            pair[0].meta().file_id,
                            pair[1].meta().file_id
                        ));
                    }
                }
            }
            for table in tables {
                report.tables_checked += 1;
                match table.verify() {
                    Ok(stats) => {
                        report.blocks_checked += stats.blocks_checked;
                        report.entries_checked += stats.entries_checked;
                    }
                    Err(err) => report.errors.push(format!("{err}")),
                }
            }
        }

        Ok(report)
    }

    /// Return immutable metadata for every active SSTable across all levels.
    pub fn table_metas(&self) -> Result<Vec<TableMeta>> {
        let state = self
            .inner
            .state
            .read()
            .map_err(|_| Error::corruption("engine lock poisoned"))?;
        let mut out = Vec::new();
        for level in &state.levels {
            for table in level {
                out.push(table.meta().clone());
            }
        }
        Ok(out)
    }

    /// Return the configured options for this database instance.
    pub fn options(&self) -> &Options {
        &self.inner.options
    }

    /// Directory containing this database's files.
    pub fn path(&self) -> &Path {
        &self.inner.dir
    }
}

fn get_at(inner: &EngineInner, key: &[u8], read_seq: u64) -> Result<Option<Vec<u8>>> {
    let (mem_hit, level_tables) = {
        let state = inner
            .state
            .read()
            .map_err(|_| Error::corruption("engine lock poisoned"))?;
        let probe = InternalKey::new(key.to_vec(), read_seq);
        let mem_hit = state
            .memtable
            .range((Bound::Included(probe), Bound::Unbounded))
            .next()
            .and_then(|(k, v)| {
                if k.user_key.as_slice() == key {
                    Some(v.clone())
                } else {
                    None
                }
            });
        if mem_hit.is_some() {
            (mem_hit, Vec::new())
        } else {
            (None, collect_candidate_tables(&state.levels, key))
        }
    };

    if let Some(entry) = mem_hit {
        return Ok(match entry {
            ValueEntry::Put(v) => Some(v),
            ValueEntry::Delete => None,
        });
    }

    for table in level_tables {
        inner.bloom_checks.fetch_add(1, Ordering::Relaxed);
        match table.get(key, read_seq)? {
            TableLookup::Found(entry) => {
                return Ok(match entry {
                    ValueEntry::Put(v) => Some(v),
                    ValueEntry::Delete => None,
                });
            }
            TableLookup::BloomSkipped => {
                inner.bloom_skips.fetch_add(1, Ordering::Relaxed);
            }
            TableLookup::NotFound { bloom_passed } => {
                if bloom_passed {
                    inner.bloom_false_positives.fetch_add(1, Ordering::Relaxed);
                }
            }
        }
    }

    Ok(None)
}

fn collect_candidate_tables(levels: &[Vec<Arc<SsTable>>], key: &[u8]) -> Vec<Arc<SsTable>> {
    let mut candidates = Vec::new();
    // L0 tables may overlap; iterate newest-first.
    for table in &levels[0] {
        if table.meta().overlaps_key(key) {
            candidates.push(Arc::clone(table));
        }
    }
    // L1+ tables are sorted and non-overlapping; binary search each level.
    for level in levels.iter().skip(1) {
        let idx = level.partition_point(|t| t.meta().max_key.as_slice() < key);
        if let Some(table) = level.get(idx) {
            if table.meta().overlaps_key(key) {
                candidates.push(Arc::clone(table));
            }
        }
    }
    candidates
}

fn scan_at(
    inner: &EngineInner,
    start: Option<&[u8]>,
    end: Option<&[u8]>,
    read_seq: u64,
    limit: Option<usize>,
) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
    if limit == Some(0) {
        return Ok(Vec::new());
    }
    if let (Some(s), Some(e)) = (start, end) {
        if s >= e {
            return Ok(Vec::new());
        }
    }

    let (mem_entries, tables) = {
        let state = inner
            .state
            .read()
            .map_err(|_| Error::corruption("engine lock poisoned"))?;
        let lower = match start {
            Some(s) => Bound::Included(InternalKey::new(s.to_vec(), u64::MAX)),
            None => Bound::Unbounded,
        };
        let upper = match end {
            Some(e) => Bound::Excluded(InternalKey::new(e.to_vec(), u64::MAX)),
            None => Bound::Unbounded,
        };
        let mem_entries: Vec<Result<(InternalKey, ValueEntry)>> = state
            .memtable
            .range((lower, upper))
            .map(|(k, v)| Ok((k.clone(), v.clone())))
            .collect();

        let mut tables = Vec::new();
        for level in &state.levels {
            for table in level {
                let before_end = match end {
                    Some(e) => table.meta().min_key.as_slice() < e,
                    None => true,
                };
                let after_start = match start {
                    Some(s) => table.meta().max_key.as_slice() >= s,
                    None => true,
                };
                if before_end && after_start {
                    tables.push(Arc::clone(table));
                }
            }
        }
        (mem_entries, tables)
    };

    let mut sources: Vec<EntryIter> = Vec::with_capacity(1 + tables.len());
    sources.push(Box::new(mem_entries.into_iter()));
    for table in tables {
        sources.push(Box::new(table.iter_from(start)));
    }

    let merge = MergeIter::new(sources)?;
    let mut results = Vec::new();
    let mut emitted_user_key: Option<Vec<u8>> = None;

    for item in merge {
        let (key, value) = item?;
        if let Some(s) = start {
            if key.user_key.as_slice() < s {
                continue;
            }
        }
        if let Some(e) = end {
            if key.user_key.as_slice() >= e {
                break;
            }
        }
        if key.seq > read_seq {
            continue;
        }
        if emitted_user_key.as_deref() == Some(key.user_key.as_slice()) {
            continue;
        }
        emitted_user_key = Some(key.user_key.clone());
        if let ValueEntry::Put(val) = value {
            results.push((key.user_key, val));
            if let Some(max) = limit {
                if results.len() >= max {
                    break;
                }
            }
        }
    }

    Ok(results)
}

fn flush_locked(inner: &EngineInner, state: &mut EngineState) -> Result<()> {
    if state.memtable.is_empty() {
        return Ok(());
    }

    let sst_id = alloc_file_id(state);
    let path = sst_path(&inner.dir, sst_id);
    let mut builder = SsTableBuilder::create(
        &path,
        sst_id,
        0,
        inner.options.block_size_bytes,
        inner.options.bloom_bits_per_key,
    )?;

    for (key, value) in &state.memtable {
        builder.add(key, value)?;
    }

    let meta = builder.finish()?;
    state.bytes_written_disk += meta.file_size;
    let table = Arc::new(SsTable::open(&path, meta)?);

    // Rotate to a fresh WAL segment before committing MANIFEST.
    let old_wal_id = state.active_wal_id;
    let new_wal_id = alloc_file_id(state);
    state.wal.sync()?;
    let new_wal = WalWriter::open(wal_path(&inner.dir, new_wal_id), inner.options.sync_writes)?;
    let _old_wal = std::mem::replace(&mut state.wal, new_wal);
    drop(_old_wal);

    let new_flushed_seq = state.seq;
    state.levels[0].insert(0, table);
    state.active_wal_id = new_wal_id;
    state.flushed_seq = new_flushed_seq;

    persist_manifest(inner, state)?;

    state.memtable.clear();
    state.memtable_bytes = 0;
    state.flushes += 1;

    let _ = fs::remove_file(wal_path(&inner.dir, old_wal_id));
    Ok(())
}

fn maybe_compact_locked(inner: &EngineInner, state: &mut EngineState) -> Result<()> {
    let mut guard = 0usize;
    while guard < 16 {
        guard += 1;
        let Some(level) = pick_compaction_level(&inner.options, &state.levels, false) else {
            break;
        };
        compact_level_locked(inner, state, level)?;
    }
    Ok(())
}

fn pick_compaction_level(
    options: &Options,
    levels: &[Vec<Arc<SsTable>>],
    aggressive: bool,
) -> Option<usize> {
    if levels.len() < 2 {
        return None;
    }
    if levels[0].len() >= options.l0_compaction_trigger || (aggressive && !levels[0].is_empty()) {
        return Some(0);
    }
    for (lvl, level_tables) in levels.iter().enumerate().take(levels.len() - 1).skip(1) {
        let total_bytes: u64 = level_tables.iter().map(|t| t.meta().file_size).sum();
        if total_bytes > options.max_bytes_for_level(lvl) {
            return Some(lvl);
        }
    }
    None
}

fn compact_level_locked(
    inner: &EngineInner,
    state: &mut EngineState,
    src_level: usize,
) -> Result<()> {
    let dst_level = src_level + 1;
    if dst_level >= state.levels.len() || state.levels[src_level].is_empty() {
        return Ok(());
    }

    let (src_tables, min_key, max_key) = if src_level == 0 {
        let all = state.levels[0].clone();
        let min_k = all
            .iter()
            .map(|t| t.meta().min_key.as_slice())
            .min()
            .unwrap()
            .to_vec();
        let max_k = all
            .iter()
            .map(|t| t.meta().max_key.as_slice())
            .max()
            .unwrap()
            .to_vec();
        (all, min_k, max_k)
    } else {
        // Pick the largest table in src_level to minimize write amplification.
        let picked = state.levels[src_level]
            .iter()
            .max_by_key(|t| t.meta().file_size)
            .cloned()
            .unwrap();
        let min_k = picked.meta().min_key.clone();
        let max_k = picked.meta().max_key.clone();
        (vec![picked], min_k, max_k)
    };

    let dst_tables: Vec<Arc<SsTable>> = state.levels[dst_level]
        .iter()
        .filter(|t| t.meta().overlaps_range(&min_key, &max_key))
        .cloned()
        .collect();

    let src_ids: HashSet<u64> = src_tables.iter().map(|t| t.meta().file_id).collect();
    let dst_ids: HashSet<u64> = dst_tables.iter().map(|t| t.meta().file_id).collect();

    // Trivial move: a single non-overlapping L1+ table promotes straight to dst_level.
    if src_level >= 1 && dst_tables.is_empty() {
        let moved = src_tables[0].clone();
        let mut new_meta = moved.meta().clone();
        new_meta.level = dst_level;
        let promoted = Arc::new(SsTable::open(moved.path(), new_meta)?);
        state.levels[src_level].retain(|t| !src_ids.contains(&t.meta().file_id));
        state.levels[dst_level].push(promoted);
        state.levels[dst_level].sort_by(|a, b| a.meta().min_key.cmp(&b.meta().min_key));
        persist_manifest(inner, state)?;
        state.compactions += 1;
        return Ok(());
    }

    let mut sources: Vec<EntryIter> = Vec::with_capacity(src_tables.len() + dst_tables.len());
    for t in src_tables.iter().chain(dst_tables.iter()) {
        sources.push(Box::new(t.iter()));
    }
    let merge = MergeIter::new(sources)?;

    let oldest_snapshot = state
        .active_snapshots
        .keys()
        .next()
        .copied()
        .unwrap_or(u64::MAX);

    let deeper_tables: Vec<TableMeta> = state.levels[(dst_level + 1)..]
        .iter()
        .flat_map(|lvl| lvl.iter().map(|t| t.meta().clone()))
        .collect();

    let mut new_tables: Vec<Arc<SsTable>> = Vec::new();
    let mut created_paths: Vec<PathBuf> = Vec::new();
    let mut builder: Option<SsTableBuilder> = None;
    let mut current_user_key: Option<Vec<u8>> = None;
    let mut saw_visible_to_oldest = false;
    let mut last_emitted_user_key: Option<Vec<u8>> = None;

    let build_res: Result<()> = (|| {
        for item in merge {
            let (key, value) = item?;
            if current_user_key.as_deref() != Some(key.user_key.as_slice()) {
                current_user_key = Some(key.user_key.clone());
                saw_visible_to_oldest = false;
            }

            let keep = if key.seq > oldest_snapshot {
                true
            } else if saw_visible_to_oldest {
                false
            } else {
                saw_visible_to_oldest = true;
                if matches!(value, ValueEntry::Delete) {
                    let has_deeper = deeper_tables
                        .iter()
                        .any(|meta| meta.overlaps_key(&key.user_key));
                    has_deeper
                } else {
                    true
                }
            };

            if !keep {
                continue;
            }

            // Never split versions of the same user_key across SSTable boundaries.
            let should_roll = builder.as_ref().is_some_and(|b| {
                b.estimated_bytes() >= inner.options.target_sstable_bytes
                    && last_emitted_user_key.as_deref() != Some(key.user_key.as_slice())
            });
            if should_roll {
                let finished = builder.take().unwrap().finish()?;
                state.bytes_written_disk += finished.file_size;
                let path = sst_path(&inner.dir, finished.file_id);
                new_tables.push(Arc::new(SsTable::open(&path, finished)?));
            }

            if builder.is_none() {
                let id = alloc_file_id(state);
                let path = sst_path(&inner.dir, id);
                created_paths.push(path.clone());
                builder = Some(SsTableBuilder::create(
                    path,
                    id,
                    dst_level,
                    inner.options.block_size_bytes,
                    inner.options.bloom_bits_per_key,
                )?);
            }

            builder.as_mut().unwrap().add(&key, &value)?;
            last_emitted_user_key = Some(key.user_key);
        }

        if let Some(b) = builder.take() {
            if !b.is_empty() {
                let finished = b.finish()?;
                state.bytes_written_disk += finished.file_size;
                let path = sst_path(&inner.dir, finished.file_id);
                new_tables.push(Arc::new(SsTable::open(&path, finished)?));
            } else {
                b.abort();
            }
        }
        Ok(())
    })();

    if let Err(err) = build_res {
        if let Some(b) = builder {
            b.abort();
        }
        drop(new_tables);
        for p in created_paths {
            let _ = fs::remove_file(p);
        }
        return Err(err);
    }

    // Commit new level state to MANIFEST before unlinking obsolete SSTables.
    let mut obsolete_paths = Vec::with_capacity(src_tables.len() + dst_tables.len());
    for t in src_tables.iter().chain(dst_tables.iter()) {
        obsolete_paths.push(t.path().to_path_buf());
    }

    state.levels[src_level].retain(|t| !src_ids.contains(&t.meta().file_id));
    state.levels[dst_level].retain(|t| !dst_ids.contains(&t.meta().file_id));
    state.levels[dst_level].extend(new_tables);
    state.levels[dst_level].sort_by(|a, b| a.meta().min_key.cmp(&b.meta().min_key));

    persist_manifest(inner, state)?;
    state.compactions += 1;

    // Release Windows file handles before removing obsolete files.
    drop(src_tables);
    drop(dst_tables);
    for path in obsolete_paths {
        let _ = fs::remove_file(path);
    }

    Ok(())
}

fn persist_manifest(inner: &EngineInner, state: &EngineState) -> Result<()> {
    let mut tables = Vec::new();
    for level in &state.levels {
        for table in level {
            tables.push(table.meta().clone());
        }
    }
    let manifest = Manifest {
        next_file_id: state.next_file_id,
        active_wal_id: state.active_wal_id,
        flushed_seq: state.flushed_seq,
        tables,
    };
    manifest.save(&inner.dir)
}

fn alloc_file_id(state: &mut EngineState) -> u64 {
    let id = state.next_file_id;
    state.next_file_id += 1;
    id
}

fn sst_path(dir: &Path, id: u64) -> PathBuf {
    dir.join(format!("{id:06}.sst"))
}

fn wal_path(dir: &Path, id: u64) -> PathBuf {
    dir.join(format!("wal-{id:06}.log"))
}

fn parse_sst_id(name: &str) -> Option<u64> {
    name.strip_suffix(".sst")?.parse::<u64>().ok()
}

fn parse_wal_id(name: &str) -> Option<u64> {
    name.strip_prefix("wal-")?
        .strip_suffix(".log")?
        .parse::<u64>()
        .ok()
}

fn next_prefix_bound(prefix: &[u8]) -> Option<Vec<u8>> {
    let mut end = prefix.to_vec();
    while let Some(last) = end.last_mut() {
        if *last < u8::MAX {
            *last += 1;
            return Some(end);
        }
        end.pop();
    }
    None
}
