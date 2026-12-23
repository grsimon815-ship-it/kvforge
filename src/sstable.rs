//! Immutable Sorted String Table (SSTable) writer, reader, iterator, and verifier.
//!
//! Layout on disk:
//! `[Data Block 0] ... [Data Block N-1] [Index Block] [Bloom Block] [Footer (64 bytes)]`
//!
//! Every data block, the index block, the bloom block, and the footer carry IEEE CRC32 checksums.

use std::cmp::Ordering;
use std::fs::{self, File};
use std::io::{BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use crate::bloom::BloomFilter;
use crate::crc::crc32;
use crate::error::{Error, Result};
use crate::types::{InternalKey, TableMeta, ValueEntry};

const SST_MAGIC: [u8; 4] = *b"KVFG";
const SST_VERSION: u32 = 1;
const FOOTER_LEN: usize = 64;

/// Sparse index entry pointing to one CRC32-protected data block.
#[derive(Debug, Clone)]
pub struct IndexEntry {
    pub offset: u64,
    pub len: u32,
    pub first_key: InternalKey,
}

/// Result of a point lookup inside a single SSTable.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TableLookup {
    /// Entry found with matching `user_key` and `seq <= read_seq`.
    Found(ValueEntry),
    /// Key was filtered out by the SSTable Bloom filter without reading data blocks.
    BloomSkipped,
    /// Data blocks were searched and no matching version was found.
    NotFound { bloom_passed: bool },
}

/// Detailed verification counts for one SSTable.
#[derive(Debug, Clone, Default)]
pub struct TableVerifyStats {
    pub blocks_checked: usize,
    pub entries_checked: u64,
}

/// Builds a single sorted SSTable file atomically via `.tmp` + fsync + rename.
pub struct SsTableBuilder {
    tmp_path: PathBuf,
    final_path: PathBuf,
    writer: BufWriter<File>,
    file_id: u64,
    level: usize,
    block_size_bytes: usize,
    bloom_bits_per_key: usize,
    offset: u64,
    block_buf: Vec<u8>,
    block_entries: u32,
    block_first_key: Option<InternalKey>,
    index: Vec<IndexEntry>,
    bloom_keys: Vec<Vec<u8>>,
    last_user_key: Option<Vec<u8>>,
    last_internal_key: Option<InternalKey>,
    min_key: Option<Vec<u8>>,
    max_key: Option<Vec<u8>>,
    min_seq: u64,
    max_seq: u64,
    entry_count: u64,
}

impl SsTableBuilder {
    /// Start writing a new SSTable to `<final_path>.tmp`.
    pub fn create(
        final_path: impl Into<PathBuf>,
        file_id: u64,
        level: usize,
        block_size_bytes: usize,
        bloom_bits_per_key: usize,
    ) -> Result<Self> {
        let final_path = final_path.into();
        let tmp_path = tmp_sibling(&final_path);
        let file = File::create(&tmp_path)?;
        Ok(Self {
            tmp_path,
            final_path,
            writer: BufWriter::with_capacity(64 * 1024, file),
            file_id,
            level,
            block_size_bytes: block_size_bytes.max(64),
            bloom_bits_per_key,
            offset: 0,
            block_buf: Vec::with_capacity(block_size_bytes.max(64) + 128),
            block_entries: 0,
            block_first_key: None,
            index: Vec::new(),
            bloom_keys: Vec::new(),
            last_user_key: None,
            last_internal_key: None,
            min_key: None,
            max_key: None,
            min_seq: u64::MAX,
            max_seq: 0,
            entry_count: 0,
        })
    }

    /// Append a sorted `(key, value)` entry. Keys must be strictly increasing in [`InternalKey`] order.
    pub fn add(&mut self, key: &InternalKey, value: &ValueEntry) -> Result<()> {
        if let Some(prev) = &self.last_internal_key {
            if key <= prev {
                return Err(Error::invalid_input(
                    "SSTable entries must be added in strictly increasing InternalKey order",
                ));
            }
        }

        if self.block_entries == 0 {
            self.block_buf.extend_from_slice(&0u32.to_le_bytes());
            self.block_first_key = Some(key.clone());
        }

        let klen = u32::try_from(key.user_key.len())
            .map_err(|_| Error::invalid_input("key exceeds u32 length limit"))?;
        let vlen = u32::try_from(value.encoded_value_len())
            .map_err(|_| Error::invalid_input("value exceeds u32 length limit"))?;

        self.block_buf.push(value.kind_byte());
        self.block_buf.extend_from_slice(&klen.to_le_bytes());
        self.block_buf.extend_from_slice(&vlen.to_le_bytes());
        self.block_buf.extend_from_slice(&key.seq.to_le_bytes());
        self.block_buf.extend_from_slice(&key.user_key);
        if let ValueEntry::Put(bytes) = value {
            self.block_buf.extend_from_slice(bytes);
        }

        self.block_entries += 1;
        self.entry_count += 1;
        self.min_seq = self.min_seq.min(key.seq);
        self.max_seq = self.max_seq.max(key.seq);

        if self.min_key.is_none() {
            self.min_key = Some(key.user_key.clone());
        }
        self.max_key = Some(key.user_key.clone());

        if self.last_user_key.as_deref() != Some(key.user_key.as_slice()) {
            self.bloom_keys.push(key.user_key.clone());
            self.last_user_key = Some(key.user_key.clone());
        }
        self.last_internal_key = Some(key.clone());

        if self.block_buf.len() >= self.block_size_bytes {
            self.flush_block()?;
        }
        Ok(())
    }

    pub fn is_empty(&self) -> bool {
        self.entry_count == 0
    }

    pub fn estimated_bytes(&self) -> u64 {
        self.offset + self.block_buf.len() as u64
    }

    fn flush_block(&mut self) -> Result<()> {
        if self.block_entries == 0 {
            return Ok(());
        }
        self.block_buf[0..4].copy_from_slice(&self.block_entries.to_le_bytes());
        let checksum = crc32(&self.block_buf);
        self.block_buf.extend_from_slice(&checksum.to_le_bytes());

        let len = u32::try_from(self.block_buf.len())
            .map_err(|_| Error::invalid_input("SSTable data block exceeds u32 length limit"))?;
        self.writer.write_all(&self.block_buf)?;

        let first_key = self.block_first_key.take().unwrap();
        self.index.push(IndexEntry {
            offset: self.offset,
            len,
            first_key,
        });
        self.offset += u64::from(len);
        self.block_buf.clear();
        self.block_entries = 0;
        Ok(())
    }

    /// Finish writing index, bloom filter, and footer, fsync, and atomically rename into place.
    pub fn finish(mut self) -> Result<TableMeta> {
        if self.entry_count == 0 {
            drop(self.writer);
            let _ = fs::remove_file(&self.tmp_path);
            return Err(Error::invalid_input("cannot finish an empty SSTable"));
        }

        self.flush_block()?;

        // Encode & write sparse index block.
        let index_offset = self.offset;
        let index_bytes = encode_index(&self.index)?;
        let index_len = u32::try_from(index_bytes.len())
            .map_err(|_| Error::invalid_input("SSTable index block exceeds u32 length limit"))?;
        self.writer.write_all(&index_bytes)?;
        self.offset += u64::from(index_len);

        // Encode & write Bloom filter block.
        let bloom_offset = self.offset;
        let bloom = BloomFilter::build(&self.bloom_keys, self.bloom_bits_per_key);
        let bloom_bytes = encode_bloom_block(&bloom);
        let bloom_len = u32::try_from(bloom_bytes.len())
            .map_err(|_| Error::invalid_input("SSTable bloom block exceeds u32 length limit"))?;
        self.writer.write_all(&bloom_bytes)?;
        self.offset += u64::from(bloom_len);

        // Encode & write fixed 64-byte footer.
        let footer = encode_footer(
            index_offset,
            index_len,
            bloom_offset,
            bloom_len,
            self.entry_count,
            self.min_seq,
            self.max_seq,
        );
        self.writer.write_all(&footer)?;
        self.offset += FOOTER_LEN as u64;

        self.writer.flush()?;
        let file = self
            .writer
            .into_inner()
            .map_err(|err| Error::Io(err.into_error()))?;
        file.sync_all()?;
        drop(file);

        fs::rename(&self.tmp_path, &self.final_path)?;

        Ok(TableMeta {
            file_id: self.file_id,
            level: self.level,
            file_size: self.offset,
            entry_count: self.entry_count,
            min_seq: self.min_seq,
            max_seq: self.max_seq,
            min_key: self.min_key.unwrap_or_default(),
            max_key: self.max_key.unwrap_or_default(),
        })
    }

    /// Abort writing and delete the temporary file.
    pub fn abort(self) {
        drop(self.writer);
        let _ = fs::remove_file(&self.tmp_path);
    }
}

/// Thread-safe handle to an opened immutable SSTable.
pub struct SsTable {
    path: PathBuf,
    meta: TableMeta,
    index: Vec<IndexEntry>,
    bloom: BloomFilter,
    file: Mutex<File>,
}

impl SsTable {
    /// Open an SSTable, validate footer/index/bloom checksums, and keep metadata resident in RAM.
    pub fn open(path: impl Into<PathBuf>, meta: TableMeta) -> Result<Self> {
        let path = path.into();
        let mut file = File::open(&path)?;
        let file_len = file.metadata()?.len();
        if file_len < FOOTER_LEN as u64 {
            return Err(Error::corruption(format!(
                "SSTable {} is shorter than footer ({file_len} bytes)",
                path.display()
            )));
        }

        let footer_bytes = read_at(&mut file, file_len - FOOTER_LEN as u64, FOOTER_LEN)?;
        let footer = decode_footer(&footer_bytes, file_len - FOOTER_LEN as u64)?;

        let index_raw = read_at(&mut file, footer.index_offset, footer.index_len as usize)?;
        let index = decode_index(&index_raw)?;
        if index.is_empty() {
            return Err(Error::corruption(format!(
                "SSTable {} contains an empty index block",
                path.display()
            )));
        }

        let bloom_raw = read_at(&mut file, footer.bloom_offset, footer.bloom_len as usize)?;
        let bloom = decode_bloom_block(&bloom_raw)?;

        Ok(Self {
            path,
            meta,
            index,
            bloom,
            file: Mutex::new(file),
        })
    }

    pub fn meta(&self) -> &TableMeta {
        &self.meta
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Look up the newest version of `user_key` with `seq <= read_seq`.
    pub fn get(&self, user_key: &[u8], read_seq: u64) -> Result<TableLookup> {
        if !self.meta.overlaps_key(user_key) {
            return Ok(TableLookup::NotFound {
                bloom_passed: false,
            });
        }
        if !self.bloom.may_contain(user_key) {
            return Ok(TableLookup::BloomSkipped);
        }

        let target = InternalKey::new(user_key.to_vec(), read_seq);
        let mut block_idx = self.find_candidate_block(&target);

        while block_idx < self.index.len() {
            let entries = self.read_block(block_idx)?;
            for (k, v) in entries {
                match k.user_key.as_slice().cmp(user_key) {
                    Ordering::Less => continue,
                    Ordering::Equal => {
                        if k.seq <= read_seq {
                            return Ok(TableLookup::Found(v));
                        }
                    }
                    Ordering::Greater => {
                        return Ok(TableLookup::NotFound { bloom_passed: true });
                    }
                }
            }
            block_idx += 1;
        }

        Ok(TableLookup::NotFound { bloom_passed: true })
    }

    fn find_candidate_block(&self, target: &InternalKey) -> usize {
        // Binary search for the last block with first_key <= target.
        let pos = self
            .index
            .partition_point(|entry| &entry.first_key <= target);
        pos.saturating_sub(1)
    }

    pub fn block_count(&self) -> usize {
        self.index.len()
    }

    pub fn read_block(&self, block_idx: usize) -> Result<Vec<(InternalKey, ValueEntry)>> {
        let entry = self
            .index
            .get(block_idx)
            .ok_or_else(|| Error::invalid_input("block index out of range"))?;
        let raw = {
            let mut file = self
                .file
                .lock()
                .map_err(|_| Error::corruption("SSTable file mutex poisoned"))?;
            read_at(&mut file, entry.offset, entry.len as usize)?
        };
        decode_data_block(&raw)
    }

    /// Create a lazy sequential iterator over all entries in this SSTable.
    pub fn iter(self: &Arc<Self>) -> SsTableIter {
        self.iter_from(None)
    }

    /// Create a lazy sequential iterator positioned via binary search at the first block that may hold `start_key`.
    pub fn iter_from(self: &Arc<Self>, start_key: Option<&[u8]>) -> SsTableIter {
        let next_block = match start_key {
            Some(s) => self.find_candidate_block(&InternalKey::new(s.to_vec(), u64::MAX)),
            None => 0,
        };
        SsTableIter {
            table: Arc::clone(self),
            next_block,
            current: Vec::new(),
            pos: 0,
            failed: false,
        }
    }

    /// Strictly verify footer, index, Bloom filter, block CRCs, key ordering, and metadata.
    pub fn verify(&self) -> Result<TableVerifyStats> {
        let mut file = self
            .file
            .lock()
            .map_err(|_| Error::corruption("SSTable file mutex poisoned"))?;
        let file_len = file.metadata()?.len();
        if file_len != self.meta.file_size {
            return Err(Error::corruption(format!(
                "SSTable {} size mismatch: manifest={}, disk={file_len}",
                self.path.display(),
                self.meta.file_size
            )));
        }

        let footer_bytes = read_at(&mut file, file_len - FOOTER_LEN as u64, FOOTER_LEN)?;
        let footer = decode_footer(&footer_bytes, file_len - FOOTER_LEN as u64)?;
        let index_raw = read_at(&mut file, footer.index_offset, footer.index_len as usize)?;
        let index = decode_index(&index_raw)?;
        let bloom_raw = read_at(&mut file, footer.bloom_offset, footer.bloom_len as usize)?;
        let bloom = decode_bloom_block(&bloom_raw)?;

        let mut stats = TableVerifyStats::default();
        let mut prev_key: Option<InternalKey> = None;
        let mut first_user: Option<Vec<u8>> = None;
        let mut last_user: Option<Vec<u8>> = None;
        let mut min_seq = u64::MAX;
        let mut max_seq = 0u64;

        for (idx, entry) in index.iter().enumerate() {
            let block_raw = read_at(&mut file, entry.offset, entry.len as usize)?;
            let pairs = decode_data_block(&block_raw).map_err(|err| {
                Error::corruption(format!(
                    "SSTable {} block #{idx}: {err}",
                    self.path.display()
                ))
            })?;
            if pairs.is_empty() {
                return Err(Error::corruption(format!(
                    "SSTable {} block #{idx} is empty",
                    self.path.display()
                )));
            }
            if pairs[0].0 != entry.first_key {
                return Err(Error::corruption(format!(
                    "SSTable {} block #{idx} sparse index key mismatch",
                    self.path.display()
                )));
            }

            for (k, _) in pairs {
                if let Some(prev) = &prev_key {
                    if &k <= prev {
                        return Err(Error::corruption(format!(
                            "SSTable {} keys out of order at block #{idx}",
                            self.path.display()
                        )));
                    }
                }
                if !bloom.may_contain(&k.user_key) {
                    return Err(Error::corruption(format!(
                        "SSTable {} bloom filter false negative in block #{idx}",
                        self.path.display()
                    )));
                }
                if first_user.is_none() {
                    first_user = Some(k.user_key.clone());
                }
                last_user = Some(k.user_key.clone());
                min_seq = min_seq.min(k.seq);
                max_seq = max_seq.max(k.seq);
                prev_key = Some(k);
                stats.entries_checked += 1;
            }
            stats.blocks_checked += 1;
        }

        if stats.entries_checked != footer.entry_count
            || stats.entries_checked != self.meta.entry_count
        {
            return Err(Error::corruption(format!(
                "SSTable {} entry count mismatch: disk={}, footer={}, manifest={}",
                self.path.display(),
                stats.entries_checked,
                footer.entry_count,
                self.meta.entry_count
            )));
        }
        if min_seq != footer.min_seq || max_seq != footer.max_seq {
            return Err(Error::corruption(format!(
                "SSTable {} sequence bounds mismatch",
                self.path.display()
            )));
        }
        if first_user.as_deref() != Some(self.meta.min_key.as_slice())
            || last_user.as_deref() != Some(self.meta.max_key.as_slice())
        {
            return Err(Error::corruption(format!(
                "SSTable {} key bounds mismatch",
                self.path.display()
            )));
        }

        Ok(stats)
    }
}

/// Lazy sequential iterator over an [`SsTable`].
pub struct SsTableIter {
    table: Arc<SsTable>,
    next_block: usize,
    current: Vec<(InternalKey, ValueEntry)>,
    pos: usize,
    failed: bool,
}

impl Iterator for SsTableIter {
    type Item = Result<(InternalKey, ValueEntry)>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.failed {
            return None;
        }
        loop {
            if self.pos < self.current.len() {
                let item = self.current[self.pos].clone();
                self.pos += 1;
                return Some(Ok(item));
            }
            if self.next_block >= self.table.block_count() {
                return None;
            }
            match self.table.read_block(self.next_block) {
                Ok(block) => {
                    self.next_block += 1;
                    self.current = block;
                    self.pos = 0;
                }
                Err(err) => {
                    self.failed = true;
                    return Some(Err(err));
                }
            }
        }
    }
}

struct Footer {
    index_offset: u64,
    index_len: u32,
    bloom_offset: u64,
    bloom_len: u32,
    entry_count: u64,
    min_seq: u64,
    max_seq: u64,
}

fn encode_footer(
    index_offset: u64,
    index_len: u32,
    bloom_offset: u64,
    bloom_len: u32,
    entry_count: u64,
    min_seq: u64,
    max_seq: u64,
) -> [u8; FOOTER_LEN] {
    let mut buf = [0u8; FOOTER_LEN];
    buf[0..8].copy_from_slice(&index_offset.to_le_bytes());
    buf[8..12].copy_from_slice(&index_len.to_le_bytes());
    buf[12..20].copy_from_slice(&bloom_offset.to_le_bytes());
    buf[20..24].copy_from_slice(&bloom_len.to_le_bytes());
    buf[24..32].copy_from_slice(&entry_count.to_le_bytes());
    buf[32..40].copy_from_slice(&min_seq.to_le_bytes());
    buf[40..48].copy_from_slice(&max_seq.to_le_bytes());
    buf[48..52].copy_from_slice(&SST_VERSION.to_le_bytes());
    buf[52..56].copy_from_slice(&0u32.to_le_bytes()); // reserved
    buf[56..60].copy_from_slice(&SST_MAGIC);
    let checksum = crc32(&buf[0..60]);
    buf[60..64].copy_from_slice(&checksum.to_le_bytes());
    buf
}

fn decode_footer(bytes: &[u8], body_end: u64) -> Result<Footer> {
    if bytes.len() != FOOTER_LEN {
        return Err(Error::corruption("SSTable footer wrong size"));
    }
    let expected_crc = u32::from_le_bytes(bytes[60..64].try_into().unwrap());
    if crc32(&bytes[0..60]) != expected_crc {
        return Err(Error::corruption("SSTable footer CRC32 mismatch"));
    }
    if bytes[56..60] != SST_MAGIC {
        return Err(Error::corruption("SSTable magic mismatch"));
    }
    let version = u32::from_le_bytes(bytes[48..52].try_into().unwrap());
    if version != SST_VERSION {
        return Err(Error::corruption(format!(
            "unsupported SSTable format version: {version}"
        )));
    }
    let index_offset = u64::from_le_bytes(bytes[0..8].try_into().unwrap());
    let index_len = u32::from_le_bytes(bytes[8..12].try_into().unwrap());
    let bloom_offset = u64::from_le_bytes(bytes[12..20].try_into().unwrap());
    let bloom_len = u32::from_le_bytes(bytes[20..24].try_into().unwrap());
    let entry_count = u64::from_le_bytes(bytes[24..32].try_into().unwrap());
    let min_seq = u64::from_le_bytes(bytes[32..40].try_into().unwrap());
    let max_seq = u64::from_le_bytes(bytes[40..48].try_into().unwrap());

    if index_offset.saturating_add(u64::from(index_len)) > body_end
        || bloom_offset.saturating_add(u64::from(bloom_len)) > body_end
    {
        return Err(Error::corruption("SSTable footer offsets out of bounds"));
    }

    Ok(Footer {
        index_offset,
        index_len,
        bloom_offset,
        bloom_len,
        entry_count,
        min_seq,
        max_seq,
    })
}

fn encode_index(entries: &[IndexEntry]) -> Result<Vec<u8>> {
    let count = u32::try_from(entries.len())
        .map_err(|_| Error::invalid_input("too many blocks in SSTable"))?;
    let mut buf = Vec::with_capacity(8 + entries.len() * 32);
    buf.extend_from_slice(&count.to_le_bytes());
    for entry in entries {
        let klen = u32::try_from(entry.first_key.user_key.len())
            .map_err(|_| Error::invalid_input("index key exceeds u32 length"))?;
        buf.extend_from_slice(&entry.offset.to_le_bytes());
        buf.extend_from_slice(&entry.len.to_le_bytes());
        buf.extend_from_slice(&klen.to_le_bytes());
        buf.extend_from_slice(&entry.first_key.seq.to_le_bytes());
        buf.extend_from_slice(&entry.first_key.user_key);
    }
    let checksum = crc32(&buf);
    buf.extend_from_slice(&checksum.to_le_bytes());
    Ok(buf)
}

fn decode_index(raw: &[u8]) -> Result<Vec<IndexEntry>> {
    let body = verify_trailing_crc(raw, "index block")?;
    if body.len() < 4 {
        return Err(Error::corruption("index block truncated"));
    }
    let count = u32::from_le_bytes(body[0..4].try_into().unwrap()) as usize;
    let mut pos = 4usize;
    let mut entries = Vec::with_capacity(count.min(4096));

    for _ in 0..count {
        if pos + 24 > body.len() {
            return Err(Error::corruption("index entry header truncated"));
        }
        let offset = u64::from_le_bytes(body[pos..pos + 8].try_into().unwrap());
        let len = u32::from_le_bytes(body[pos + 8..pos + 12].try_into().unwrap());
        let klen = u32::from_le_bytes(body[pos + 12..pos + 16].try_into().unwrap()) as usize;
        let seq = u64::from_le_bytes(body[pos + 16..pos + 24].try_into().unwrap());
        pos += 24;
        if pos.saturating_add(klen) > body.len() {
            return Err(Error::corruption("index entry key truncated"));
        }
        let user_key = body[pos..pos + klen].to_vec();
        pos += klen;
        entries.push(IndexEntry {
            offset,
            len,
            first_key: InternalKey { user_key, seq },
        });
    }
    if pos != body.len() {
        return Err(Error::corruption("index block has trailing bytes"));
    }
    Ok(entries)
}

fn encode_bloom_block(bloom: &BloomFilter) -> Vec<u8> {
    let mut buf = bloom.encode();
    let checksum = crc32(&buf);
    buf.extend_from_slice(&checksum.to_le_bytes());
    buf
}

fn decode_bloom_block(raw: &[u8]) -> Result<BloomFilter> {
    let body = verify_trailing_crc(raw, "bloom block")?;
    BloomFilter::decode(body)
}

fn decode_data_block(raw: &[u8]) -> Result<Vec<(InternalKey, ValueEntry)>> {
    let body = verify_trailing_crc(raw, "data block")?;
    if body.len() < 4 {
        return Err(Error::corruption("data block truncated"));
    }
    let count = u32::from_le_bytes(body[0..4].try_into().unwrap()) as usize;
    let mut pos = 4usize;
    let mut out = Vec::with_capacity(count.min(4096));

    for _ in 0..count {
        if pos + 17 > body.len() {
            return Err(Error::corruption("data block entry header truncated"));
        }
        let kind = body[pos];
        let klen = u32::from_le_bytes(body[pos + 1..pos + 5].try_into().unwrap()) as usize;
        let vlen = u32::from_le_bytes(body[pos + 5..pos + 9].try_into().unwrap()) as usize;
        let seq = u64::from_le_bytes(body[pos + 9..pos + 17].try_into().unwrap());
        pos += 17;

        if pos.saturating_add(klen).saturating_add(vlen) > body.len() {
            return Err(Error::corruption("data block entry body truncated"));
        }
        let user_key = body[pos..pos + klen].to_vec();
        pos += klen;
        let value = match kind {
            0 => {
                let v = body[pos..pos + vlen].to_vec();
                pos += vlen;
                ValueEntry::Put(v)
            }
            1 => {
                if vlen != 0 {
                    return Err(Error::corruption("tombstone entry has non-zero value"));
                }
                ValueEntry::Delete
            }
            other => {
                return Err(Error::corruption(format!(
                    "unknown data block entry kind: {other}"
                )));
            }
        };
        out.push((InternalKey { user_key, seq }, value));
    }
    if pos != body.len() {
        return Err(Error::corruption("data block has trailing bytes"));
    }
    Ok(out)
}

fn verify_trailing_crc<'a>(raw: &'a [u8], label: &str) -> Result<&'a [u8]> {
    if raw.len() < 4 {
        return Err(Error::corruption(format!("{label} shorter than CRC32")));
    }
    let split = raw.len() - 4;
    let body = &raw[..split];
    let expected = u32::from_le_bytes(raw[split..].try_into().unwrap());
    let actual = crc32(body);
    if actual != expected {
        return Err(Error::corruption(format!(
            "{label} CRC32 mismatch: expected {expected:#010x}, got {actual:#010x}"
        )));
    }
    Ok(body)
}

fn read_at(file: &mut File, offset: u64, len: usize) -> Result<Vec<u8>> {
    file.seek(SeekFrom::Start(offset))?;
    let mut buf = vec![0u8; len];
    file.read_exact(&mut buf)?;
    Ok(buf)
}

fn tmp_sibling(path: &Path) -> PathBuf {
    let mut s = path.as_os_str().to_os_string();
    s.push(".tmp");
    PathBuf::from(s)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn spans_same_user_key_across_block_boundary() {
        let dir = std::env::temp_dir().join(format!("kvforge-sst-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("000001.sst");

        let mut builder = SsTableBuilder::create(&path, 1, 0, 64, 10).unwrap();
        let big = vec![b'x'; 80];
        builder
            .add(&InternalKey::new(b"alpha", 10), &ValueEntry::Put(big))
            .unwrap();
        builder
            .add(
                &InternalKey::new(b"alpha", 5),
                &ValueEntry::Put(b"older".to_vec()),
            )
            .unwrap();
        builder
            .add(&InternalKey::new(b"alpha", 2), &ValueEntry::Delete)
            .unwrap();
        builder
            .add(
                &InternalKey::new(b"beta", 7),
                &ValueEntry::Put(b"b".to_vec()),
            )
            .unwrap();
        let meta = builder.finish().unwrap();

        let sst = Arc::new(SsTable::open(&path, meta).unwrap());
        assert!(sst.block_count() >= 2);
        assert_eq!(
            sst.get(b"alpha", 10).unwrap(),
            TableLookup::Found(ValueEntry::Put(vec![b'x'; 80]))
        );
        assert_eq!(
            sst.get(b"alpha", 6).unwrap(),
            TableLookup::Found(ValueEntry::Put(b"older".to_vec()))
        );
        assert_eq!(
            sst.get(b"alpha", 2).unwrap(),
            TableLookup::Found(ValueEntry::Delete)
        );
        assert!(matches!(
            sst.get(b"alpha", 1).unwrap(),
            TableLookup::NotFound { .. }
        ));
        assert!(matches!(
            sst.get(b"missing", 100).unwrap(),
            TableLookup::NotFound { .. } | TableLookup::BloomSkipped
        ));
        assert_eq!(sst.verify().unwrap().entries_checked, 4);

        let _ = std::fs::remove_dir_all(&dir);
    }
}
