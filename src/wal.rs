//! Append-only CRC32-framed Write-Ahead Log (WAL) with torn-write recovery.
//!
//! Each record stores an atomic [`WriteBatch`]:
//! `[payload_len: u32 LE][crc32: u32 LE][base_seq: u64 LE][op_count: u32 LE][ops...]`
//! where each op is `[kind: u8][key_len: u32 LE][val_len: u32 LE][key][value]`.

use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use crate::crc::crc32;
use crate::error::{Error, Result};
use crate::types::{BatchOp, WriteBatch};

const FRAME_HEADER_LEN: usize = 8; // payload_len (4) + crc32 (4)
const PAYLOAD_HEADER_LEN: usize = 12; // base_seq (8) + op_count (4)
const MAX_FRAME_BYTES: usize = 256 * 1024 * 1024;

/// A decoded WAL frame paired with its starting MVCC sequence number.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WalRecord {
    pub base_seq: u64,
    pub ops: Vec<BatchOp>,
}

/// Summary returned when recovering records from a WAL file.
#[derive(Debug, Clone)]
pub struct WalRecovery {
    pub records: Vec<WalRecord>,
    pub valid_bytes: u64,
    pub truncated_bytes: u64,
}

/// Append-only writer for a single WAL file.
pub struct WalWriter {
    path: PathBuf,
    file: File,
    bytes_written: u64,
    sync_writes: bool,
}

impl WalWriter {
    /// Open or create a WAL file for appending, starting at the current file length.
    pub fn open(path: impl Into<PathBuf>, sync_writes: bool) -> Result<Self> {
        let path = path.into();
        let file = OpenOptions::new().create(true).append(true).open(&path)?;
        let bytes_written = file.metadata()?.len();
        Ok(Self {
            path,
            file,
            bytes_written,
            sync_writes,
        })
    }

    /// Encode and append an atomic [`WriteBatch`] starting at `base_seq`.
    pub fn append(&mut self, base_seq: u64, batch: &WriteBatch) -> Result<u64> {
        if batch.is_empty() {
            return Ok(0);
        }
        let payload = encode_payload(base_seq, &batch.ops)?;
        let checksum = crc32(&payload);
        let payload_len = u32::try_from(payload.len())
            .map_err(|_| Error::invalid_input("WAL batch exceeds u32 length limit"))?;

        let mut frame = Vec::with_capacity(FRAME_HEADER_LEN + payload.len());
        frame.extend_from_slice(&payload_len.to_le_bytes());
        frame.extend_from_slice(&checksum.to_le_bytes());
        frame.extend_from_slice(&payload);

        self.file.write_all(&frame)?;
        if self.sync_writes {
            self.file.sync_data()?;
        }
        let written = frame.len() as u64;
        self.bytes_written += written;
        Ok(written)
    }

    /// Force buffered OS writes to durable storage.
    pub fn sync(&mut self) -> Result<()> {
        self.file.sync_data()?;
        Ok(())
    }

    pub fn bytes_written(&self) -> u64 {
        self.bytes_written
    }

    pub fn path(&self) -> &Path {
        &self.path
    }
}

/// Replay a WAL file, optionally truncating a trailing torn/corrupt frame.
pub fn recover_wal(path: &Path, truncate_tail: bool) -> Result<WalRecovery> {
    if !path.exists() {
        return Ok(WalRecovery {
            records: Vec::new(),
            valid_bytes: 0,
            truncated_bytes: 0,
        });
    }

    let mut file = OpenOptions::new()
        .read(true)
        .write(truncate_tail)
        .open(path)?;
    let total_len = file.metadata()?.len();
    let mut offset = 0u64;
    let mut records = Vec::new();
    let mut header = [0u8; FRAME_HEADER_LEN];

    while offset < total_len {
        let remaining = total_len - offset;
        if remaining < FRAME_HEADER_LEN as u64 {
            break;
        }
        file.seek(SeekFrom::Start(offset))?;
        if file.read_exact(&mut header).is_err() {
            break;
        }
        let payload_len = u32::from_le_bytes(header[0..4].try_into().unwrap()) as usize;
        let expected_crc = u32::from_le_bytes(header[4..8].try_into().unwrap());

        if !(PAYLOAD_HEADER_LEN..=MAX_FRAME_BYTES).contains(&payload_len)
            || (FRAME_HEADER_LEN + payload_len) as u64 > remaining
        {
            break;
        }

        let mut payload = vec![0u8; payload_len];
        if file.read_exact(&mut payload).is_err() {
            break;
        }
        if crc32(&payload) != expected_crc {
            break;
        }
        let Ok(record) = decode_payload(&payload) else {
            break;
        };

        records.push(record);
        offset += (FRAME_HEADER_LEN + payload_len) as u64;
    }

    let truncated_bytes = total_len.saturating_sub(offset);
    if truncated_bytes > 0 && truncate_tail {
        file.set_len(offset)?;
        file.sync_data()?;
    }

    Ok(WalRecovery {
        records,
        valid_bytes: offset,
        truncated_bytes,
    })
}

/// Strictly validate all WAL frames without mutating the file.
pub fn verify_wal(path: &Path) -> Result<u64> {
    if !path.exists() {
        return Ok(0);
    }
    let recovery = recover_wal(path, false)?;
    if recovery.truncated_bytes > 0 {
        return Err(Error::corruption(format!(
            "WAL {} has {} trailing corrupt/incomplete bytes at offset {}",
            path.display(),
            recovery.truncated_bytes,
            recovery.valid_bytes
        )));
    }
    Ok(recovery.records.len() as u64)
}

fn encode_payload(base_seq: u64, ops: &[BatchOp]) -> Result<Vec<u8>> {
    let op_count = u32::try_from(ops.len())
        .map_err(|_| Error::invalid_input("WAL batch has too many operations"))?;
    let mut size = PAYLOAD_HEADER_LEN;
    for op in ops {
        match op {
            BatchOp::Put { key, value } => size = size.saturating_add(9 + key.len() + value.len()),
            BatchOp::Delete { key } => size = size.saturating_add(9 + key.len()),
        }
    }
    if size > MAX_FRAME_BYTES {
        return Err(Error::invalid_input("WAL batch exceeds maximum frame size"));
    }

    let mut buf = Vec::with_capacity(size);
    buf.extend_from_slice(&base_seq.to_le_bytes());
    buf.extend_from_slice(&op_count.to_le_bytes());
    for op in ops {
        match op {
            BatchOp::Put { key, value } => {
                let klen = u32::try_from(key.len())
                    .map_err(|_| Error::invalid_input("key exceeds u32 length limit"))?;
                let vlen = u32::try_from(value.len())
                    .map_err(|_| Error::invalid_input("value exceeds u32 length limit"))?;
                buf.push(0);
                buf.extend_from_slice(&klen.to_le_bytes());
                buf.extend_from_slice(&vlen.to_le_bytes());
                buf.extend_from_slice(key);
                buf.extend_from_slice(value);
            }
            BatchOp::Delete { key } => {
                let klen = u32::try_from(key.len())
                    .map_err(|_| Error::invalid_input("key exceeds u32 length limit"))?;
                buf.push(1);
                buf.extend_from_slice(&klen.to_le_bytes());
                buf.extend_from_slice(&0u32.to_le_bytes());
                buf.extend_from_slice(key);
            }
        }
    }
    Ok(buf)
}

fn decode_payload(payload: &[u8]) -> Result<WalRecord> {
    if payload.len() < PAYLOAD_HEADER_LEN {
        return Err(Error::corruption("WAL payload shorter than header"));
    }
    let base_seq = u64::from_le_bytes(payload[0..8].try_into().unwrap());
    let op_count = u32::from_le_bytes(payload[8..12].try_into().unwrap()) as usize;
    let mut pos = PAYLOAD_HEADER_LEN;
    let mut ops = Vec::with_capacity(op_count.min(1024));

    for _ in 0..op_count {
        if pos + 9 > payload.len() {
            return Err(Error::corruption("WAL op header truncated"));
        }
        let kind = payload[pos];
        let klen = u32::from_le_bytes(payload[pos + 1..pos + 5].try_into().unwrap()) as usize;
        let vlen = u32::from_le_bytes(payload[pos + 5..pos + 9].try_into().unwrap()) as usize;
        pos += 9;

        if pos.saturating_add(klen).saturating_add(vlen) > payload.len() {
            return Err(Error::corruption("WAL op body truncated"));
        }
        let key = payload[pos..pos + klen].to_vec();
        pos += klen;
        let value = payload[pos..pos + vlen].to_vec();
        pos += vlen;

        match kind {
            0 => ops.push(BatchOp::Put { key, value }),
            1 => {
                if vlen != 0 {
                    return Err(Error::corruption("WAL delete op has non-empty value"));
                }
                ops.push(BatchOp::Delete { key });
            }
            other => {
                return Err(Error::corruption(format!("unknown WAL op kind: {other}")));
            }
        }
    }

    if pos != payload.len() {
        return Err(Error::corruption(
            "WAL payload has unexpected trailing bytes",
        ));
    }

    Ok(WalRecord { base_seq, ops })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip_and_torn_write_recovery() {
        let dir = std::env::temp_dir().join(format!("kvforge-wal-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("wal-1.log");

        let mut writer = WalWriter::open(&path, false).unwrap();
        let mut b1 = WriteBatch::new();
        b1.put(b"k1", b"v1").put(b"k2", b"v2");
        writer.append(1, &b1).unwrap();
        let mut b2 = WriteBatch::new();
        b2.delete(b"k1");
        writer.append(3, &b2).unwrap();
        drop(writer);

        assert_eq!(verify_wal(&path).unwrap(), 2);

        // Append partial torn bytes to simulate crash mid-write.
        let mut raw = OpenOptions::new().append(true).open(&path).unwrap();
        raw.write_all(&[0x12, 0x00, 0x00, 0x00, 0xDE, 0xAD])
            .unwrap();
        drop(raw);

        assert!(verify_wal(&path).is_err());
        let rec = recover_wal(&path, true).unwrap();
        assert_eq!(rec.records.len(), 2);
        assert_eq!(rec.truncated_bytes, 6);
        assert_eq!(verify_wal(&path).unwrap(), 2);

        let _ = std::fs::remove_dir_all(&dir);
    }
}
