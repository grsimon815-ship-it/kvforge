//! Atomic CRC32-protected MANIFEST snapshot describing active SSTables and sequence watermarks.

use std::fs::{self, File};
use std::io::Write;
use std::path::Path;

use crate::crc::crc32;
use crate::error::{Error, Result};
use crate::types::TableMeta;

const MANIFEST_MAGIC: [u8; 4] = *b"KVFM";
const MANIFEST_VERSION: u32 = 1;
pub const MANIFEST_FILE: &str = "MANIFEST";

/// Durable database state snapshot persisted in `MANIFEST`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Manifest {
    pub next_file_id: u64,
    pub active_wal_id: u64,
    pub flushed_seq: u64,
    pub tables: Vec<TableMeta>,
}

impl Default for Manifest {
    fn default() -> Self {
        Self {
            next_file_id: 2,
            active_wal_id: 1,
            flushed_seq: 0,
            tables: Vec::new(),
        }
    }
}

impl Manifest {
    /// Load `MANIFEST` from `dir`, or return a fresh default manifest if it does not exist yet.
    pub fn load(dir: &Path) -> Result<Option<Self>> {
        let path = dir.join(MANIFEST_FILE);
        if !path.exists() {
            return Ok(None);
        }
        let raw = fs::read(&path)?;
        Ok(Some(Self::decode(&raw)?))
    }

    /// Persist atomically via `MANIFEST.tmp` -> `sync_all` -> `rename`.
    pub fn save(&self, dir: &Path) -> Result<()> {
        let bytes = self.encode()?;
        let tmp = dir.join("MANIFEST.tmp");
        let dst = dir.join(MANIFEST_FILE);
        {
            let mut file = File::create(&tmp)?;
            file.write_all(&bytes)?;
            file.sync_all()?;
        }
        fs::rename(&tmp, &dst)?;
        Ok(())
    }

    fn encode(&self) -> Result<Vec<u8>> {
        let table_count = u32::try_from(self.tables.len())
            .map_err(|_| Error::invalid_input("manifest has too many SSTables"))?;
        let mut buf = Vec::with_capacity(40 + self.tables.len() * 64);
        buf.extend_from_slice(&MANIFEST_MAGIC);
        buf.extend_from_slice(&MANIFEST_VERSION.to_le_bytes());
        buf.extend_from_slice(&self.next_file_id.to_le_bytes());
        buf.extend_from_slice(&self.active_wal_id.to_le_bytes());
        buf.extend_from_slice(&self.flushed_seq.to_le_bytes());
        buf.extend_from_slice(&table_count.to_le_bytes());

        for t in &self.tables {
            let level = u32::try_from(t.level)
                .map_err(|_| Error::invalid_input("level index exceeds u32"))?;
            let min_len = u32::try_from(t.min_key.len())
                .map_err(|_| Error::invalid_input("min_key exceeds u32 length"))?;
            let max_len = u32::try_from(t.max_key.len())
                .map_err(|_| Error::invalid_input("max_key exceeds u32 length"))?;
            buf.extend_from_slice(&t.file_id.to_le_bytes());
            buf.extend_from_slice(&level.to_le_bytes());
            buf.extend_from_slice(&t.file_size.to_le_bytes());
            buf.extend_from_slice(&t.entry_count.to_le_bytes());
            buf.extend_from_slice(&t.min_seq.to_le_bytes());
            buf.extend_from_slice(&t.max_seq.to_le_bytes());
            buf.extend_from_slice(&min_len.to_le_bytes());
            buf.extend_from_slice(&max_len.to_le_bytes());
            buf.extend_from_slice(&t.min_key);
            buf.extend_from_slice(&t.max_key);
        }

        let checksum = crc32(&buf);
        buf.extend_from_slice(&checksum.to_le_bytes());
        Ok(buf)
    }

    fn decode(raw: &[u8]) -> Result<Self> {
        if raw.len() < 40 {
            return Err(Error::corruption("MANIFEST file truncated"));
        }
        let split = raw.len() - 4;
        let body = &raw[..split];
        let expected_crc = u32::from_le_bytes(raw[split..].try_into().unwrap());
        if crc32(body) != expected_crc {
            return Err(Error::corruption("MANIFEST CRC32 mismatch"));
        }
        if body[0..4] != MANIFEST_MAGIC {
            return Err(Error::corruption("MANIFEST magic mismatch"));
        }
        let version = u32::from_le_bytes(body[4..8].try_into().unwrap());
        if version != MANIFEST_VERSION {
            return Err(Error::corruption(format!(
                "unsupported MANIFEST version: {version}"
            )));
        }
        let next_file_id = u64::from_le_bytes(body[8..16].try_into().unwrap());
        let active_wal_id = u64::from_le_bytes(body[16..24].try_into().unwrap());
        let flushed_seq = u64::from_le_bytes(body[24..32].try_into().unwrap());
        let table_count = u32::from_le_bytes(body[32..36].try_into().unwrap()) as usize;

        let mut pos = 36usize;
        let mut tables = Vec::with_capacity(table_count.min(4096));
        for _ in 0..table_count {
            if pos + 52 > body.len() {
                return Err(Error::corruption("MANIFEST table entry truncated"));
            }
            let file_id = u64::from_le_bytes(body[pos..pos + 8].try_into().unwrap());
            let level = u32::from_le_bytes(body[pos + 8..pos + 12].try_into().unwrap()) as usize;
            let file_size = u64::from_le_bytes(body[pos + 12..pos + 20].try_into().unwrap());
            let entry_count = u64::from_le_bytes(body[pos + 20..pos + 28].try_into().unwrap());
            let min_seq = u64::from_le_bytes(body[pos + 28..pos + 36].try_into().unwrap());
            let max_seq = u64::from_le_bytes(body[pos + 36..pos + 44].try_into().unwrap());
            let min_len = u32::from_le_bytes(body[pos + 44..pos + 48].try_into().unwrap()) as usize;
            let max_len = u32::from_le_bytes(body[pos + 48..pos + 52].try_into().unwrap()) as usize;
            pos += 52;
            if pos.saturating_add(min_len).saturating_add(max_len) > body.len() {
                return Err(Error::corruption("MANIFEST key bounds truncated"));
            }
            let min_key = body[pos..pos + min_len].to_vec();
            pos += min_len;
            let max_key = body[pos..pos + max_len].to_vec();
            pos += max_len;
            tables.push(TableMeta {
                file_id,
                level,
                file_size,
                entry_count,
                min_seq,
                max_seq,
                min_key,
                max_key,
            });
        }

        if pos != body.len() {
            return Err(Error::corruption("MANIFEST has unexpected trailing bytes"));
        }

        Ok(Self {
            next_file_id,
            active_wal_id,
            flushed_seq,
            tables,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn manifest_roundtrip() {
        let dir =
            std::env::temp_dir().join(format!("kvforge-manifest-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let m = Manifest {
            next_file_id: 12,
            active_wal_id: 11,
            flushed_seq: 420,
            tables: vec![TableMeta {
                file_id: 5,
                level: 1,
                file_size: 8192,
                entry_count: 100,
                min_seq: 1,
                max_seq: 200,
                min_key: b"aaa".to_vec(),
                max_key: b"zzz".to_vec(),
            }],
        };
        m.save(&dir).unwrap();
        let loaded = Manifest::load(&dir).unwrap().unwrap();
        assert_eq!(m, loaded);

        // Corrupt a single byte and ensure CRC detects it.
        let mut raw = fs::read(dir.join(MANIFEST_FILE)).unwrap();
        raw[10] ^= 0xFF;
        fs::write(dir.join(MANIFEST_FILE), raw).unwrap();
        assert!(Manifest::load(&dir).is_err());

        let _ = std::fs::remove_dir_all(&dir);
    }
}
