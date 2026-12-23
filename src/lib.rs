//! # kvforge
//!
//! Zero-dependency embedded LSM-Tree key-value storage engine written in pure Rust.
//!
//! Core components:
//! - CRC32-framed Write-Ahead Log (`wal`) with torn-write recovery
//! - Ordered MemTable with MVCC sequence ordering
//! - Immutable SSTables (`sstable`) with sparse binary-searched index and Bloom filters
//! - Atomic CRC32-protected `MANIFEST` (`manifest`)
//! - Leveled compaction with snapshot-aware tombstone garbage collection
//! - Point-in-time [`Snapshot`] isolation and atomic [`WriteBatch`] commits

pub mod bench;
pub mod bloom;
pub mod crc;
pub mod engine;
pub mod error;
pub mod manifest;
pub mod merge;
pub mod server;
pub mod sstable;
pub mod types;
pub mod wal;

pub use engine::{Engine, Snapshot};
pub use error::{Error, Result};
pub use types::{
    BatchOp, EngineStats, LevelStats, Options, TableMeta, ValueEntry, VerifyReport, WriteBatch,
};
