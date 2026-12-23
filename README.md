# kvforge

[![CI](https://github.com/grsimon815-ship-it/kvforge/actions/workflows/ci.yml/badge.svg)](https://github.com/grsimon815-ship-it/kvforge/actions/workflows/ci.yml)
![Rust](https://img.shields.io/badge/rust-1.75%2B-orange?logo=rust)
![Dependencies](https://img.shields.io/badge/dependencies-zero-brightgreen)
![License](https://img.shields.io/badge/license-MIT-blue)

A zero-dependency embedded **LSM-Tree** key-value storage engine written in pure Rust (`std` only).

`kvforge` implements the core internals of a modern log-structured storage engine from scratch—CRC32-protected write-ahead logging with torn-write recovery, MVCC snapshots, immutable SSTables with sparse binary-searched indexes and Bloom filters, atomic manifests, leveled compaction with snapshot-aware tombstone garbage collection, an integrity verifier, an interactive REPL, and a built-in benchmark harness.

## Features

- **Zero external crates** — pure Rust standard library; builds in seconds on Linux, macOS, and Windows.
- **Crash-safe WAL** — length-prefixed, IEEE CRC32-framed `WriteBatch` records with automatic tail truncation on torn writes.
- **MVCC & Snapshots** — `(user_key ASC, seq DESC)` internal key ordering with ref-counted `Snapshot` handles that stay consistent across flushes and compactions.
- **Immutable SSTables** — 4 KiB CRC32-protected data blocks, binary-searched sparse index, Kirsch–Mitzenmacher Bloom filters (~10 bits/key), and a fixed 64-byte footer (`KVFG`).
- **Leveled Compaction** — L0 → L1+ compaction via k-way min-heap `MergeIter`, trivial moves for non-overlapping L1+ files, and snapshot-aware tombstone garbage collection (never splits versions of the same user key across SSTable boundaries).
- **Atomic `MANIFEST`** — temp-write + `sync_all` + atomic rename tracking active SSTables, sequence watermarks, and WAL rotation.
- **Binary-search range & prefix scans** — `SsTable::iter_from` seeks straight to the candidate block before merging streams.
- **Thread-safe** — cheap `Engine::clone()`, `RwLock` read concurrency, and lock-free `AtomicU64` Bloom filter metrics.
- **Embedded Web Studio UI (`kvforge ui`)** — zero-dependency HTTP/1.1 server + self-contained dark-mode SPA (`RU` / `EN`) compiled straight into the single binary: Key-Value Explorer, live LSM-Tree level visualizer, MVCC Snapshot time-travel, built-in benchmark runner with throughput/latency charts, atomic Batch JSON commit, CRC32 verifier, and interactive console.
- **CLI, REPL & Verifier** — `ui`, `set`, `get`, `del`, `scan`, `prefix`, `compact`, `stats --json`, `verify --json`, `bench`, and interactive `repl`.

## Architecture

```text
  put / delete / write(batch)                get / scan / prefix / snapshot
              │                                            │
              ▼                                            ▼
    ┌───────────────────┐                      ┌────────────────────────┐
    │  WAL (wal-*.log)  │  CRC32 + sync        │   Read Path (MVCC)     │
    └─────────┬─────────┘                      │  MemTable ─► L0 ─► L1+ │
              ▼                                │  (Bloom + Sparse Idx)  │
    ┌───────────────────┐                      └────────────────────────┘
    │  MemTable (RAM)   │  BTreeMap<(key, ↓seq)>
    └─────────┬─────────┘
              │ flush (threshold / manual)
              ▼
    ┌───────────────────────────────────────────┐
    │   L0 SSTables (overlapping, newest-first) │
    └─────────────────────┬─────────────────────┘
                          │ leveled compaction (k-way MergeIter)
                          ▼
    ┌───────────────────────────────────────────┐
    │   L1 → L2 → L3 (sorted, non-overlapping)  │
    └───────────────────────────────────────────┘
           tracked atomically by MANIFEST
```

### On-Disk Formats

- **WAL (`wal-XXXXXX.log`)**:
  `[payload_len: u32][crc32: u32][base_seq: u64][op_count: u32][ops...]`
- **SSTable (`XXXXXX.sst`)**:
  `[Data Block 0..N-1][Index Block][Bloom Block][Footer (64 B)]`
  - Every block ends with an IEEE 802.3 CRC32 checksum.
  - Footer holds `index_offset`, `index_len`, `bloom_offset`, `bloom_len`, `entry_count`, `min_seq`, `max_seq`, `version`, `magic ("KVFG")`, and `crc32`.
- **MANIFEST**:
  Atomic snapshot (`MANIFEST.tmp` → `sync_all` → `rename`) with magic `KVFM`, version, `next_file_id`, `active_wal_id`, `flushed_seq`, table metadata list, and trailing CRC32.

## Quick Start

### Build & Test

```bash
cargo test --all-targets
cargo build --release
```

### Web Studio UI

Launch the built-in browser workbench (opens `http://127.0.0.1:7878` automatically):

```bash
kvforge ui ./mydb
# or custom port without auto-opening browser:
kvforge ui ./mydb --port 8080 --no-open
```

Included tabs:
- **Explorer** — prefix search, quick category filters, JSON pretty-printing, create/edit/delete, atomic Batch JSON, and Export JSON.
- **LSM Architecture** — live visualization of WAL, MemTable utilization, and every L0–L3 SSTable file with key ranges and click-to-inspect metadata.
- **Snapshots (MVCC)** — pin named snapshots and inspect historical database state side by side while live writes and compactions continue.
- **Benchmark** — run multi-phase storage benchmarks from the UI with live Ops/sec and p50/p95/p99 latency charts.
- **Console** — interactive command runner with history (`ArrowUp`/`ArrowDown`) and quick-action chips.

### CLI Usage

```bash
# Basic CRUD
kvforge set ./mydb user:1 alice
kvforge set ./mydb user:2 bob
kvforge get ./mydb user:1
kvforge prefix ./mydb user:
kvforge del ./mydb user:2
kvforge scan ./mydb --limit 50

# Maintenance & diagnostics
kvforge compact ./mydb
kvforge stats ./mydb
kvforge stats ./mydb --json
kvforge verify ./mydb
kvforge verify ./mydb --json

# Interactive shell
kvforge repl ./mydb

# Built-in benchmark
kvforge bench --ops 50000 --value-size 128
```

### Library Example

Run the bundled example with `cargo run --example embedded`:

```rust
use kvforge::{Engine, WriteBatch};

fn main() -> kvforge::Result<()> {
    let db = Engine::open_default("./mydb")?;

    let mut batch = WriteBatch::new();
    batch
        .put(b"user:1001", b"alice")
        .put(b"user:1002", b"bob")
        .put(b"config:theme", b"dark");
    db.write(batch)?;

    let snap = db.snapshot()?;
    db.put(b"user:1001", b"alice-updated")?;
    db.delete(b"user:1002")?;

    assert_eq!(snap.get(b"user:1001")?.as_deref(), Some(&b"alice"[..]));
    assert_eq!(db.get(b"user:1001")?.as_deref(), Some(&b"alice-updated"[..]));

    db.compact_all()?;
    assert!(db.verify()?.is_ok());
    Ok(())
}
```

## Benchmark Results

Measured with `target/release/kvforge bench --ops 50000 --value-size 128` on Windows (`x86_64-pc-windows-gnu`, `rustc 1.100.1`, default non-fsynced WAL writes, 256 KiB MemTable, 1 MiB L1 budget):

| Phase | Ops | Ops/sec | MB/sec | p50 (µs) | p95 (µs) | p99 (µs) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Sequential Write | 50,000 | 46,042 | 6.15 | 3.4 | 5.4 | 19.2 |
| Random Overwrite | 25,000 | 19,308 | 2.58 | 3.4 | 5.4 | 21.5 |
| Random Point Read | 20,000 | 57,256 | 7.64 | 15.4 | 27.3 | 32.4 |
| In-Range Miss (Bloom) | 20,000 | 928,126 | 10.62 | 0.4 | 0.9 | 16.6 |
| Prefix Scan (100) | 50 | 8,726 | 106.61 | 108.6 | 135.8 | 165.0 |

- **Flushes / Compactions**: `45` / `30` (`17` SSTables, `8.23 MiB`)
- **Write amplification**: `6.26x`
- **Bloom filter (in-range miss phase)**: `47,952` checks, **`99.2%` skipped**, **`0.77%` FP rate**

## Project Structure

```text
src/
├── lib.rs       # Public library exports
├── error.rs     # Typed Error & Result
├── crc.rs       # Pure-Rust IEEE CRC32 & 64-bit SplitMix hash
├── types.rs     # Options, InternalKey, WriteBatch, stats & metadata types
├── bloom.rs     # Double-hashed Bloom filter with encode/decode
├── wal.rs       # Append-only CRC32 WAL + torn-write recovery & verify
├── sstable.rs   # SSTable builder, reader (Bloom + sparse index), iter_from, verify
├── manifest.rs  # Atomic MANIFEST snapshot persistence
├── merge.rs     # K-way min-heap MergeIter
├── engine.rs    # Engine, MVCC Snapshot, flush, compaction, verify
├── bench.rs     # Reproducible benchmark suite
├── server.rs    # Zero-dep HTTP/1.1 server, JSON parser, and REST API
├── web/
│   └── index.html # Embedded RU/EN Web Studio SPA (compiled via include_str!)
└── main.rs      # CLI & interactive REPL
tests/
└── integration.rs
examples/
└── embedded.rs
```

## License

MIT — see [LICENSE](LICENSE).
