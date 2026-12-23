use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;

use kvforge::{Engine, Options, WriteBatch};

static COUNTER: AtomicUsize = AtomicUsize::new(0);

fn temp_db(label: &str) -> PathBuf {
    let id = COUNTER.fetch_add(1, Ordering::Relaxed);
    let path = std::env::temp_dir().join(format!("kvforge-it-{label}-{}-{id}", std::process::id()));
    let _ = fs::remove_dir_all(&path);
    path
}

#[test]
fn basic_crud_persistence_and_tombstones() {
    let dir = temp_db("crud");
    {
        let db = Engine::open_default(&dir).unwrap();
        db.put(b"user:1", b"alice").unwrap();
        db.put(b"user:2", b"bob").unwrap();
        db.put(b"user:1", b"alice-v2").unwrap();
        assert_eq!(
            db.get(b"user:1").unwrap().as_deref(),
            Some(&b"alice-v2"[..])
        );
        db.delete(b"user:2").unwrap();
        assert_eq!(db.get(b"user:2").unwrap(), None);
        assert_eq!(db.get(b"missing").unwrap(), None);
    }

    // Reopen strictly from WAL recovery.
    {
        let db = Engine::open_default(&dir).unwrap();
        assert_eq!(
            db.get(b"user:1").unwrap().as_deref(),
            Some(&b"alice-v2"[..])
        );
        assert_eq!(db.get(b"user:2").unwrap(), None);
        db.flush().unwrap();
        assert!(db.verify().unwrap().is_ok());
    }

    // Reopen strictly from flushed SSTables.
    {
        let db = Engine::open_default(&dir).unwrap();
        assert_eq!(
            db.get(b"user:1").unwrap().as_deref(),
            Some(&b"alice-v2"[..])
        );
        assert_eq!(db.get(b"user:2").unwrap(), None);
    }
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn atomic_write_batch_and_same_key_ordering() {
    let dir = temp_db("batch");
    let db = Engine::open_default(&dir).unwrap();

    let mut batch = WriteBatch::new();
    batch
        .put(b"a", b"1")
        .put(b"a", b"2")
        .put(b"b", b"hello")
        .delete(b"c")
        .put(b"c", b"revived");
    db.write(batch).unwrap();

    assert_eq!(db.get(b"a").unwrap().as_deref(), Some(&b"2"[..]));
    assert_eq!(db.get(b"b").unwrap().as_deref(), Some(&b"hello"[..]));
    assert_eq!(db.get(b"c").unwrap().as_deref(), Some(&b"revived"[..]));

    db.flush().unwrap();
    assert!(db.verify().unwrap().is_ok());
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn mvcc_snapshot_survives_compaction_and_tombstones() {
    let dir = temp_db("snapshot");
    let opts = Options {
        memtable_max_bytes: 2048,
        block_size_bytes: 256,
        l0_compaction_trigger: 2,
        level_base_bytes: 4096,
        target_sstable_bytes: 2048,
        ..Options::default()
    };
    let db = Engine::open(&dir, opts).unwrap();

    db.put(b"k1", b"v1").unwrap();
    db.put(b"k2", b"v2").unwrap();
    let snap = db.snapshot().unwrap();

    // Mutate and delete keys across many flushes & compactions while snapshot stays alive.
    db.put(b"k1", b"v1-new").unwrap();
    db.delete(b"k2").unwrap();
    for i in 0..300 {
        let k = format!("noise:{i:04}");
        let v = format!("payload-{i:04}-{}", "x".repeat(40));
        db.put(k.into_bytes(), v.into_bytes()).unwrap();
    }
    db.compact_all().unwrap();

    // Snapshot still sees original world!
    assert_eq!(snap.get(b"k1").unwrap().as_deref(), Some(&b"v1"[..]));
    assert_eq!(snap.get(b"k2").unwrap().as_deref(), Some(&b"v2"[..]));
    assert_eq!(snap.get(b"noise:0001").unwrap(), None);
    assert_eq!(snap.scan(None, None, None).unwrap().len(), 2);

    // Live DB sees updated world.
    assert_eq!(db.get(b"k1").unwrap().as_deref(), Some(&b"v1-new"[..]));
    assert_eq!(db.get(b"k2").unwrap(), None);

    drop(snap);
    db.compact_all().unwrap();
    let stats = db.stats().unwrap();
    assert_eq!(stats.active_snapshots, 0);
    assert!(stats.compactions > 0);
    assert!(db.verify().unwrap().is_ok());

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn leveled_compaction_and_prefix_scan() {
    let dir = temp_db("compact");
    let opts = Options {
        memtable_max_bytes: 4096,
        block_size_bytes: 512,
        l0_compaction_trigger: 3,
        level_base_bytes: 8192,
        level_size_multiplier: 3,
        target_sstable_bytes: 4096,
        ..Options::default()
    };
    let db = Engine::open(&dir, opts).unwrap();

    for i in 0..800 {
        let key = format!("item:{i:04}");
        let val = format!("val:{i:04}:{}", "z".repeat(48));
        db.put(key.into_bytes(), val.into_bytes()).unwrap();
    }
    // Overwrite and delete subsets.
    for i in 0..200 {
        let key = format!("item:{i:04}");
        if i % 2 == 0 {
            db.delete(key.into_bytes()).unwrap();
        } else {
            db.put(key.into_bytes(), b"updated".to_vec()).unwrap();
        }
    }
    db.compact_all().unwrap();

    for i in 0..800 {
        let key = format!("item:{i:04}");
        let got = db.get(key.as_bytes()).unwrap();
        if i < 200 && i % 2 == 0 {
            assert_eq!(got, None, "deleted key {key} resurrected");
        } else if i < 200 {
            assert_eq!(got.as_deref(), Some(&b"updated"[..]));
        } else {
            let expected = format!("val:{i:04}:{}", "z".repeat(48));
            assert_eq!(got.as_deref(), Some(expected.as_bytes()));
        }
    }

    let pfx = db.scan_prefix(b"item:07", Some(25)).unwrap();
    assert_eq!(pfx.len(), 25);
    assert_eq!(pfx[0].0, b"item:0700");
    assert_eq!(pfx[24].0, b"item:0724");

    // Prefix edge case: 0xFF byte prefix wraps cleanly.
    db.put(vec![0xFF, 0xFF, 0x01], b"edge".to_vec()).unwrap();
    let edge = db.scan_prefix(&[0xFF, 0xFF], None).unwrap();
    assert_eq!(edge, vec![(vec![0xFF, 0xFF, 0x01], b"edge".to_vec())]);

    let report = db.verify().unwrap();
    assert!(report.is_ok(), "verify errors: {:?}", report.errors);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn recovers_from_torn_wal_tail_and_detects_sst_bitflip() {
    let dir = temp_db("recovery");
    {
        let db = Engine::open_default(&dir).unwrap();
        db.put(b"safe", b"value-1").unwrap();
        db.put(b"also-safe", b"value-2").unwrap();
    }

    // Corrupt trailing bytes of the active WAL segment.
    let wal = fs::read_dir(&dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|p| p.extension().and_then(|s| s.to_str()) == Some("log"))
        .unwrap();
    let mut f = OpenOptions::new().append(true).open(&wal).unwrap();
    f.write_all(b"GARBAGE_TORN_FRAME").unwrap();
    drop(f);

    {
        let db = Engine::open_default(&dir).unwrap();
        assert_eq!(db.stats().unwrap().wal_truncated_bytes, 18);
        assert_eq!(db.get(b"safe").unwrap().as_deref(), Some(&b"value-1"[..]));
        assert_eq!(
            db.get(b"also-safe").unwrap().as_deref(),
            Some(&b"value-2"[..])
        );
        db.flush().unwrap();
        assert!(db.verify().unwrap().is_ok());
    }

    // Flip one byte in an SSTable and verify checksum failure is caught.
    let sst = fs::read_dir(&dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|p| p.extension().and_then(|s| s.to_str()) == Some("sst"))
        .unwrap();
    let mut bytes = fs::read(&sst).unwrap();
    bytes[5] ^= 0xAA;
    fs::write(&sst, bytes).unwrap();

    let db = Engine::open_default(&dir).unwrap();
    let report = db.verify().unwrap();
    assert!(!report.is_ok());

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn concurrent_readers_and_writers() {
    let dir = temp_db("threads");
    let db = Engine::open_default(&dir).unwrap();
    for i in 0..200 {
        db.put(format!("seed:{i:04}").into_bytes(), b"ok".to_vec())
            .unwrap();
    }

    let mut handles = Vec::new();
    for t in 0..4 {
        let clone = db.clone();
        handles.push(thread::spawn(move || {
            for i in 0..200 {
                clone
                    .put(
                        format!("t{t}:{i:04}").into_bytes(),
                        format!("v-{t}-{i}").into_bytes(),
                    )
                    .unwrap();
                let seed = clone.get(format!("seed:{i:04}").as_bytes()).unwrap();
                assert_eq!(seed.as_deref(), Some(&b"ok"[..]));
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }

    db.compact_all().unwrap();
    for t in 0..4 {
        let rows = db.scan_prefix(format!("t{t}:").as_bytes(), None).unwrap();
        assert_eq!(rows.len(), 200);
    }
    assert!(db.verify().unwrap().is_ok());
    let _ = fs::remove_dir_all(&dir);
}
