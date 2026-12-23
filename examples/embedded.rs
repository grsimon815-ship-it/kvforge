use kvforge::{Engine, WriteBatch};

fn main() -> kvforge::Result<()> {
    let dir = std::env::temp_dir().join("kvforge-example-db");
    let _ = std::fs::remove_dir_all(&dir);

    let db = Engine::open_default(&dir)?;

    // Atomic batch commit.
    let mut batch = WriteBatch::new();
    batch
        .put(b"user:1001", b"alice")
        .put(b"user:1002", b"bob")
        .put(b"config:theme", b"dark");
    db.write(batch)?;

    // Pin an MVCC snapshot before modifying keys.
    let snap = db.snapshot()?;
    db.put(b"user:1001", b"alice-updated")?;
    db.delete(b"user:1002")?;

    println!(
        "snapshot user:1001 = {:?}",
        snap.get(b"user:1001")?
            .map(|b| String::from_utf8_lossy(&b).into_owned())
    );
    println!(
        "live     user:1001 = {:?}",
        db.get(b"user:1001")?
            .map(|b| String::from_utf8_lossy(&b).into_owned())
    );

    println!("prefix 'user:' (live):");
    for (k, v) in db.scan_prefix(b"user:", None)? {
        println!(
            "  {} = {}",
            String::from_utf8_lossy(&k),
            String::from_utf8_lossy(&v)
        );
    }

    db.compact_all()?;
    let stats = db.stats()?;
    println!(
        "stats: seq={} sst_tables={} write_amp={:.2}x verify_ok={}",
        stats.seq,
        stats.total_sst_tables,
        stats.write_amplification(),
        db.verify()?.is_ok()
    );

    let _ = std::fs::remove_dir_all(&dir);
    Ok(())
}
