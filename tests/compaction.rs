use std::fs;
use tidaldb::{Db, SyncPolicy};

#[test]
fn merging_preserves_newer_writes_and_recovery_handles_unretired_inputs() {
    let root = std::env::temp_dir().join(format!("tidal-merge-{}", std::process::id()));
    fs::create_dir(&root).unwrap();
    let mut db = Db::open(&root, SyncPolicy::Always).unwrap();
    db.put(b"x", b"old").unwrap();
    db.put(b"gone", b"value").unwrap();
    db.flush().unwrap();
    let first = root.join("00000000000000000002.sst");
    let backup = fs::read(&first).unwrap();
    let snapshot = db.snapshot().unwrap();
    db.delete(b"gone").unwrap();
    db.flush().unwrap();
    assert!(db.start_compaction().unwrap());
    db.put(b"x", b"new").unwrap();
    db.flush().unwrap();
    db.finish_compaction().unwrap();
    assert_eq!(snapshot.get(b"gone"), Some(&b"value"[..]));
    assert_eq!(db.get(b"gone").unwrap(), None);
    assert_eq!(db.get(b"x").unwrap().unwrap(), b"new");
    assert!(!first.exists());
    drop(db);
    // Recreate the disk state between atomic rename and retiring the last old input.
    fs::write(&first, backup).unwrap();
    let mut db = Db::open(&root, SyncPolicy::Always).unwrap();
    assert_eq!(db.get(b"gone").unwrap(), None);
    assert_eq!(db.get(b"x").unwrap().unwrap(), b"new");
    assert!(!first.exists());
    db.delete(b"x").unwrap();
    db.flush().unwrap();
    assert!(db.start_compaction().unwrap());
    drop(db);
    let mut db = Db::open(&root, SyncPolicy::Always).unwrap();
    assert_eq!(db.snapshot().unwrap().scan(vec![], vec![255]).count(), 0);
    drop(db);
    fs::remove_dir_all(root).unwrap();
}
