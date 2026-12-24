use tidaldb::{Db, SyncPolicy};
#[test]
fn frozen_reads_and_active_tombstones_survive_recovery() {
    let path = std::env::temp_dir().join(format!(
        "tidal-immutable-{}-{:?}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir(&path).unwrap();
    {
        let mut db = Db::open(&path, SyncPolicy::Always).unwrap();
        db.put(b"a", b"old").unwrap();
        db.put(b"b", b"kept").unwrap();
        assert!(db.start_flush().unwrap());
        assert_eq!(db.get(b"b").unwrap(), Some(b"kept".to_vec()));
        assert_eq!(db.scan(b"a", b"c").unwrap().count(), 2);
        assert_eq!(db.snapshot().unwrap().get(b"a"), Some(b"old".as_slice()));
        db.delete(b"a").unwrap();
        db.put(b"c", b"new").unwrap();
        db.finish_flush().unwrap();
        assert_eq!(db.get(b"a").unwrap(), None);
        assert_eq!(db.scan(b"a", b"d").unwrap().count(), 2);
    }
    {
        let mut db = Db::open(&path, SyncPolicy::Always).unwrap();
        assert_eq!(db.get(b"a").unwrap(), None);
        assert_eq!(db.get(b"c").unwrap(), Some(b"new".to_vec()));
        db.flush().unwrap();
        assert_eq!(db.layout().unwrap().wal_bytes, 0);
    }
    std::fs::remove_dir_all(path).unwrap();
}
