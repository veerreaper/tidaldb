use std::fs;
use tidaldb::{
    Db, SyncPolicy,
    compression::{BlockCodec, Codecs, RunLength},
};

#[test]
fn mixed_formats_survive_compaction() {
    let dir = std::env::temp_dir().join(format!("tidal-compression-{}", std::process::id()));
    fs::create_dir(&dir).unwrap();
    let mut db = Db::open(&dir, SyncPolicy::Always).unwrap();
    db.put(b"old", &[1; 8000]).unwrap();
    db.flush().unwrap();
    drop(db);
    let mut codecs = Codecs::default();
    codecs.select(1).unwrap();
    let mut db = Db::open_with_codecs(&dir, SyncPolicy::Always, codecs).unwrap();
    let noisy: Vec<_> = (0..8000).map(|i| i as u8).collect();
    db.put(b"new", &[2; 8000]).unwrap();
    db.flush().unwrap();
    assert!(
        fs::metadata(dir.join("00000000000000000002.sst"))
            .unwrap()
            .len()
            < 4000
    );
    db.put(b"noisy", &noisy).unwrap();
    db.flush().unwrap();
    assert_eq!(db.get(b"old").unwrap().unwrap(), vec![1; 8000]);
    assert!(db.start_compaction().unwrap());
    db.finish_compaction().unwrap();
    drop(db);
    let mut db = Db::open(&dir, SyncPolicy::Always).unwrap();
    assert_eq!(db.get(b"old").unwrap().unwrap(), vec![1; 8000]);
    assert_eq!(db.get(b"new").unwrap().unwrap(), vec![2; 8000]);
    assert_eq!(db.get(b"noisy").unwrap().unwrap(), noisy);
    drop(db);
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn rejects_invalid_runs_and_unknown_ids() {
    for bytes in [&[0, 1][..], &[255, 1], &[1], &[2, 1]] {
        assert!(RunLength.decompress(bytes, 3).is_err());
    }
    let mut registry = Codecs::default();
    assert!(registry.select(99).is_err());
    assert!(registry.register(RunLength).is_err());
}
