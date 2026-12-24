use std::{collections::BTreeMap, fs, path::PathBuf};
use tidaldb::{Db, SyncPolicy};
fn directory() -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "tidal-{}-{}",
        std::process::id(),
        std::thread::current().name().unwrap()
    ));
    fs::create_dir(&dir).unwrap();
    dir
}
#[test]
fn torn_batch() {
    let dir = directory();
    let wal = dir.join("active.wal");
    let mut db = Db::open(&dir, SyncPolicy::Always).unwrap();
    assert!(Db::open(&dir, SyncPolicy::Always).is_err());
    db.put(b"a", b"prior").unwrap();
    let boundary = fs::metadata(&wal).unwrap().len() as usize;
    db.batch(vec![(b"a".to_vec(), None), (b"b".to_vec(), Some(vec![]))])
        .unwrap();
    drop(db);
    let mut bytes = fs::read(&wal).unwrap();
    for cut in boundary..=bytes.len() {
        fs::write(&wal, &bytes[..cut]).unwrap();
        let mut db = Db::open(&dir, SyncPolicy::Always).unwrap();
        assert_eq!(
            db.get(b"a").unwrap(),
            (cut < bytes.len()).then(|| b"prior".to_vec())
        );
        assert_eq!(db.get(b"b").unwrap(), (cut == bytes.len()).then(Vec::new));
    }
    *bytes.last_mut().unwrap() ^= 1;
    fs::write(&wal, bytes).unwrap();
    assert!(Db::open(&dir, SyncPolicy::Always).is_err());
    fs::remove_dir_all(dir).unwrap();
}
#[test]
fn model() {
    let dir = directory();
    let mut db = Db::open(&dir, SyncPolicy::Every(100)).unwrap();
    let mut model = BTreeMap::new();
    let mut seed = 123u64;
    for i in 1..=5000 {
        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
        let key = format!("shared-prefix-{:04}", (seed >> 20) % 512).into_bytes();
        if seed.is_multiple_of(5) {
            db.delete(&key).unwrap();
            model.remove(&key);
        } else {
            let value = vec![seed as u8; 120];
            db.put(&key, &value).unwrap();
            model.insert(key.clone(), value);
        }
        if i % 300 == 0 {
            db.flush().unwrap()
        }
        if i % 500 == 0 {
            drop(db);
            db = Db::open(&dir, SyncPolicy::Os).unwrap();
            let snapshot = db.snapshot().unwrap();
            assert_eq!(snapshot.sequence, i);
            assert!(snapshot.scan(vec![], vec![255]).eq(model.iter()));
            for (a, b) in [(0, 512), (99, 99), (101, 163), (444, 499), (500, 600)] {
                let start = format!("shared-prefix-{a:04}").into_bytes();
                let end = format!("shared-prefix-{b:04}").into_bytes();
                let range = db.scan(&start, &end).unwrap();
                assert!(range.eq(model.range(start..end).map(|(k, v)| (k.clone(), v.clone()))));
            }
            for k in 0..512 {
                let key = format!("shared-prefix-{k:04}").into_bytes();
                assert_eq!(db.get(&key).unwrap().as_ref(), model.get(&key));
            }
        }
    }
    let snap = db.snapshot().unwrap();
    db.put(b"new", b"value").unwrap();
    assert_eq!(snap.get(b"new"), None);
    drop(db);
    fs::remove_dir_all(dir).unwrap();
}
