use std::fs;
use tidaldb::{Db, SyncPolicy};
#[test]
fn damaged_table_never_returns_a_successful_full_scan() {
    let dir = std::env::temp_dir().join(format!("tidal-damage-{}", std::process::id()));
    fs::create_dir(&dir).unwrap();
    let mut db = Db::open(&dir, SyncPolicy::Always).unwrap();
    db.batch(
        (0..100u32)
            .map(|i| (i.to_be_bytes().to_vec(), Some(vec![42; 100])))
            .collect(),
    )
    .unwrap();
    db.flush().unwrap();
    drop(db);
    let path = dir.join("00000000000000000001.sst");
    let mut bytes = fs::read(&path).unwrap();
    let check = || {
        if let Ok(mut db) = Db::open(&dir, SyncPolicy::Always) {
            assert!(db.snapshot().is_err());
        }
    };
    for pos in (0..bytes.len())
        .step_by(73)
        .chain(bytes.len() - 28..bytes.len())
    {
        bytes[pos] ^= 1;
        fs::write(&path, &bytes).unwrap();
        check();
        bytes[pos] ^= 1;
    }
    for len in (0..bytes.len()).step_by(113) {
        fs::write(&path, &bytes[..len]).unwrap();
        check();
    }
    fs::remove_dir_all(dir).unwrap();
}
