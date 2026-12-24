use std::{
    env, fs,
    io::{BufRead, BufReader, Write},
    process::{Command, Stdio},
    time::Duration,
};
use tidaldb::{Db, SyncPolicy};
#[test]
fn crash_recovery() {
    if let Some(path) = env::var_os("TIDAL_CHILD_DIR") {
        let mut db = Db::open(path, SyncPolicy::Always).unwrap();
        for i in 1..=10000u64 {
            db.put(&i.to_be_bytes(), &i.to_le_bytes()).unwrap();
            println!("ACK {i}");
            std::io::stdout().flush().unwrap();
            if i % 6 == 3 {
                db.start_flush().unwrap();
            } else if i % 6 == 0 {
                db.flush().unwrap()
            }
        }
        return;
    }
    let runs = env::var("TIDAL_KILLS").map_or(8, |s| s.parse::<u64>().unwrap());
    assert!(runs > 0);
    for seed in 1..=runs {
        let path = env::temp_dir().join(format!("tidal-crash-{}-{seed}", std::process::id()));
        fs::create_dir(&path).unwrap();
        let mut child = Command::new(env::current_exe().unwrap())
            .args(["--exact", "crash_recovery", "--nocapture"])
            .env("TIDAL_CHILD_DIR", &path)
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut ack = 0;
        let mut output = BufReader::new(child.stdout.take().unwrap());
        // Alternate background and explicit flush barriers across the kill points.
        let target = 1 + seed.wrapping_mul(2654435761) % 37;
        let mut line = String::new();
        while output.read_line(&mut line).unwrap() > 0 {
            if let Some((_, id)) = line.trim().split_once("ACK ") {
                ack = id.parse::<u64>().unwrap();
                if ack >= target {
                    break;
                }
            }
            line.clear();
        }
        std::thread::sleep(Duration::from_micros(seed * 137 % 1300));
        child.kill().unwrap();
        child.wait().unwrap();
        for line in output.lines().map_while(Result::ok) {
            if let Some((_, id)) = line.split_once("ACK ")
                && let Ok(id) = id.parse::<u64>()
            {
                ack = ack.max(id)
            }
        }
        assert!(ack >= target);
        let mut db = Db::open(&path, SyncPolicy::Always).unwrap();
        for i in 1..=ack {
            assert_eq!(
                db.get(&i.to_be_bytes()).unwrap(),
                Some(i.to_le_bytes().to_vec()),
                "seed {seed}, ack {ack}"
            )
        }
        drop(db);
        fs::remove_dir_all(path).unwrap();
    }
}
