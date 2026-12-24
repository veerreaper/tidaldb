use rusqlite::Connection;
use std::{
    path::Path,
    sync::{Barrier, Mutex},
    thread,
    time::{Duration, Instant},
};
use tidaldb::{Db, SyncPolicy};
const N: usize = 2048;
enum Store {
    Tidal(Db),
    Sql(Connection),
}
fn key(i: usize) -> [u8; 16] {
    (i as u128).to_be_bytes()
}
fn value(i: usize) -> [u8; 128] {
    [i as u8; 128]
}
impl Store {
    fn open(dir: &Path, sql: bool) -> Self {
        if sql {
            let db = Connection::open(dir.join("data.sqlite")).unwrap();
            db.execute_batch("PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; CREATE TABLE kv(k BLOB PRIMARY KEY,v BLOB NOT NULL) WITHOUT ROWID;").unwrap();
            Self::Sql(db)
        } else {
            Self::Tidal(Db::open(dir, SyncPolicy::Always).unwrap())
        }
    }
    fn put(&mut self, i: usize) {
        let k = key(i);
        let v = value(i);
        match self {
            Self::Sql(db) => {
                db.prepare_cached("INSERT OR REPLACE INTO kv VALUES (?,?)")
                    .unwrap()
                    .execute((&k[..], &v[..]))
                    .unwrap();
            }
            Self::Tidal(db) => {
                db.put(&k, &v).unwrap();
            }
        }
    }
    fn get(&mut self, i: usize) {
        let k = key(i);
        let v: Vec<u8> = match self {
            Self::Sql(db) => db
                .prepare_cached("SELECT v FROM kv WHERE k=?")
                .unwrap()
                .query_row([&k[..]], |row| row.get(0))
                .unwrap(),
            Self::Tidal(db) => db.get(&k).unwrap().unwrap(),
        };
        assert_eq!(v, value(i));
    }
    fn scan(&mut self, i: usize, full: bool) {
        let a = key(i);
        let b = key(i + 32);
        let actual: Vec<(Vec<u8>, Vec<u8>)> = match self {
            Self::Sql(db) => db
                .prepare_cached("SELECT k,v FROM kv WHERE k>=? AND k<? ORDER BY k")
                .unwrap()
                .query_map([&a[..], &b[..]], |r| Ok((r.get(0)?, r.get(1)?)))
                .unwrap()
                .collect::<Result<_, _>>()
                .unwrap(),
            Self::Tidal(db) if full => db
                .snapshot()
                .unwrap()
                .scan(a.to_vec(), b.to_vec())
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect(),
            Self::Tidal(db) => db.scan(&a, &b).unwrap().collect(),
        };
        assert_eq!(actual.len(), 32);
        for (offset, (k, v)) in actual.iter().enumerate() {
            assert_eq!(k, &key(i + offset));
            assert_eq!(v, &value(i + offset));
        }
    }
}
fn report(name: &str, work: &str, mut times: Vec<Duration>, elapsed: Duration) {
    times.sort_unstable();
    let p = |rank: usize| times[(times.len() * rank).div_ceil(1000) - 1].as_secs_f64() * 1e6;
    println!(
        "| {name} | {work} | {:.1} | {:.2} | {:.2} | {:.2} |",
        times.len() as f64 / elapsed.as_secs_f64(),
        p(500),
        p(990),
        p(999)
    );
}
fn measure(name: &str, work: &str, mut f: impl FnMut(usize)) {
    let mut times = Vec::with_capacity(N);
    let begin = Instant::now();
    for i in 0..N {
        let start = Instant::now();
        f(i);
        times.push(start.elapsed());
    }
    report(name, work, times, begin.elapsed());
}
fn main() {
    let root = std::env::temp_dir().join(format!("tidalbench-{}", std::process::id()));
    std::fs::create_dir(&root).unwrap();
    let mut order: Vec<_> = (0..N).collect();
    let mut seed = 42u64;
    for i in (1..N).rev() {
        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
        order.swap(i, (seed >> 32) as usize % (i + 1));
    }
    println!(
        "SQLite {} · {} · {} logical CPUs · {N} operations per row\n",
        rusqlite::version(),
        std::env::consts::OS,
        thread::available_parallelism().unwrap()
    );
    println!(
        "| Engine | Workload | ops/s | p50 µs | p99 µs | p99.9 µs |\n|---|---|---:|---:|---:|---:|"
    );
    for (name, sql) in [("TidalDB", false), ("SQLite", true)] {
        for random in [false, true] {
            let path = root.join(format!("{name}-{random}"));
            std::fs::create_dir(&path).unwrap();
            let mut store = Store::open(&path, sql);
            measure(
                name,
                if random {
                    "fill random"
                } else {
                    "fill sequential"
                },
                |i| store.put(if random { order[i] } else { i }),
            );
            if !random {
                continue;
            }
            if let Store::Tidal(db) = &mut store {
                db.flush().unwrap();
            }
            measure(name, "read random", |i| store.get(order[i]));
            measure(name, "range 32", |i| store.scan(order[i] % (N - 31), false));
            if !sql {
                measure(name, "snapshot + range 32", |i| {
                    store.scan(order[i] % (N - 31), true)
                });
            }
            let lock = Mutex::new(store);
            let barrier = Barrier::new(2);
            thread::scope(|scope| {
                scope.spawn(|| {
                    barrier.wait();
                    for i in 0..N {
                        lock.lock().unwrap().put(N + i);
                        thread::yield_now();
                    }
                });
                barrier.wait();
                measure(name, "read while writing", |i| {
                    lock.lock().unwrap().get(order[i])
                });
            });
            let mut store = lock.into_inner().unwrap();
            for i in N..2 * N {
                store.get(i)
            }
        }
    }
    std::fs::remove_dir_all(root).unwrap();
}
