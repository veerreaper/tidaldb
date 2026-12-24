use std::{
    collections::HashSet,
    fs,
    io::{self, BufRead, BufReader, Read, Write},
    net::{TcpListener, TcpStream},
    time::{Duration, SystemTime},
};
use tidaldb::{Db, SyncPolicy};
const HOST: &str = "127.0.0.1:7878";

struct Demo {
    db: Db,
    live: HashSet<u64>,
    next: u64,
    seed: u64,
    pending: usize,
}
impl Demo {
    fn new() -> io::Result<Self> {
        let dir = std::env::temp_dir().join(format!(
            "tidal-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir(&dir)?;
        let db = Db::open(dir, SyncPolicy::Always)?;
        Ok(Self {
            db,
            live: HashSet::new(),
            next: 0,
            seed: 781,
            pending: 0,
        })
    }
    fn step(&mut self, op: &str) -> io::Result<()> {
        self.db.poll_compaction()?;
        match op {
            "flush" => {
                self.db.flush()?;
                self.pending = 0
            }
            "compact" => {
                self.db.start_compaction()?;
            }
            "state" => (),
            _ => {
                let writes = match op {
                    "read-heavy" => 8,
                    "write-heavy" => 120,
                    _ => 64,
                };
                let mut rows = vec![];
                for i in 0..128 {
                    self.seed = self.seed.wrapping_mul(6364136223846793005).wrapping_add(1);
                    let random = self.seed >> 52;
                    if i < writes {
                        let id = if op == "sequential" {
                            let k = self.next % 4096;
                            self.next += 1;
                            k
                        } else {
                            random
                        };
                        self.live.insert(id);
                        rows.push((id.to_be_bytes().to_vec(), Some(vec![self.seed as u8; 128])));
                    } else {
                        self.db.get(&random.to_be_bytes())?;
                    }
                }
                self.db.batch(rows)?;
                self.pending += writes;
                if self.pending >= 256 {
                    if self.db.layout()?.tables.len() >= 6 {
                        self.db.finish_compaction()?;
                    }
                    self.db.flush()?;
                    self.pending = 0;
                }
            }
        }
        Ok(())
    }
    fn json(&self) -> io::Result<String> {
        let l = self.db.layout()?;
        let m = l.metrics;
        let tables = l
            .tables
            .iter()
            .map(|(level, seq, size)| format!("[{level},{seq},{size}]"))
            .collect::<Vec<_>>()
            .join(",");
        Ok(format!(
            r#"{{"tables":[{tables}],"seq":{},"merging":{},"merges":{},"pending":{},"keys":{},"stats":[[{},{}],[{},{}],[{},{}],[{},{}],[{},{}]]}}"#,
            l.sequence,
            l.merging,
            m.merges,
            self.pending,
            l.memory_keys,
            m.written_bytes,
            m.logical_bytes,
            m.blocks,
            m.reads,
            l.wal_bytes + l.tables.iter().map(|t| t.2).sum::<u64>(),
            self.live.len() * 136,
            m.hits,
            m.blocks,
            m.false_positives,
            m.false_positives + m.negatives
        ))
    }
}
fn serve(mut s: TcpStream, d: &mut Demo) -> io::Result<()> {
    s.set_read_timeout(Some(Duration::from_secs(2)))?;
    s.set_write_timeout(Some(Duration::from_secs(2)))?;
    let mut req = String::new();
    let mut reader = BufReader::new((&s).take(8192));
    while !req.ends_with("\r\n\r\n") {
        if reader.read_line(&mut req)? == 0 {
            return Ok(());
        }
    }
    let req = req.to_ascii_lowercase();
    let header = |value: &str| req.lines().any(|l| l == value);
    let mut parts = req.split_whitespace();
    let pair = (parts.next(), parts.next());
    let (code, mime, body) = if !header(&format!("host: {HOST}")) {
        (403, "text/plain", "Invalid host".into())
    } else if pair == (Some("get"), Some("/")) {
        (
            200,
            "text/html",
            include_str!("../web/index.html").to_string(),
        )
    } else if let (Some("get"), Some("/state")) = pair {
        d.step("state")?;
        (200, "application/json", d.json()?)
    } else if let (
        Some("post"),
        Some(
            path @ ("/flush" | "/compact" | "/sequential" | "/random" | "/write-heavy"
            | "/read-heavy"),
        ),
    ) = pair
        && header(&format!("origin: http://{HOST}"))
        && header("x-demo: 1")
    {
        d.step(&path[1..])?;
        (200, "application/json", d.json()?)
    } else {
        (403, "text/plain", "Unsupported request".into())
    };
    write!(
        s,
        "HTTP/1.1 {code} Response\r\nContent-Type: {mime}; charset=utf-8\r\nCache-Control: no-store\r\nX-Frame-Options: DENY\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    )
}
fn main() -> io::Result<()> {
    if std::env::args().nth(1).as_deref() != Some("--debug") {
        return Err(io::Error::other(
            "Pass --debug to start the synthetic explorer",
        ));
    }
    let listener = TcpListener::bind(HOST)?;
    let mut d = Demo::new()?;
    for _ in 0..16 {
        d.step("sequential")?;
    }
    d.db.finish_compaction()?;
    for _ in 0..10 {
        d.step("random")?;
    }
    println!("Explorer http://{HOST}");
    for s in listener.incoming() {
        if let Err(e) = serve(s?, &mut d) {
            eprintln!("{e}");
        }
    }
    Ok(())
}
#[test]
fn metrics_follow_real_operations() -> io::Result<()> {
    let mut d = Demo::new()?;
    for _ in 0..16 {
        d.step("sequential")?;
    }
    d.db.finish_compaction()?;
    for _ in 0..10 {
        d.step("read-heavy")?;
    }
    let l = d.db.layout()?;
    assert_eq!(l.metrics.merges, 1);
    assert_eq!(l.tables[0].0, 1);
    assert!(l.metrics.hits > 0 && l.metrics.negatives > 0);
    assert_eq!(l.metrics.logical_bytes, 1104 * 136);
    Ok(())
}
