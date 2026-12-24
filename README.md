# TidalDB

![tidaldb local demo](docs/demo.gif)


An experimental embedded Rust database with crash recovery and inspectable sorted tables.

[![CI](https://github.com/veerreaper/tidaldb/actions/workflows/ci.yml/badge.svg)](https://github.com/veerreaper/tidaldb/actions/workflows/ci.yml)

An interrupted batch can leave an application with half an update. TidalDB records each batch as one checksummed record before publishing its changes. A snapshot keeps a consistent view for a reader while later writes arrive.

## Quickstart

Use Rust 1.97.0.

```sh
git clone https://github.com/veerreaper/tidaldb.git
cd tidaldb
make dev
make test
```

On Windows without Make, use `cargo build --locked` and `cargo test --locked --release`.

```rust
use tidaldb::{Db, SyncPolicy};
fn main() -> std::io::Result<()> {
    let mut db = Db::open("example-data", SyncPolicy::Always)?;
    db.put(b"city", b"Delhi")?;
    let before = db.snapshot()?;
    db.delete(b"city")?;
    db.flush()?;
    assert_eq!(before.get(b"city"), Some(&b"Delhi"[..]));
    assert_eq!(db.get(b"city")?, None);
    Ok(())
}
```

## Storage path

```mermaid
flowchart LR
  Batch --> WAL[Checksummed write-ahead log]
  WAL --> Mem[Skip list]
  Mem -->|flush| Tables[Immutable sorted tables]
  Tables -->|four L0 files| Worker[Background merge]
  Worker --> L1[One sorted L1 file]
  Get --> Mem
  Get --> Filter[Bloom filter]
  Filter --> Index[First keys and block offsets]
  Index --> Cache[LRU block cache]
  Cache --> Tables
```

Use a dedicated directory per database. `batch` takes key/value pairs with None for deletion. GET checks memory and then newest tables first. Snapshots materialize the full map at a sequence number, trading memory for simple isolation. Scan bounds are inclusive at the start and exclusive at the end.

## Recovery evidence

Run `TIDAL_KILLS=2000 cargo test --locked --release --test crash` in a POSIX shell. In PowerShell set `$env:TIDAL_KILLS='2000'` first. The test kills a child writer at varying points, reopens its database and compares all observed acknowledgments with recovered values. The initial local Windows run passed 2,000 process kills with Always sync. This leaves power-loss behavior unverified. The model test checks 5,000 randomized changes against a BTreeMap across flushes and reopens. A separate test truncates the final batch at every byte boundary and checks that payload corruption raises an error.

## Limits and roadmap

Development build. Use disposable data. Explicit flush is a synchronous barrier. Automatic flush freezes a skip list after the active log crosses 8 MiB, checked before the next batch. Four L0 files trigger a background merge with L1. The worker materializes the merged data in memory and rewrites all of L1. Each table holds its own file handle and cache. Batch and table index sizes are bounded. The local explorer uses synthetic data. See [storage details](docs/storage.md) and [security notes](SECURITY.md).

Use `db.scan(start, end)?` for a bounded range on the current view. For repeated queries against one fixed sequence, take a snapshot once. The [SQLite comparison](benchmarks/README.md) includes both paths and the complete workload.

### Compression

```rust
use tidaldb::{Db, SyncPolicy, compression::Codecs};
fn main() -> std::io::Result<()> {
    let mut codecs = Codecs::default();
    codecs.select(1)?;
    let _db = Db::open_with_codecs("example-data", SyncPolicy::Always, codecs)?;
    Ok(())
}
```

ID 0 writes the original TIDAL001 format. ID 1 enables run-length coding in TIDAL002 with a raw fallback when compression would expand a block. Current readers support both versions. Older readers cannot open TIDAL002. Register a custom `BlockCodec` with a unique stable ID on every open if your files use it. The writer checks round trips before storing compressed data. Missing codecs return an error when a compressed block is read.

### Live storage explorer

Run `cargo run --release --locked -- --debug` and open http://127.0.0.1:7878. Pick a workload and press Run or Step. Each step issues 128 operations on 8-byte keys and 128-byte values. Sequential and random split reads and writes evenly. Read-heavy writes 8 keys and write-heavy writes 120. Automatic flush happens at the end of a step with at least 256 accumulated writes. Try Flush and Compact manually to see how the counters change.

Only run locally. The single-client debug listener creates a fresh synthetic database under the OS temporary directory (tidal-PID-timestamp). Stopping with Ctrl+C leaves that temporary directory for OS cleanup. No existing database path is accepted. After a release build, run `node web/smoke.mjs` with Node 24 to check controls and origin enforcement.
