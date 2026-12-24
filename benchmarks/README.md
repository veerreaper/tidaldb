# Where range scans spend their time

Run `cargo run --release --locked --manifest-path benchmarks/Cargo.toml` from the repository root. The first build needs a C compiler for bundled SQLite. The benchmark creates fresh temporary databases and removes them after completion.

One local run on an Intel Core i7-12650H, Windows NT 10.0.26300.0, rustc 1.97.0 x86_64-pc-windows-msvc, LLVM 22.1.6, rusqlite 0.32.1. Storage device and OS cache state were uncontrolled.

SQLite 3.46.0 · windows · 16 logical CPUs · 2048 operations per row

| Engine | Workload | ops/s | p50 µs | p99 µs | p99.9 µs |
|---|---|---:|---:|---:|---:|
| TidalDB | fill sequential | 14713.0 | 56.30 | 226.80 | 304.10 |
| TidalDB | fill random | 16107.2 | 54.10 | 178.80 | 235.80 |
| TidalDB | read random | 54071.2 | 19.50 | 25.00 | 60.80 |
| TidalDB | range 32 | 22384.6 | 45.20 | 69.20 | 80.00 |
| TidalDB | snapshot + range 32 | 476.9 | 2048.20 | 2433.40 | 3215.60 |
| TidalDB | read while writing | 12151.9 | 22.20 | 25.80 | 21761.30 |
| SQLite | fill sequential | 12893.1 | 66.30 | 193.30 | 523.60 |
| SQLite | fill random | 13028.1 | 64.90 | 215.50 | 1035.40 |
| SQLite | read random | 438403.1 | 2.20 | 3.40 | 9.70 |
| SQLite | range 32 | 128393.2 | 7.60 | 10.00 | 24.20 |
| SQLite | read while writing | 13030.4 | 2.20 | 3.50 | 12734.60 |

## Method

Each engine fills fresh stores sequentially and in a permutation seeded with 42. Keys are 16-byte big-endian integers. Each 128-byte value repeats the low byte of its key. Each write commits individually with TidalDB Always or SQLite WAL and FULL synchronous mode. TidalDB uses its default uncompressed blocks. SQLite uses a WITHOUT ROWID primary key and cached statements.

The random fill supplies the read dataset. TidalDB flushes once outside the timed fill before reads. Random reads follow the same permutation. Each scan copies and validates 32 adjacent key-value pairs. The additional TidalDB row measures creating a full snapshot on every scan. The mixed workload starts a reader and writer at a barrier with one mutex per store. The writer inserts 2,048 disjoint keys. Throughput counts reader operations during the reader interval. Scheduling and lock contention can dominate the tail and overlap varies. Both engines validate results inside the timed reads. Percentiles use nearest rank. With only 2,048 samples the highest percentile is particularly noisy.

## Interpretation

The full snapshot path copies every live row. The bounded path seeks into the skip list and table indexes, decodes overlapping blocks and merges the selected keys. It still allocates a sorted map and copies rows on every scan. SQLite led both point reads and bounded scans in this run. The TidalDB block cache holds eight blocks per table and cache misses require checksum verification and decoding. Profiling is needed to isolate the cost of each step. Fill timing excludes the later TidalDB flush, and the small dataset never reaches sustained compaction. These measurements cannot establish a general throughput advantage.
