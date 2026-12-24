# Storage and recovery

## Two-level compaction

Each explicit flush writes an L0 file. Four L0 files trigger a worker that reads all current tables in sequence order, including the previous L1. Later writes win. Deletion markers remain in the output. New flushes after the worker starts have higher sequence numbers and stay separate. Reads continue to use the input tables until the database installs the output.

The worker sleeps for two milliseconds per accumulated 64 KiB of estimated decoded output and yields between input tables. This throttle leaves read bandwidth and memory use unbounded. The full merge and validation both require memory proportional to the live data and tombstones. The single L1 design rewrites unchanged data when a new group arrives.

Use `start_compaction()` to request an early merge of at least two tables, `poll_compaction()` to install a completed result, or `finish_compaction()` to wait and report worker errors. Flush polls automatically. Drop waits for the worker before releasing the database lock. Call finish explicitly to observe any error before closing.

An L1 file named with its highest included sequence covers all tables through that sequence. The worker syncs the temporary output and renames it before the input files can be retired. If the process stops between publication and cleanup, opening the database checks the L1 blocks before retiring redundant inputs. Keep each database in a separate directory and never mix files from different instances.

All integers use little endian. A frame has a 32-bit length, CRC32 of that length, CRC32 of the payload and the payload. WAL payloads start with the 64-bit batch sequence. Each row stores the shared key prefix length, suffix length and encoded value length as 32-bit fields, followed by the suffix and value. Zero means tombstone and one means an empty value.

The skip list keeps the last version of each key. A flush writes a partial file, syncs it and renames it before resetting the WAL. Unix builds sync the directory after rename. Directory durability on Windows is unverified. Tables have independent prefix-compressed blocks, a checksummed index containing a Bloom filter and first-key offsets, and a checksummed footer containing the index offset, sequence and TIDAL001 marker.

Recovery opens sorted tables and ignores WAL batches covered by the most recent table. Incomplete final records are truncated. Checksum mismatches stop opening. Reopen after any storage error. Always requests a file sync before each batch acknowledgment. Every(n) syncs each nth batch. Os leaves scheduling to the operating system. The latter two can lose acknowledged writes on power failure.

### Why a background flush keeps the log

start_flush moves the active skip list into shared immutable storage. A worker publishes that generation as an SSTable while new writes append to the same WAL. Reads search the active list first, then the frozen generation, then tables in reverse order. Range scans and snapshots overlay the same generations in oldest-to-newest order.

finish_flush waits for publication. It clears the log only when no newer in-memory writes exist. Otherwise recovery skips frames through the highest published sequence and replays newer batches. Explicit flush drains the worker and publishes the current generation before truncation. The next write after 8 MiB of active log data triggers automatic maintenance. At this checkpoint, a WAL at least 64 MiB forces a synchronous barrier. These are soft thresholds. Skip-list overhead, entry copies and background merge allocations are additional. I/O failures can require reopening the database.
