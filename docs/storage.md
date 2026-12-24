# Storage and recovery

All integers use little endian. A frame has a 32-bit length, CRC32 of that length, CRC32 of the payload and the payload. WAL payloads start with the 64-bit batch sequence. Each row stores the shared key prefix length, suffix length and encoded value length as 32-bit fields, followed by the suffix and value. Zero means tombstone and one means an empty value.

The skip list keeps the last version of each key. A flush writes a partial file, syncs it and renames it before resetting the WAL. Unix builds sync the directory after rename. Directory durability on Windows is unverified. Tables have independent prefix-compressed blocks, a checksummed index containing a Bloom filter and first-key offsets, and a checksummed footer containing the index offset, sequence and TIDAL001 marker.

Recovery opens sorted tables and ignores WAL batches covered by the most recent table. Incomplete final records are truncated. Checksum mismatches stop opening. Reopen after any storage error. Always requests a file sync before each batch acknowledgment. Every(n) syncs each nth batch. Os leaves scheduling to the operating system. The latter two can lose acknowledged writes on power failure.
