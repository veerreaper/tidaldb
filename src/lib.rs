//! Embedded single-writer LSM store with atomic batches.
mod codec;
mod compaction;
pub mod compression;
use compression::Codecs;
mod flush;
mod mem;
mod table;
pub use codec::Row;
use codec::*;
use mem::Mem;
use std::{
    collections::BTreeMap,
    fs::{self, File, OpenOptions},
    io::{self, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
};
use table::Table;

#[derive(Clone, Copy)]
pub enum SyncPolicy {
    Always,
    Every(usize),
    Os,
}
pub struct Db {
    metrics: Metrics,
    codecs: Codecs,
    root: PathBuf,
    wal: File,
    seq: u64,
    mem: Mem,
    frozen: Option<flush::Frozen>,
    active_bytes: u64,
    tables: Vec<Table>,
    policy: SyncPolicy,
    pending: usize,
    failed: bool,
    worker: Option<std::thread::JoinHandle<io::Result<Table>>>,
}
/// Counters since open. Read counters cover point queries only.
#[derive(Default, Clone, Debug)]
pub struct Metrics {
    pub reads: u64,
    pub blocks: u64,
    pub hits: u64,
    pub negatives: u64,
    pub false_positives: u64,
    pub logical_bytes: u64,
    pub written_bytes: u64,
    pub merges: u64,
}
pub struct Layout {
    pub metrics: Metrics,
    pub sequence: u64,
    pub memory_keys: usize,
    pub wal_bytes: u64,
    pub merging: bool,
    pub tables: Vec<(u8, u64, u64)>,
}
pub struct Snapshot {
    pub sequence: u64,
    values: BTreeMap<Vec<u8>, Vec<u8>>,
}
impl Snapshot {
    pub fn get(&self, key: &[u8]) -> Option<&[u8]> {
        self.values.get(key).map(Vec::as_slice)
    }
    pub fn scan(&self, start: Vec<u8>, end: Vec<u8>) -> impl Iterator<Item = (&Vec<u8>, &Vec<u8>)> {
        self.values.range(start.clone()..end.max(start))
    }
}
impl Db {
    pub fn layout(&self) -> io::Result<Layout> {
        self.healthy()?;
        let mut tables = vec![];
        for t in &self.tables {
            tables.push((
                u8::from(compaction::level_one(t)),
                t.seq,
                t.path.metadata()?.len(),
            ));
        }
        Ok(Layout {
            metrics: self.metrics.clone(),
            sequence: self.seq,
            memory_keys: self.mem.iter().count(),
            wal_bytes: self.wal.metadata()?.len(),
            merging: self.worker.is_some(),
            tables,
        })
    }
    pub fn open(path: impl AsRef<Path>, policy: SyncPolicy) -> io::Result<Self> {
        Self::open_with_codecs(path, policy, Codecs::default())
    }
    pub fn open_with_codecs(
        path: impl AsRef<Path>,
        policy: SyncPolicy,
        codecs: Codecs,
    ) -> io::Result<Self> {
        if matches!(policy, SyncPolicy::Every(0)) {
            return Err(bad());
        }
        let root = path.as_ref().to_owned();
        fs::create_dir_all(&root)?;
        let mut wal = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(root.join("active.wal"))?;
        wal.try_lock().map_err(io::Error::other)?;
        #[cfg(unix)]
        File::open(&root)?.sync_all()?;
        let mut tables = vec![];
        for file in fs::read_dir(&root)? {
            let path = file?.path();
            if path.extension().is_some_and(|s| s == "sst") {
                tables.push(Table::open(&path, &codecs)?);
            }
        }
        tables.sort_by_key(|t| t.seq);
        compaction::recover(&mut tables)?;
        let mut seq = tables.last().map_or(0, |t| t.seq);
        let mut mem = Mem::default();
        let size = wal.metadata()?.len();
        while wal.stream_position()? < size {
            let pos = wal.stream_position()?;
            let record = match read(&mut wal) {
                Ok(v) => v,
                Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => {
                    wal.set_len(pos)?;
                    wal.seek(SeekFrom::Start(pos))?;
                    wal.sync_all()?;
                    break;
                }
                Err(e) => return Err(e),
            };
            let mut bytes = record.as_slice();
            let id = u64::from_le_bytes(take(&mut bytes, 8)?.try_into().unwrap());
            if id <= seq {
                continue;
            }
            if seq.checked_add(1) != Some(id) || bytes.is_empty() {
                return Err(bad());
            }
            for row in decode(bytes)? {
                mem.insert(row)
            }
            seq = id;
        }
        Ok(Self {
            root,
            wal,
            seq,
            mem,
            frozen: None,
            active_bytes: size,
            tables,
            policy,
            pending: 0,
            failed: false,
            worker: None,
            metrics: Metrics::default(),
            codecs,
        })
    }
    fn healthy(&self) -> io::Result<()> {
        if self.failed {
            Err(io::Error::other("reopen after storage failure"))
        } else {
            Ok(())
        }
    }
    pub fn batch(&mut self, batch: Vec<Row>) -> io::Result<u64> {
        self.healthy()?;
        self.maintain()?;
        if batch.is_empty()
            || batch
                .iter()
                .try_fold(0usize, |n, (k, v)| {
                    n.checked_add(13 + k.len() + v.as_ref().map_or(0, Vec::len))
                })
                .is_none_or(|n| n > MAX)
        {
            return Err(bad());
        }
        let id = self.seq.checked_add(1).ok_or_else(bad)?;
        let mut data = id.to_le_bytes().to_vec();
        data.extend(rows(&batch)?);
        let record = frame(&data)?;
        self.failed = true;
        self.wal.write_all(&record)?;
        self.pending += 1;
        if matches!(self.policy, SyncPolicy::Always)
            || matches!(self.policy,SyncPolicy::Every(n) if self.pending>=n)
        {
            self.wal.sync_all()?;
            self.pending = 0;
        }
        self.metrics.written_bytes += record.len() as u64;
        self.active_bytes += record.len() as u64;
        for row in batch {
            self.metrics.logical_bytes += (row.0.len() + row.1.as_ref().map_or(0, Vec::len)) as u64;
            self.mem.insert(row)
        }
        self.seq = id;
        self.failed = false;
        Ok(id)
    }
    pub fn put(&mut self, k: &[u8], v: &[u8]) -> io::Result<u64> {
        self.batch(vec![(k.to_vec(), Some(v.to_vec()))])
    }
    pub fn delete(&mut self, k: &[u8]) -> io::Result<u64> {
        self.batch(vec![(k.to_vec(), None)])
    }
    pub fn get(&mut self, key: &[u8]) -> io::Result<Option<Vec<u8>>> {
        self.healthy()?;
        self.metrics.reads += 1;
        if let Some(v) = self.mem.get(key) {
            return Ok(v.clone());
        }
        if let Some(v) = self.frozen.as_ref().and_then(|f| f.memory.get(key)) {
            return Ok(v.clone());
        }
        for table in self.tables.iter_mut().rev() {
            if let Some(v) = table.get(key, &mut self.metrics)? {
                return Ok(v);
            }
        }
        Ok(None)
    }
    /// Materialize only the requested half-open range, newest value wins.
    pub fn scan(
        &mut self,
        start: &[u8],
        end: &[u8],
    ) -> io::Result<impl Iterator<Item = (Vec<u8>, Vec<u8>)> + use<>> {
        self.healthy()?;
        let mut values = BTreeMap::new();
        if start < end {
            for table in &mut self.tables {
                table.range(start, end, &mut values)?;
            }
            if let Some(f) = &self.frozen {
                values.extend(f.memory.range(start, end).cloned());
            }
            values.extend(self.mem.range(start, end).cloned());
        }
        Ok(values.into_iter().filter_map(|(k, v)| v.map(|v| (k, v))))
    }
    pub fn snapshot(&mut self) -> io::Result<Snapshot> {
        self.healthy()?;
        let mut values = BTreeMap::new();
        for table in &mut self.tables {
            values.extend(table.all()?)
        }
        if let Some(f) = &self.frozen {
            values.extend(f.memory.iter().cloned());
        }
        values.extend(self.mem.iter().cloned());
        Ok(Snapshot {
            sequence: self.seq,
            values: values
                .into_iter()
                .filter_map(|(k, v)| v.map(|v| (k, v)))
                .collect(),
        })
    }
    pub fn flush(&mut self) -> io::Result<()> {
        self.healthy()?;
        self.finish_flush()?;
        self.poll_compaction()?;
        let entries: Vec<_> = self.mem.iter().cloned().collect();
        if entries.is_empty() {
            return Ok(());
        }
        let path = self.root.join(format!("{:020}.sst", self.seq));
        self.failed = true;
        Table::write_table(&path, self.seq, &entries, false, &self.codecs)?;
        self.tables.push(Table::open(&path, &self.codecs)?);
        self.metrics.written_bytes += path.metadata()?.len();
        self.wal.set_len(0)?;
        self.wal.rewind()?;
        self.wal.sync_all()?;
        self.pending = 0;
        self.active_bytes = 0;
        self.mem = Mem::default();
        self.failed = false;
        if self
            .tables
            .iter()
            .filter(|t| !compaction::level_one(t))
            .count()
            >= 4
        {
            self.start_compaction()?;
        }
        Ok(())
    }
}
