//! At most one frozen skip list is visible alongside the active memtable.
use super::*;
use std::{sync::Arc, thread};
pub(super) struct Frozen {
    pub memory: Arc<Mem>,
    pub worker: thread::JoinHandle<io::Result<Table>>,
}
impl Db {
    /// Schedule publication of the active memtable. The WAL stays intact until
    /// every entry it contains is backed by a published SSTable.
    pub fn start_flush(&mut self) -> io::Result<bool> {
        self.healthy()?;
        if self.frozen.is_some() || self.mem.iter().next().is_none() {
            return Ok(false);
        }
        let seq = self.seq;
        let path = self.root.join(format!("{seq:020}.sst"));
        let codecs = self.codecs.clone();
        let memory = Arc::new(std::mem::take(&mut self.mem));
        let input = Arc::clone(&memory);
        self.failed = true;
        let worker = thread::Builder::new()
            .name("tidal-flush".into())
            .spawn(move || {
                let entries: Vec<_> = input.iter().cloned().collect();
                Table::write_table(&path, seq, &entries, false, &codecs)?;
                Table::open(&path, &codecs)
            })?;
        self.frozen = Some(Frozen { memory, worker });
        self.active_bytes = 0;
        self.failed = false;
        Ok(true)
    }
    pub fn finish_flush(&mut self) -> io::Result<()> {
        self.healthy()?;
        let Some(frozen) = self.frozen.take() else {
            return Ok(());
        };
        self.failed = true;
        let output = frozen
            .worker
            .join()
            .map_err(|_| io::Error::other("flush worker panicked"))??;
        self.metrics.written_bytes += output.path.metadata()?.len();
        self.tables.push(output);
        if self.mem.iter().next().is_none() {
            self.wal.set_len(0)?;
            self.wal.rewind()?;
            self.wal.sync_all()?;
            self.pending = 0;
        }
        self.failed = false;
        self.poll_compaction()?;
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
    pub(super) fn maintain(&mut self) -> io::Result<()> {
        if self.frozen.as_ref().is_some_and(|f| f.worker.is_finished()) {
            self.finish_flush()?;
        }
        if self.active_bytes >= 8 << 20 {
            self.finish_flush()?;
            if self.wal.metadata()?.len() >= 64 << 20 {
                self.flush()?;
            } else {
                self.start_flush()?;
            }
        }
        Ok(())
    }
}
