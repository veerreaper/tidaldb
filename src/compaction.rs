//! Each published L1 file covers the entire history through its footer sequence.
use super::*;
use std::thread;

pub(super) fn level_one(table: &Table) -> bool {
    table.path.file_name().and_then(|s| s.to_str())
        == Some(format!("L1-{:020}.sst", table.seq).as_str())
}

fn retire(obsolete: Vec<Table>) -> io::Result<()> {
    for table in obsolete {
        let path = table.path.clone();
        drop(table);
        fs::remove_file(path)?;
    }
    Ok(())
}

pub(super) fn recover(tables: &mut Vec<Table>) -> io::Result<()> {
    for t in tables.iter() {
        if !level_one(t)
            && t.path.file_name().and_then(|s| s.to_str())
                != Some(format!("{:020}.sst", t.seq).as_str())
        {
            return Err(bad());
        }
    }
    if let Some(seq) = tables.iter().filter(|t| level_one(t)).map(|t| t.seq).max() {
        // Publication may have succeeded immediately before the process died.
        let (mut active, obsolete): (Vec<Table>, Vec<Table>) = std::mem::take(tables)
            .into_iter()
            .partition(|t| t.seq > seq || (t.seq == seq && level_one(t)));
        if !obsolete.is_empty() {
            active[0].all()?;
        }
        *tables = active;
        retire(obsolete)?;
    }
    Ok(())
}

impl Db {
    pub fn start_compaction(&mut self) -> io::Result<bool> {
        self.healthy()?;
        if self.worker.is_some() || self.tables.len() < 2 {
            return Ok(false);
        }
        let seq = self.tables.last().unwrap().seq;
        let output = self.root.join(format!("L1-{seq:020}.sst"));
        let paths: Vec<_> = self.tables.iter().map(|t| t.path.clone()).collect();
        let codecs = self.codecs.clone();
        self.worker = Some(
            thread::Builder::new()
                .name("tidal-merge".into())
                .spawn(move || {
                    let mut merged = BTreeMap::new();
                    for path in paths {
                        let mut table = Table::open(&path, &codecs)?;
                        merged.extend(table.all()?);
                        thread::yield_now();
                    }
                    // Preserve deletions even if all keys have been removed.
                    let entries: Vec<_> = merged.into_iter().collect();
                    Table::write_table(&output, seq, &entries, true, &codecs)?;
                    let mut table = Table::open(&output, &codecs)?;
                    if table.all()? != entries {
                        return Err(bad());
                    }
                    Ok(table)
                })?,
        );
        Ok(true)
    }
    pub fn poll_compaction(&mut self) -> io::Result<bool> {
        if self.worker.as_ref().is_some_and(|w| w.is_finished()) {
            self.finish_compaction()?;
            return Ok(true);
        }
        Ok(false)
    }
    pub fn finish_compaction(&mut self) -> io::Result<()> {
        let Some(worker) = self.worker.take() else {
            return Ok(());
        };
        let output = worker
            .join()
            .map_err(|_| io::Error::other("merge worker panicked"))??;
        self.metrics.written_bytes += output.path.metadata()?.len();
        self.metrics.merges += 1;
        let count = self.tables.partition_point(|t| t.seq <= output.seq);
        let old = self.tables.splice(..count, [output]).collect();
        retire(old)
    }
}
impl Drop for Db {
    fn drop(&mut self) {
        if let Some(f) = self.frozen.take() {
            let _ = f.worker.join();
        }
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}
