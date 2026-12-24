use crate::codec::*;
use crate::compression::Codecs;
use std::{
    collections::VecDeque,
    fs::{File, OpenOptions},
    io::{self, Read, Seek, SeekFrom, Write},
    path::Path,
};
const BLOOM: usize = 2048;
fn positions(key: &[u8]) -> impl Iterator<Item = usize> {
    let hash = crc(key);
    (0..5).map(move |n| hash.rotate_left(n * 6) as usize % (8 * BLOOM))
}
pub struct Table {
    codecs: Codecs,
    tagged: bool,
    pub path: std::path::PathBuf,
    pub seq: u64,
    file: File,
    index: Vec<(Vec<u8>, u64)>,
    filter: Vec<u8>,
    cache: VecDeque<(usize, Vec<Row>)>,
}
impl Table {
    pub fn write_table(
        path: &Path,
        seq: u64,
        entries: &[Row],
        throttle: bool,
        codecs: &Codecs,
    ) -> io::Result<()> {
        let tmp = path.with_extension("partial");
        let mut file = OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .open(&tmp)?;
        let mut index = vec![0; BLOOM];
        for (k, _) in entries {
            for p in positions(k) {
                index[p / 8] |= 1 << (p % 8);
            }
        }
        let mut start = 0;
        let mut budget = 0;
        while start < entries.len() {
            let mut end = start;
            let mut size = 0;
            while end < entries.len() && size < 4096 {
                let (k, v) = &entries[end];
                let add = 13 + k.len() + v.as_ref().map_or(0, Vec::len);
                if size + add > MAX {
                    break;
                }
                size += add;
                end += 1;
            }
            if end == start {
                return Err(bad());
            }
            let key = &entries[start].0;
            put(&mut index, key.len())?;
            index.extend(key);
            index.extend(file.stream_position()?.to_le_bytes());
            file.write_all(&frame(&codecs.pack(rows(&entries[start..end])?)?)?)?;
            budget += size;
            if throttle && budget >= 65536 {
                std::thread::sleep(std::time::Duration::from_millis(2));
                budget = 0;
            }
            start = end;
        }
        let offset = file.stream_position()?;
        file.write_all(&frame(&index)?)?;
        let mut footer = offset.to_le_bytes().to_vec();
        footer.extend(seq.to_le_bytes());
        footer.extend(if codecs.legacy() {
            b"TIDAL001"
        } else {
            b"TIDAL002"
        });
        footer.extend(crc(&footer).to_le_bytes());
        file.write_all(&footer)?;
        file.sync_all()?;
        drop(file);
        std::fs::rename(tmp, path)?;
        #[cfg(unix)]
        File::open(path.parent().unwrap())?.sync_all()?;
        Ok(())
    }
    pub fn open(path: &Path, codecs: &Codecs) -> io::Result<Self> {
        let mut file = File::open(path)?;
        let footer = file.seek(SeekFrom::End(-28))?;
        let mut buf = [0; 28];
        file.read_exact(&mut buf)?;
        let tagged = &buf[16..24] == b"TIDAL002";
        if (!tagged && &buf[16..24] != b"TIDAL001") || crc(&buf[..24]).to_le_bytes() != buf[24..] {
            return Err(bad());
        }
        let offset = u64::from_le_bytes(buf[..8].try_into().unwrap());
        let seq = u64::from_le_bytes(buf[8..16].try_into().unwrap());
        if offset >= footer {
            return Err(bad());
        }
        file.seek(SeekFrom::Start(offset))?;
        let raw = read(&mut file)?;
        if file.stream_position()? != footer {
            return Err(bad());
        }
        let mut src = raw.as_slice();
        let filter = take(&mut src, BLOOM)?.to_vec();
        let mut index = vec![];
        while !src.is_empty() {
            let len = num(&mut src)?;
            let key = take(&mut src, len)?.to_vec();
            let pos = u64::from_le_bytes(take(&mut src, 8)?.try_into().unwrap());
            if pos >= offset || index.last().is_some_and(|(k, p)| k >= &key || *p >= pos) {
                return Err(bad());
            }
            index.push((key, pos));
        }
        if index.first().map(|r| r.1) != Some(0) {
            return Err(bad());
        }
        Ok(Self {
            tagged,
            codecs: codecs.clone(),
            path: path.to_owned(),
            seq,
            file,
            index,
            filter,
            cache: VecDeque::new(),
        })
    }
    fn block(&mut self, i: usize) -> io::Result<&[Row]> {
        let rows = if let Some(p) = self.cache.iter().position(|r| r.0 == i) {
            self.cache.remove(p).unwrap().1
        } else {
            self.file.seek(SeekFrom::Start(self.index[i].1))?;
            let data = read(&mut self.file)?;
            let rows = if self.tagged {
                decode(&self.codecs.unpack(&data)?)?
            } else {
                decode(&data)?
            };
            if rows.first().map(|r| &r.0) != Some(&self.index[i].0)
                || rows.windows(2).any(|w| w[0].0 >= w[1].0)
            {
                return Err(bad());
            }
            rows
        };
        self.cache.push_front((i, rows));
        self.cache.truncate(8);
        Ok(&self.cache[0].1)
    }
    pub fn get(
        &mut self,
        key: &[u8],
        stats: &mut crate::Metrics,
    ) -> io::Result<Option<Option<Vec<u8>>>> {
        if positions(key).any(|p| self.filter[p / 8] & (1 << (p % 8)) == 0) {
            stats.negatives += 1;
            return Ok(None);
        }
        let i = self.index.partition_point(|r| r.0.as_slice() <= key);
        if i == 0 {
            stats.false_positives += 1;
            return Ok(None);
        }
        stats.blocks += 1;
        stats.hits += u64::from(self.cache.iter().any(|r| r.0 == i - 1));
        let block = self.block(i - 1)?;
        let result = block
            .binary_search_by(|r| r.0.as_slice().cmp(key))
            .ok()
            .map(|p| block[p].1.clone());
        if result.is_none() {
            stats.false_positives += 1;
        }
        Ok(result)
    }
    pub fn all(&mut self) -> io::Result<Vec<Row>> {
        let mut out = vec![];
        for i in 0..self.index.len() {
            out.extend_from_slice(self.block(i)?)
        }
        Ok(out)
    }
    pub fn range(
        &mut self,
        start: &[u8],
        end: &[u8],
        values: &mut std::collections::BTreeMap<Vec<u8>, Option<Vec<u8>>>,
    ) -> io::Result<()> {
        let first = self
            .index
            .partition_point(|r| r.0.as_slice() <= start)
            .saturating_sub(1);
        let limit = self.index.partition_point(|r| r.0.as_slice() < end);
        for i in first..limit {
            let block = self.block(i)?;
            let left = block.partition_point(|r| r.0.as_slice() < start);
            let right = block.partition_point(|r| r.0.as_slice() < end);
            values.extend(block[left..right].iter().cloned());
        }
        Ok(())
    }
}
