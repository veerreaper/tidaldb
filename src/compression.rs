use crate::codec::{MAX, bad, num, put};
use std::{io, sync::Arc};

/// IDs must stay stable across reopens. Zero is reserved for raw data.
pub trait BlockCodec: Send + Sync {
    fn id(&self) -> u8;
    fn compress(&self, raw: &[u8]) -> io::Result<Vec<u8>>;
    fn decompress(&self, packed: &[u8], expected: usize) -> io::Result<Vec<u8>>;
}

pub struct RunLength;
impl BlockCodec for RunLength {
    fn id(&self) -> u8 {
        1
    }
    fn compress(&self, mut raw: &[u8]) -> io::Result<Vec<u8>> {
        let mut out = Vec::new();
        while let Some(&byte) = raw.first() {
            let n = raw.iter().take(255).take_while(|&&b| b == byte).count();
            out.extend([n as u8, byte]);
            raw = &raw[n..];
        }
        Ok(out)
    }
    fn decompress(&self, packed: &[u8], expected: usize) -> io::Result<Vec<u8>> {
        if expected > MAX || !packed.len().is_multiple_of(2) {
            return Err(bad());
        }
        let mut out = Vec::new();
        for pair in packed.chunks_exact(2) {
            let end = out.len() + usize::from(pair[0]);
            if end > expected || pair[0] == 0 {
                return Err(bad());
            }
            out.resize(end, pair[1]);
        }
        if out.len() != expected {
            return Err(bad());
        }
        Ok(out)
    }
}

#[derive(Clone)]
pub struct Codecs {
    registered: Vec<Arc<dyn BlockCodec>>,
    writer: u8,
}
impl Default for Codecs {
    fn default() -> Self {
        Self {
            registered: vec![Arc::new(RunLength)],
            writer: 0,
        }
    }
}
impl Codecs {
    pub fn register(&mut self, codec: impl BlockCodec + 'static) -> io::Result<()> {
        if codec.id() == 0 || self.lookup(codec.id()).is_ok() {
            return Err(bad());
        }
        self.registered.push(Arc::new(codec));
        Ok(())
    }
    pub fn select(&mut self, id: u8) -> io::Result<()> {
        if id != 0 {
            self.lookup(id)?;
        }
        self.writer = id;
        Ok(())
    }
    fn lookup(&self, id: u8) -> io::Result<&dyn BlockCodec> {
        self.registered
            .iter()
            .find(|c| c.id() == id)
            .map(Arc::as_ref)
            .ok_or_else(|| io::Error::new(io::ErrorKind::Unsupported, "unregistered block codec"))
    }
    pub(crate) fn legacy(&self) -> bool {
        self.writer == 0
    }
    pub(crate) fn pack(&self, raw: Vec<u8>) -> io::Result<Vec<u8>> {
        if self.legacy() {
            return Ok(raw);
        }
        let codec = self.lookup(self.writer)?;
        let packed = codec.compress(&raw)?;
        let mut out = Vec::new();
        if packed.len() + 4 < raw.len() {
            if codec.decompress(&packed, raw.len())? != raw {
                return Err(bad());
            }
            out.push(self.writer);
            put(&mut out, raw.len())?;
            out.extend(packed);
        } else {
            out.push(0);
            out.extend(raw)
        }
        Ok(out)
    }
    pub(crate) fn unpack(&self, data: &[u8]) -> io::Result<Vec<u8>> {
        let (&tag, mut bytes) = data.split_first().ok_or_else(bad)?;
        if tag == 0 {
            return Ok(bytes.to_vec());
        }
        let expected = num(&mut bytes)?;
        if expected > MAX {
            return Err(bad());
        }
        let raw = self.lookup(tag)?.decompress(bytes, expected)?;
        if raw.len() != expected {
            return Err(bad());
        }
        Ok(raw)
    }
}
