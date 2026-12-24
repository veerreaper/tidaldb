use std::io::{self, Read, Write};

pub const MAX: usize = 16 << 20;
pub type Row = (Vec<u8>, Option<Vec<u8>>);
pub fn bad() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "invalid TidalDB record")
}
pub fn crc(data: &[u8]) -> u32 {
    let mut c = !0u32;
    for byte in data {
        c ^= *byte as u32;
        for _ in 0..8 {
            c = (c >> 1) ^ (0xedb88320 & (0u32.wrapping_sub(c & 1)));
        }
    }
    !c
}
pub fn take<'a>(src: &mut &'a [u8], n: usize) -> io::Result<&'a [u8]> {
    let (a, b) = src.split_at_checked(n).ok_or_else(bad)?;
    *src = b;
    Ok(a)
}
pub fn num(src: &mut &[u8]) -> io::Result<usize> {
    Ok(u32::from_le_bytes(take(src, 4)?.try_into().unwrap()) as usize)
}
pub fn put(dst: &mut Vec<u8>, n: usize) -> io::Result<()> {
    dst.extend(u32::try_from(n).map_err(|_| bad())?.to_le_bytes());
    Ok(())
}
pub fn rows(entries: &[Row]) -> io::Result<Vec<u8>> {
    let mut dst = Vec::new();
    let mut prev: &[u8] = &[];
    for (key, value) in entries {
        let shared = prev.iter().zip(key).take_while(|(a, b)| a == b).count();
        let tail = &key[shared..];
        let len = value.as_ref().map_or(0, |v| v.len() + 1);
        if dst.len() + 12 + tail.len() + len > MAX || key.len() > MAX {
            return Err(bad());
        }
        put(&mut dst, shared)?;
        put(&mut dst, tail.len())?;
        put(&mut dst, len)?;
        dst.extend(tail);
        if let Some(v) = value {
            dst.extend(v)
        }
        prev = key;
    }
    Ok(dst)
}
pub fn decode(mut src: &[u8]) -> io::Result<Vec<Row>> {
    let mut out: Vec<Row> = vec![];
    let mut size = 0;
    while !src.is_empty() {
        let common = num(&mut src)?;
        let tail = num(&mut src)?;
        let len = num(&mut src)?;
        size += 12 + common + tail + len;
        if size > MAX {
            return Err(bad());
        }
        let prev = out.last().map_or(&[][..], |r| &r.0);
        let mut k = prev.get(..common).ok_or_else(bad)?.to_vec();
        k.extend(take(&mut src, tail)?);
        let v = if len == 0 {
            None
        } else {
            Some(take(&mut src, len - 1)?.to_vec())
        };
        out.push((k, v));
    }
    Ok(out)
}
pub fn frame(data: &[u8]) -> io::Result<Vec<u8>> {
    if data.len() > MAX + 8 {
        return Err(bad());
    }
    let mut buf = vec![];
    put(&mut buf, data.len())?;
    buf.extend(crc(&buf).to_le_bytes());
    buf.extend(crc(data).to_le_bytes());
    buf.write_all(data)?;
    Ok(buf)
}
pub fn read(r: &mut impl Read) -> io::Result<Vec<u8>> {
    let mut header = [0; 12];
    r.read_exact(&mut header)?;
    let mut src = &header[..];
    let n = num(&mut src)?;
    if n > MAX + 8 || num(&mut src)? != crc(&header[..4]) as usize {
        return Err(bad());
    }
    let mut data = vec![0; n];
    r.read_exact(&mut data)?;
    if num(&mut src)? != crc(&data) as usize {
        return Err(bad());
    }
    Ok(data)
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn fuzz_prefix_decoder() {
        let fixture = rows(&[
            (b"prefix-a".to_vec(), Some(b"data".to_vec())),
            (b"prefix-b".to_vec(), None),
        ])
        .unwrap();
        let mut seed = 19_u64;
        for n in 0..50_000 {
            let mut input = fixture.clone();
            for _ in 0..=n % 9 {
                seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
                let index = (seed >> 32) as usize % input.len();
                input[index] ^= seed as u8;
            }
            if n % 3 == 0 {
                input.truncate(seed as usize % input.len())
            }
            if let Ok(parsed) = decode(&input) {
                let canonical = rows(&parsed).unwrap();
                assert_eq!(decode(&canonical).unwrap(), parsed);
            }
        }
    }
}
