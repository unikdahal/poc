//! Decoders for Spark's event-log compression codecs. Spark does not use the
//! standard framings: lz4 is lz4-java's `LZ4BlockOutputStream`, snappy is
//! snappy-java's `SnappyOutputStream`, lzf is ning-compress chunks. All of them
//! may be concatenated streams and in-progress files may be truncated, so every
//! reader stops quietly at a truncated tail.

use std::io::{self, BufReader, Read};

/// Upper bound for one snappy-java block, compressed or not.
const MAX_SNAPPY_BLOCK: usize = 64 << 20;

pub fn open(codec: Option<&str>, inner: Box<dyn Read + Send>) -> io::Result<Box<dyn Read + Send>> {
    Ok(match codec {
        None => inner,
        Some("zstd") => Box::new(TolerantRead(zstd::stream::read::Decoder::new(inner)?)),
        Some("lz4") => Box::new(Lz4BlockReader::new(inner)),
        Some("snappy") => Box::new(SnappyJavaReader::new(inner)),
        Some("lzf") => Box::new(LzfReader::new(inner)),
        Some(other) => return Err(io::Error::new(io::ErrorKind::InvalidInput, format!("unsupported codec {other}"))),
    })
}

/// Turns decoder errors at end of a truncated stream into EOF.
struct TolerantRead<R>(R);

impl<R: Read> Read for TolerantRead<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        match self.0.read(buf) {
            Ok(n) => Ok(n),
            Err(e) if e.kind() == io::ErrorKind::Interrupted => Err(e),
            Err(_) => Ok(0),
        }
    }
}

fn read_full<R: Read>(r: &mut R, buf: &mut [u8]) -> io::Result<bool> {
    let mut off = 0;
    while off < buf.len() {
        let n = r.read(&mut buf[off..])?;
        if n == 0 {
            return Ok(false);
        }
        off += n;
    }
    Ok(true)
}

/// Generic block reader: `next_block` fills `out` or returns false at EOF.
pub trait BlockSource {
    fn next_block(&mut self, out: &mut Vec<u8>) -> io::Result<bool>;
}

pub struct BlockRead<S> {
    src: S,
    buf: Vec<u8>,
    pos: usize,
    done: bool,
}

impl<S: BlockSource> Read for BlockRead<S> {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        while self.pos >= self.buf.len() {
            if self.done {
                return Ok(0);
            }
            self.buf.clear();
            self.pos = 0;
            match self.src.next_block(&mut self.buf) {
                Ok(true) => {}
                Ok(false) | Err(_) => {
                    self.done = true;
                    return Ok(0);
                }
            }
        }
        let n = out.len().min(self.buf.len() - self.pos);
        out[..n].copy_from_slice(&self.buf[self.pos..self.pos + n]);
        self.pos += n;
        Ok(n)
    }
}

// ----------------------------------------------------------------- lz4-java

pub struct Lz4BlockReader;

struct Lz4Src<R> {
    r: BufReader<R>,
}

impl Lz4BlockReader {
    #[allow(clippy::new_ret_no_self)]
    pub fn new<R: Read + Send + 'static>(r: R) -> BlockRead<impl BlockSource + Send> {
        BlockRead { src: Lz4Src { r: BufReader::with_capacity(1 << 20, r) }, buf: vec![], pos: 0, done: false }
    }
}

impl<R: Read> BlockSource for Lz4Src<R> {
    fn next_block(&mut self, out: &mut Vec<u8>) -> io::Result<bool> {
        loop {
            let mut header = [0u8; 21];
            if !read_full(&mut self.r, &mut header)? {
                return Ok(false);
            }
            if &header[..8] != b"LZ4Block" {
                return Err(io::Error::new(io::ErrorKind::InvalidData, "bad lz4 block magic"));
            }
            let token = header[8];
            let method = token & 0xF0;
            let comp_len = u32::from_le_bytes(header[9..13].try_into().unwrap()) as usize;
            let orig_len = u32::from_le_bytes(header[13..17].try_into().unwrap()) as usize;
            if orig_len == 0 && comp_len == 0 {
                // end-of-stream marker; another stream may follow (concatenation)
                continue;
            }
            // lz4-java's LZ4BlockInputStream checks: a corrupt header must not
            // turn into a huge allocation
            let block_size = 1usize << (10 + (token & 0x0F) as u32);
            let max_comp = block_size + block_size / 255 + 16;
            if orig_len > block_size || comp_len > max_comp || orig_len == 0 || comp_len == 0 || (method == 0x10 && orig_len != comp_len) {
                return Err(io::Error::new(io::ErrorKind::InvalidData, "lz4 stream is corrupted"));
            }
            let mut data = vec![0u8; comp_len];
            if !read_full(&mut self.r, &mut data)? {
                return Ok(false);
            }
            match method {
                0x10 => out.extend_from_slice(&data[..orig_len.min(data.len())]),
                0x20 => {
                    let d = lz4_flex::block::decompress(&data, orig_len)
                        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;
                    out.extend_from_slice(&d);
                }
                _ => return Err(io::Error::new(io::ErrorKind::InvalidData, "bad lz4 method")),
            }
            return Ok(true);
        }
    }
}

// ------------------------------------------------------------- snappy-java

pub struct SnappyJavaReader;

struct SnappySrc<R> {
    r: BufReader<R>,
}

const SNAPPY_MAGIC: [u8; 8] = [0x82, b'S', b'N', b'A', b'P', b'P', b'Y', 0];

impl SnappyJavaReader {
    #[allow(clippy::new_ret_no_self)]
    pub fn new<R: Read + Send + 'static>(r: R) -> BlockRead<impl BlockSource + Send> {
        BlockRead { src: SnappySrc { r: BufReader::with_capacity(1 << 20, r) }, buf: vec![], pos: 0, done: false }
    }
}

impl<R: Read> BlockSource for SnappySrc<R> {
    fn next_block(&mut self, out: &mut Vec<u8>) -> io::Result<bool> {
        loop {
            let mut len = [0u8; 4];
            if !read_full(&mut self.r, &mut len)? {
                return Ok(false);
            }
            if len[0] == SNAPPY_MAGIC[0] {
                // stream header: magic(8) + version(4) + compatible version(4)
                let mut rest = [0u8; 12];
                if !read_full(&mut self.r, &mut rest)? {
                    return Ok(false);
                }
                continue;
            }
            let n = u32::from_be_bytes(len) as usize;
            // snappy-java writes blocks of spark.io.compression.snappy.blockSize
            // (32 KiB by default); anything near this bound is corruption
            if n > MAX_SNAPPY_BLOCK {
                return Err(io::Error::new(io::ErrorKind::InvalidData, "snappy stream is corrupted"));
            }
            let mut data = vec![0u8; n];
            if !read_full(&mut self.r, &mut data)? {
                return Ok(false);
            }
            if snap::raw::decompress_len(&data).map_or(true, |l| l > MAX_SNAPPY_BLOCK) {
                return Err(io::Error::new(io::ErrorKind::InvalidData, "snappy stream is corrupted"));
            }
            let d = snap::raw::Decoder::new()
                .decompress_vec(&data)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;
            out.extend_from_slice(&d);
            return Ok(true);
        }
    }
}

// --------------------------------------------------------------------- lzf

pub struct LzfReader;

struct LzfSrc<R> {
    r: BufReader<R>,
}

impl LzfReader {
    #[allow(clippy::new_ret_no_self)]
    pub fn new<R: Read + Send + 'static>(r: R) -> BlockRead<impl BlockSource + Send> {
        BlockRead { src: LzfSrc { r: BufReader::with_capacity(1 << 20, r) }, buf: vec![], pos: 0, done: false }
    }
}

impl<R: Read> BlockSource for LzfSrc<R> {
    fn next_block(&mut self, out: &mut Vec<u8>) -> io::Result<bool> {
        let mut h = [0u8; 5];
        if !read_full(&mut self.r, &mut h)? {
            return Ok(false);
        }
        if h[0] != b'Z' || h[1] != b'V' {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "bad lzf chunk"));
        }
        let len = u16::from_be_bytes([h[3], h[4]]) as usize;
        match h[2] {
            0 => {
                let mut data = vec![0u8; len];
                if !read_full(&mut self.r, &mut data)? {
                    return Ok(false);
                }
                out.extend_from_slice(&data);
            }
            1 => {
                let mut ol = [0u8; 2];
                if !read_full(&mut self.r, &mut ol)? {
                    return Ok(false);
                }
                let orig = u16::from_be_bytes(ol) as usize;
                let mut data = vec![0u8; len];
                if !read_full(&mut self.r, &mut data)? {
                    return Ok(false);
                }
                lzf_decompress(&data, orig, out)?;
            }
            _ => return Err(io::Error::new(io::ErrorKind::InvalidData, "bad lzf chunk type")),
        }
        Ok(true)
    }
}

fn lzf_decompress(input: &[u8], orig: usize, out: &mut Vec<u8>) -> io::Result<()> {
    let start = out.len();
    let mut i = 0;
    let bad = || io::Error::new(io::ErrorKind::InvalidData, "corrupt lzf data");
    while i < input.len() {
        let ctrl = input[i] as usize;
        i += 1;
        if ctrl < 32 {
            let n = ctrl + 1;
            if i + n > input.len() {
                return Err(bad());
            }
            out.extend_from_slice(&input[i..i + n]);
            i += n;
        } else {
            let mut len = ctrl >> 5;
            if len == 7 {
                len += *input.get(i).ok_or_else(bad)? as usize;
                i += 1;
            }
            let back = ((ctrl & 0x1f) << 8) + *input.get(i).ok_or_else(bad)? as usize + 1;
            i += 1;
            let pos = out.len().checked_sub(back).ok_or_else(bad)?;
            for k in 0..len + 2 {
                let b = out[pos + k];
                out.push(b);
            }
        }
    }
    if out.len() - start != orig {
        return Err(bad());
    }
    Ok(())
}

#[cfg(test)]
mod corrupt_tests {
    use super::*;

    /// A header claiming a 4 GiB block ends the stream, as a truncated log
    /// does, instead of being allocated (which would abort the process).
    #[test]
    fn corrupt_block_lengths_are_errors() {
        // lz4-java: magic, token (raw, 64 KiB blocks), compressed len, original len, checksum
        let mut lz4 = b"LZ4Block".to_vec();
        lz4.push(0x10 | 6);
        lz4.extend_from_slice(&u32::MAX.to_le_bytes());
        lz4.extend_from_slice(&u32::MAX.to_le_bytes());
        lz4.extend_from_slice(&0u32.to_le_bytes());
        let mut src = Lz4Src { r: BufReader::new(std::io::Cursor::new(lz4.clone())) };
        assert_eq!(src.next_block(&mut vec![]).unwrap_err().kind(), io::ErrorKind::InvalidData);
        let mut out = vec![];
        assert_eq!(Lz4BlockReader::new(std::io::Cursor::new(lz4)).read_to_end(&mut out).unwrap(), 0);

        // snappy-java: stream header, then a chunk length of 4 GiB - 1
        let mut sn = SNAPPY_MAGIC.to_vec();
        sn.extend_from_slice(&[0, 0, 0, 1, 0, 0, 0, 1]);
        sn.extend_from_slice(&u32::MAX.to_be_bytes());
        let mut out = vec![];
        assert_eq!(SnappyJavaReader::new(std::io::Cursor::new(sn)).read_to_end(&mut out).unwrap(), 0);
    }
}
