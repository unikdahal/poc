//! Decoders for Spark's event-log compression codecs. Spark does not use the
//! standard framings: lz4 is lz4-java's `LZ4BlockOutputStream`, snappy is
//! snappy-java's `SnappyOutputStream`, lzf is ning-compress chunks. All of them
//! may be concatenated streams and in-progress files may be truncated, so every
//! reader stops quietly at a truncated tail.

use std::io::{self, BufReader, Read};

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
            if orig_len == 0 {
                // end-of-stream marker; another stream may follow (concatenation)
                continue;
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
            let mut data = vec![0u8; n];
            if !read_full(&mut self.r, &mut data)? {
                return Ok(false);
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
