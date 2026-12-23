//! The file format of one part: one engine's statements of one UTC day.
//!
//! `"EMQ5"`, u64 index length, index, then data blocks. The index is all a
//! search keeps in memory: the columns it filters, sorts and counts by
//! (about 80 bytes a statement) and a Bloom filter per SQL block. Whole rows
//! are in blocks of `ROW_BLOCK`, read for the statements a search returns.
//! A part of at most `INLINE_ROWS` statements has its rows in the index, so
//! thousands of small engines need no extra reads.
//!
//! EMQ3 and EMQ4 parts hold every row in the index. They are still read, and
//! go away with retention or when their engine is indexed again.

use std::collections::{BTreeMap, HashMap};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::Path;
use std::sync::Arc;

use ember_core::acl::AppAcls;
use serde::{Deserialize, Serialize};

use super::{BLOCK_BYTES, Row, bloom_of, fold};

const MAGIC: &[u8; 4] = b"EMQ5";
/// Rows inside the index, with the engine's ACLs.
const MAGIC_V4: &[u8; 4] = b"EMQ4";
/// EMQ4 without the ACLs: its statements are shown to history admins and to
/// viewers of an engine whose log is still listed, until it is indexed again.
const MAGIC_V3: &[u8; 4] = b"EMQ3";

const ROW_BLOCK: usize = 64;
const INLINE_ROWS: usize = 128;

/// The part was replaced or merged away after its index was read. The search
/// starts over with the current files.
#[derive(Debug)]
pub(crate) struct Replaced;

impl std::fmt::Display for Replaced {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("statement part changed during read")
    }
}
impl std::error::Error for Replaced {}

/// A compressed block in the data section.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub(crate) struct Span {
    off: u64,
    clen: u64,
    raw: u64,
}

/// A block of SQL text and the trigrams it holds.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct Block {
    off: u64,
    clen: u64,
    raw: u64,
    pub bloom: Vec<u64>,
}

impl Block {
    fn span(&self) -> Span {
        Span { off: self.off, clen: self.clen, raw: self.raw }
    }
}

/// What searches filter, sort and count by, one entry per statement.
#[derive(Debug, Default, Serialize, Deserialize)]
pub(crate) struct Columns {
    pub submitted: Vec<i64>,
    /// -1: still running
    pub duration: Vec<i64>,
    /// index into `users`: the end user, else the engine's Spark user
    pub who: Vec<u32>,
    /// index into `states`
    pub state: Vec<u16>,
    pub failed_tasks: Vec<i64>,
    pub cpu: Vec<i64>,
    pub input: Vec<i64>,
    pub spill: Vec<i64>,
    /// nano-dollars
    pub cost: Vec<i64>,
    pub fingerprint: Vec<u64>,
    /// hash of the statement key
    pub key: Vec<u64>,
    /// where the SQL is: block, offset and length in it
    pub block: Vec<u32>,
    pub off: Vec<u32>,
    pub len: Vec<u32>,
    pub users: Vec<String>,
    pub states: Vec<String>,
}

pub(crate) fn key_hash(key: &str) -> u64 {
    xxhash_rust::xxh3::xxh3_64(key.as_bytes())
}

/// A fingerprint is 16 hex digits (`ember_core::status::queries::fingerprint`).
pub(crate) fn fp_bits(fp: &str) -> Option<u64> {
    u64::from_str_radix(fp, 16).ok()
}

impl Columns {
    fn push(&mut self, ids: &mut (HashMap<String, u32>, HashMap<String, u16>), r: &Row, at: (u32, u32, u32)) {
        self.submitted.push(r.submitted);
        self.duration.push(r.duration_ms.unwrap_or(-1));
        let who = r.user.as_ref().unwrap_or(&r.spark_user);
        let n = match ids.0.get(who) {
            Some(n) => *n,
            None => {
                let n = self.users.len() as u32;
                self.users.push(who.clone());
                ids.0.insert(who.clone(), n);
                n
            }
        };
        self.who.push(n);
        let n = match ids.1.get(&r.state) {
            Some(n) => *n,
            None => {
                let n = self.states.len() as u16;
                self.states.push(r.state.clone());
                ids.1.insert(r.state.clone(), n);
                n
            }
        };
        self.state.push(n);
        self.failed_tasks.push(r.failed_tasks);
        self.cpu.push(r.cpu_time_ms);
        self.input.push(r.input_bytes);
        self.spill.push(r.spill_bytes);
        self.cost.push((r.cost_usd * 1e9) as i64);
        self.fingerprint.push(fp_bits(&r.fingerprint).unwrap_or(0));
        self.key.push(key_hash(&r.key));
        self.block.push(at.0);
        self.off.push(at.1);
        self.len.push(at.2);
    }

    fn of<'a>(rows: impl Iterator<Item = (&'a Row, (u32, u32, u32))>) -> Columns {
        let mut c = Columns::default();
        let mut ids = Default::default();
        for (r, at) in rows {
            c.push(&mut ids, r, at);
        }
        c
    }

    /// Every column has `n` entries and every index is inside its table, so
    /// a damaged file is an error here and not a panic in a search.
    fn check(&self, blocks: &[Block]) -> bool {
        let n = self.submitted.len();
        [self.duration.len(), self.who.len(), self.state.len(), self.failed_tasks.len(), self.cpu.len(), self.input.len(), self.spill.len(),
         self.cost.len(), self.fingerprint.len(), self.key.len(), self.block.len(), self.off.len(), self.len.len()].iter().all(|l| *l == n)
            && self.who.iter().all(|w| (*w as usize) < self.users.len())
            && self.state.iter().all(|s| (*s as usize) < self.states.len())
            && (0..n).all(|i| self.len[i] == 0 || blocks.get(self.block[i] as usize).is_some_and(|b| self.off[i] as u64 + self.len[i] as u64 <= b.raw))
    }

    fn heap_bytes(&self) -> usize {
        self.submitted.len() * (8 * 9 + 4 * 4 + 2) + self.users.iter().chain(&self.states).map(|s| s.len() + 24).sum::<usize>()
    }
}

#[derive(Debug, Serialize, Deserialize)]
enum Rows {
    Inline(Vec<Row>),
    /// blocks of `ROW_BLOCK` rows; the errors of failed statements also on
    /// their own, as `(row, error)`, for the failure summary and filters
    Blocks { rows: Vec<Span>, errors: Span },
}

#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct Part {
    pub app_id: String,
    pub attempt_id: Option<String>,
    /// who may see the engine's statements
    pub acls: Option<Arc<AppAcls>>,
    pub cols: Columns,
    pub blocks: Vec<Block>,
    rows: Rows,
    /// saved Comet summaries by row
    profiles: BTreeMap<u32, Span>,
    /// of an EMQ4 part, which holds them in its index
    #[serde(skip)]
    old_profiles: BTreeMap<u32, String>,
    #[serde(skip)]
    data_start: u64,
    #[serde(skip)]
    stamp: Option<(std::time::SystemTime, u64)>,
    #[serde(skip)]
    pub heap_bytes: usize,
}

/// EMQ3 and EMQ4.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct OldPart {
    pub rows: Vec<OldRow>,
    pub blocks: Vec<Block>,
    #[serde(default)]
    pub acls: Option<AppAcls>,
    #[serde(default)]
    pub profiles: BTreeMap<u32, String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct OldRow {
    pub row: Row,
    pub block: u32,
    pub off: u32,
    pub len: u32,
}

impl Part {
    pub fn len(&self) -> usize {
        self.cols.submitted.len()
    }

    pub fn read(p: &Path) -> anyhow::Result<Part> {
        let mut f = std::fs::File::open(p)?;
        let md = f.metadata()?;
        let mut hdr = [0u8; 12];
        f.read_exact(&mut hdr)?;
        let magic = &hdr[0..4];
        let old = magic == MAGIC_V3 || magic == MAGIC_V4;
        anyhow::ensure!(old || magic == MAGIC, "not a statement part: {}", p.display());
        let mlen = u64::from_le_bytes(hdr[4..12].try_into()?);
        anyhow::ensure!(mlen <= md.len().saturating_sub(12), "truncated statement index");
        let z = std::io::BufReader::new(zstd::Decoder::new(f.take(mlen))?);
        let mut part = if old {
            let old: OldPart = rmp_serde::from_read(z)?;
            let first = old.rows.first().map(|r| (r.row.app_id.clone(), r.row.attempt_id.clone())).unwrap_or_default();
            Part {
                app_id: first.0,
                attempt_id: first.1,
                acls: old.acls.map(Arc::new),
                cols: Columns::of(old.rows.iter().map(|r| (&r.row, (r.block, r.off, r.len)))),
                blocks: old.blocks,
                rows: Rows::Inline(old.rows.into_iter().map(|r| r.row).collect()),
                profiles: Default::default(),
                old_profiles: old.profiles,
                data_start: 0,
                stamp: None,
                heap_bytes: 0,
            }
        } else {
            rmp_serde::from_read(z)?
        };
        let rows = match &part.rows {
            Rows::Inline(r) => r.len() == part.len(),
            Rows::Blocks { rows, .. } => rows.len() == part.len().div_ceil(ROW_BLOCK),
        };
        anyhow::ensure!(rows && part.cols.check(&part.blocks), "damaged statement index: {}", p.display());
        part.data_start = 12 + mlen;
        part.stamp = Some((md.modified()?, md.len()));
        part.heap_bytes = part.approx_bytes();
        Ok(part)
    }

    /// Rough heap size: columns, Bloom filters and rows held inline.
    fn approx_bytes(&self) -> usize {
        let row = |r: &Row| {
            std::mem::size_of::<Row>()
                + r.key.len()
                + r.app_id.len()
                + r.engine_name.len()
                + r.sql_head.len()
                + r.error.as_ref().map_or(0, String::len)
                + r.statement_id.as_ref().map_or(0, String::len)
                + r.user.as_ref().map_or(0, String::len)
                + r.tables_read.iter().chain(&r.tables_written).chain(&r.joins).map(|t| t.len() + 24).sum::<usize>()
                + r.execution_ids.len() * 8
                + 64
        };
        let rows = match &self.rows {
            Rows::Inline(rows) => rows.iter().map(row).sum(),
            Rows::Blocks { rows, .. } => rows.len() * std::mem::size_of::<Span>(),
        };
        self.cols.heap_bytes()
            + rows
            + self.blocks.iter().map(|b| b.bloom.len() * 8 + 64).sum::<usize>()
            + self.old_profiles.values().map(|v| v.len() + 64).sum::<usize>()
            + self.profiles.len() * 48
            + 512
    }

    fn block(&self, p: &Path, b: Span) -> anyhow::Result<Vec<u8>> {
        let mut f = std::fs::File::open(p).map_err(|e| if e.kind() == std::io::ErrorKind::NotFound { anyhow::Error::new(Replaced) } else { e.into() })?;
        let md = f.metadata()?;
        if self.stamp != Some((md.modified()?, md.len())) {
            return Err(Replaced.into());
        }
        anyhow::ensure!(b.off.saturating_add(b.clen) <= md.len(), "damaged statement part: {}", p.display());
        f.seek(SeekFrom::Start(self.data_start + b.off))?;
        let mut c = vec![0u8; b.clen as usize];
        f.read_exact(&mut c)?;
        Ok(zstd::bulk::decompress(&c, b.raw as usize)?)
    }

    /// The SQL text block `i`.
    pub fn sql_block(&self, p: &Path, i: u32) -> anyhow::Result<Vec<u8>> {
        self.block(p, self.blocks[i as usize].span())
    }

    pub fn sql<'a>(&self, block: &'a [u8], row: usize) -> &'a [u8] {
        block.get(self.cols.off[row] as usize..(self.cols.off[row] + self.cols.len[row]) as usize).unwrap_or_default()
    }

    /// The rows `ids` (ascending), each block of them read once.
    pub fn rows(&self, p: &Path, ids: &[u32]) -> anyhow::Result<Vec<Row>> {
        let mut out: Vec<Row> = match &self.rows {
            Rows::Inline(rows) => ids.iter().map(|i| rows[*i as usize].clone()).collect(),
            Rows::Blocks { rows: spans, .. } => {
                let mut out = Vec::with_capacity(ids.len());
                let mut current: Option<(usize, Vec<Option<Row>>)> = None;
                for id in ids {
                    let (b, at) = (*id as usize / ROW_BLOCK, *id as usize % ROW_BLOCK);
                    if current.as_ref().is_none_or(|(c, _)| *c != b) {
                        let rows: Vec<Row> = rmp_serde::from_slice(&self.block(p, spans[b])?)?;
                        current = Some((b, rows.into_iter().map(Some).collect()));
                    }
                    let row = current.as_mut().and_then(|(_, rows)| rows.get_mut(at)).and_then(Option::take);
                    out.push(row.ok_or_else(|| anyhow::anyhow!("damaged statement part: {}", p.display()))?);
                }
                out
            }
        };
        for r in &mut out {
            r.acls = self.acls.clone();
        }
        Ok(out)
    }

    pub fn profile(&self, p: &Path, row: u32) -> anyhow::Result<Option<String>> {
        if let Some(s) = self.old_profiles.get(&row) {
            return Ok(Some(s.clone()));
        }
        self.profiles.get(&row).map(|s| Ok(String::from_utf8(self.block(p, *s)?)?)).transpose()
    }

    /// Recorded errors of failed statements by row.
    pub fn errors(&self, p: &Path) -> anyhow::Result<HashMap<u32, String>> {
        Ok(match &self.rows {
            Rows::Inline(rows) => failed_errors(rows.iter()).map(|(i, e)| (i, e.to_string())).collect(),
            Rows::Blocks { errors, .. } => rmp_serde::from_slice::<Vec<(u32, String)>>(&self.block(p, *errors)?)?.into_iter().collect(),
        })
    }
}

fn failed_errors<'a>(rows: impl Iterator<Item = &'a Row>) -> impl Iterator<Item = (u32, &'a str)> {
    rows.enumerate().filter(|(_, r)| r.state == "FAILED").filter_map(|(i, r)| Some((i as u32, r.error.as_deref()?)))
}

/// Writes a part under a temporary name and renames it into place.
pub(crate) fn write<S: AsRef<str>>(path: &Path, items: impl IntoIterator<Item = (Row, S)>, acls: Option<AppAcls>, profile: &dyn Fn(&[i64]) -> Option<String>) -> anyhow::Result<()> {
    let mut data: Vec<u8> = vec![];
    let mut add = |raw: &[u8]| -> anyhow::Result<Span> {
        let c = zstd::bulk::compress(raw, 3)?;
        let s = Span { off: data.len() as u64, clen: c.len() as u64, raw: raw.len() as u64 };
        data.extend_from_slice(&c);
        Ok(s)
    };
    let mut rows: Vec<Row> = vec![];
    let mut at = vec![];
    let mut blocks: Vec<Block> = vec![];
    let mut profiles = BTreeMap::new();
    let mut cur: Vec<u8> = vec![];
    let mut flush = |cur: &mut Vec<u8>, add: &mut dyn FnMut(&[u8]) -> anyhow::Result<Span>| -> anyhow::Result<u32> {
        if !cur.is_empty() {
            let s = add(cur)?;
            blocks.push(Block { off: s.off, clen: s.clen, raw: s.raw, bloom: bloom_of(&fold(cur)) });
            cur.clear();
        }
        Ok(blocks.len() as u32)
    };
    let mut block = 0;
    for (row, sql) in items {
        if let Some(value) = profile(&row.execution_ids) {
            profiles.insert(rows.len() as u32, add(value.as_bytes())?);
        }
        let sql = sql.as_ref();
        if !cur.is_empty() && cur.len() + sql.len() > BLOCK_BYTES {
            block = flush(&mut cur, &mut add)?;
        }
        at.push((block, cur.len() as u32, sql.len() as u32));
        cur.extend_from_slice(sql.as_bytes());
        rows.push(row);
    }
    flush(&mut cur, &mut add)?;
    let cols = Columns::of(rows.iter().zip(at));
    let first = rows.first().map(|r| (r.app_id.clone(), r.attempt_id.clone())).unwrap_or_default();
    let rows = if rows.len() <= INLINE_ROWS {
        Rows::Inline(rows)
    } else {
        let errors: Vec<_> = failed_errors(rows.iter()).collect();
        Rows::Blocks {
            errors: add(&rmp_serde::to_vec(&errors)?)?,
            rows: rows.chunks(ROW_BLOCK).map(|c| add(&rmp_serde::to_vec(c)?)).collect::<anyhow::Result<_>>()?,
        }
    };
    let part = Part {
        app_id: first.0, attempt_id: first.1, acls: acls.map(Arc::new), cols, blocks, rows, profiles,
        old_profiles: Default::default(), data_start: 0, stamp: None, heap_bytes: 0,
    };
    let mut encoder = zstd::Encoder::new(Vec::new(), 3)?;
    rmp_serde::encode::write(&mut encoder, &part)?;
    let index = encoder.finish()?;
    let tmp = path.with_extension("emq.tmp");
    {
        let mut f = std::io::BufWriter::new(std::fs::File::create(&tmp)?);
        f.write_all(MAGIC)?;
        f.write_all(&(index.len() as u64).to_le_bytes())?;
        f.write_all(&index)?;
        f.write_all(&data)?;
        f.flush()?;
    }
    std::fs::rename(&tmp, path)?;
    Ok(())
}

#[cfg(test)]
pub(crate) fn write_old(path: &Path, items: &[(Row, &str)], acls: Option<AppAcls>, profiles: BTreeMap<u32, String>) {
    let mut text = vec![];
    let mut rows = vec![];
    for (row, sql) in items {
        rows.push(OldRow { row: row.clone(), block: 0, off: text.len() as u32, len: sql.len() as u32 });
        text.extend_from_slice(sql.as_bytes());
    }
    let c = zstd::bulk::compress(&text, 3).unwrap();
    let blocks = vec![Block { off: 0, clen: c.len() as u64, raw: text.len() as u64, bloom: bloom_of(&fold(&text)) }];
    let index = zstd::encode_all(&rmp_serde::to_vec(&OldPart { rows, blocks, acls, profiles }).unwrap()[..], 3).unwrap();
    let mut out = MAGIC_V4.to_vec();
    out.extend_from_slice(&(index.len() as u64).to_le_bytes());
    out.extend_from_slice(&index);
    out.extend_from_slice(&c);
    std::fs::write(path, out).unwrap();
}
