//! Statement search: every SQL statement of every run, searchable by time
//! range and SQL text.
//!
//! Layout: `<root>/<YYYY-MM-DD>/<app>__<attempt>.emq`, one part per engine and
//! UTC day of the statements' submission time. Statements are kept for their
//! own retention period (`ember.queries.retentionDays`), independent of the
//! event logs: history stays searchable after Spark's cleaner removes a log. A part holds the statements'
//! metadata (small, read whole) and their SQL text in zstd blocks of about
//! 2 MiB, each with a 256 Kibit Bloom filter of the trigrams of its folded
//! text (lower case, whitespace runs collapsed).
//!
//! A search is limited to a time range of at most 24 hours, so it opens the
//! parts of at most two days. Metadata filters (time, user, state, engine,
//! duration) pick candidate statements; for SQL text, a block is decompressed
//! only when its Bloom filter holds every trigram of the search text, and
//! then matched as a case-insensitive substring with whitespace collapsed.

use std::collections::{BTreeSet, HashMap};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use ember_core::status::queries::{Statement, fingerprint};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};

pub const MAX_RANGE_MS: i64 = 24 * 3_600_000;
const BLOCK_BYTES: usize = 2 << 20;
const BLOOM_BITS: usize = 1 << 18;
const MAGIC: &[u8; 4] = b"EMQ2";
/// Characters of SQL kept with each statement's metadata for list views
/// (two lines of a list row); the full text stays in the compressed blocks.
const HEAD_CHARS: usize = 200;
/// Default memory budget for cached part metadata.
pub const DEFAULT_CACHE_BYTES: usize = 256 << 20;
/// Default histogram bucket: 15 minutes.
pub const DEFAULT_BIN_MS: i64 = 900_000;

/// What a search returns per statement (everything but the full text).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Row {
    pub key: String,
    pub app_id: String,
    pub attempt_id: Option<String>,
    pub engine_name: String,
    pub statement_id: Option<String>,
    pub session_id: Option<String>,
    pub user: Option<String>,
    pub spark_user: String,
    pub state: String,
    pub submitted: i64,
    pub finished: Option<i64>,
    pub duration_ms: Option<i64>,
    pub error: Option<String>,
    pub execution_ids: Vec<i64>,
    pub job_count: usize,
    pub tasks: i64,
    pub failed_tasks: i64,
    pub cpu_time_ms: i64,
    pub run_time_ms: i64,
    pub input_bytes: i64,
    pub input_records: i64,
    pub output_bytes: i64,
    pub shuffle_read_bytes: i64,
    pub shuffle_write_bytes: i64,
    pub spill_bytes: i64,
    pub tables_read: Vec<String>,
    pub tables_written: Vec<String>,
    pub joins: Vec<String>,
    pub fingerprint: String,
    pub source: String,
    pub sql_len: usize,
    /// compute used: the statement's task time priced at the engine's average
    /// cost per allocated core (engine idle time is not attributed)
    pub cost_usd: f64,
    /// first characters of the SQL, for list views
    pub sql_head: String,
    #[serde(skip)]
    block: u32,
    #[serde(skip)]
    off: u32,
    #[serde(skip)]
    len: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Block {
    off: u64,
    clen: u64,
    raw: u64,
    bloom: Vec<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PartMeta {
    rows: Vec<RowDisk>,
    blocks: Vec<Block>,
    #[serde(skip)]
    data_start: u64,
}

/// On-disk row: `Row` plus its text location.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct RowDisk {
    row: Row,
    block: u32,
    off: u32,
    len: u32,
}

/// The engine a set of statements came from.
#[derive(Debug, Clone)]
pub struct Engine {
    pub app_id: String,
    pub attempt_id: Option<String>,
    pub name: String,
    pub spark_user: String,
    /// engine cost per allocated core-millisecond (0 when unknown)
    pub usd_per_core_ms: f64,
}

// ------------------------------------------------------------------ text

/// Lower-cases ASCII and collapses whitespace runs to one space; `map[i]` is
/// the byte offset in the input of output byte `i`.
fn fold(input: &[u8], with_map: bool) -> (Vec<u8>, Vec<u32>) {
    let mut out = Vec::with_capacity(input.len());
    let mut map = if with_map { Vec::with_capacity(input.len()) } else { Vec::new() };
    let mut space = false;
    for (i, &b) in input.iter().enumerate() {
        if matches!(b, b' ' | b'\t' | b'\n' | b'\r' | 0x0b | 0x0c) {
            if !space {
                out.push(b' ');
                if with_map {
                    map.push(i as u32);
                }
            }
            space = true;
        } else {
            out.push(b.to_ascii_lowercase());
            if with_map {
                map.push(i as u32);
            }
            space = false;
        }
    }
    (out, map)
}

fn fold_needle(q: &str) -> Vec<u8> {
    let (f, _) = fold(q.trim().as_bytes(), false);
    f
}

#[inline]
fn tri_hash(a: u8, b: u8, c: u8) -> usize {
    let x = (a as u64) << 16 | (b as u64) << 8 | c as u64;
    (x.wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 46) as usize & (BLOOM_BITS - 1)
}

fn bloom_of(folded: &[u8]) -> Vec<u64> {
    let mut bits = vec![0u64; BLOOM_BITS / 64];
    for w in folded.windows(3) {
        let h = tri_hash(w[0], w[1], w[2]);
        bits[h >> 6] |= 1 << (h & 63);
    }
    bits
}

fn bloom_may_contain(bits: &[u64], needle: &[u8]) -> bool {
    needle.windows(3).all(|w| {
        let h = tri_hash(w[0], w[1], w[2]);
        bits[h >> 6] & (1 << (h & 63)) != 0
    })
}

fn head(sql: &str) -> String {
    let mut s: String = sql.chars().take(HEAD_CHARS).collect();
    if s.len() < sql.len() {
        s.push('…');
    }
    s
}

// ------------------------------------------------------------------ store

pub struct QueryStore {
    root: PathBuf,
    /// part metadata, kept between searches within `cache_budget` bytes
    cache: Mutex<MetaCache>,
}

#[derive(Default)]
struct MetaCache {
    parts: HashMap<PathBuf, Cached>,
    bytes: usize,
    budget: usize,
    clock: u64,
}

struct Cached {
    stamp: std::time::SystemTime,
    len: u64,
    meta: Arc<PartMeta>,
    bytes: usize,
    used: u64,
}

impl MetaCache {
    fn get(&mut self, p: &Path, stamp: std::time::SystemTime, len: u64) -> Option<Arc<PartMeta>> {
        self.clock += 1;
        let c = self.parts.get_mut(p)?;
        if c.stamp != stamp || c.len != len {
            return None;
        }
        c.used = self.clock;
        Some(c.meta.clone())
    }

    /// Adds a part and evicts the least recently used ones beyond the budget.
    fn put(&mut self, p: PathBuf, stamp: std::time::SystemTime, len: u64, meta: Arc<PartMeta>) {
        self.clock += 1;
        let bytes = meta.approx_bytes();
        if let Some(old) = self.parts.insert(p, Cached { stamp, len, meta, bytes, used: self.clock }) {
            self.bytes -= old.bytes;
        }
        self.bytes += bytes;
        // the part just added always stays, even when it alone exceeds the budget
        while self.bytes > self.budget && self.parts.len() > 1 {
            let Some(oldest) = self.parts.iter().min_by_key(|(_, c)| c.used).map(|(k, _)| k.clone()) else { break };
            if let Some(c) = self.parts.remove(&oldest) {
                self.bytes -= c.bytes;
            }
        }
    }
}

impl PartMeta {
    /// Rough heap size: strings, vectors and the Bloom filters.
    fn approx_bytes(&self) -> usize {
        let row = |r: &Row| {
            std::mem::size_of::<RowDisk>()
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
        self.rows.iter().map(|r| row(&r.row)).sum::<usize>() + self.blocks.iter().map(|b| b.bloom.len() * 8 + 64).sum::<usize>()
    }
}

fn sanitize(s: &str) -> String {
    s.chars().map(|c| if c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.') { c } else { '_' }).collect()
}

fn day_of(ms: i64) -> String {
    chrono::DateTime::from_timestamp_millis(ms).map(|d| d.format("%Y-%m-%d").to_string()).unwrap_or_else(|| "1970-01-01".into())
}

fn part_name(app_id: &str, attempt: Option<&str>) -> String {
    format!("{}__{}.emq", sanitize(app_id), attempt.map(sanitize).unwrap_or_else(|| "_".into()))
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct Search {
    pub from: i64,
    pub to: i64,
    pub text: Option<String>,
    pub user: Option<String>,
    pub state: Option<String>,
    pub app: Option<String>,
    pub min_duration_ms: Option<i64>,
    /// only runs of one query (same text apart from literals)
    pub fingerprint: Option<String>,
    pub sort: Option<String>,
    pub limit: Option<usize>,
    /// histogram bucket width; default 15 minutes
    pub bin_ms: Option<i64>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Hit {
    #[serde(flatten)]
    pub row: Row,
    /// for text searches: the passage around the first match
    pub snippet: Option<Snippet>,
}

/// A passage of statement text around a match, whitespace collapsed. Given as
/// three strings so clients need no offsets (which would differ between
/// UTF-8 bytes and UTF-16 units).
#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct Snippet {
    pub before: String,
    #[serde(rename = "match")]
    pub hit: String,
    pub after: String,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SearchResult {
    pub from: i64,
    pub to: i64,
    pub hits: Vec<Hit>,
    /// statements matching every filter (before `limit`)
    pub matched: usize,
    /// statements in the time range
    pub in_range: usize,
    pub parts: usize,
    pub blocks_scanned: usize,
    pub blocks_skipped: usize,
    pub bytes_scanned: u64,
    pub elapsed_ms: f64,
    pub facets: Facets,
    /// matching statements per bucket of `bin_ms` from `from`
    pub histogram: Histogram,
}

#[derive(Debug, Clone, Serialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct Histogram {
    pub bin_ms: i64,
    pub ok: Vec<u32>,
    pub failed: Vec<u32>,
}

#[derive(Debug, Clone, Serialize, Default)]
pub struct Facets {
    pub users: Vec<(String, usize)>,
    pub states: Vec<(String, usize)>,
    pub engines: Vec<(String, usize)>,
}

impl QueryStore {
    pub fn new(root: impl Into<PathBuf>) -> anyhow::Result<QueryStore> {
        let root = root.into();
        std::fs::create_dir_all(&root)?;
        Ok(QueryStore { root, cache: Mutex::new(MetaCache { budget: DEFAULT_CACHE_BYTES, ..Default::default() }) })
    }

    /// Memory budget for cached part metadata (least recently used parts are
    /// dropped beyond it and read from disk again when needed).
    pub fn with_cache_bytes(self, bytes: usize) -> QueryStore {
        self.cache.lock().budget = bytes;
        self
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Replace everything stored for one engine with `statements`.
    pub fn write_engine(&self, engine: &Engine, statements: &[Statement]) -> anyhow::Result<usize> {
        let name = part_name(&engine.app_id, engine.attempt_id.as_deref());
        let mut by_day: std::collections::BTreeMap<String, Vec<&Statement>> = Default::default();
        for s in statements {
            by_day.entry(day_of(s.submitted)).or_default().push(s);
        }
        // drop parts on days this engine no longer has
        for d in self.days()? {
            if !by_day.contains_key(&d) {
                let p = self.root.join(&d).join(&name);
                if p.exists() {
                    std::fs::remove_file(&p)?;
                }
            }
        }
        for (day, ss) in &by_day {
            let dir = self.root.join(day);
            std::fs::create_dir_all(&dir)?;
            write_part(&dir.join(&name), engine, ss)?;
        }
        Ok(statements.len())
    }

    pub fn remove_engine(&self, app_id: &str, attempt: Option<&str>) -> anyhow::Result<()> {
        let name = part_name(app_id, attempt);
        for d in self.days()? {
            let p = self.root.join(&d).join(&name);
            if p.exists() {
                std::fs::remove_file(&p)?;
            }
        }
        Ok(())
    }

    /// Delete whole days older than `keep_days`.
    pub fn apply_retention(&self, keep_days: i64, now_ms: i64) -> anyhow::Result<usize> {
        let cutoff = day_of(now_ms - keep_days * 86_400_000);
        let mut n = 0;
        for d in self.days()? {
            if d < cutoff {
                std::fs::remove_dir_all(self.root.join(&d))?;
                n += 1;
            }
        }
        Ok(n)
    }

    pub fn days(&self) -> anyhow::Result<Vec<String>> {
        let mut v = vec![];
        for e in std::fs::read_dir(&self.root)?.flatten() {
            let n = e.file_name().to_string_lossy().to_string();
            if n.len() == 10 && e.path().is_dir() {
                v.push(n);
            }
        }
        v.sort();
        Ok(v)
    }

    fn meta(&self, p: &Path) -> anyhow::Result<Arc<PartMeta>> {
        let md = std::fs::metadata(p)?;
        let stamp = md.modified()?;
        if let Some(m) = self.cache.lock().get(p, stamp, md.len()) {
            return Ok(m);
        }
        let mut f = std::fs::File::open(p)?;
        let mut hdr = [0u8; 12];
        f.read_exact(&mut hdr)?;
        anyhow::ensure!(&hdr[0..4] == MAGIC, "not a statement part (or an older format): {}", p.display());
        let mlen = u64::from_le_bytes(hdr[4..12].try_into()?) as usize;
        let mut mb = vec![0u8; mlen];
        f.read_exact(&mut mb)?;
        let mut meta: PartMeta = rmp_serde::from_slice(&zstd::decode_all(&mb[..])?)?;
        meta.data_start = 12 + mlen as u64;
        let meta = Arc::new(meta);
        self.cache.lock().put(p.to_path_buf(), stamp, md.len(), meta.clone());
        Ok(meta)
    }

    /// Bytes of part metadata held in memory now.
    pub fn cached_bytes(&self) -> usize {
        self.cache.lock().bytes
    }

    fn read_block(p: &Path, meta: &PartMeta, b: &Block) -> anyhow::Result<Vec<u8>> {
        use std::io::Seek;
        let mut f = std::fs::File::open(p)?;
        f.seek(std::io::SeekFrom::Start(meta.data_start + b.off))?;
        let mut c = vec![0u8; b.clen as usize];
        f.read_exact(&mut c)?;
        Ok(zstd::bulk::decompress(&c, b.raw as usize)?)
    }

    fn parts_for(&self, from: i64, to: i64) -> Vec<PathBuf> {
        let mut days: BTreeSet<String> = BTreeSet::new();
        let mut t = from - from.rem_euclid(86_400_000);
        while t <= to {
            days.insert(day_of(t));
            t += 86_400_000;
        }
        let mut out = vec![];
        for d in days {
            if let Ok(rd) = std::fs::read_dir(self.root.join(&d)) {
                for e in rd.flatten() {
                    if e.file_name().to_string_lossy().ends_with(".emq") {
                        out.push(e.path());
                    }
                }
            }
        }
        out.sort();
        out
    }

    /// Search statements submitted in `[from, to)`, at most 24 hours wide.
    pub fn search(&self, q: &Search) -> anyhow::Result<SearchResult> {
        let t0 = Instant::now();
        anyhow::ensure!(q.to > q.from, "the time range is empty");
        anyhow::ensure!(q.to - q.from <= MAX_RANGE_MS, "the time range is limited to 24 hours");
        let needle = q.text.as_deref().map(fold_needle).filter(|n| !n.is_empty());
        let user = q.user.as_deref().map(|u| u.to_ascii_lowercase());
        let state = q.state.as_deref().map(|s| s.to_ascii_uppercase());
        let app = q.app.as_deref().map(|s| s.to_ascii_lowercase());
        let sort = q.sort.clone().unwrap_or_else(|| "start".into());
        let limit = q.limit.unwrap_or(200).min(5000);
        let fp = q.fingerprint.as_deref().filter(|f| !f.is_empty());
        let bin_ms = q.bin_ms.unwrap_or(DEFAULT_BIN_MS).max((q.to - q.from + 1999) / 2000).max(1);
        let bins = ((q.to - q.from + bin_ms - 1) / bin_ms) as usize;
        let parts = self.parts_for(q.from, q.to);
        let metas: Vec<(PathBuf, Arc<PartMeta>)> = parts
            .iter()
            .filter_map(|p| match self.meta(p) {
                Ok(m) => Some((p.clone(), m)),
                Err(e) => {
                    tracing::warn!("skipping unreadable part {}: {e}", p.display());
                    None
                }
            })
            .collect();
        let key_of = |r: &Row| -> i64 {
            match sort.as_str() {
                "duration" => r.duration_ms.unwrap_or(-1),
                "cpu" => r.cpu_time_ms,
                "input" => r.input_bytes,
                "spill" => r.spill_bytes,
                "cost" => (r.cost_usd * 1e9) as i64,
                "oldest" => -r.submitted,
                _ => r.submitted,
            }
        };
        #[derive(Default)]
        struct Acc {
            /// (sort key, part, row, snippet)
            hits: Vec<(i64, usize, usize, Option<Snippet>)>,
            matched: usize,
            in_range: usize,
            scanned: usize,
            skipped: usize,
            bytes: u64,
            users: HashMap<String, usize>,
            states: HashMap<String, usize>,
            engines: HashMap<String, usize>,
            ok: Vec<u32>,
            failed: Vec<u32>,
        }
        let threads = std::thread::available_parallelism().map(|n| n.get()).unwrap_or(2).clamp(1, 8);
        let results: Vec<anyhow::Result<Acc>> = std::thread::scope(|sc| {
            let hs: Vec<_> = (0..threads)
                .map(|t| {
                    let (metas, needle, user, state, app, key_of) = (&metas, &needle, &user, &state, &app, &key_of);
                    sc.spawn(move || -> anyhow::Result<Acc> {
                        let mut acc = Acc { ok: vec![0; bins], failed: vec![0; bins], ..Default::default() };
                        let mut users: HashMap<&str, usize> = HashMap::new();
                        let mut states: HashMap<&str, usize> = HashMap::new();
                        let mut engines: HashMap<&str, usize> = HashMap::new();
                        // keep only the best `limit` hits per thread
                        let push = |acc: &mut Acc, r: &Row, pi: usize, ri: usize, sn: Option<Snippet>| {
                            acc.matched += 1;
                            let b = ((r.submitted - q.from) / bin_ms) as usize;
                            if r.state == "FAILED" {
                                acc.failed[b] += 1;
                            } else {
                                acc.ok[b] += 1;
                            }
                            let k = key_of(r);
                            acc.hits.push((k, pi, ri, sn));
                            if acc.hits.len() >= limit * 4 + 64 {
                                acc.hits.select_nth_unstable_by_key(limit, |h| std::cmp::Reverse(h.0));
                                acc.hits.truncate(limit);
                            }
                        };
                        for (pi, (path, meta)) in metas.iter().enumerate() {
                            if pi % threads != t {
                                continue;
                            }
                            let mut cand: Vec<usize> = vec![];
                            for (ri, r) in meta.rows.iter().enumerate() {
                                let x = &r.row;
                                if x.submitted < q.from || x.submitted >= q.to {
                                    continue;
                                }
                                acc.in_range += 1;
                                if let Some(a) = app
                                    && !x.app_id.to_ascii_lowercase().contains(a.as_str()) {
                                        continue;
                                    }
                                let who = x.user.as_deref().unwrap_or(&x.spark_user);
                                *users.entry(who).or_default() += 1;
                                *states.entry(x.state.as_str()).or_default() += 1;
                                *engines.entry(x.app_id.as_str()).or_default() += 1;
                                if let Some(u) = user
                                    && !who.eq_ignore_ascii_case(u) {
                                        continue;
                                    }
                                if let Some(st) = state
                                    && &x.state != st {
                                        continue;
                                    }
                                if let Some(m) = q.min_duration_ms
                                    && x.duration_ms.unwrap_or(0) < m {
                                        continue;
                                    }
                                if let Some(f) = fp
                                    && x.fingerprint != f {
                                        continue;
                                    }
                                cand.push(ri);
                            }
                            let Some(n) = needle else {
                                for ri in cand {
                                    push(&mut acc, &meta.rows[ri].row, pi, ri, None);
                                }
                                continue;
                            };
                            // candidates grouped by block (rows are in block order)
                            let mut i = 0;
                            while i < cand.len() {
                                let bi = meta.rows[cand[i]].block;
                                let mut j = i;
                                while j < cand.len() && meta.rows[cand[j]].block == bi {
                                    j += 1;
                                }
                                let rows = &cand[i..j];
                                i = j;
                                let b = &meta.blocks[bi as usize];
                                if n.len() >= 3 && !bloom_may_contain(&b.bloom, n) {
                                    acc.skipped += 1;
                                    continue;
                                }
                                let raw = Self::read_block(path, meta, b)?;
                                acc.scanned += 1;
                                acc.bytes += raw.len() as u64;
                                let finder = memchr::memmem::Finder::new(n);
                                for &ri in rows {
                                    let r = &meta.rows[ri];
                                    let text = &raw[r.off as usize..(r.off + r.len) as usize];
                                    let (folded, _) = fold(text, false);
                                    if let Some(pos) = finder.find(&folded) {
                                        // map the match back to the original text only for hits
                                        let (_, map) = fold(text, true);
                                        let start = map[pos] as usize;
                                        let end = map[pos + n.len() - 1] as usize + 1;
                                        push(&mut acc, &r.row, pi, ri, Some(snippet(text, start, end)));
                                    }
                                }
                            }
                        }
                        acc.users = users.into_iter().map(|(k, v)| (k.to_string(), v)).collect();
                        acc.states = states.into_iter().map(|(k, v)| (k.to_string(), v)).collect();
                        acc.engines = engines.into_iter().map(|(k, v)| (k.to_string(), v)).collect();
                        Ok(acc)
                    })
                })
                .collect();
            hs.into_iter().map(|h| h.join().unwrap_or_else(|_| Err(anyhow::anyhow!("search thread panicked")))).collect()
        });
        let mut all = vec![];
        let (mut matched, mut in_range, mut scanned, mut skipped, mut bytes) = (0, 0, 0, 0, 0);
        let mut users: HashMap<String, usize> = HashMap::new();
        let mut states: HashMap<String, usize> = HashMap::new();
        let mut engines: HashMap<String, usize> = HashMap::new();
        let mut histogram = Histogram { bin_ms, ok: vec![0; bins], failed: vec![0; bins] };
        for r in results {
            let a = r?;
            for i in 0..bins {
                histogram.ok[i] += a.ok[i];
                histogram.failed[i] += a.failed[i];
            }
            all.extend(a.hits);
            matched += a.matched;
            in_range += a.in_range;
            scanned += a.scanned;
            skipped += a.skipped;
            bytes += a.bytes;
            for (k, v) in a.users {
                *users.entry(k).or_default() += v;
            }
            for (k, v) in a.states {
                *states.entry(k).or_default() += v;
            }
            for (k, v) in a.engines {
                *engines.entry(k).or_default() += v;
            }
        }
        all.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| (a.1, a.2).cmp(&(b.1, b.2))));
        all.truncate(limit);
        let hits = all.into_iter().map(|(_, pi, ri, sn)| Hit { row: hydrate(&metas[pi].1.rows[ri]), snippet: sn }).collect();
        let top = |m: HashMap<String, usize>| {
            let mut v: Vec<(String, usize)> = m.into_iter().collect();
            v.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
            v.truncate(50);
            v
        };
        Ok(SearchResult {
            from: q.from,
            to: q.to,
            hits,
            matched,
            in_range,
            parts: parts.len(),
            blocks_scanned: scanned,
            blocks_skipped: skipped,
            bytes_scanned: bytes,
            elapsed_ms: t0.elapsed().as_secs_f64() * 1000.0,
            facets: Facets { users: top(users), states: top(states), engines: top(engines) },
            histogram,
        })
    }

    /// One statement with its full SQL text.
    pub fn get(&self, app_id: &str, attempt: Option<&str>, key: &str) -> anyhow::Result<Option<(Row, String)>> {
        let name = part_name(app_id, attempt);
        for d in self.days()?.into_iter().rev() {
            let p = self.root.join(&d).join(&name);
            if !p.exists() {
                continue;
            }
            let meta = self.meta(&p)?;
            if let Some(r) = meta.rows.iter().find(|r| r.row.key == key) {
                let raw = Self::read_block(&p, &meta, &meta.blocks[r.block as usize])?;
                let text = String::from_utf8_lossy(&raw[r.off as usize..(r.off + r.len) as usize]).to_string();
                return Ok(Some((hydrate(r), text)));
            }
        }
        Ok(None)
    }

    /// Runs of one query (same fingerprint) nearest in time to `around`,
    /// oldest first: the stored days are visited outwards from `around`'s day
    /// until `limit` runs are found.
    pub fn runs(&self, fp: &str, around: i64, limit: usize) -> anyhow::Result<Vec<Row>> {
        let days = self.days()?;
        let centre = day_of(around);
        let mid = days.partition_point(|d| d.as_str() < centre.as_str());
        let mut order = vec![];
        let (mut lo, mut hi) = (mid as isize - 1, mid);
        while lo >= 0 || hi < days.len() {
            if hi < days.len() {
                order.push(&days[hi]);
                hi += 1;
            }
            if lo >= 0 {
                order.push(&days[lo as usize]);
                lo -= 1;
            }
        }
        let mut out = vec![];
        for d in order {
            if let Ok(rd) = std::fs::read_dir(self.root.join(d)) {
                for e in rd.flatten() {
                    if let Ok(m) = self.meta(&e.path()) {
                        out.extend(m.rows.iter().filter(|r| r.row.fingerprint == fp).map(hydrate));
                    }
                }
            }
            if out.len() >= limit * 2 {
                break;
            }
        }
        out.sort_by_key(|r| (r.submitted - around).abs());
        out.truncate(limit);
        out.sort_by_key(|r| r.submitted);
        Ok(out)
    }

    pub fn stats(&self) -> anyhow::Result<(usize, usize, u64)> {
        let (mut days, mut parts, mut bytes) = (0, 0, 0);
        for d in self.days()? {
            days += 1;
            for e in std::fs::read_dir(self.root.join(&d))?.flatten() {
                parts += 1;
                bytes += e.metadata().map(|m| m.len()).unwrap_or(0);
            }
        }
        Ok((days, parts, bytes))
    }
}

fn hydrate(r: &RowDisk) -> Row {
    let mut x = r.row.clone();
    x.block = r.block;
    x.off = r.off;
    x.len = r.len;
    x
}

/// About 160 characters around a match, whitespace collapsed. Short
/// statements are shown from the start; otherwise the passage starts at a
/// word a little before the match and ends at a word.
fn snippet(text: &[u8], start: usize, end: usize) -> Snippet {
    const LEAD: usize = 24;
    const SHOW_FROM_START: usize = 80;
    let is_ws = |b: u8| matches!(b, b' ' | b'\t' | b'\n' | b'\r' | 0x0b | 0x0c);
    let mut a = 0;
    if start > SHOW_FROM_START {
        a = start - LEAD;
        while a > 0 && !is_ws(text[a - 1]) {
            a -= 1;
        }
    }
    let mut b = (end + 110).min(text.len());
    while b < text.len() && b > end && !is_ws(text[b]) {
        b -= 1;
    }
    if b <= end {
        b = (end + 110).min(text.len());
    }
    while b < text.len() && (text[b] & 0xC0) == 0x80 {
        b += 1;
    }
    // collapse whitespace, tracking where the match lands
    let mut out = Vec::with_capacity(b - a + 8);
    if a > 0 {
        out.extend_from_slice("…".as_bytes());
    }
    let (mut ms, mut me) = (0, 0);
    let mut space = false;
    for (i, &c) in text.iter().enumerate().take(b).skip(a) {
        if i == start {
            ms = out.len();
        }
        if i == end {
            me = out.len();
        }
        if is_ws(c) {
            if !space && !out.is_empty() {
                out.push(b' ');
            }
            space = true;
        } else {
            out.push(c);
            space = false;
        }
    }
    if end >= b {
        me = out.len();
    }
    while out.last() == Some(&b' ') {
        out.pop();
    }
    me = me.min(out.len());
    if b < text.len() {
        out.extend_from_slice("…".as_bytes());
    }
    // `a`, `b`, `start` and `end` sit on char boundaries, so each part is valid UTF-8
    let part = |r: &[u8]| String::from_utf8_lossy(r).into_owned();
    Snippet { before: part(&out[..ms]), hit: part(&out[ms..me]), after: part(&out[me..]) }
}

fn write_part(path: &Path, engine: &Engine, ss: &[&Statement]) -> anyhow::Result<()> {
    let mut rows = vec![];
    let mut blocks: Vec<Block> = vec![];
    let mut data: Vec<u8> = vec![];
    let mut cur: Vec<u8> = vec![];
    let flush = |cur: &mut Vec<u8>, blocks: &mut Vec<Block>, data: &mut Vec<u8>| -> anyhow::Result<()> {
        if cur.is_empty() {
            return Ok(());
        }
        let (folded, _) = fold(cur, false);
        let c = zstd::bulk::compress(cur, 3)?;
        blocks.push(Block { off: data.len() as u64, clen: c.len() as u64, raw: cur.len() as u64, bloom: bloom_of(&folded) });
        data.extend_from_slice(&c);
        cur.clear();
        Ok(())
    };
    for s in ss {
        if !cur.is_empty() && cur.len() + s.sql.len() > BLOCK_BYTES {
            flush(&mut cur, &mut blocks, &mut data)?;
        }
        let off = cur.len() as u32;
        cur.extend_from_slice(s.sql.as_bytes());
        let row = Row {
            key: s.key.clone(),
            app_id: engine.app_id.clone(),
            attempt_id: engine.attempt_id.clone(),
            engine_name: engine.name.clone(),
            statement_id: s.statement_id.clone(),
            session_id: s.session_id.clone(),
            user: s.user.clone(),
            spark_user: engine.spark_user.clone(),
            state: s.state.clone(),
            submitted: s.submitted,
            finished: s.finished,
            duration_ms: s.finished.map(|f| (f - s.submitted).max(0)),
            error: s.error.as_ref().map(|e| e.chars().take(2000).collect()),
            execution_ids: s.execution_ids.clone(),
            job_count: s.job_ids.len(),
            tasks: s.tasks,
            failed_tasks: s.failed_tasks,
            cpu_time_ms: s.cpu_time_ns / 1_000_000,
            run_time_ms: s.run_time_ms,
            input_bytes: s.input_bytes,
            input_records: s.input_records,
            output_bytes: s.output_bytes,
            shuffle_read_bytes: s.shuffle_read_bytes,
            shuffle_write_bytes: s.shuffle_write_bytes,
            spill_bytes: s.spill_bytes,
            tables_read: s.tables_read.iter().cloned().collect(),
            tables_written: s.tables_written.iter().cloned().collect(),
            joins: s.joins.clone(),
            fingerprint: fingerprint(&s.sql),
            source: s.source.clone(),
            sql_len: s.sql.len(),
            cost_usd: s.run_time_ms as f64 * engine.usd_per_core_ms,
            sql_head: head(&s.sql),
            block: 0,
            off: 0,
            len: 0,
        };
        rows.push(RowDisk { row, block: blocks.len() as u32, off, len: s.sql.len() as u32 });
    }
    flush(&mut cur, &mut blocks, &mut data)?;
    // block offsets are relative to the data section, which follows the header
    let encoded = zstd::encode_all(&rmp_serde::to_vec(&PartMeta { rows, blocks, data_start: 0 })?[..], 3)?;
    let tmp = path.with_extension("emq.tmp");
    {
        let mut f = std::io::BufWriter::new(std::fs::File::create(&tmp)?);
        f.write_all(MAGIC)?;
        f.write_all(&(encoded.len() as u64).to_le_bytes())?;
        f.write_all(&encoded)?;
        f.write_all(&data)?;
        f.flush()?;
    }
    std::fs::rename(&tmp, path)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn st(key: &str, t: i64, sql: &str, user: &str) -> Statement {
        Statement {
            key: key.into(),
            user: Some(user.into()),
            sql: sql.into(),
            submitted: t,
            finished: Some(t + 1000),
            state: "FINISHED".into(),
            source: "job-group".into(),
            ..Default::default()
        }
    }

    #[test]
    fn fold_collapses_and_maps() {
        let (f, m) = fold(b"SELECT  a\n\tFROM T", true);
        assert_eq!(f, b"select a from t");
        assert_eq!(m[7], 8); // 'a'
        assert_eq!(m[9], 11); // 'f'
    }

    #[test]
    fn snippet_starts_on_a_word_and_collapses_space() {
        let sql = b"SELECT a,\n       b\nFROM t";
        let s = snippet(sql, 19, 25);
        assert_eq!(s, Snippet { before: "SELECT a, b ".into(), hit: "FROM t".into(), after: "".into() });
        let long = format!("{} JOIN sales.orders o ON o.id = x.id {}", "x ".repeat(80), "y ".repeat(80));
        let at = long.find("sales.orders").unwrap();
        let s = snippet(long.as_bytes(), at, at + 12);
        assert_eq!(s.hit, "sales.orders");
        assert!(s.before.starts_with("…x") && s.before.ends_with("JOIN "), "{s:?}");
        assert!(s.after.starts_with(" o ON") && s.after.ends_with('…'), "{s:?}");
        // multi-byte text around the match stays intact
        let u = "SELECT 'café ☕' AS drink FROM menu".as_bytes();
        let at = 18; // byte offset of " AS d"
        let s = snippet(u, at, at + 5);
        assert_eq!(s.hit, " AS d");
        assert_eq!(s.before, "SELECT 'café ☕'");
    }

    #[test]
    fn cache_stays_within_its_budget() {
        let dir = std::env::temp_dir().join(format!("emq-cache-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let qs = QueryStore::new(&dir).unwrap().with_cache_bytes(1_500_000); // about two of these parts
        let t = 1_796_900_000_000i64;
        for e in 0..6 {
            let eng = Engine { app_id: format!("spark-{e}"), attempt_id: None, name: "x".into(), spark_user: "livy".into(), usd_per_core_ms: 0.0 };
            let ss: Vec<Statement> = (0..1000).map(|i| st(&format!("s{i}"), t + i * 1000, &format!("SELECT {i} FROM t{e}"), "asha")).collect();
            qs.write_engine(&eng, &ss).unwrap();
        }
        let all = Search { from: t, to: t + MAX_RANGE_MS, ..Default::default() };
        // every search sees all parts, whatever the cache holds
        for _ in 0..3 {
            assert_eq!(qs.search(&all).unwrap().in_range, 6000);
            assert!(qs.cached_bytes() <= 1_500_000, "{}", qs.cached_bytes());
        }
        // some parts stayed cached, the rest were evicted (all six are ~4 MB)
        let n = qs.cache.lock().parts.len();
        assert!((1..6).contains(&n), "{n} parts cached");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn write_search_get() {
        let dir = std::env::temp_dir().join(format!("emq-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let qs = QueryStore::new(&dir).unwrap();
        let t = 1_796_900_000_000i64;
        let e = Engine { app_id: "spark-abc".into(), attempt_id: None, name: "Kyuubi".into(), spark_user: "livy".into(), usd_per_core_ms: 1e-8 };
        let mut ss = vec![];
        for i in 0..5000 {
            ss.push(st(&format!("s{i}"), t + i * 1000, &format!("SELECT customer_id, SUM(amount)\n FROM sales.orders WHERE id = {i} GROUP BY 1"), if i % 2 == 0 { "asha" } else { "vikram" }));
        }
        ss.push(st("rare", t + 3_000_000, "select *   from fin.ledger_entries  where ID = 'X'", "meera"));
        qs.write_engine(&e, &ss).unwrap();
        let base = Search { from: t, to: t + MAX_RANGE_MS, ..Default::default() };
        // text with different case and whitespace
        let r = qs.search(&Search { text: Some("FROM  fin.ledger_entries where id".into()), ..base.clone() }).unwrap();
        assert_eq!(r.matched, 1);
        assert_eq!(r.hits[0].row.key, "rare");
        let snip = r.hits[0].snippet.clone().unwrap();
        assert_eq!(snip.hit.to_ascii_lowercase(), "from fin.ledger_entries where id");
        // filters
        let r = qs.search(&Search { text: Some("sales.orders".into()), user: Some("asha".into()), ..base.clone() }).unwrap();
        assert_eq!(r.matched, 2500);
        let r = qs.search(&Search { text: Some("no_such_table_xyz".into()), ..base.clone() }).unwrap();
        assert_eq!(r.matched, 0);
        // range limit
        assert!(qs.search(&Search { from: t, to: t + MAX_RANGE_MS + 1, ..Default::default() }).is_err());
        let (row, sql) = qs.get("spark-abc", None, "rare").unwrap().unwrap();
        assert_eq!(row.user.as_deref(), Some("meera"));
        assert!(sql.contains("ledger_entries"));
        // histogram counts the matches per bucket
        let r = qs.search(&Search { text: Some("sales.orders".into()), ..base.clone() }).unwrap();
        assert_eq!(r.histogram.ok.iter().sum::<u32>() as usize, r.matched);
        assert_eq!(r.histogram.ok.len(), 96);
        assert_eq!(r.histogram.ok[0], 900); // 15 minutes of one statement a second
        // runs of the same query
        let fp = r.hits[0].row.fingerprint.clone();
        let f = qs.search(&Search { fingerprint: Some(fp.clone()), ..base.clone() }).unwrap();
        assert_eq!(f.matched, 5000);
        let runs = qs.runs(&fp, t + 2_000_000, 10).unwrap();
        assert_eq!(runs.len(), 10);
        assert!(runs.windows(2).all(|w| w[0].submitted <= w[1].submitted));
        assert!(runs.iter().all(|r| (r.submitted - (t + 2_000_000)).abs() <= 5_000));
        // sorting by cost: run time is 0 here, so all costs are 0 but the sort is accepted
        assert!(qs.search(&Search { sort: Some("cost".into()), ..base.clone() }).is_ok());
        // rewrite replaces
        qs.write_engine(&e, &ss[..10]).unwrap();
        let r = qs.search(&base).unwrap();
        assert_eq!(r.in_range, 10);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
