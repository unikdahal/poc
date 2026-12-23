//! Statement search: every SQL statement of every run, searchable by time
//! range and SQL text.
//!
//! Layout: `<root>/<YYYY-MM-DD>/<app>__<attempt>.emq`, one or more parts per engine and
//! UTC day of the statements' submission time. Statements are kept for their
//! own retention period (`ember.queries.retentionDays`), independent of the
//! event logs: history stays searchable after Spark's cleaner removes a log. A part holds the statements'
//! columns to search by (small, kept in memory), the rows themselves, and their
//! SQL text in zstd blocks of about 2 MiB, each with a 256 Kibit Bloom filter
//! of the trigrams of its folded text (lower case, whitespace runs collapsed):
//! see `part`.
//!
//! A search is limited to a time range of at most 24 hours, so it opens the
//! parts of at most two days. Metadata filters (time, user, state, engine,
//! duration) pick candidate statements; for SQL text, a block is decompressed
//! only when its Bloom filter holds every trigram of the search text, and
//! then matched as a case-insensitive substring with whitespace collapsed.

mod failures;
mod part;

use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use ember_core::acl::AppAcls;
use ember_core::status::queries::{Statement, fingerprint};
use parking_lot::Mutex;
use part::{Part, Replaced, fp_bits, key_hash};
use serde::{Deserialize, Serialize};

pub const MAX_RANGE_MS: i64 = 24 * 3_600_000;
const BLOCK_BYTES: usize = 2 << 20;
// Limit the extra working set for encoding/reading long-lived SQL engines.
// Keep an individual large statement intact even when it exceeds this target.
const PART_ROWS: usize = 4096;
const PART_SQL_BYTES: usize = 16 << 20;
const BLOOM_BITS: usize = 1 << 18;
/// Characters of SQL kept with each statement's metadata for list views
/// (two lines of a list row); the full text stays in the compressed blocks.
const HEAD_CHARS: usize = 200;
/// Default memory budget for cached part metadata.
pub const DEFAULT_CACHE_BYTES: usize = 256 << 20;
/// Default histogram bucket: 15 minutes.
pub const DEFAULT_BIN_MS: i64 = 900_000;

/// Whether a viewer may see an engine's statements: `(app_id, attempt_id,
/// the ACLs stored with them)`.
pub type Visible<'a> = dyn Fn(&str, Option<&str>, Option<&AppAcls>) -> bool + 'a;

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
    /// who the engine's own settings let see it (from the part; not
    /// serialized with the row)
    #[serde(skip)]
    pub acls: Option<Arc<AppAcls>>,
    /// Only populated for a single-statement lookup, after locating its part.
    #[serde(skip)]
    pub profile: Option<String>,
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
    /// who may see the engine's statements, kept with them so access
    /// control still holds after the engine's log is deleted
    pub acls: AppAcls,
}

// ------------------------------------------------------------------ text

/// Yield normalized bytes and their original offsets. Searches reuse one
/// scratch buffer and recover only the two offsets needed for a snippet.
fn folded_bytes(input: &[u8]) -> impl Iterator<Item = (usize, u8)> + '_ {
    let mut space = false;
    input.iter().enumerate().filter_map(move |(i, &b)| {
        let ws = matches!(b, b' ' | b'\t' | b'\n' | b'\r' | 0x0b | 0x0c);
        let skip = ws && space;
        space = ws;
        (!skip).then_some((i, if ws { b' ' } else { b.to_ascii_lowercase() }))
    })
}

fn fold(input: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(input.len());
    out.extend(folded_bytes(input).map(|(_, b)| b));
    out
}

// Keep a bounded folded window even for multi-megabyte generated SQL.
// Carry the last needle.len()-1 bytes so matches can cross any boundary.
fn find_sql(text: &[u8], finder: &memchr::memmem::Finder<'_>, buf: &mut Vec<u8>) -> Option<usize> {
    let len = finder.needle().len();
    if len > text.len() { return None; }
    let step = (16 * 1024).max(len);
    let mut bytes = folded_bytes(text).map(|(_, b)| b);
    let mut base = 0;
    buf.clear();
    loop {
        let offset = buf.len();
        buf.extend(bytes.by_ref().take(step));
        if let Some(pos) = finder.find(buf) { return Some(base + pos); }
        if buf.len() - offset < step { return None; }
        let skip = buf.len() - (len - 1);
        buf.copy_within(skip.., 0);
        buf.truncate(len - 1);
        base += skip;
    }
}

/// The longest run of the needle without a space. Whitespace apart, a text
/// holding the needle holds this word, so lower-cased text can be searched
/// for it without collapsing any whitespace first.
fn longest_word(needle: &[u8]) -> &[u8] {
    needle.split(|b| *b == b' ').max_by_key(|w| w.len()).unwrap_or_default()
}

fn matched_snippet(text: &[u8], pos: usize, len: usize) -> Snippet {
    let mut offsets = folded_bytes(text).map(|(i, _)| i);
    let start = offsets.nth(pos).expect("match start");
    let end = if len == 1 { start } else { offsets.nth(len - 2).expect("match end") };
    snippet(text, start, end + 1)
}

/// The two bit positions of a trigram in a filter of `nbits` (a power of two).
#[inline]
fn tri_hash(a: u8, b: u8, c: u8, nbits: usize) -> [usize; 2] {
    let x = (a as u64) << 16 | (b as u64) << 8 | c as u64;
    let h = x.wrapping_mul(0x9E37_79B9_7F4A_7C15);
    let g = x.wrapping_mul(0xC2B2_AE3D_27D4_EB4F).rotate_left(31);
    [(h >> 32) as usize & (nbits - 1), (g >> 32) as usize & (nbits - 1)]
}

/// A Bloom filter of the block's trigrams, sized to about ten bits per
/// distinct trigram (512 bits up to `BLOOM_BITS`), with two hash functions:
/// a block of a few short statements costs a few hundred bytes of metadata,
/// a full block keeps a false-positive rate near 1% per trigram.
fn bloom_of(folded: &[u8]) -> Vec<u64> {
    // Avoid HashSet::collect reserving one entry per byte of a 2 MiB
    // block. Beyond this threshold even one more distinct trigram already
    // requires the largest filter, so insert directly into the bitset.
    let mut distinct = std::collections::HashSet::new();
    let mut windows = folded.windows(3);
    for w in &mut windows {
        distinct.insert((w[0] as u32) << 16 | (w[1] as u32) << 8 | w[2] as u32);
        if distinct.len() * 10 > BLOOM_BITS / 2 {
            break;
        }
    }
    let nbits = (distinct.len() * 10).next_power_of_two().clamp(512, BLOOM_BITS);
    let mut bits = vec![0u64; nbits / 64];
    for t in distinct {
        for h in tri_hash((t >> 16) as u8, (t >> 8) as u8, t as u8, nbits) {
            bits[h >> 6] |= 1 << (h & 63);
        }
    }
    for w in windows {
        for h in tri_hash(w[0], w[1], w[2], nbits) {
            bits[h >> 6] |= 1 << (h & 63);
        }
    }
    bits
}

fn bloom_may_contain(bits: &[u64], needle: &[u8]) -> bool {
    let nbits = bits.len() * 64;
    needle.windows(3).all(|w| tri_hash(w[0], w[1], w[2], nbits).iter().all(|h| bits[h >> 6] & (1 << (h & 63)) != 0))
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
    // Single writer (including retention), concurrent readers. Recreated
    // from committed .emq files on startup. No separate manifest to sync.
    writer: Mutex<()>,
    files: Mutex<Inventory>,
    disk_budget: u64,
}

#[derive(Default)]
struct Inventory {
    days: BTreeMap<String, BTreeMap<String, (u64, std::time::SystemTime)>>,
    oldest: BTreeSet<(String, std::time::SystemTime, String)>,
    bytes: u64,
    evictions: u64,
}

impl Inventory {
    fn add(&mut self, day: String, name: String, md: &std::fs::Metadata) {
        let stamp = md.modified().unwrap_or(std::time::UNIX_EPOCH);
        let len = md.len();
        if let Some((size, prev)) = self.days.entry(day.clone()).or_default().insert(name.clone(), (len, stamp)) {
            self.bytes -= size;
            self.oldest.remove(&(day.clone(), prev, name.clone()));
        }
        self.bytes += len;
        self.oldest.insert((day, stamp, name));
    }

    fn remove(&mut self, day: &str, name: &str) {
        if let Some(parts) = self.days.get_mut(day)
            && let Some((len, stamp)) = parts.remove(name) {
            self.bytes -= len;
            self.oldest.remove(&(day.to_owned(), stamp, name.to_owned()));
            if parts.is_empty() {
                self.days.remove(day);
            }
        }
    }
}

#[derive(Default)]
struct MetaCache {
    parts: HashMap<PathBuf, Cached>,
    bytes: usize,
    budget: usize,
    clock: u64,
    // Incremented on every writer invalidation. A reader that opened
    // an old file before a rename must never cache it after the rename.
    revision: u64,
    lru: BTreeMap<u64, PathBuf>,
}

struct Cached {
    meta: Arc<Part>,
    bytes: usize,
    used: u64,
}

impl MetaCache {
    fn get(&mut self, p: &Path) -> Option<Arc<Part>> {
        self.clock += 1;
        let c = self.parts.get_mut(p)?;
        let path = self.lru.remove(&c.used)?;
        c.used = self.clock;
        self.lru.insert(c.used, path);
        Some(c.meta.clone())
    }

    fn invalidate(&mut self, p: &Path) {
        self.revision = self.revision.wrapping_add(1);
        self.forget(p);
    }

    fn forget(&mut self, p: &Path) {
        if let Some(c) = self.parts.remove(p) {
            self.bytes -= c.bytes;
            self.lru.remove(&c.used);
        }
    }

    /// Adds a part and evicts the least recently used ones beyond the budget.
    fn put(&mut self, p: PathBuf, revision: u64, meta: Arc<Part>) {
        if self.revision != revision {
            return;
        }
        self.clock += 1;
        let bytes = meta.heap_bytes;
        self.forget(&p);
        if bytes > self.budget {
            return;
        }
        self.lru.insert(self.clock, p.clone());
        self.parts.insert(p, Cached { meta, bytes, used: self.clock });
        self.bytes += bytes;
        while self.bytes > self.budget {
            let Some((_, oldest)) = self.lru.pop_first() else { break };
            if let Some(c) = self.parts.remove(&oldest) {
                self.bytes -= c.bytes;
            }
        }
    }
}

fn sanitize(s: &str) -> String {
    s.chars().map(|c| if c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.') { c } else { '_' }).collect()
}

fn day_of(ms: i64) -> String {
    chrono::DateTime::from_timestamp_millis(ms).map(|d| d.format("%Y-%m-%d").to_string()).unwrap_or_else(|| "1970-01-01".into())
}

/// An engine's files in a day directory: `<base>.emq` or numbered
/// `<base>+p<seq>.emq` parts hold a full write,
/// `<base>+c<seq>.emq` batches of statements that ended while the engine ran,
/// `<base>+open.emq` its statements still running. `+` never occurs in a
/// sanitized id, so one engine's files can't be mistaken for another's.
fn engine_base(app_id: &str, attempt: Option<&str>) -> String {
    format!("{}__{}", sanitize(app_id), attempt.map(sanitize).unwrap_or_else(|| "_".into()))
}

fn is_engine_file(name: &str, base: &str) -> bool {
    name.ends_with(".emq") && (name.strip_suffix(".emq") == Some(base) || name.strip_prefix(base).is_some_and(|r| r.starts_with('+')))
}

/// Closed batches per engine and day before they are merged into one.
const MAX_CLOSED_PARTS: usize = 16;

#[derive(Debug, Clone, Default, Deserialize)]
pub struct Search {
    pub from: i64,
    pub to: i64,
    pub text: Option<String>,
    pub user: Option<String>,
    pub state: Option<String>,
    /// Aggregate failed statements without collecting result rows.
    #[serde(default)]
    pub failures: bool,
    /// Successful statements that survived at least one failed task attempt.
    #[serde(default)]
    pub recovered: bool,
    pub reason: Option<String>,
    pub error: Option<String>,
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
    #[serde(skip_serializing_if = "Option::is_none")]
    pub failures: Option<failures::FailureSummary>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub recovered: Option<RecoverySummary>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RecoverySummary {
    pub failed_tasks: i64,
    pub engines: usize,
    pub users: usize,
    pub partial: bool,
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
        let mut files = Inventory::default();
        for entry in std::fs::read_dir(&root)? {
            let entry = entry?;
            let day = entry.file_name().to_string_lossy().into_owned();
            if day.len() != 10 || !entry.file_type()?.is_dir() {
                continue;
            }
            for part in std::fs::read_dir(entry.path())? {
                let part = part?;
                let name = part.file_name().to_string_lossy().into_owned();
                if name.ends_with(".emq") && part.file_type()?.is_file() {
                    files.add(day.clone(), name, &part.metadata()?);
                }
            }
        }
        Ok(QueryStore {
            root, files: Mutex::new(files), disk_budget: u64::MAX, writer: Mutex::new(()),
            cache: Mutex::new(MetaCache { budget: DEFAULT_CACHE_BYTES, ..Default::default() }),
        })
    }

    pub fn with_disk_budget(mut self, bytes: u64) -> anyhow::Result<Self> {
        self.disk_budget = bytes;
        self.trim()?;
        Ok(self)
    }

    pub fn disk_usage(&self) -> (u64, u64) {
        let files = self.files.lock();
        (files.bytes, files.evictions)
    }

    fn committed(&self, path: &Path) -> anyhow::Result<()> {
        let day = path.parent().unwrap().file_name().unwrap().to_string_lossy().into_owned();
        let name = path.file_name().unwrap().to_string_lossy().into_owned();
        let md = path.metadata()?;
        self.cache.lock().invalidate(path);
        self.files.lock().add(day, name, &md);
        Ok(())
    }

    fn trim(&self) -> anyhow::Result<()> {
        loop {
            let victim = {
                let files = self.files.lock();
                if files.bytes <= self.disk_budget {
                    return Ok(());
                }
                let Some((day, _, name)) = files.oldest.first() else { return Ok(()) };
                self.root.join(day).join(name)
            };
            self.remove_part(&victim)?;
            self.files.lock().evictions += 1;
        }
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

    /// Replaces everything stored for an engine with `statements` (a full
    /// replay of its log).
    pub fn write_engine(&self, engine: &Engine, statements: &[Statement]) -> anyhow::Result<usize> {
        self.write_profiled(engine, statements, &|_| None)
    }

    pub fn write_profiled(&self, engine: &Engine, statements: &[Statement], profile: &dyn Fn(&[i64]) -> Option<String>) -> anyhow::Result<usize> {
        let _guard = self.writer.lock();
        let base = engine_base(&engine.app_id, engine.attempt_id.as_deref());
        let mut obsolete = BTreeSet::new();
        for day in self.days()? {
            obsolete.extend(self.engine_files(&day, &base)?);
        }
        for (day, ss) in by_day(statements) {
            let dir = self.root.join(day);
            std::fs::create_dir_all(&dir)?;
            let mut rest = ss.as_slice();
            let mut seq = 0;
            while !rest.is_empty() {
                let mut bytes = 0;
                let count = rest.iter().take(PART_ROWS).enumerate().take_while(|(i, s)| {
                    bytes += s.sql.len();
                    *i == 0 || bytes <= PART_SQL_BYTES
                }).count();
                let (chunk, remaining) = rest.split_at(count);
                // Number the first chunk too. '+' sorts before '.', so mixing
                // names would reorder equal-ranked hits across part boundaries.
                let name = if seq == 0 && remaining.is_empty() { format!("{base}.emq") } else { format!("{base}+p{seq:08}.emq") };
                let path = dir.join(name);
                part::write(&path, chunk.iter().map(|s| (row_of(engine, s), s.sql.as_str())), Some(engine.acls.clone()), profile)?;
                self.committed(&path)?;
                obsolete.remove(&path);
                self.trim()?;
                rest = remaining;
                seq += 1;
            }
        }
        for path in obsolete {
            self.remove_part(&path)?;
        }
        Ok(statements.len())
    }

    /// Adds statements that ended while the engine runs, as a new batch per
    /// day; a day's batches are merged once there are more than
    /// `MAX_CLOSED_PARTS`.
    pub fn append_closed(&self, engine: &Engine, statements: &[Statement]) -> anyhow::Result<()> {
        let _guard = self.writer.lock();
        if statements.is_empty() {
            return Ok(());
        }
        let base = engine_base(&engine.app_id, engine.attempt_id.as_deref());
        for (day, ss) in by_day(statements) {
            let dir = self.root.join(&day);
            std::fs::create_dir_all(&dir)?;
            let seq = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_nanos()).unwrap_or(0);
            let path = dir.join(format!("{base}+c{seq:x}.emq"));
            write_part(&path, engine, &ss)?;
            self.committed(&path)?;
            let closed: Vec<PathBuf> =
                self.engine_files(&day, &base)?.into_iter().filter(|p| p.file_name().is_some_and(|f| f.to_string_lossy().starts_with(&format!("{base}+c")))).collect();
            if closed.len() > MAX_CLOSED_PARTS {
                self.merge_parts(&closed, &dir.join(format!("{base}+c{:x}.emq", seq + 1)))?;
            }
            self.trim()?;
        }
        Ok(())
    }

    /// Replaces an engine's open statements (still running).
    pub fn write_open(&self, engine: &Engine, statements: &[Statement]) -> anyhow::Result<()> {
        let _guard = self.writer.lock();
        let base = engine_base(&engine.app_id, engine.attempt_id.as_deref());
        let name = format!("{base}+open.emq");
        let by_day = by_day(statements);
        for d in self.days()? {
            let p = self.root.join(&d).join(&name);
            if p.exists() && !by_day.contains_key(&d) {
                self.remove_part(&p)?;
            }
        }
        for (day, ss) in &by_day {
            let dir = self.root.join(day);
            std::fs::create_dir_all(&dir)?;
            let path = dir.join(&name);
            write_part(&path, engine, ss)?;
            self.committed(&path)?;
            self.trim()?;
        }
        Ok(())
    }

    pub fn remove_engine(&self, app_id: &str, attempt: Option<&str>) -> anyhow::Result<()> {
        let _guard = self.writer.lock();
        let base = engine_base(app_id, attempt);
        for d in self.days()? {
            for p in self.engine_files(&d, &base)? {
                self.remove_part(&p)?;
            }
        }
        Ok(())
    }

    fn engine_files(&self, day: &str, base: &str) -> anyhow::Result<Vec<PathBuf>> {
        let files = self.files.lock();
        let Some(parts) = files.days.get(day) else { return Ok(vec![]) };
        let dir = self.root.join(day);
        Ok(parts.range(base.to_owned()..).take_while(|(name, _)| name.starts_with(base))
            .filter(|(name, _)| is_engine_file(name, base)).map(|(name, _)| dir.join(name)).collect())
    }

    fn remove_part(&self, p: &Path) -> anyhow::Result<()> {
        match std::fs::remove_file(p) {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e.into()),
            _ => {}
        }
        self.cache.lock().invalidate(p);
        let day = p.parent().unwrap().file_name().unwrap().to_string_lossy();
        self.files.lock().remove(&day, &p.file_name().unwrap().to_string_lossy());
        Ok(())
    }

    /// Rewrites several parts of one engine and day as one.
    fn merge_parts(&self, parts: &[PathBuf], to: &Path) -> anyhow::Result<()> {
        let mut rows: Vec<(Row, String)> = vec![];
        let mut acls = None;
        for p in parts {
            let meta = self.meta(p)?;
            // the newest batch has the engine's current ACLs
            if meta.acls.is_some() {
                acls = meta.acls.as_deref().cloned();
            }
            let ids: Vec<u32> = (0..meta.len() as u32).collect();
            let mut current = None;
            let mut raw = Vec::new();
            for (i, row) in meta.rows(p, &ids)?.into_iter().enumerate() {
                let block = meta.cols.block[i];
                if current != Some(block) {
                    raw = meta.sql_block(p, block)?;
                    current = Some(block);
                }
                rows.push((row, String::from_utf8_lossy(meta.sql(&raw, i)).into_owned()));
            }
        }
        rows.sort_by_key(|(r, _)| r.submitted);
        part::write(to, rows, acls, &|_| None)?;
        self.committed(to)?;
        for p in parts {
            if p != to {
                self.remove_part(p)?;
            }
        }
        Ok(())
    }

    /// Delete whole days older than `keep_days`.
    pub fn apply_retention(&self, keep_days: i64, now_ms: i64) -> anyhow::Result<usize> {
        let _guard = self.writer.lock();
        let cutoff = day_of(now_ms - keep_days * 86_400_000);
        let mut n = 0;
        for d in self.days()? {
            if d < cutoff {
                for path in self.day_files(&d) {
                    self.remove_part(&path)?;
                }
                let _ = std::fs::remove_dir(self.root.join(&d));
                n += 1;
            }
        }
        Ok(n)
    }

    pub fn days(&self) -> anyhow::Result<Vec<String>> {
        Ok(self.files.lock().days.keys().cloned().collect())
    }

    fn day_files(&self, day: &str) -> Vec<PathBuf> {
        let dir = self.root.join(day);
        self.files.lock().days.get(day).map(|parts| parts.keys().map(|n| dir.join(n)).collect()).unwrap_or_default()
    }

    fn meta(&self, p: &Path) -> anyhow::Result<Arc<Part>> {
        // All replacements go through the single writer. Hot metadata
        // searches need no stat calls, even with thousands of small files.
        let revision = {
            let mut cache = self.cache.lock();
            if let Some(m) = cache.get(p) {
                return Ok(m);
            }
            cache.revision
        };
        let meta = Arc::new(Part::read(p)?);
        self.cache.lock().put(p.to_path_buf(), revision, meta.clone());
        Ok(meta)
    }

    /// Bytes of part metadata held in memory now.
    pub fn cached_bytes(&self) -> usize {
        self.cache.lock().bytes
    }

    fn parts_for(&self, from: i64, to: i64) -> Vec<PathBuf> {
        let mut days: BTreeSet<String> = BTreeSet::new();
        days.insert(day_of(from));
        days.insert(day_of(to - 1));
        days.into_iter().flat_map(|day| self.day_files(&day)).collect()
    }

    /// Search statements submitted in `[from, to)`, at most 24 hours wide.
    pub fn search(&self, q: &Search) -> anyhow::Result<SearchResult> {
        self.search_visible(q, &|_, _, _| true)
    }

    /// `search` limited to the engines `visible(app_id, attempt_id, acls)`
    /// lets through (access control): the others' statements are not counted
    /// either.
    pub fn search_visible(&self, q: &Search, visible: &Visible<'_>) -> anyhow::Result<SearchResult> {
        anyhow::ensure!(q.to > q.from, "the time range is empty");
        anyhow::ensure!(q.to.saturating_sub(q.from) <= MAX_RANGE_MS, "the time range is limited to 24 hours");
        let t0 = Instant::now();
        let mut r = self.retry(|| self.search_parts(q, visible))?;
        r.elapsed_ms = t0.elapsed().as_secs_f64() * 1000.0;
        Ok(r)
    }

    fn search_parts(&self, q: &Search, visible: &Visible<'_>) -> anyhow::Result<SearchResult> {
        let needle = q.text.as_deref().map(|q| fold(q.trim().as_bytes())).filter(|n| !n.is_empty());
        let state = q.state.as_deref().map(|s| s.to_ascii_uppercase());
        let app = q.app.as_deref().map(|s| s.to_ascii_lowercase());
        let limit = if q.failures { 0 } else { q.limit.unwrap_or(200).min(5000) };
        let error = q.error.as_deref().map(str::to_lowercase);
        let only_failures = q.failures || q.reason.is_some() || error.is_some();
        // a fingerprint that is not one matches nothing
        let fp = q.fingerprint.as_deref().filter(|f| !f.is_empty()).map(fp_bits);
        let max_bins = if q.failures { 96 } else { 2000 };
        let bin_ms = q.bin_ms.unwrap_or(DEFAULT_BIN_MS).clamp((q.to - q.from + max_bins - 1) / max_bins, MAX_RANGE_MS);
        let bins = ((q.to - q.from + bin_ms - 1) / bin_ms) as usize;
        let parts = self.parts_for(q.from, q.to);
        // Rank includes stable part and row tie breakers even when a
        // worker prunes a batch before the global merge.
        type Rank = (Reverse<i64>, usize, usize);
        let sort: fn(&part::Columns, usize) -> i64 = match q.sort.as_deref().unwrap_or("start") {
            "failedTasks" => |c, i| c.failed_tasks[i],
            "duration" => |c, i| c.duration[i],
            "cpu" => |c, i| c.cpu[i],
            "input" => |c, i| c.input[i],
            "spill" => |c, i| c.spill[i],
            "cost" => |c, i| c.cost[i],
            "oldest" => |c, i| -c.submitted[i],
            _ => |c, i| c.submitted[i],
        };
        #[derive(Default)]
        struct Acc {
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
            groups: failures::Tallies,
            /// parts a group's latest statement is in
            examples: HashMap<usize, Arc<Part>>,
            failed_tasks: i64,
        }
        // One result budget for the whole query. Workers rank indices locally,
        // then merge one part at a time. No lock during I/O or text matching,
        // and no row is read before the winners are known.
        let winners = Mutex::new(BTreeMap::<Rank, (Arc<Part>, Option<Snippet>)>::new());
        let threads = std::thread::available_parallelism().map(|n| n.get()).unwrap_or(2).min(8).min(parts.len());
        let mut partial = false;
        let error = error.as_deref();
        let results: Vec<anyhow::Result<Acc>> = std::thread::scope(|sc| {
            // Amortize handoffs for small engines. Large parts are handed off immediately,
            // with no queue of decoded parts sitting behind the workers.
            let (tx, rx) = std::sync::mpsc::sync_channel::<Vec<(usize, Arc<Part>)>>(0);
            let rx = Arc::new(Mutex::new(rx));
            let hs: Vec<_> = (0..threads).map(|_| {
                let rx = rx.clone();
                let winners = &winners;
                let (parts, needle, state, app) = (&parts, &needle, &state, &app);
                sc.spawn(move || -> anyhow::Result<Acc> {
                    let mut acc = Acc { ok: vec![0; bins], failed: vec![0; bins], ..Default::default() };
                    let finder = needle.as_ref().map(memchr::memmem::Finder::new);
                    let word = needle.as_ref().map(|n| memchr::memmem::Finder::new(longest_word(n)));
                    // Statements are stored oldest first. Meeting the best ones
                    // first leaves the rest below the cutoff.
                    let backwards = !matches!(q.sort.as_deref(), Some("oldest"));
                    let mut folded = Vec::new();
                    let mut candidates: Vec<(Rank, Option<Snippet>)> = Vec::new();
                    let batches = std::iter::from_fn(|| rx.lock().recv().ok());
                    for (pi, part) in batches.flatten() {
                        let c = &part.cols;
                        let range = |i: usize| c.submitted[i] >= q.from && c.submitted[i] < q.to;
                        let engine_match = app.as_ref().is_none_or(|a| part.app_id.to_ascii_lowercase().contains(a));
                        if !engine_match {
                            acc.in_range += (0..part.len()).filter(|i| range(*i)).count();
                            continue;
                        }
                        // each filter on a name is decided once per distinct name
                        let user_ok: Vec<bool> = c.users.iter().map(|u| q.user.as_ref().is_none_or(|w| u.eq_ignore_ascii_case(w))).collect();
                        let state_ok: Vec<bool> = c.states.iter().map(|s| state.as_ref().is_none_or(|w| s == w)).collect();
                        let is = |name: &str| c.states.iter().position(|s| s == name).map(|i| i as u16);
                        let (failed_state, finished_state) = (is("FAILED"), is("FINISHED"));
                        let errors = if only_failures && failed_state.is_some() { part.errors(&parts[pi])? } else { Default::default() };
                        let mut users = vec![0usize; c.users.len()];
                        let mut states = vec![0usize; c.states.len()];
                        let mut engine_count = 0;
                        let mut block = None;
                        let mut raw = None;
                        let mut example = false;
                        let mut cutoff = if limit == 0 { None } else {
                            let best = winners.lock();
                            (best.len() == limit).then(|| *best.last_key_value().unwrap().0)
                        };
                        for i in 0..part.len() {
                            let ri = if backwards { part.len() - 1 - i } else { i };
                            if !range(ri) {
                                continue;
                            }
                            acc.in_range += 1;
                            let (who, st) = (c.who[ri] as usize, c.state[ri]);
                            let failed = Some(st) == failed_state;
                            if q.recovered && (Some(st) != finished_state || c.failed_tasks[ri] == 0) {
                                continue;
                            }
                            if !q.failures && !q.recovered {
                                engine_count += 1;
                                users[who] += 1;
                                states[st as usize] += 1;
                            }
                            if (only_failures && !failed)
                                || !user_ok[who]
                                || !state_ok[st as usize]
                                || q.min_duration_ms.is_some_and(|m| c.duration[ri].max(0) < m)
                                || fp.is_some_and(|f| f != Some(c.fingerprint[ri])) {
                                continue;
                            }
                            let message = errors.get(&(ri as u32)).map(String::as_str);
                            if error.is_some_and(|e| !message.unwrap_or_default().to_lowercase().contains(e)) {
                                continue;
                            }
                            let reason = q.reason.as_ref().map(|_| failures::classify(message));
                            if reason.is_some() && reason != q.reason.as_deref() {
                                continue;
                            }
                            // Rows are stored in block order. Decode only the
                            // first time a row in this block passes metadata.
                            let passage = if let (Some(n), Some(finder), Some(word)) = (needle, &finder, &word) {
                                let at = c.block[ri];
                                if block != Some(at) {
                                    block = Some(at);
                                    raw = None;
                                    let Some(b) = part.blocks.get(at as usize) else { continue };
                                    if n.len() >= 3 && !bloom_may_contain(&b.bloom, n) {
                                        acc.skipped += 1;
                                    } else {
                                        let data = part.sql_block(&parts[pi], at)?;
                                        acc.bytes += data.len() as u64;
                                        acc.scanned += 1;
                                        raw = Some((data.to_ascii_lowercase(), data));
                                    }
                                }
                                let Some((lower, data)) = &raw else { continue };
                                if word.find(part.sql(lower, ri)).is_none() { continue; }
                                let text = part.sql(data, ri);
                                let Some(pos) = find_sql(text, finder, &mut folded) else { continue };
                                Some((text, pos, n.len()))
                            } else {
                                None
                            };
                            acc.matched += 1;
                            let bin = ((c.submitted[ri] - q.from) / bin_ms) as usize;
                            if failed {
                                acc.failed[bin] += 1;
                            } else {
                                acc.ok[bin] += 1;
                            }
                            if q.failures || q.recovered {
                                engine_count += 1;
                                users[who] += 1;
                                acc.failed_tasks = acc.failed_tasks.saturating_add(c.failed_tasks[ri]);
                            }
                            if q.failures {
                                let key = reason.unwrap_or_else(|| failures::classify(message));
                                failures::Tally::record(&mut acc.groups, key, c.submitted[ri], c.duration[ri], (pi, ri as u32), bin, bins);
                                example = true;
                                continue;
                            }
                            let rank = (Reverse(sort(c, ri)), pi, ri);
                            if limit == 0 || cutoff.is_some_and(|worst| rank >= worst) {
                                continue;
                            }
                            candidates.push((rank, passage.map(|(text, pos, len)| matched_snippet(text, pos, len))));
                            if candidates.len() >= limit * 2 {
                                let pivot = candidates.select_nth_unstable_by_key(limit, |h| h.0).1.0;
                                cutoff = Some(pivot);
                                candidates.truncate(limit);
                            }
                        }
                        if engine_count > 0 {
                            *acc.engines.entry(part.app_id.clone()).or_default() += engine_count;
                        }
                        for (names, counts, all) in [(&c.users, users, &mut acc.users), (&c.states, states, &mut acc.states)] {
                            for (name, n) in names.iter().zip(counts).filter(|(_, n)| *n > 0) {
                                match all.get_mut(name) {
                                    Some(x) => *x += n,
                                    None => { all.insert(name.clone(), n); }
                                }
                            }
                        }
                        if example {
                            // only while one of its statements is still a latest one
                            acc.examples.insert(pi, part.clone());
                            let groups = &acc.groups;
                            acc.examples.retain(|p, _| groups.values().any(|g| g.latest().iter().any(|(q, _)| q == p)));
                        }
                        if candidates.len() > limit {
                            candidates.select_nth_unstable_by_key(limit, |h| h.0);
                            candidates.truncate(limit);
                        }
                        if !candidates.is_empty() {
                            let mut best = winners.lock();
                            for (rank, snippet) in candidates.drain(..) {
                                if best.len() == limit {
                                    if rank >= *best.last_key_value().unwrap().0 { continue; }
                                    best.pop_last();
                                }
                                best.insert(rank, (part.clone(), snippet));
                            }
                        }
                    }
                    Ok(acc)
                })
            }).collect();
            drop(rx);
            let mut batch = Vec::new();
            let mut bytes = 0;
            for (pi, path) in parts.iter().enumerate() {
                let part = match self.meta(path) {
                    Ok(part) => part,
                    Err(e) => {
                        partial = true;
                        tracing::warn!("skipping unreadable part {}: {e}", path.display());
                        continue;
                    }
                };
                if part.len() == 0 || !visible(&part.app_id, part.attempt_id.as_deref(), part.acls.as_deref()) {
                    continue;
                }
                bytes += part.heap_bytes;
                batch.push((pi, part));
                if batch.len() >= 32 || bytes >= 256 * 1024 {
                    if tx.send(std::mem::take(&mut batch)).is_err() {
                        break;
                    }
                    bytes = 0;
                }
            }
            if !batch.is_empty() {
                let _ = tx.send(batch);
            }
            drop(tx);
            hs.into_iter().map(|h| h.join().unwrap_or_else(|_| Err(anyhow::anyhow!("search thread panicked")))).collect()
        });
        let mut all = Acc { ok: vec![0; bins], failed: vec![0; bins], ..Default::default() };
        for r in results {
            let a = r?;
            all.failed_tasks = all.failed_tasks.saturating_add(a.failed_tasks);
            for (key, group) in a.groups {
                match all.groups.entry(key) {
                    std::collections::btree_map::Entry::Vacant(e) => { e.insert(group); }
                    std::collections::btree_map::Entry::Occupied(mut e) => e.get_mut().merge(group),
                }
            }
            all.examples.extend(a.examples);
            for i in 0..bins {
                all.ok[i] += a.ok[i];
                all.failed[i] += a.failed[i];
            }
            all.matched += a.matched;
            all.in_range += a.in_range;
            all.scanned += a.scanned;
            all.skipped += a.skipped;
            all.bytes += a.bytes;
            for (from, to) in [(a.users, &mut all.users), (a.states, &mut all.states), (a.engines, &mut all.engines)] {
                for (k, v) in from {
                    *to.entry(k).or_default() += v;
                }
            }
        }
        // read the rows to return, each part's together
        let winners = winners.into_inner();
        let mut used = std::mem::take(&mut all.examples);
        used.extend(winners.iter().map(|((_, pi, _), (part, _))| (*pi, part.clone())));
        let slot: HashMap<usize, usize> = used.keys().enumerate().map(|(i, pi)| (*pi, i)).collect();
        let used: Vec<(PathBuf, Arc<Part>)> = used.into_iter().map(|(pi, part)| (parts[pi].clone(), part)).collect();
        let latest = all.groups.values().flat_map(|g| g.latest()).map(|(pi, ri)| (slot[pi], *ri));
        let mut rows = read_rows(winners.keys().map(|(_, pi, ri)| (slot[pi], *ri as u32)).chain(latest), &used)?;
        let hits = winners.into_iter()
            .filter_map(|((_, pi, ri), (_, snippet))| Some(Hit { row: rows.remove(&(slot[&pi], ri as u32))?, snippet })).collect();
        let groups = all.groups.into_iter().filter_map(|(k, g)| {
            let latest: Vec<Row> = g.latest().iter().filter_map(|(pi, ri)| rows.get(&(slot[pi], *ri)).cloned()).collect();
            Some((k, g.finish(latest)?))
        }).collect();
        let top = |m: HashMap<String, usize>| {
            let mut v: Vec<(String, usize)> = m.into_iter().collect();
            let order = |a: &(String, usize), b: &(String, usize)| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0));
            if v.len() > 50 {
                v.select_nth_unstable_by(50, order);
                v.truncate(50);
                v.shrink_to_fit();
            }
            v.sort_unstable_by(order);
            v
        };
        let (users, engines) = (all.users.len(), all.engines.len());
        Ok(SearchResult {
            from: q.from,
            to: q.to,
            hits,
            matched: all.matched,
            in_range: all.in_range,
            parts: parts.len(),
            blocks_scanned: all.scanned,
            blocks_skipped: all.skipped,
            bytes_scanned: all.bytes,
            elapsed_ms: 0.0,
            recovered: q.recovered.then_some(RecoverySummary { failed_tasks: all.failed_tasks, engines, users, partial }),
            failures: q.failures.then_some(failures::FailureSummary { users, engines, groups, partial }),
            facets: Facets { users: top(all.users), states: top(all.states), engines: top(all.engines) },
            histogram: Histogram { bin_ms, ok: all.ok, failed: all.failed },
        })
    }

    /// Runs `f` again when a part it was reading got replaced: a running
    /// engine's open statements are rewritten and its batches merged while
    /// people search. The last try keeps writers out.
    fn retry<T>(&self, f: impl Fn() -> anyhow::Result<T>) -> anyhow::Result<T> {
        for _ in 0..3 {
            match f() {
                Err(e) if e.is::<Replaced>() => std::thread::sleep(std::time::Duration::from_millis(2)),
                r => return r,
            }
        }
        let _guard = self.writer.lock();
        f()
    }

    /// One statement with its full SQL text.
    pub fn get(&self, app_id: &str, attempt: Option<&str>, key: &str) -> anyhow::Result<Option<(Row, String)>> {
        self.retry(|| self.find(app_id, attempt, key))
    }

    fn find(&self, app_id: &str, attempt: Option<&str>, key: &str) -> anyhow::Result<Option<(Row, String)>> {
        let hash = key_hash(key);
        let base = engine_base(app_id, attempt);
        for d in self.days()?.into_iter().rev() {
            // a statement moving from the open set to a closed batch may be in
            // both for a moment; the closed copy is final
            let mut files = self.engine_files(&d, &base)?;
            files.sort_by_key(|p| p.to_string_lossy().ends_with("+open.emq"));
            for p in files {
                let meta = self.meta(&p)?;
                // file names are sanitized ids, which can collide: match the real id
                if meta.app_id != app_id || meta.attempt_id.as_deref() != attempt {
                    continue;
                }
                for (i, _) in meta.cols.key.iter().enumerate().filter(|(_, h)| **h == hash) {
                    let Some(mut row) = meta.rows(&p, &[i as u32])?.pop().filter(|r| r.key == key) else { continue };
                    let raw = meta.sql_block(&p, meta.cols.block[i])?;
                    let text = String::from_utf8_lossy(meta.sql(&raw, i)).into_owned();
                    row.profile = meta.profile(&p, i as u32)?;
                    return Ok(Some((row, text)));
                }
            }
        }
        Ok(None)
    }

    /// Runs of one query (same fingerprint) nearest in time to `around`,
    /// oldest first. Keep only the closest visible rows in memory.
    pub fn runs(&self, fp: &str, around: i64, limit: usize) -> anyhow::Result<Vec<Row>> {
        self.runs_visible(fp, around, limit, &|_, _, _| true)
    }

    pub fn runs_visible(&self, fp: &str, around: i64, limit: usize, visible: &Visible<'_>) -> anyhow::Result<Vec<Row>> {
        self.retry(|| self.nearest_runs(fp, around, limit, visible))
    }

    fn nearest_runs(&self, fp: &str, around: i64, limit: usize, visible: &Visible<'_>) -> anyhow::Result<Vec<Row>> {
        let Some(fp) = fp_bits(fp).filter(|_| limit > 0) else { return Ok(vec![]) };
        // Distance to the nearest instant in each UTC day. Include both
        // sides of midnight even when the first day alone fills the heap.
        let mut days: Vec<_> = self.days()?.into_iter().map(|day| {
            let distance = chrono::NaiveDate::parse_from_str(&day, "%Y-%m-%d").ok()
                .and_then(|d| d.and_hms_opt(0, 0, 0))
                .map(|d| {
                    let start = d.and_utc().timestamp_millis();
                    around.abs_diff(around.clamp(start, start + 86_399_999))
                }).unwrap_or(0);
            (distance, day)
        }).collect();
        days.sort_unstable();
        // (distance, part, row); rows are read once the closest are known
        let mut best = BTreeSet::<(u64, usize, u32)>::new();
        let mut parts: Vec<(PathBuf, Arc<Part>)> = vec![];
        for (distance, day) in days {
            if best.len() == limit && distance >= best.last().unwrap().0 {
                break;
            }
            for path in self.day_files(&day) {
                let Ok(m) = self.meta(&path) else { continue };
                if m.len() == 0 || !visible(&m.app_id, m.attempt_id.as_deref(), m.acls.as_deref()) {
                    continue;
                }
                let mut used = false;
                for (i, _) in m.cols.fingerprint.iter().enumerate().filter(|(_, f)| **f == fp) {
                    let hit = (m.cols.submitted[i].abs_diff(around), parts.len(), i as u32);
                    if best.len() == limit {
                        if hit >= *best.last().unwrap() {
                            continue;
                        }
                        best.pop_last();
                    }
                    best.insert(hit);
                    used = true;
                }
                if used {
                    parts.push((path, m));
                }
            }
        }
        let mut out: Vec<Row> = read_rows(best.iter().map(|(_, p, r)| (*p, *r)), &parts)?.into_values().collect();
        out.sort_by(|a, b| a.submitted.cmp(&b.submitted).then_with(|| a.key.cmp(&b.key)));
        Ok(out)
    }

    pub fn stats(&self) -> anyhow::Result<(usize, usize, u64)> {
        let files = self.files.lock();
        Ok((files.days.len(), files.oldest.len(), files.bytes))
    }
}

/// Rows by (index in `parts`, row), each block of rows read once.
fn read_rows(ids: impl Iterator<Item = (usize, u32)>, parts: &[(PathBuf, Arc<Part>)]) -> anyhow::Result<HashMap<(usize, u32), Row>> {
    let mut by_part = BTreeMap::<usize, Vec<u32>>::new();
    for (p, r) in ids {
        by_part.entry(p).or_default().push(r);
    }
    let mut out = HashMap::new();
    for (p, mut ids) in by_part {
        ids.sort_unstable();
        ids.dedup();
        let (path, part) = &parts[p];
        out.extend(ids.iter().map(|r| (p, *r)).zip(part.rows(path, &ids)?));
    }
    Ok(out)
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
        // A generated literal can span the entire SQL block. Preserve a
        // short UTF-8-safe prefix when there is no nearby word boundary.
        while start - a < SHOW_FROM_START && !is_ws(text[a - 1]) {
            a -= 1;
        }
        while a < start && (text[a] & 0xC0) == 0x80 { a += 1; }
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
    let mut out = Vec::with_capacity((b - a).min(256) + 8);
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

fn by_day(statements: &[Statement]) -> std::collections::BTreeMap<String, Vec<&Statement>> {
    let mut m: std::collections::BTreeMap<String, Vec<&Statement>> = Default::default();
    for s in statements {
        m.entry(day_of(s.submitted)).or_default().push(s);
    }
    m
}

fn row_of(engine: &Engine, s: &Statement) -> Row {
    Row {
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
        acls: None,
        profile: None,
    }
}

fn write_part(path: &Path, engine: &Engine, ss: &[&Statement]) -> anyhow::Result<()> {
    part::write(path, ss.iter().map(|s| (row_of(engine, s), s.sql.as_str())), Some(engine.acls.clone()), &|_| None)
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
    fn failures_count_every_visible_statement_across_midnight() {
        let dir = std::env::temp_dir().join(format!("emq-failures-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let qs = QueryStore::new(&dir).unwrap();
        let t = 1_796_860_800_000 - 2500;
        let mut eng = Engine { app_id: "a".into(), attempt_id: None, name: "x".into(), spark_user: "etl".into(), usd_per_core_ms: 0.0, acls: Default::default() };
        let mut rows: Vec<_> = (0..5010).map(|i| {
            let mut row = st(&i.to_string(), t + i, "SELECT x FROM orders", "asha");
            row.state = "FAILED".into();
            row.error = Some(format!("Stage failure\nCaused by: java.lang.OutOfMemoryError: Java heap space {i}"));
            row
        }).collect();
        rows[0].error = None;
        rows[1].error = Some("unknown".into());
        rows[2].state = "CANCELED".into();
        rows[3].state = "FINISHED".into();
        rows[3].failed_tasks = 17;
        rows[2].failed_tasks = 99;
        rows[4].error = Some("AnalysisException: [UNRESOLVED_COLUMN.WITH_SUGGESTION] x".into());
        rows[4].user = None;
        rows[4].finished = None;
        qs.write_engine(&eng, &rows).unwrap();
        eng.app_id = "private".into();
        qs.write_engine(&eng, &rows[..10]).unwrap();
        let base = Search { failures: true, from: t, to: t + 5009, limit: Some(1), bin_ms: Some(1), ..Default::default() };
        let recovered = qs.search_visible(&Search { failures: false, recovered: true, ..base.clone() }, &|app, _, _| app == "a").unwrap();
        assert_eq!(recovered.matched, 1);
        assert_eq!(recovered.hits[0].row.key, "3");
        assert_eq!(recovered.recovered.unwrap().failed_tasks, 17);
        let r = qs.search_visible(&base, &|app, _, _| app == "a").unwrap();
        assert!(r.hits.is_empty());
        assert_eq!((r.matched, r.blocks_scanned), (5007, 0));
        let f = r.failures.unwrap();
        assert_eq!((f.users, f.engines, f.partial), (2, 1, false));
        assert_eq!(f.groups.len(), 4);
        assert_eq!(f.groups["Unresolved column"].timed, 0);
        assert_eq!(f.groups["No recorded error"].count, 1);
        assert_eq!(f.groups["Other errors"].count, 1);
        let oom = &f.groups["Out of memory"];
        assert_eq!((oom.count, oom.duration_ms, oom.latest.submitted), (5004, 5004000, t + 5008));
        assert_eq!(oom.bins.iter().sum::<usize>(), 5004);
        assert!(oom.bins.len() <= 96);
        let filtered = Search {
            app: Some("private".into()), user: Some("ASHA".into()), text: Some("from ORDERS".into()),
            error: Some("HEAP".into()), reason: Some("Out of memory".into()), ..base.clone()
        };
        let summary = qs.search(&filtered).unwrap();
        assert_eq!(summary.matched, 5);
        let history = qs.search(&Search { failures: false, ..filtered }).unwrap();
        assert_eq!((history.matched, history.hits.len()), (5, 1));
        assert!(history.failures.is_none());
        assert!(qs.search(&Search { to: t + MAX_RANGE_MS + 1, ..base }).is_err());
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn fold_collapses_and_maps() {
        let (m, f): (Vec<_>, Vec<_>) = folded_bytes(b"SELECT  a\n\tFROM T").unzip();
        assert_eq!(f, b"select a from t");
        assert_eq!(m[7], 8); // 'a'
        assert_eq!(m[9], 11); // 'f'
    }

    #[test]
    fn global_result_budget_keeps_tied_hits_stable_across_parts() {
        let dir = std::env::temp_dir().join(format!("emq-ranking-{}", std::process::id()));
        let qs = QueryStore::new(&dir).unwrap().with_cache_bytes(1024);
        for i in 0..70 {
            let eng = Engine { app_id: format!("engine-{i:02}"), attempt_id: None, name: "demo".into(),
                spark_user: "etl".into(), usd_per_core_ms: 0.0, acls: Default::default() };
            let rows = (0..30).map(|k| st(&k.to_string(), k + 1, "SELECT  value", "dev")).collect::<Vec<_>>();
            qs.write_engine(&eng, &rows).unwrap();
        }
        let base = Search { from: 1, to: 31, text: Some("select VALUE".into()), ..Default::default() };
        let all = qs.search(&Search { limit: Some(5000), ..base.clone() }).unwrap();
        assert_eq!(all.hits.len(), 2100);
        for limit in [0, 1, 7, 100, 501] {
            let r = qs.search(&Search { limit: Some(limit), ..base.clone() }).unwrap();
            assert_eq!(r.matched, 2100);
            assert_eq!(r.hits.len(), limit);
            assert_eq!(r.histogram.ok, all.histogram.ok);
            for (a, b) in r.hits.iter().zip(&all.hits) {
                assert_eq!((&a.row.app_id, &a.row.key, &a.snippet), (&b.row.app_id, &b.row.key, &b.snippet));
            }
        }
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn folded_windows_keep_matches_and_bound_long_literal_previews() {
        for (prefix, term) in [(16_382, "CAT  dog"), (32_768, "X"), (80_011, "☕茶"), (40_000, "a")] {
            let sql = format!("{}{term} from t", "ñ".repeat(prefix / 2));
            let needle = fold(term.as_bytes());
            let finder = memchr::memmem::Finder::new(&needle);
            let mut buf = Vec::new();
            let pos = find_sql(sql.as_bytes(), &finder, &mut buf).unwrap();
            assert_eq!(Some(pos), finder.find(&fold(sql.as_bytes())));
            let preview = matched_snippet(sql.as_bytes(), pos, needle.len());
            assert!(preview.before.len() <= 83);
            assert_eq!(preview.hit, term.replace("  ", " "));
        }
        let long = format!("{}end", "b".repeat(30000));
        let sql = format!("{}{}", "b".repeat(79000), long);
        assert_eq!(find_sql(sql.as_bytes(), &memchr::memmem::Finder::new(long.as_bytes()), &mut Vec::new()), Some(79000));
        let spaced = format!("one{}two", " ".repeat(1000000));
        assert_eq!(matched_snippet(spaced.as_bytes(), 0, 7).hit, "one two");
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
    fn acls_travel_with_statements() {
        let dir = std::env::temp_dir().join(format!("emq-acl-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let qs = QueryStore::new(&dir).unwrap();
        let t = 1_796_900_000_000i64;
        let acls = AppAcls { users: vec!["etl".into(), "bob".into()], groups: vec![] };
        let eng = Engine { app_id: "app:1".into(), attempt_id: None, name: "x".into(), spark_user: "etl".into(), usd_per_core_ms: 0.0, acls: acls.clone() };
        qs.write_engine(&eng, &[st("k", t, "SELECT secret", "etl")]).unwrap();
        // closed batches merged later keep them too
        for i in 0..=MAX_CLOSED_PARTS {
            qs.append_closed(&eng, &[st(&format!("c{i}"), t + 1 + i as i64, "SELECT 1", "etl")]).unwrap();
        }
        let (row, _) = qs.get("app:1", None, "c3").unwrap().unwrap();
        assert_eq!(row.acls.as_deref(), Some(&acls));
        // `app_1` sanitizes to the same file name: it must not find app:1's rows
        assert!(qs.get("app_1", None, "k").unwrap().is_none());
        let seen = std::cell::RefCell::new(vec![]);
        qs.search_visible(&Search { from: t, to: t + MAX_RANGE_MS, ..Default::default() }, &|a, _, acl| {
            seen.borrow_mut().push((a.to_string(), acl.cloned()));
            false
        })
        .unwrap();
        assert!(seen.borrow().iter().all(|(a, acl)| a == "app:1" && acl.as_ref() == Some(&acls)));
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Parts of the previous formats answer every kind of search as new ones
    /// do.
    #[test]
    fn reads_parts_with_whole_rows_in_the_index() {
        #[derive(Serialize)]
        struct V3 {
            rows: Vec<part::OldRow>,
            blocks: Vec<part::Block>,
        }
        let bytes = rmp_serde::to_vec(&V3 { rows: vec![], blocks: vec![] }).unwrap();
        let m: part::OldPart = rmp_serde::from_slice(&bytes).unwrap();
        assert!(m.acls.is_none());

        let dir = std::env::temp_dir().join(format!("emq-old-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let t = 1_796_900_000_000i64;
        let eng = Engine { app_id: "spark".into(), attempt_id: Some("1".into()), name: "db".into(), spark_user: "etl".into(), usd_per_core_ms: 1.0, acls: Default::default() };
        let ss: Vec<_> = (0..300).map(|i| {
            let mut s = st(&format!("k{i}"), t + i, &format!("SELECT c{} FROM t{i}", i % 3), if i % 2 == 0 { "asha" } else { "meera" });
            if i % 7 == 0 {
                s.state = "FAILED".into();
                s.error = Some(format!("java.lang.OutOfMemoryError {i}"));
            }
            s.failed_tasks = i % 5;
            s.run_time_ms = i * 3;
            s
        }).collect();
        let new = QueryStore::new(dir.join("new")).unwrap();
        new.write_profiled(&eng, &ss, &|_| Some("saved".into())).unwrap();
        let day = dir.join("old").join(day_of(t));
        std::fs::create_dir_all(&day).unwrap();
        let rows: Vec<_> = ss.iter().map(|s| (row_of(&eng, s), s.sql.as_str())).collect();
        part::write_old(&day.join("spark__1.emq"), &rows, Some(AppAcls::default()), (0..300).map(|i| (i, "saved".to_string())).collect());
        let old = QueryStore::new(dir.join("old")).unwrap();
        let base = Search { from: t, to: t + 1000, limit: Some(20), ..Default::default() };
        for q in [
            base.clone(),
            Search { text: Some("from T2".into()), ..base.clone() },
            Search { user: Some("ASHA".into()), sort: Some("cost".into()), ..base.clone() },
            Search { sort: Some("failedTasks".into()), recovered: true, ..base.clone() },
            Search { failures: true, ..base.clone() },
            Search { error: Some("MemoryError 4".into()), reason: Some("Out of memory".into()), ..base.clone() },
            Search { fingerprint: Some(fingerprint("select c1 from t7")), min_duration_ms: Some(5), ..base.clone() },
        ] {
            let json = |s: &QueryStore| {
                let mut v = serde_json::to_value(s.search(&q).unwrap()).unwrap();
                v["elapsedMs"] = 0.into();
                v
            };
            let (a, b) = (json(&old), json(&new));
            assert!(a["matched"].as_u64().unwrap() > 0, "{q:?}");
            assert_eq!(a, b);
        }
        for s in [&old, &new] {
            let (row, sql) = s.get("spark", Some("1"), "k150").unwrap().unwrap();
            assert_eq!((row.profile.as_deref(), sql.as_str()), (Some("saved"), "SELECT c0 FROM t150"));
            assert_eq!(s.runs(&row.fingerprint, t + 150, 3).unwrap().len(), 1);
        }
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// A running engine rewrites its files all the time: a search that meets
    /// a replaced one starts over instead of failing.
    #[test]
    fn searches_survive_parts_being_replaced() {
        let dir = std::env::temp_dir().join(format!("emq-race-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let qs = QueryStore::new(&dir).unwrap();
        let eng = Engine { app_id: "live".into(), attempt_id: None, name: "db".into(), spark_user: "etl".into(), usd_per_core_ms: 0.0, acls: Default::default() };
        let t = 1_796_900_000_000i64;
        let rows = |n: i64| (0..400 + n).map(|i| st(&format!("{i}"), t + i, "SELECT 1 FROM big", "asha")).collect::<Vec<_>>();
        qs.write_open(&eng, &rows(0)).unwrap();
        let done = std::sync::atomic::AtomicBool::new(false);
        std::thread::scope(|s| {
            s.spawn(|| {
                for i in 0..150 {
                    qs.write_open(&eng, &rows(i % 9)).unwrap();
                }
                done.store(true, std::sync::atomic::Ordering::Relaxed);
            });
            while !done.load(std::sync::atomic::Ordering::Relaxed) {
                let r = qs.search(&Search { from: t, to: t + 1000, text: Some("from big".into()), limit: Some(500), ..Default::default() }).unwrap();
                assert!(r.matched >= 400 && r.hits.len() == r.matched, "{} {}", r.matched, r.hits.len());
                assert!(qs.get("live", None, "399").unwrap().is_some());
            }
        });
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn large_day_splits_and_replacement_invalidates_every_cached_part() {
        let dir = std::env::temp_dir().join(format!("emq-split-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let qs = QueryStore::new(&dir).unwrap();
        let eng = Engine { app_id: "spark".into(), attempt_id: None, name: "db".into(), spark_user: "etl".into(), usd_per_core_ms: 0.0, acls: Default::default() };
        let t = 1_796_900_000_000i64;
        let rows: Vec<_> = (0..=PART_ROWS).map(|i| st(&i.to_string(), t, "SELECT 1", "alice")).collect();
        qs.write_profiled(&eng, &rows, &|_| Some("saved".into())).unwrap();
        let search = Search { from: t, to: t + 1, ..Default::default() };
        assert_eq!(qs.stats().unwrap().1, 2);
        assert_eq!(qs.search(&search).unwrap().matched, rows.len());
        let key = PART_ROWS.to_string();
        assert_eq!(qs.get("spark", None, &key).unwrap().unwrap().0.profile.as_deref(), Some("saved"));
        let revision = qs.cache.lock().revision;
        let path = qs.day_files(&day_of(t)).pop().unwrap();
        let stale = qs.meta(&path).unwrap();
        qs.write_engine(&eng, &[st("new", t, "SELECT 2", "bob")]).unwrap();
        qs.cache.lock().put(path, revision, stale);
        assert_eq!(qs.stats().unwrap().1, 1);
        let result = qs.search(&search).unwrap();
        assert_eq!(result.matched, 1);
        assert_eq!(result.hits[0].row.key, "new");
        assert!(qs.get("spark", None, &key).unwrap().is_none());
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn disk_budget_and_profiles_survive_restart() {
        let dir = std::env::temp_dir().join(format!("emq-budget-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let t = 1_796_900_000_000i64;
        let eng = Engine { app_id: "spark".into(), attempt_id: None, name: "db".into(), spark_user: "etl".into(), usd_per_core_ms: 0.0, acls: Default::default() };
        let old = st("a", t, "SELECT 1", "alice");
        let new = st("b", t + 86_400_000, "SELECT 2", "alice");
        let qs = QueryStore::new(&dir).unwrap();
        qs.write_profiled(&eng, &[old, new], &|_| Some("summary".into())).unwrap();
        let (days, parts, bytes) = qs.stats().unwrap();
        assert_eq!((days, parts), (2, 2));
        drop(qs);
        let qs = QueryStore::new(&dir).unwrap().with_disk_budget(bytes - 1).unwrap().with_cache_bytes(0);
        assert_eq!(qs.disk_usage().1, 1);
        assert!(qs.get("spark", None, "a").unwrap().is_none());
        assert_eq!(qs.get("spark", None, "b").unwrap().unwrap().0.profile.as_deref(), Some("summary"));
        assert_eq!(qs.cached_bytes(), 0);
        assert_eq!(qs.apply_retention(1, t + 4 * 86_400_000).unwrap(), 1);
        assert_eq!(qs.stats().unwrap(), (0, 0, 0));
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn running_engine_appends_merges_and_replaces() {
        let dir = std::env::temp_dir().join(format!("emq-live-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let qs = QueryStore::new(&dir).unwrap();
        let eng = Engine { app_id: "spark-live".into(), attempt_id: None, name: "Kyuubi".into(), spark_user: "livy".into(), usd_per_core_ms: 0.0, acls: Default::default() };
        let t = 1_796_900_000_000i64;
        let day = Search { from: t, to: t + MAX_RANGE_MS, ..Default::default() };
        // 20 refreshes, each handing off 5 statements; one statement stays open
        for b in 0..20 {
            let closed: Vec<Statement> = (0..5).map(|i| st(&format!("s{b}-{i}"), t + (b * 5 + i) * 1000, "SELECT 1 FROM t", "asha")).collect();
            qs.append_closed(&eng, &closed).unwrap();
            let mut open = st("running", t + 999_000, "SELECT 2 FROM big", "asha");
            open.state = "RUNNING".into();
            qs.write_open(&eng, &[open]).unwrap();
        }
        let base = engine_base("spark-live", None);
        let d = day_of(t);
        let files = qs.engine_files(&d, &base).unwrap();
        // batches were merged, so the day holds a bounded number of files
        assert!(files.len() <= MAX_CLOSED_PARTS + 1, "{files:?}");
        assert_eq!(qs.search(&day).unwrap().in_range, 101);
        assert_eq!(qs.get("spark-live", None, "s7-3").unwrap().unwrap().1, "SELECT 1 FROM t");
        assert_eq!(qs.get("spark-live", None, "running").unwrap().unwrap().0.state, "RUNNING");
        // the engine ended and its log was replayed in full: one file again
        qs.write_engine(&eng, &[st("only", t, "SELECT 3", "asha")]).unwrap();
        assert_eq!(qs.engine_files(&d, &base).unwrap().len(), 1);
        assert_eq!(qs.search(&day).unwrap().in_range, 1);
        // an engine whose id extends this one's is not touched
        let other = Engine { app_id: "spark-live.2".into(), ..eng.clone() };
        qs.write_engine(&other, &[st("x", t, "SELECT 4", "asha")]).unwrap();
        qs.remove_engine("spark-live", None).unwrap();
        assert_eq!(qs.search(&day).unwrap().in_range, 1);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn bloom_is_sized_to_the_block() {
        let small = bloom_of(b"select 1 from t");
        assert_eq!(small.len() * 64, 512);
        let text: String = (0..20_000).map(|i| format!("select c{i} from t{i} where x = {i};")).collect();
        let folded = fold(text.as_bytes());
        let big = bloom_of(&folded);
        assert!(big.len() * 64 > 512 && big.len() * 64 <= BLOOM_BITS);
        assert!(bloom_may_contain(&big, b"c1234 from t1234"));
    }

    #[test]
    fn cache_stays_within_its_budget() {
        let dir = std::env::temp_dir().join(format!("emq-cache-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let qs = QueryStore::new(&dir).unwrap().with_cache_bytes(250_000); // about two of these parts
        let t = 1_796_900_000_000i64;
        for e in 0..6 {
            let eng = Engine { app_id: format!("spark-{e}"), attempt_id: None, name: "x".into(), spark_user: "livy".into(), usd_per_core_ms: 0.0, acls: Default::default() };
            let ss: Vec<Statement> = (0..1000).map(|i| st(&format!("s{i}"), t + i * 1000, &format!("SELECT {i} FROM t{e}"), "asha")).collect();
            qs.write_engine(&eng, &ss).unwrap();
        }
        let all = Search { from: t, to: t + MAX_RANGE_MS, ..Default::default() };
        // every search sees all parts, whatever the cache holds
        for _ in 0..3 {
            assert_eq!(qs.search(&all).unwrap().in_range, 6000);
            assert!(qs.cached_bytes() <= 250_000, "{}", qs.cached_bytes());
        }
        // some parts stayed cached, the rest were evicted (all six are ~600 KB)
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
        let e = Engine { app_id: "spark-abc".into(), attempt_id: None, name: "Kyuubi".into(), spark_user: "livy".into(), usd_per_core_ms: 1e-8, acls: Default::default() };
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
        assert!(qs.runs_visible(&fp, t, 10, &|_, _, _| false).unwrap().is_empty());
        assert!(qs.runs(&fp, t, 0).unwrap().is_empty());
        // sorting by cost: run time is 0 here, so all costs are 0 but the sort is accepted
        assert!(qs.search(&Search { sort: Some("cost".into()), ..base.clone() }).is_ok());
        // Large tied sets keep file order, including across pruning rounds.
        let tied = qs.search(&Search { sort: Some("cost".into()), limit: Some(3), ..base.clone() }).unwrap();
        assert_eq!(tied.hits.iter().map(|h| h.row.key.as_str()).collect::<Vec<_>>(), ["s0", "s1", "s2"]);
        let counts = qs.search(&Search { limit: Some(0), text: Some("sales.orders".into()), ..base.clone() }).unwrap();
        assert_eq!(counts.matched, 5000);
        assert!(counts.hits.is_empty());
        assert_eq!(counts.histogram.ok.iter().sum::<u32>(), 5000);
        // rewrite replaces
        qs.write_engine(&e, &ss[..10]).unwrap();
        let r = qs.search(&base).unwrap();
        assert_eq!(r.in_range, 10);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
