//! Incremental replay of an in-progress log.
//!
//! Spark's history server replays a running application's whole log every
//! time it changes. Ember keeps the listener alive between reads and feeds it
//! only the bytes appended since the last read. A view is produced by cloning
//! the listener and flushing the clone, so the result is what a full replay of
//! the log at this moment would give.
//!
//! Offsets count decoded bytes. Uncompressed files are read from the offset;
//! compressed ones (whose in-progress files are a series of independent
//! frames) are decoded from the start and the consumed prefix is skipped.

use std::io::{BufRead, BufReader, Read};

use super::codec::Incremental;
use super::{EventLogReader, codec_name};
use crate::config::StatusConfig;
use crate::events;
use crate::status::listener::AppStatusListener;
use crate::status::store::{AppStore, Statements};

fn norm(p: &str) -> String {
    p.replace(super::IN_PROGRESS, "")
}

pub struct TailState {
    /// decoding position of each compressed file, so a refresh reads only
    /// what was appended
    decoders: std::collections::HashMap<String, Incremental>,
    /// whether statements were handed off to the indexer; from then on
    /// this tail's statements are written as appended batches
    handed_off: bool,
    listener: AppStatusListener,
    /// file path -> decoded bytes consumed up to the last complete line
    consumed: Vec<(String, u64)>,
    /// a trailing line without its newline yet, re-read next time
    partial: Option<String>,
    /// earlier files of a rolling log that are complete
    done: Vec<String>,
    root: String,
    first_file: String,
    pub events: u64,
    pub bytes: u64,
}

impl TailState {
    pub fn new(conf: StatusConfig, last_updated: i64, reader: &EventLogReader) -> TailState {
        TailState {
            decoders: Default::default(),
            handed_off: false,
            listener: AppStatusListener::new(conf, Some(last_updated)),
            consumed: vec![],
            partial: None,
            done: vec![],
            root: reader.root_path().to_string(),
            first_file: reader.event_files().first().map(|f| f.path.clone()).unwrap_or_default(),
            events: 0,
            bytes: 0,
        }
    }

    /// False when the log was rewritten (compaction, a different root) and a
    /// fresh state is needed.
    /// The `.inprogress` -> final rename keeps the state usable.
    pub fn compatible(&self, reader: &EventLogReader) -> bool {
        let files = reader.event_files();
        norm(reader.root_path()) == norm(&self.root)
            && files.first().map(|f| norm(&f.path)) == Some(norm(&self.first_file))
            && self.consumed.iter().all(|(p, _)| files.iter().any(|f| norm(&f.path) == *p))
    }

    fn offset_of(&self, path: &str) -> Option<u64> {
        let k = norm(path);
        self.consumed.iter().find(|(p, _)| *p == k).map(|x| x.1)
    }

    /// Reads whatever was appended since the last call. Returns the number of
    /// events applied. After a read error nothing read is lost: the error is
    /// returned and the next call resumes where this one stopped.
    pub fn advance(&mut self, reader: &EventLogReader) -> std::io::Result<u64> {
        let files = reader.event_files();
        let mut applied = 0u64;
        for (i, f) in files.iter().enumerate() {
            let is_last = i + 1 == files.len();
            let k = norm(&f.path);
            if !is_last && self.done.contains(&k) {
                continue;
            }
            let mut lines = Lines { pos: self.offset_of(&f.path).unwrap_or(0), ..Default::default() };
            match codec_name(f.name()) {
                None => {
                    let mut r = BufReader::with_capacity(READ_BUF, reader.store.open_sized(&f.path, lines.pos, f.len)?);
                    read_lines(&mut self.listener, &mut self.bytes, &mut r, &mut lines);
                }
                Some(codec) => {
                    if !self.decoders.contains_key(&k) {
                        self.decoders.insert(k.clone(), Incremental::new(&codec)?);
                    }
                    let dec = self.decoders.get_mut(&k).expect("decoder");
                    let raw = reader.store.open_sized(&f.path, dec.raw, f.len)?;
                    let mut feed = Feed { out: std::mem::take(&mut dec.carry), pos: 0, raw, dec, eof: false };
                    let buffered = {
                        let mut r = BufReader::with_capacity(READ_BUF, &mut feed);
                        read_lines(&mut self.listener, &mut self.bytes, &mut r, &mut lines);
                        r.buffer().to_vec()
                    };
                    // everything decoded but not yet a complete line is kept for
                    // next time: the incomplete line, then what the readers hold
                    // (only non-empty when a read failed part way)
                    let mut carry = lines.trailing.clone().unwrap_or_default();
                    carry.extend_from_slice(&buffered);
                    carry.extend_from_slice(&feed.out[feed.pos..]);
                    feed.dec.carry = carry;
                }
            }
            applied += lines.applied;
            if let Some(e) = lines.err {
                // the file is not finished with: neither done nor its partial
                // line replaced
                self.set_consumed(k, lines.pos);
                self.events += applied;
                return Err(e);
            }
            let trailing: Option<String> = lines.trailing.map(|t| String::from_utf8_lossy(&t).into_owned());
            if !is_last {
                // an earlier file is complete: its last line counts even without '\n'
                if let Some(t) = trailing {
                    let t = t.trim_end_matches('\r');
                    if !t.is_empty()
                        && let Ok(ev) = events::parse_event(t)
                    {
                        self.listener.on_event(&ev);
                        applied += 1;
                    }
                    lines.pos += t.len() as u64;
                }
                self.done.push(k.clone());
                // a finished rolling file is never read again
                self.decoders.remove(&k);
            } else {
                self.partial = trailing;
            }
            self.set_consumed(k, lines.pos);
        }
        self.events += applied;
        Ok(applied)
    }

    fn set_consumed(&mut self, k: String, pos: u64) {
        match self.consumed.iter_mut().find(|(p, _)| *p == k) {
            Some(e) => e.1 = pos,
            None => self.consumed.push((k, pos)),
        }
    }

    /// The store a full replay would produce right now.
    ///
    /// With `hand_off`, statements that ended at least a minute (of event
    /// time) ago leave the live state and go to the indexer to append; the
    /// rest go as the open set. Only the background refresh hands off, since
    /// it is the one that indexes the view. A `completed` application hands
    /// off everything that ended. Once a tail has handed off, its statements
    /// are always given as batches, never as a full set that would replace
    /// what was written before.
    pub fn view(&mut self, last_updated: i64, hand_off: bool, completed: bool) -> AppStore {
        let closed = if completed {
            self.listener.take_closed_statements(0, 1, 0)
        } else if hand_off {
            self.listener.take_closed_statements(60_000, 1000, 300_000)
        } else {
            vec![]
        };
        self.handed_off |= !closed.is_empty();
        let mut l = self.listener.clone_for_view(hand_off || completed);
        l.set_last_update_time(last_updated);
        if let Some(p) = &self.partial {
            let t = p.trim_end_matches('\r');
            if !t.is_empty()
                && let Ok(ev) = events::parse_event(t) {
                    l.on_event(&ev);
                }
        }
        let store = l.finish();
        if !hand_off && !completed {
            // HTTP view without statement hand-off: drop empty statement set
            let _ = store.statements.take();
        } else if self.handed_off
            && let Some(Statements::Full(open)) = store.statements.take()
        {
            store.statements.put(Statements::Live { closed, open });
        }
        store
    }

    /// Finish for good (the application ended): consumes the listener without
    /// cloning to avoid a 2x memory spike on completion.
    pub fn into_store(mut self, last_updated: i64) -> AppStore {
        let closed = self.listener.take_closed_statements(0, 1, 0);
        self.handed_off |= !closed.is_empty();
        self.listener.set_last_update_time(last_updated);
        if let Some(p) = &self.partial {
            let t = p.trim_end_matches('\r');
            if !t.is_empty()
                && let Ok(ev) = events::parse_event(t) {
                    self.listener.on_event(&ev);
                }
        }
        let store = self.listener.finish();
        if self.handed_off
            && let Some(Statements::Full(open)) = store.statements.take()
        {
            store.statements.put(Statements::Live { closed, open });
        }
        store
    }

    pub fn consumed_bytes(&self) -> u64 {
        self.consumed.iter().map(|x| x.1).sum()
    }
}

/// Buffer sizes for one read of a file: an append every few seconds is
/// usually a few KiB, a new tail reads megabytes.
const READ_BUF: usize = 256 << 10;

#[derive(Default)]
struct Lines {
    /// decoded bytes consumed up to the last complete line
    pos: u64,
    /// bytes after the last newline (an incomplete line)
    trailing: Option<Vec<u8>>,
    applied: u64,
    err: Option<std::io::Error>,
}

/// Applies every complete line `r` yields.
fn read_lines(listener: &mut AppStatusListener, bytes: &mut u64, r: &mut impl BufRead, out: &mut Lines) {
    let mut buf = Vec::with_capacity(64 * 1024);
    loop {
        buf.clear();
        match r.read_until(b'\n', &mut buf) {
            Err(e) => {
                // what was read of the line before the error stays
                if !buf.is_empty() {
                    out.trailing = Some(buf);
                }
                out.err = Some(e);
                return;
            }
            Ok(0) => return,
            Ok(n) => {
                if buf.last() != Some(&b'\n') {
                    out.trailing = Some(buf);
                    return;
                }
                out.pos += n as u64;
                let line = String::from_utf8_lossy(&buf);
                let line = line.trim_end_matches(['\n', '\r']);
                if line.is_empty() {
                    continue;
                }
                *bytes += line.len() as u64 + 1;
                if let Ok(ev) = events::parse_event(line) {
                    listener.on_event(&ev);
                    out.applied += 1;
                }
            }
        }
    }
}

/// Compressed bytes from `raw` decoded through `dec`, after the decoded
/// bytes of last time's incomplete line.
struct Feed<'a> {
    out: Vec<u8>,
    pos: usize,
    raw: Box<dyn Read + Send>,
    dec: &'a mut Incremental,
    eof: bool,
}

impl Read for Feed<'_> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        while self.pos >= self.out.len() {
            if self.eof {
                return Ok(0);
            }
            self.out.clear();
            self.pos = 0;
            let mut chunk = std::mem::take(&mut self.dec.scratch);
            chunk.resize(READ_BUF, 0);
            let n = self.raw.read(&mut chunk);
            let n = match n {
                Ok(n) => n,
                Err(e) => {
                    self.dec.scratch = chunk;
                    return Err(e);
                }
            };
            if n == 0 {
                self.dec.scratch = chunk;
                self.eof = true;
                return Ok(0);
            }
            self.dec.feed(&chunk[..n], &mut self.out);
            self.dec.scratch = chunk;
        }
        let n = buf.len().min(self.out.len() - self.pos);
        buf[..n].copy_from_slice(&self.out[self.pos..self.pos + n]);
        self.pos += n;
        Ok(n)
    }
}

#[cfg(test)]
mod tests {
    use std::io::Read;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;
    use crate::storage::{Entry, FsStore, LogStore};

    /// A store whose first `fails` opens break after `after` bytes, as a
    /// dropped connection to object storage would.
    struct Flaky {
        inner: FsStore,
        fails: AtomicUsize,
        after: usize,
    }

    struct FailAfter {
        r: Box<dyn Read + Send>,
        left: usize,
    }

    impl Read for FailAfter {
        fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
            if self.left == 0 {
                return Err(std::io::Error::new(std::io::ErrorKind::ConnectionReset, "connection reset"));
            }
            let n = buf.len().min(self.left);
            let n = self.r.read(&mut buf[..n])?;
            self.left -= n;
            Ok(n)
        }
    }

    impl LogStore for Flaky {
        fn list(&self, dir: &str) -> std::io::Result<Vec<Entry>> {
            self.inner.list(dir)
        }
        fn stat(&self, path: &str) -> std::io::Result<Entry> {
            self.inner.stat(path)
        }
        fn open_at(&self, path: &str, offset: u64) -> std::io::Result<Box<dyn Read + Send>> {
            let r = self.inner.open_at(path, offset)?;
            if self.fails.load(Ordering::SeqCst) > 0 {
                self.fails.fetch_sub(1, Ordering::SeqCst);
                return Ok(Box::new(FailAfter { r, left: self.after }));
            }
            Ok(r)
        }
        fn display(&self) -> String {
            self.inner.display()
        }
    }

    const FIXTURE: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../testdata/fixtures/app-fixture-streaming");

    /// As Spark writes an in-progress log: a block per flush.
    fn zstd(b: &[u8]) -> Vec<u8> {
        let mut enc = zstd::stream::write::Encoder::new(vec![], 3).unwrap();
        for c in b.chunks(1500) {
            std::io::Write::write_all(&mut enc, c).unwrap();
            std::io::Write::flush(&mut enc).unwrap();
        }
        enc.finish().unwrap()
    }

    /// Each field in the snapshot encoding (hash maps in key order).
    fn fields(s: &AppStore) -> Vec<(&'static str, Vec<u8>)> {
        let e = |v: &dyn erased::Enc| v.enc();
        let tasks: std::collections::BTreeMap<_, _> = s.tasks.iter().collect();
        let stage_tasks: std::collections::BTreeMap<_, _> = s.stage_tasks.iter().collect();
        vec![
            ("app_info", e(&s.app_info)),
            ("app_summary", e(&s.app_summary)),
            ("environment", e(&s.environment)),
            ("jobs", e(&s.jobs)),
            ("stages", e(&s.stages)),
            ("tasks", e(&tasks)),
            ("stage_tasks", e(&stage_tasks)),
            ("executors", e(&s.executors)),
            ("exec_stage_summaries", e(&s.exec_stage_summaries)),
            ("rdds", e(&s.rdds)),
            ("sql_executions", e(&s.sql_executions)),
            ("sql_graphs", e(&s.sql_graphs)),
            ("streaming", e(&s.streaming)),
        ]
    }

    mod erased {
        pub trait Enc {
            fn enc(&self) -> Vec<u8>;
        }
        impl<T: serde::Serialize> Enc for T {
            fn enc(&self) -> Vec<u8> {
                rmp_serde::to_vec(self).unwrap()
            }
        }
    }

    fn summary(s: &AppStore) -> (usize, usize, usize, Vec<u64>) {
        (s.jobs.len(), s.stages.len(), s.tasks.len(), s.streaming.values().map(|q| q.batches_seen).collect())
    }

    fn check(dir: &std::path::Path, root: &str, after: usize) {
        let clean = EventLogReader::open(Arc::new(FsStore::new(dir, "")), root).unwrap();
        let (want, stats) = super::super::replay(&clean, Default::default(), 0);
        let flaky = Arc::new(Flaky { inner: FsStore::new(dir, ""), fails: AtomicUsize::new(0), after });
        let reader = EventLogReader::open(flaky.clone(), root).unwrap();
        // armed once the reader is open: only the tail's reads fail
        flaky.fails.store(12, Ordering::SeqCst);
        let mut t = TailState::new(Default::default(), 0, &reader);
        let mut errors = 0;
        for _ in 0..100 {
            match t.advance(&reader) {
                Ok(_) => break,
                Err(_) => errors += 1,
            }
        }
        assert!(errors > 0, "the store never failed");
        // caught up: a further call reads nothing
        assert_eq!(t.advance(&reader).unwrap(), 0);
        assert!(t.decoders.len() <= 1, "finished rolling files keep no decoder");
        assert_eq!(t.events, stats.events, "{root}: events applied after {errors} read errors");
        let got = t.into_store(0);
        assert_eq!(summary(&got), summary(&want));
        for ((name, g), (_, w)) in fields(&got).into_iter().zip(fields(&want)) {
            assert!(g == w, "{root}: {name} after {errors} read errors differs from a full replay");
        }
    }

    #[test]
    fn read_errors_lose_nothing() {
        let dir = std::env::temp_dir().join(format!("ember-tail-flaky-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let roll = dir.join("eventlog_v2_app-roll");
        std::fs::create_dir_all(&roll).unwrap();
        let log = std::fs::read(FIXTURE).unwrap();
        // a zstd rolling log of three files, cut mid-line
        let (a, rest) = log.split_at(log.len() / 3);
        let (b, c) = rest.split_at(rest.len() / 2);
        std::fs::write(roll.join("events_1_app-roll.zstd"), zstd(a)).unwrap();
        std::fs::write(roll.join("events_2_app-roll.zstd"), zstd(b)).unwrap();
        std::fs::write(roll.join("events_3_app-roll.zstd"), zstd(c)).unwrap();
        std::fs::write(roll.join("appstatus_app-roll"), b"").unwrap();
        check(&dir, "eventlog_v2_app-roll", 700);
        // and a plain single file
        std::fs::write(dir.join("app-plain"), &log).unwrap();
        check(&dir, "app-plain", 20_000);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
