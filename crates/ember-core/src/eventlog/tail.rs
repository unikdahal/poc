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

use super::{EventLogReader, LogFile, codec_name};
use crate::config::StatusConfig;
use crate::events;
use crate::status::listener::AppStatusListener;
use crate::status::store::{AppStore, Statements};

fn norm(p: &str) -> String {
    p.replace(super::IN_PROGRESS, "")
}

#[derive(Clone)]
pub struct TailState {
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

    fn open_from(reader: &EventLogReader, f: &LogFile, offset: u64) -> std::io::Result<Box<dyn Read + Send>> {
        if codec_name(f.name()).is_none() {
            reader.store.open_at(&f.path, offset)
        } else {
            let mut r = reader.open_decoded(f)?;
            std::io::copy(&mut (&mut r).take(offset), &mut std::io::sink())?;
            Ok(r)
        }
    }

    /// Reads whatever was appended since the last call. Returns the number of
    /// events applied.
    pub fn advance(&mut self, reader: &EventLogReader) -> std::io::Result<u64> {
        let files = reader.event_files();
        let mut applied = 0u64;
        for (i, f) in files.iter().enumerate() {
            let is_last = i + 1 == files.len();
            let offset = self.offset_of(&f.path).unwrap_or(0);
            if !is_last && self.done.contains(&norm(&f.path)) {
                continue;
            }
            let mut r = BufReader::with_capacity(1 << 20, Self::open_from(reader, f, offset)?);
            let mut pos = offset;
            let mut buf = Vec::with_capacity(64 * 1024);
            let mut trailing: Option<String> = None;
            loop {
                buf.clear();
                let n = match r.read_until(b'\n', &mut buf) {
                    Ok(n) => n,
                    Err(_) => break,
                };
                if n == 0 {
                    break;
                }
                if buf.last() != Some(&b'\n') {
                    // incomplete line: not consumed yet
                    trailing = Some(String::from_utf8_lossy(&buf).to_string());
                    break;
                }
                pos += n as u64;
                let line = String::from_utf8_lossy(&buf);
                let line = line.trim_end_matches(['\n', '\r']);
                if line.is_empty() {
                    continue;
                }
                self.bytes += line.len() as u64 + 1;
                if let Ok(ev) = events::parse_event(line) {
                    self.listener.on_event(&ev);
                    applied += 1;
                }
            }
            if !is_last {
                // an earlier file is complete: its last line counts even without '\n'
                if let Some(t) = trailing.take() {
                    let t = t.trim_end_matches('\r');
                    if !t.is_empty() {
                        if let Ok(ev) = events::parse_event(t) {
                            self.listener.on_event(&ev);
                            applied += 1;
                        }
                    }
                    pos += t.len() as u64;
                }
                self.done.push(norm(&f.path));
            } else {
                self.partial = trailing;
            }
            let k = norm(&f.path);
            match self.consumed.iter_mut().find(|(p, _)| *p == k) {
                Some(e) => e.1 = pos,
                None => self.consumed.push((k, pos)),
            }
        }
        self.events += applied;
        Ok(applied)
    }

    /// The store a full replay would produce right now. Statements that
    /// ended at least a minute (of event time) ago leave the live state here
    /// and are handed to the indexer to append; the rest go as the open set.
    pub fn view(&mut self, last_updated: i64) -> AppStore {
        let closed = self.listener.take_closed_statements(60_000, 1000, 300_000);
        let mut l = self.listener.clone();
        l.set_last_update_time(last_updated);
        if let Some(p) = &self.partial {
            let t = p.trim_end_matches('\r');
            if !t.is_empty() {
                if let Ok(ev) = events::parse_event(t) {
                    l.on_event(&ev);
                }
            }
        }
        let store = l.finish();
        if let Some(Statements::Full(open)) = store.statements.take() {
            store.statements.put(Statements::Live { closed, open });
        }
        store
    }

    /// Finish for good (the application ended): the final store.
    pub fn into_store(mut self, last_updated: i64) -> AppStore {
        self.view(last_updated)
    }

    pub fn consumed_bytes(&self) -> u64 {
        self.consumed.iter().map(|x| x.1).sum()
    }
}
