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
            let k = norm(&f.path);
            let src: Box<dyn Read + Send + '_> = match codec_name(f.name()) {
                None => reader.store.open_at(&f.path, offset)?,
                Some(codec) => {
                    if !self.decoders.contains_key(&k) {
                        self.decoders.insert(k.clone(), Incremental::new(&codec)?);
                    }
                    let dec = self.decoders.get_mut(&k).expect("decoder");
                    let raw = reader.store.open_at(&f.path, dec.raw)?;
                    Box::new(Feed { out: std::mem::take(&mut dec.carry), pos: 0, raw, dec, eof: false })
                }
            };
            let mut r = BufReader::with_capacity(1 << 20, src);
            let mut pos = offset;
            let mut buf = Vec::with_capacity(64 * 1024);
            let mut trailing: Option<Vec<u8>> = None;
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
                    trailing = Some(buf.clone());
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
            drop(r);
            if let (Some(t), Some(dec)) = (&trailing, self.decoders.get_mut(&k)) {
                // a compressed file's incomplete line is decoded already: keep its bytes
                dec.carry = t.clone();
            }
            let trailing: Option<String> = trailing.map(|t| String::from_utf8_lossy(&t).into_owned());
            if !is_last {
                // an earlier file is complete: its last line counts even without '\n'
                if let Some(t) = trailing {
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
            match self.consumed.iter_mut().find(|(p, _)| *p == k) {
                Some(e) => e.1 = pos,
                None => self.consumed.push((k, pos)),
            }
        }
        self.events += applied;
        Ok(applied)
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
        if self.handed_off
            && let Some(Statements::Full(open)) = store.statements.take()
        {
            store.statements.put(Statements::Live { closed, open });
        }
        store
    }

    /// Finish for good (the application ended): the final store.
    pub fn into_store(mut self, last_updated: i64) -> AppStore {
        self.view(last_updated, true, true)
    }

    pub fn consumed_bytes(&self) -> u64 {
        self.consumed.iter().map(|x| x.1).sum()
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
            let mut chunk = vec![0u8; 4 << 20];
            let n = self.raw.read(&mut chunk)?;
            if n == 0 {
                self.eof = true;
                return Ok(0);
            }
            self.dec.feed(&chunk[..n], &mut self.out);
        }
        let n = buf.len().min(self.out.len() - self.pos);
        buf[..n].copy_from_slice(&self.out[self.pos..self.pos + n]);
        self.pos += n;
        Ok(n)
    }
}
