//! Parallel replay: one thread reads and decompresses, N threads parse JSON
//! into events, and the caller's thread applies them in log order. Parsing is
//! ~80% of replay time and is independent per line; applying events must stay
//! sequential because Spark's listener semantics are order-dependent.

use std::io::{self, BufRead, BufReader, Read};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;
use std::sync::mpsc::{SyncSender, sync_channel};

use super::{EventLogReader, LogFile, ReplayStats};
use crate::config::StatusConfig;
use crate::events::{self, Event};
use crate::status::listener::AppStatusListener;
use crate::status::store::AppStore;

// A byte budget alone is insufficient: tiny JSON records each expand to a
// full Event enum. One oversized record can cross the byte target.
const CHUNK: usize = 512 << 10;
const MAX_LINES: usize = 1024;

#[derive(Default)]
struct Batch {
    raw: Vec<u8>,
    events: Vec<Event>,
    bytes: u64,
}

impl Batch {
    fn read(&mut self, reader: &mut impl BufRead) -> bool {
        self.raw.clear();
        let mut lines = 0;
        loop {
            let buf = match reader.fill_buf() {
                Ok([]) => break,
                Ok(buf) => buf,
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(_) => break, // truncated compressed tail
            };
            let mut end = buf.len();
            for nl in memchr::memchr_iter(b'\n', buf) {
                lines += 1;
                if lines == MAX_LINES || self.raw.len() + nl + 1 >= CHUNK {
                    end = nl + 1;
                    break;
                }
            }
            self.raw.extend_from_slice(&buf[..end]);
            reader.consume(end);
            if lines == MAX_LINES || (self.raw.len() >= CHUNK && self.raw.last() == Some(&b'\n')) {
                break;
            }
        }
        !self.raw.is_empty()
    }

    fn parse(&mut self) {
        self.bytes = 0;
        for raw in self.raw.split(|&b| b == b'\n') {
            let mut line = raw;
            while let [rest @ .., b'\r'] = line {
                line = rest;
            }
            if line.is_empty() {
                continue;
            }
            let line = String::from_utf8_lossy(line);
            self.bytes += line.len() as u64 + 1;
            if let Ok(event) = events::parse_event(&line) {
                self.events.push(event);
            }
        }
        // Don't retain an exceptional plan in every reusable slot.
        if self.raw.capacity() > 2 * CHUNK {
            self.raw = Vec::new();
        }
    }
}

// Codecs tolerate truncated Spark streams, but an exhausted S3 retry
// must never turn a partially downloaded store into a committed index.
struct CheckedRead {
    input: Box<dyn Read + Send>,
    failed: Arc<AtomicBool>,
    remaining: u64,
}

impl Read for CheckedRead {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let result = self.input.read(buf);
        match &result {
            Ok(0) if !buf.is_empty() && self.remaining > 0 => self.failed.store(true, Ordering::Relaxed),
            Ok(n) => self.remaining = self.remaining.saturating_sub(*n as u64),
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(_) => self.failed.store(true, Ordering::Relaxed),
        }
        result
    }
}

fn read_batches(
    reader: &EventLogReader,
    files: &[LogFile],
    free: std::sync::mpsc::Receiver<Batch>,
    work: SyncSender<(Batch, SyncSender<Batch>)>,
    order: SyncSender<std::sync::mpsc::Receiver<Batch>>,
) -> io::Result<()> {
    for file in files {
        let failed = Arc::new(AtomicBool::new(false));
        let source = CheckedRead {
            input: reader.store.open_sized(&file.path, 0, file.len)?,
            failed: failed.clone(), remaining: file.len,
        };
        let raw = super::codec::open(super::codec_name(file.name()).as_deref(), Box::new(source))?;
        let mut input = BufReader::with_capacity(128 << 10, raw);
        while let Ok(mut batch) = free.recv() {
            let more = batch.read(&mut input);
            // An empty batch returns its slot through the same ordered path.
            let (send, recv) = sync_channel(1);
            if order.send(recv).is_err() || work.send((batch, send)).is_err() {
                return Ok(());
            }
            if !more {
                break;
            }
        }
        if failed.load(Ordering::Relaxed) {
            return Err(io::Error::other(format!("incomplete object read for {}", file.path)));
        }
    }
    Ok(())
}

/// Replays `reader` like [`super::replay`], using `threads` parser threads.
pub fn replay_parallel(reader: &EventLogReader, conf: StatusConfig, last_updated: i64, threads: usize) -> (AppStore, ReplayStats) {
    replay_checked(reader, conf, last_updated, threads, true).expect("event log read failed")
}

pub fn replay_checked(
    reader: &EventLogReader, conf: StatusConfig, last_updated: i64, threads: usize, collect_sql: bool,
) -> io::Result<(AppStore, ReplayStats)> {
    let start = std::time::Instant::now();
    let files = reader.event_files();
    let threads = threads.max(1);
    let mut listener = AppStatusListener::new(conf, Some(last_updated));
    listener.collect_statements = collect_sql;
    let mut n = 0u64;
    let mut bytes = 0u64;

    // Only applying a batch releases its slot. A slow first batch therefore
    // bounds the entire pipeline, including out-of-order parser results.
    let slots = threads + 2;
    let (recycle, free) = sync_channel(slots);
    for _ in 0..slots {
        recycle.send(Batch::default()).unwrap();
    }
    let (submit, jobs) = sync_channel::<(Batch, SyncSender<Batch>)>(slots);
    let jobs = Mutex::new(jobs);
    let (order, results) = sync_channel(slots);
    std::thread::scope(|scope| {
        let input = scope.spawn(move || read_batches(reader, &files, free, submit, order));
        for _ in 0..threads {
            crate::util::deep_thread("ember-parse")
                .spawn_scoped(scope, || {
                    loop {
                        let job = jobs.lock().unwrap().recv();
                        let Ok((mut batch, send)) = job else { break };
                        batch.parse();
                        if send.send(batch).is_err() {
                            break;
                        }
                    }
                })
                .expect("parse thread");
        }
        // Move both ends into the consumer so unwinding disconnects the
        // reader even if an event handler or parser panics.
        for result in results {
            let mut batch = result.recv().expect("parser exited");
            n += batch.events.len() as u64;
            bytes += batch.bytes;
            for event in batch.events.drain(..) {
                listener.on_event(&event);
            }
            let _ = recycle.send(batch);
        }
        drop(recycle);
        input.join().expect("reader exited")
    })?;
    let store = listener.finish();
    Ok((store, ReplayStats { events: n, bytes, millis: start.elapsed().as_millis() }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn premature_storage_eof_is_not_a_complete_log() {
        let failed = Arc::new(AtomicBool::new(false));
        let mut source = CheckedRead { input: Box::new(io::empty()), remaining: 100, failed: failed.clone() };
        assert_eq!(source.read(&mut [0u8; 32]).unwrap(), 0);
        assert!(failed.load(Ordering::Relaxed));
    }

    #[test]
    fn bounds_short_events_and_preserves_long_and_partial_lines() {
        let short = "{\"Event\":\"SparkListenerApplicationEnd\",\"Timestamp\":3}\r\n";
        let long = format!("{{\"Event\":\"SparkListenerLogStart\",\"Spark Version\":\"{}\"}}\n", "x".repeat(CHUNK * 3));
        let text = format!("{}{long}{}", short.repeat(MAX_LINES * 3), short.trim());
        let mut input = BufReader::with_capacity(997, text.as_bytes());
        let mut batch = Batch::default();
        let mut reconstructed = Vec::new();
        let mut count = 0;
        while batch.read(&mut input) {
            reconstructed.extend_from_slice(&batch.raw);
            batch.parse();
            assert!(batch.events.len() <= MAX_LINES);
            count += batch.events.len();
            batch.events.clear();
        }
        assert_eq!(count, MAX_LINES * 3 + 2);
        assert_eq!(reconstructed, text.as_bytes());
    }
}
