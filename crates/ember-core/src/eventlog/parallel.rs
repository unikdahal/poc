//! Parallel replay: one thread reads and decompresses, N threads parse JSON
//! into events, and the caller's thread applies them in log order. Parsing is
//! ~80% of replay time and is independent per line; applying events must stay
//! sequential because Spark's listener semantics are order-dependent.

use std::collections::BTreeMap;
use std::io::Read;
use std::sync::Mutex;
use std::sync::mpsc::{Receiver, sync_channel};

use super::{EventLogReader, LogFile, ReplayStats};
use crate::config::StatusConfig;
use crate::events::{self, Event};
use crate::status::listener::AppStatusListener;
use crate::status::store::AppStore;

const CHUNK: usize = 1 << 20;

/// Splits the decoded files into newline-aligned chunks. A partial last line
/// of a file is emitted as its own line, exactly like `for_each_line`.
fn read_chunks(reader: &EventLogReader, files: &[LogFile], mut emit: impl FnMut(Vec<u8>) -> bool) {
    for f in files {
        let Ok(mut r) = reader.open_decoded(f) else { continue };
        let mut carry: Vec<u8> = Vec::new();
        loop {
            let mut buf = std::mem::take(&mut carry);
            let start = buf.len();
            buf.resize(start + CHUNK, 0);
            let mut filled = start;
            let mut eof = false;
            while filled < buf.len() {
                match r.read(&mut buf[filled..]) {
                    Ok(0) => {
                        eof = true;
                        break;
                    }
                    Ok(n) => filled += n,
                    Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
                    Err(_) => {
                        eof = true; // truncated compressed tail
                        break;
                    }
                }
            }
            buf.truncate(filled);
            if eof {
                if !buf.is_empty() && !emit(buf) {
                    return;
                }
                break;
            }
            match buf.iter().rposition(|&b| b == b'\n') {
                Some(nl) => {
                    carry = buf.split_off(nl + 1);
                    if !emit(buf) {
                        return;
                    }
                }
                None => carry = buf, // a single line longer than CHUNK: keep reading
            }
        }
    }
}

fn parse_chunk(chunk: &[u8]) -> (Vec<Event>, u64) {
    let mut out = Vec::with_capacity(chunk.len() / 1024);
    let mut bytes = 0u64;
    for raw in chunk.split(|&b| b == b'\n') {
        let mut line = raw;
        while let [rest @ .., b'\r'] = line {
            line = rest;
        }
        if line.is_empty() {
            continue;
        }
        bytes += line.len() as u64 + 1;
        let parsed = match std::str::from_utf8(line) {
            Ok(_) => events::parse_event_bytes(line),
            // match for_each_line: invalid UTF-8 is replaced, not rejected
            Err(_) => events::parse_event(&String::from_utf8_lossy(line)),
        };
        if let Ok(ev) = parsed {
            out.push(ev);
        }
    }
    (out, bytes)
}

/// Replays `reader` like [`super::replay`], using `threads` parser threads.
pub fn replay_parallel(reader: &EventLogReader, conf: StatusConfig, last_updated: i64, threads: usize) -> (AppStore, ReplayStats) {
    let start = std::time::Instant::now();
    let files = reader.event_files();
    let threads = threads.max(1);
    let mut listener = AppStatusListener::new(conf, Some(last_updated));
    let mut n = 0u64;
    let mut bytes = 0u64;

    let (work_tx, work_rx) = sync_channel::<(u64, Vec<u8>)>(threads);
    let work_rx = Mutex::new(work_rx);
    // Parsed chunks are applied in order. The reader stays at most `window`
    // chunks ahead of the last one applied, keeping in-flight raw + parsed
    // chunks tightly bounded so parallel replay cannot spike RSS.
    let window = (threads as u64 * 2).max(4);
    let applied = (Mutex::new(0u64), std::sync::Condvar::new());
    std::thread::scope(|s| {
        let (done_tx, done_rx) = sync_channel::<(u64, Vec<Event>, u64)>(threads);

        let applied = &applied;
        s.spawn(move || {
            let mut seq = 0u64;
            read_chunks(reader, &files, |chunk| {
                {
                    let mut a = applied.0.lock().unwrap_or_else(|e| e.into_inner());
                    while seq >= *a + window {
                        a = applied.1.wait(a).unwrap_or_else(|e| e.into_inner());
                    }
                }
                let ok = work_tx.send((seq, chunk)).is_ok();
                seq += 1;
                ok
            });
        });
        for _ in 0..threads {
            let rx: &Mutex<Receiver<(u64, Vec<u8>)>> = &work_rx;
            let tx = done_tx.clone();
            crate::util::deep_thread("ember-parse")
                .spawn_scoped(s, move || {
                    loop {
                        let job = rx.lock().unwrap().recv();
                        let Ok((seq, chunk)) = job else { break };
                        let (evs, b) = parse_chunk(&chunk);
                        drop(chunk);
                        if tx.send((seq, evs, b)).is_err() {
                            break;
                        }
                    }
                })
                .expect("parse thread");
        }
        drop(done_tx);

        // apply in order
        let mut next = 0u64;
        let mut pending: BTreeMap<u64, (Vec<Event>, u64)> = BTreeMap::new();
        for (seq, evs, b) in done_rx {
            pending.insert(seq, (evs, b));
            while let Some((evs, b)) = pending.remove(&next) {
                let count = evs.len() as u64;
                for ev in evs {
                    listener.on_event(&ev);
                }
                n += count;
                bytes += b;
                next += 1;
                *applied.0.lock().unwrap_or_else(|e| e.into_inner()) = next;
                applied.1.notify_all();
            }
        }
    });

    let store = listener.finish();
    (store, ReplayStats { events: n, bytes, millis: start.elapsed().as_millis() })
}
