//! Times each replay phase on one event log: `cargo run --release --example replay_phases -- <dir> <log name>`
use std::sync::Arc;
use std::time::Instant;

use ember_core::eventlog::EventLogReader;
use ember_core::events;
use ember_core::status::listener::AppStatusListener;
use ember_core::storage::FsStore;

// as the server
#[global_allocator]
static ALLOC: mimalloc::MiMalloc = mimalloc::MiMalloc;

fn main() {
    let a: Vec<String> = std::env::args().collect();
    let store = Arc::new(FsStore::new(&a[1], a[1].clone()));
    let r = EventLogReader::open(store, &a[2]).expect("log");
    let files = r.event_files();
    if let Some(th) = a.get(3) {
        let th: usize = th.parse().unwrap();
        let (store, st) = ember_core::eventlog::parallel::replay_parallel(&r, ember_core::config::Conf::load(&[]).unwrap().status(), 0, th);
        println!("parallel x{th}: {} ms, {} events, {:.0} MiB, {} tasks retained", st.millis, st.events, st.bytes as f64 / 1048576.0, store.tasks.len());
        return;
    }

    let t = Instant::now();
    let mut n = 0u64;
    r.for_each_line(&files, |_| { n += 1; true }).unwrap();
    println!("read+split   {:>6} ms  ({n} lines)", t.elapsed().as_millis());

    let t = Instant::now();
    r.for_each_line(&files, |l| { let _: serde_json::Value = serde_json::from_str(l).unwrap(); true }).unwrap();
    println!("json->Value  {:>6} ms", t.elapsed().as_millis());

    let t = Instant::now();
    r.for_each_line(&files, |l| { let _: sonic_rs::Value = sonic_rs::from_str(l).unwrap(); true }).unwrap();
    println!("sonic Value  {:>6} ms", t.elapsed().as_millis());

    let t = Instant::now();
    let mut evs = Vec::with_capacity(n as usize);
    r.for_each_line(&files, |l| { evs.push(events::parse_event(l).unwrap()); true }).unwrap();
    println!("->Event      {:>6} ms", t.elapsed().as_millis());

    let t = Instant::now();
    let mut listener = AppStatusListener::new(ember_core::config::Conf::load(&[]).unwrap().status(), Some(0));
    for e in &evs { listener.on_event(e); }
    println!("apply        {:>6} ms", t.elapsed().as_millis());
    let t = Instant::now();
    let _store = listener.finish();
    println!("finish       {:>6} ms", t.elapsed().as_millis());
    for th in [1, 2, 4] {
        let (_, st) = ember_core::eventlog::parallel::replay_parallel(&r, ember_core::config::Conf::load(&[]).unwrap().status(), 0, th);
        println!("parallel x{th}  {:>6} ms  ({} events)", st.millis, st.events);
    }
}
