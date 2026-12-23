use std::net::SocketAddr;
use std::sync::Arc;

use ember_api::server;
use ember_core::config;
use ember_ingest::indexer::Indexer;
use ember_ingest::provider::HistoryProvider;

/// Events are built on parser threads and dropped on the one that applies
/// them. glibc's malloc serialises that on arena locks, above all with the
/// two arenas the image allows it.
#[global_allocator]
static ALLOC: mimalloc::MiMalloc = mimalloc::MiMalloc;

const USAGE: &str = "ember — a Spark History Server in Rust

USAGE:
  ember [serve] [--properties-file spark-defaults.conf] [--config ember.toml] [--conf key=value]... [-Dkey=value]...

Configuration (later wins): spark-defaults.conf, ember.toml, SPARK_HISTORY_OPTS,
EMBER_* environment variables (EMBER_LOG_DIR, EMBER_PORT, EMBER_DATA_DIR), command line.

Common settings:
  spark.history.fs.logDirectory   file:/..., s3a://bucket/prefix, gs://..., abfss://...
  spark.history.ui.port           18080
  ember.data.dir                  ./ember-data (catalog, snapshots, Parquet warehouse)
  ember.index.enabled             true (background indexing, diagnostics, /v2)
  ember.tail.enabled              true (incremental replay of running apps)

Health: /healthz (liveness), /readyz (ready once the first scan is done).
Logs: RUST_LOG=info (filter), EMBER_LOG_FORMAT=json (one JSON object per line).
";

fn main() -> anyhow::Result<()> {
    // request handlers replay logs and walk plans on Tokio's blocking threads
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .thread_stack_size(ember_core::util::DEEP_STACK)
        .max_blocking_threads(32)
        .build()?
        .block_on(serve())
}

async fn serve() -> anyhow::Result<()> {
    let mut args: Vec<String> = std::env::args().skip(1).collect();
    if args.iter().any(|a| a == "-h" || a == "--help") {
        print!("{USAGE}");
        return Ok(());
    }
    if args.first().map(|s| s.as_str()) == Some("serve") {
        args.remove(0);
    }
    // colour only on a terminal; EMBER_LOG_FORMAT=json for log pipelines
    let filter = tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into());
    let fmt = tracing_subscriber::fmt().with_env_filter(filter);
    if std::env::var("EMBER_LOG_FORMAT").is_ok_and(|f| f.eq_ignore_ascii_case("json")) {
        fmt.json().with_current_span(false).init();
    } else {
        fmt.with_ansi(std::io::IsTerminal::is_terminal(&std::io::stdout())).init();
    }
    let conf = config::Conf::load(&args)?;
    let port: u16 = conf.get_usize("spark.history.ui.port", 18080) as u16;
    let host = conf.get_or("spark.history.ui.host", "0.0.0.0");
    let store = ember_ingest::open_log_store(&conf)?;
    let index = if conf.get_bool("ember.index.enabled", true) { Some(Arc::new(Indexer::new(&conf)?)) } else { None };
    let provider = HistoryProvider::with_index(conf, store, index);
    // listen first: /healthz answers during a long first scan, and /readyz
    // turns ready when it is done
    let addr: SocketAddr = format!("{host}:{port}").parse()?;
    let listener = tokio::net::TcpListener::bind(addr).await?;
    tracing::info!("Ember listening on http://{addr}");
    let p = provider.clone();
    tokio::task::spawn_blocking(move || {
        let t = std::time::Instant::now();
        p.scan();
        tracing::info!("initial scan of {} found {} applications in {} ms", p.log_dir_display(), p.app_count(), t.elapsed().as_millis());
        p.start_background_scan();
    });
    axum::serve(listener, server::app(provider.clone())).with_graceful_shutdown(shutdown_signal()).await?;
    provider.save_listing();
    tracing::info!("stopped");
    Ok(())
}

/// SIGTERM (Kubernetes) or Ctrl-C: stop accepting connections and let
/// in-flight requests finish. Indexer writes are atomic (SQLite
/// transactions; each Parquet, statement and snapshot file is written to a temp
/// name and renamed), so stopping between them loses nothing.
async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let term = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut s) => {
                s.recv().await;
            }
            Err(_) => std::future::pending::<()>().await,
        }
    };
    #[cfg(not(unix))]
    let term = std::future::pending::<()>();
    tokio::select! {
        _ = ctrl_c => {},
        _ = term => {},
    }
    tracing::info!("shutting down: finishing in-flight requests");
}
