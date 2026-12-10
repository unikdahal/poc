use std::net::SocketAddr;
use std::sync::Arc;

use ember_api::server;
use ember_core::config;
use ember_ingest::indexer::Indexer;
use ember_ingest::provider::HistoryProvider;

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
";

fn main() -> anyhow::Result<()> {
    // request handlers replay logs and walk plans on Tokio's blocking threads
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .thread_stack_size(ember_core::util::DEEP_STACK)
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
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()))
        .init();
    let conf = config::Conf::load(&args)?;
    let port: u16 = conf.get_usize("spark.history.ui.port", 18080) as u16;
    let host = conf.get_or("spark.history.ui.host", "0.0.0.0");
    let store = ember_ingest::open_log_store(&conf)?;
    let index = if conf.get_bool("ember.index.enabled", true) { Some(Arc::new(Indexer::new(&conf)?)) } else { None };
    let provider = HistoryProvider::with_index(conf, store, index);
    let p = provider.clone();
    let t = std::time::Instant::now();
    tokio::task::spawn_blocking(move || p.scan()).await?;
    tracing::info!(
        "initial scan of {} found {} applications in {} ms",
        provider.log_dir_display(),
        provider.app_count(),
        t.elapsed().as_millis()
    );
    provider.start_background_scan();
    let addr: SocketAddr = format!("{host}:{port}").parse()?;
    tracing::info!("Ember listening on http://{addr}");
    let listener = tokio::net::TcpListener::bind(addr).await?;
    axum::serve(listener, server::app(provider)).await?;
    Ok(())
}
