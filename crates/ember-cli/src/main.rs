use std::net::SocketAddr;

use ember_api::server;
use ember_core::config;
use ember_ingest::provider::HistoryProvider;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()))
        .init();
    let args: Vec<String> = std::env::args().skip(1).collect();
    let conf = config::Conf::load(&args)?;
    let port: u16 = conf.get_usize("spark.history.ui.port", 18080) as u16;
    let host = conf.get_or("spark.history.ui.host", "0.0.0.0");
    let store = ember_ingest::open_log_store(&conf)?;
    let provider = HistoryProvider::new(conf, store);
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
