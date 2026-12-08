pub mod api;
pub mod compat;
pub mod config;
pub mod eventlog;
pub mod events;
pub mod provider;
pub mod server;
pub mod status;
pub mod ui;
pub mod util;

use std::net::SocketAddr;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt().with_env_filter(
        tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
    ).init();
    let args: Vec<String> = std::env::args().skip(1).collect();
    let conf = config::Conf::load(&args)?;
    let port: u16 = conf.get_usize("spark.history.ui.port", 18080) as u16;
    let host = conf.get_or("spark.history.ui.host", "0.0.0.0");
    let provider = provider::HistoryProvider::new(conf);
    let t = std::time::Instant::now();
    provider.scan();
    tracing::info!("initial scan of {} found {} applications in {} ms", provider.log_dir_display(), provider.app_count(), t.elapsed().as_millis());
    provider.start_background_scan();
    let addr: SocketAddr = format!("{host}:{port}").parse()?;
    tracing::info!("Bound HistoryServer to {host}, and started at http://{addr}");
    let listener = tokio::net::TcpListener::bind(addr).await?;
    axum::serve(listener, server::app(provider)).await?;
    Ok(())
}
