mod auditor;
mod models;
mod proxy;
mod repeater;
mod storage;
mod tls;
mod ui;

use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use tokio::sync::mpsc;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let _ = rustls::crypto::ring::default_provider().install_default();

    let storage = storage::Storage::open("rustprox.db")?;
    let initial_txs = storage.load_all()?;
    let max_id = initial_txs.iter().map(|t| t.id).max().unwrap_or(0);
    proxy::set_next_id(max_id + 1);

    let tls_manager = Arc::new(tls::TlsManager::load_or_create("certs")?);
    let (event_tx, event_rx) = mpsc::unbounded_channel();
    let intercept_enabled = Arc::new(AtomicBool::new(false));

    let proxy_tx = event_tx.clone();
    let proxy_intercept = intercept_enabled.clone();
    let proxy_tls = tls_manager.clone();

    tokio::spawn(async move {
        if let Err(e) =
            proxy::run_proxy("127.0.0.1:8080", proxy_tx, proxy_intercept, proxy_tls).await
        {
            eprintln!("Proxy gagal dimulakan: {}", e);
        }
    });

    ui::run_tui(event_rx, event_tx, intercept_enabled, storage, initial_txs).await?;
    Ok(())
}
