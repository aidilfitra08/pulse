pub mod checker;
pub mod cli;
pub mod config;
pub mod engine;
pub mod models;
pub mod notifier;
pub mod server;
pub mod storage;

use crate::cli::{Cli, Commands};
use crate::config::AppConfig;
use crate::engine::MonitorEngine;
use crate::models::StatusSummary;
use crate::notifier::telegram::TelegramNotifier;
use crate::notifier::{AlertEvent, NoopNotifier, Notifier};
use crate::server::{AppState, build_router};
use crate::storage::Storage;
use anyhow::{Context, Result, bail};
use clap::Parser;
use std::path::Path;
use std::sync::Arc;
use tokio::net::TcpListener;
use tokio::sync::watch;

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "pulse=info,tower_http=info".into()),
        )
        .init();

    let cli = Cli::parse();
    match cli.command {
        Commands::Check { config } => {
            let cfg = AppConfig::load_from_path(&config)?;
            println!(
                "OK: {} valid ({} http, {} tcp, {} heartbeat, telegram={})",
                config.display(),
                cfg.http.len(),
                cfg.tcp.len(),
                cfg.heartbeat.len(),
                cfg.telegram.is_some()
            );
            Ok(())
        }
        Commands::TestAlert { config } => {
            let cfg = AppConfig::load_from_path(&config)?;
            let Some(tg) = &cfg.telegram else {
                bail!("no [telegram] section configured in {}", config.display());
            };
            let notifier = TelegramNotifier::new(tg);
            notifier
                .send(&AlertEvent::Test {
                    message: "Telegram alerting is configured and working!".to_string(),
                })
                .await?;
            println!("Test alert sent to Telegram chat {}", tg.chat_id);
            Ok(())
        }
        Commands::Status { url, token, json } => run_status_cmd(&url, token.as_deref(), json).await,
        Commands::Run { config } => run_daemon(&config).await,
    }
}

async fn run_status_cmd(base_url: &str, token: Option<&str>, json_output: bool) -> Result<()> {
    let endpoint = format!("{}/api/status", base_url.trim_end_matches('/'));
    let client = reqwest::Client::new();
    let mut req = client.get(&endpoint);
    if let Some(t) = token {
        req = req.bearer_auth(t);
    }

    let resp = req
        .send()
        .await
        .with_context(|| format!("failed to connect to pulse daemon at {}", endpoint))?;

    if !resp.status().is_success() {
        bail!("daemon returned HTTP {}", resp.status());
    }

    let summary: StatusSummary = resp.json().await.context("invalid JSON from /api/status")?;
    if json_output {
        println!("{}", serde_json::to_string_pretty(&summary)?);
        return Ok(());
    }

    println!(
        "pulse status ({}) — total: {} | up: {} | degraded: {} | down: {} | unknown: {}",
        summary.generated_at.to_rfc3339(),
        summary.total,
        summary.up,
        summary.degraded,
        summary.down,
        summary.unknown
    );
    for m in &summary.monitors {
        let latency = m
            .last_latency_ms
            .map(|ms| format!("{}ms", ms))
            .unwrap_or_else(|| "-".to_string());
        let uptime = m
            .uptime_24h_pct
            .map(|p| format!("{:.2}%", p))
            .unwrap_or_else(|| "-".to_string());
        let err = m.last_error.as_deref().unwrap_or("");
        println!(
            "  [{:<8}] {:<20} ({:<9}) latency={:<7} 24h={:<8} {}",
            m.state.as_str().to_uppercase(),
            m.id,
            m.kind.to_string(),
            latency,
            uptime,
            err
        );
    }
    Ok(())
}

async fn run_daemon(config_path: &Path) -> Result<()> {
    let cfg = AppConfig::load_from_path(config_path)?;
    let storage = Storage::open(Path::new(&cfg.server.db_path))?;
    storage.sync_config(&cfg)?;

    let notifier: Arc<dyn Notifier> = match &cfg.telegram {
        Some(tg) => Arc::new(TelegramNotifier::new(tg)),
        None => Arc::new(NoopNotifier),
    };

    let bind_addr = cfg.server.bind.clone();
    let auth_token = cfg.server.auth_token.clone();
    let engine = Arc::new(MonitorEngine::new(cfg, storage.clone(), notifier));

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let workers = engine.spawn_workers(shutdown_rx);

    let app = build_router(AppState {
        storage,
        engine: Arc::clone(&engine),
        auth_token,
    });

    let listener = TcpListener::bind(&bind_addr)
        .await
        .with_context(|| format!("failed to bind HTTP server to {}", bind_addr))?;

    tracing::info!(bind = %bind_addr, "pulse daemon started");

    axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            shutdown_signal().await;
            tracing::info!("shutdown signal received, stopping workers...");
            let _ = shutdown_tx.send(true);
        })
        .await?;

    for handle in workers {
        let _ = handle.await;
    }

    tracing::info!("pulse daemon stopped cleanly");
    Ok(())
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };

    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sig) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            sig.recv().await;
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {}
        _ = terminate => {}
    }
}
