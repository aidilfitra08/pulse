use crate::checker::{http::check_http, tcp::check_tcp};
use crate::config::AppConfig;
use crate::notifier::{AlertEvent, Notifier};
use crate::storage::{StateTransition, Storage};
use chrono::Utc;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;
use tokio::task::JoinHandle;

pub struct MonitorEngine {
    config: Arc<AppConfig>,
    storage: Storage,
    notifier: Arc<dyn Notifier>,
    monitor_names: Arc<HashMap<String, String>>,
}

impl MonitorEngine {
    pub fn new(config: AppConfig, storage: Storage, notifier: Arc<dyn Notifier>) -> Self {
        let mut names = HashMap::new();
        for m in &config.http {
            names.insert(m.id.clone(), m.name.clone());
        }
        for m in &config.tcp {
            names.insert(m.id.clone(), m.name.clone());
        }
        for m in &config.heartbeat {
            names.insert(m.id.clone(), m.name.clone());
        }

        Self {
            config: Arc::new(config),
            storage,
            notifier,
            monitor_names: Arc::new(names),
        }
    }

    pub fn monitor_name(&self, id: &str) -> String {
        self.monitor_names
            .get(id)
            .cloned()
            .unwrap_or_else(|| id.to_string())
    }

    pub async fn dispatch_transition(&self, transition: StateTransition) {
        let event = match transition {
            StateTransition::None => return,
            StateTransition::WentDown { monitor_id, cause } => AlertEvent::Down {
                monitor_name: self.monitor_name(&monitor_id),
                monitor_id,
                cause,
            },
            StateTransition::Recovered {
                monitor_id,
                downtime_secs,
            } => AlertEvent::Recovered {
                monitor_name: self.monitor_name(&monitor_id),
                monitor_id,
                downtime_secs,
            },
        };

        if let Err(err) = self.notifier.send(&event).await {
            tracing::error!(error = %err, "failed to deliver alert notification");
        }
    }

    /// Spawns background Tokio loops for every configured HTTP, TCP, and Heartbeat monitor.
    pub fn spawn_workers(self: &Arc<Self>, shutdown: watch::Receiver<bool>) -> Vec<JoinHandle<()>> {
        let mut handles = Vec::new();
        let http_client = reqwest::Client::new();

        for monitor in self.config.http.clone() {
            let engine = Arc::clone(self);
            let client = http_client.clone();
            let mut rx = shutdown.clone();
            handles.push(tokio::spawn(async move {
                let mut ticker = tokio::time::interval(Duration::from_secs(monitor.interval_secs));
                loop {
                    tokio::select! {
                        _ = rx.changed() => {
                            if *rx.borrow() { break; }
                        }
                        _ = ticker.tick() => {
                            let outcome = check_http(&client, &monitor).await;
                            tracing::debug!(monitor = %monitor.id, ok = outcome.ok, latency_ms = ?outcome.latency_ms, "http check complete");
                            match engine.storage.record_check(&outcome, monitor.failures_before_alert) {
                                Ok(tr) => engine.dispatch_transition(tr).await,
                                Err(e) => tracing::error!(monitor = %monitor.id, error = %e, "failed to persist http check"),
                            }
                        }
                    }
                }
            }));
        }

        for monitor in self.config.tcp.clone() {
            let engine = Arc::clone(self);
            let mut rx = shutdown.clone();
            handles.push(tokio::spawn(async move {
                let mut ticker = tokio::time::interval(Duration::from_secs(monitor.interval_secs));
                loop {
                    tokio::select! {
                        _ = rx.changed() => {
                            if *rx.borrow() { break; }
                        }
                        _ = ticker.tick() => {
                            let outcome = check_tcp(&monitor).await;
                            tracing::debug!(monitor = %monitor.id, ok = outcome.ok, latency_ms = ?outcome.latency_ms, "tcp check complete");
                            match engine.storage.record_check(&outcome, monitor.failures_before_alert) {
                                Ok(tr) => engine.dispatch_transition(tr).await,
                                Err(e) => tracing::error!(monitor = %monitor.id, error = %e, "failed to persist tcp check"),
                            }
                        }
                    }
                }
            }));
        }

        if !self.config.heartbeat.is_empty() {
            let engine = Arc::clone(self);
            let heartbeats = self.config.heartbeat.clone();
            let mut rx = shutdown.clone();
            handles.push(tokio::spawn(async move {
                let mut ticker = tokio::time::interval(Duration::from_secs(5));
                loop {
                    tokio::select! {
                        _ = rx.changed() => {
                            if *rx.borrow() { break; }
                        }
                        _ = ticker.tick() => {
                            let now = Utc::now();
                            for hb in &heartbeats {
                                match engine.storage.evaluate_heartbeat_deadline(&hb.id, hb.period_secs, hb.grace_secs, now) {
                                    Ok(tr) => engine.dispatch_transition(tr).await,
                                    Err(e) => tracing::error!(monitor = %hb.id, error = %e, "failed to evaluate heartbeat"),
                                }
                            }
                        }
                    }
                }
            }));
        }

        // Periodic SQLite retention cleanup (keep 30 days of check history)
        {
            let engine = Arc::clone(self);
            let mut rx = shutdown.clone();
            handles.push(tokio::spawn(async move {
                let mut ticker = tokio::time::interval(Duration::from_secs(3600));
                loop {
                    tokio::select! {
                        _ = rx.changed() => {
                            if *rx.borrow() { break; }
                        }
                        _ = ticker.tick() => {
                            match engine.storage.prune_old_checks(30, Utc::now()) {
                                Ok(n) if n > 0 => tracing::info!(deleted = n, "pruned old check results"),
                                Ok(_) => {}
                                Err(e) => tracing::warn!(error = %e, "failed to prune old check results"),
                            }
                        }
                    }
                }
            }));
        }

        handles
    }
}
