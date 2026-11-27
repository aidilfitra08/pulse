pub mod telegram;

use anyhow::Result;
use async_trait::async_trait;

#[derive(Debug, Clone)]
pub enum AlertEvent {
    Down {
        monitor_id: String,
        monitor_name: String,
        cause: String,
    },
    Recovered {
        monitor_id: String,
        monitor_name: String,
        downtime_secs: i64,
    },
    Test {
        message: String,
    },
}

impl AlertEvent {
    pub fn format_text(&self) -> String {
        match self {
            Self::Down {
                monitor_id,
                monitor_name,
                cause,
            } => format!(
                "[DOWN] {} ({})\nCause: {}",
                monitor_name, monitor_id, cause
            ),
            Self::Recovered {
                monitor_id,
                monitor_name,
                downtime_secs,
            } => format!(
                "[RECOVERED] {} ({})\nDowntime: {}s",
                monitor_name, monitor_id, downtime_secs
            ),
            Self::Test { message } => format!("[PULSE TEST] {}", message),
        }
    }
}

#[async_trait]
pub trait Notifier: Send + Sync {
    async fn send(&self, event: &AlertEvent) -> Result<()>;
}

/// No-op notifier used when `[telegram]` is not configured in `pulse.toml`.
pub struct NoopNotifier;

#[async_trait]
impl Notifier for NoopNotifier {
    async fn send(&self, event: &AlertEvent) -> Result<()> {
        tracing::info!(alert = %event.format_text(), "no notifier configured; alert logged only");
        Ok(())
    }
}
