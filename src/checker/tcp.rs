use crate::config::TcpMonitorConfig;
use crate::models::CheckOutcome;
use chrono::Utc;
use std::time::{Duration, Instant};
use tokio::net::TcpStream;

pub async fn check_tcp(cfg: &TcpMonitorConfig) -> CheckOutcome {
    let addr = format!("{}:{}", cfg.host, cfg.port);
    let start = Instant::now();
    let res = tokio::time::timeout(Duration::from_secs(cfg.timeout_secs), TcpStream::connect(&addr))
        .await;
    let latency_ms = start.elapsed().as_millis() as u64;
    let checked_at = Utc::now();

    match res {
        Ok(Ok(_stream)) => CheckOutcome {
            monitor_id: cfg.id.clone(),
            ok: true,
            latency_ms: Some(latency_ms),
            error: None,
            checked_at,
        },
        Ok(Err(e)) => CheckOutcome {
            monitor_id: cfg.id.clone(),
            ok: false,
            latency_ms: Some(latency_ms),
            error: Some(format!("tcp connect failed ({}): {}", addr, e)),
            checked_at,
        },
        Err(_) => CheckOutcome {
            monitor_id: cfg.id.clone(),
            ok: false,
            latency_ms: Some(latency_ms),
            error: Some(format!("tcp connect timed out after {}s", cfg.timeout_secs)),
            checked_at,
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::TcpListener;

    #[tokio::test]
    async fn tcp_check_succeeds_against_open_port() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            let _ = listener.accept().await;
        });

        let cfg = TcpMonitorConfig {
            id: "tcp-ok".into(),
            name: "TCP OK".into(),
            host: "127.0.0.1".into(),
            port,
            interval_secs: 30,
            timeout_secs: 3,
            failures_before_alert: 2,
        };
        let outcome = check_tcp(&cfg).await;
        assert!(outcome.ok, "expected ok, got {:?}", outcome.error);
    }
}
