use crate::config::HttpMonitorConfig;
use crate::models::CheckOutcome;
use chrono::Utc;
use std::time::{Duration, Instant};

pub async fn check_http(client: &reqwest::Client, cfg: &HttpMonitorConfig) -> CheckOutcome {
    let start = Instant::now();
    let res = client
        .get(&cfg.url)
        .timeout(Duration::from_secs(cfg.timeout_secs))
        .send()
        .await;

    let latency_ms = start.elapsed().as_millis() as u64;
    let checked_at = Utc::now();

    match res {
        Ok(resp) => {
            let status = resp.status().as_u16();
            if status != cfg.expected_status {
                return CheckOutcome {
                    monitor_id: cfg.id.clone(),
                    ok: false,
                    latency_ms: Some(latency_ms),
                    error: Some(format!(
                        "unexpected HTTP status: got {}, expected {}",
                        status, cfg.expected_status
                    )),
                    checked_at,
                };
            }

            if let Some(expected_body) = &cfg.expected_body {
                match resp.text().await {
                    Ok(body) => {
                        if !body.contains(expected_body) {
                            return CheckOutcome {
                                monitor_id: cfg.id.clone(),
                                ok: false,
                                latency_ms: Some(latency_ms),
                                error: Some(format!(
                                    "response body missing expected substring '{}'",
                                    expected_body
                                )),
                                checked_at,
                            };
                        }
                    }
                    Err(e) => {
                        return CheckOutcome {
                            monitor_id: cfg.id.clone(),
                            ok: false,
                            latency_ms: Some(latency_ms),
                            error: Some(format!("failed to read response body: {}", e)),
                            checked_at,
                        };
                    }
                }
            }

            CheckOutcome {
                monitor_id: cfg.id.clone(),
                ok: true,
                latency_ms: Some(latency_ms),
                error: None,
                checked_at,
            }
        }
        Err(e) => CheckOutcome {
            monitor_id: cfg.id.clone(),
            ok: false,
            latency_ms: Some(latency_ms),
            error: Some(e.to_string()),
            checked_at,
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{Router, routing::get};
    use tokio::net::TcpListener;

    async fn spawn_mock_server() -> String {
        let app = Router::new()
            .route("/ok", get(|| async { "service is ok" }))
            .route(
                "/fail",
                get(|| async { (axum::http::StatusCode::INTERNAL_SERVER_ERROR, "boom") }),
            );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        format!("http://{}", addr)
    }

    #[tokio::test]
    async fn http_check_succeeds_and_matches_body() {
        let base = spawn_mock_server().await;
        let client = reqwest::Client::new();
        let cfg = HttpMonitorConfig {
            id: "mock-ok".into(),
            name: "Mock OK".into(),
            url: format!("{}/ok", base),
            interval_secs: 30,
            timeout_secs: 5,
            expected_status: 200,
            expected_body: Some("is ok".into()),
            failures_before_alert: 2,
        };
        let outcome = check_http(&client, &cfg).await;
        assert!(outcome.ok, "expected ok, got error: {:?}", outcome.error);
        assert!(outcome.latency_ms.is_some());
    }

    #[tokio::test]
    async fn http_check_fails_on_wrong_status() {
        let base = spawn_mock_server().await;
        let client = reqwest::Client::new();
        let cfg = HttpMonitorConfig {
            id: "mock-fail".into(),
            name: "Mock Fail".into(),
            url: format!("{}/fail", base),
            interval_secs: 30,
            timeout_secs: 5,
            expected_status: 200,
            expected_body: None,
            failures_before_alert: 2,
        };
        let outcome = check_http(&client, &cfg).await;
        assert!(!outcome.ok);
        assert!(outcome.error.unwrap().contains("500"));
    }
}
