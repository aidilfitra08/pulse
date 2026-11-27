use crate::engine::MonitorEngine;
use crate::models::MonitorState;
use crate::storage::Storage;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use chrono::Utc;
use serde_json::json;
use std::fmt::Write as _;
use std::sync::Arc;

#[derive(Clone)]
pub struct AppState {
    pub storage: Storage,
    pub engine: Arc<MonitorEngine>,
    pub auth_token: Option<String>,
}

pub fn build_router(state: AppState) -> Router {
    Router::new()
        .route("/healthz", get(healthz))
        .route("/metrics", get(handle_metrics))
        .route("/ping/{id}", post(handle_ping).get(handle_ping))
        .route("/api/status", get(handle_status))
        .route("/api/status/{id}", get(handle_monitor_detail))
        .with_state(state)
}

async fn healthz() -> impl IntoResponse {
    (StatusCode::OK, Json(json!({ "status": "ok" })))
}

fn is_authorized(headers: &HeaderMap, expected: &Option<String>) -> bool {
    let Some(token) = expected.as_deref().filter(|t| !t.is_empty()) else {
        return true;
    };
    let provided = headers
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "));

    provided == Some(token)
}

fn unauthorized_response() -> Response {
    (
        StatusCode::UNAUTHORIZED,
        Json(json!({ "error": "unauthorized" })),
    )
        .into_response()
}

async fn handle_ping(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    if !is_authorized(&headers, &state.auth_token) {
        return unauthorized_response();
    }

    let now = Utc::now();
    match state.storage.record_heartbeat_ping(&id, now) {
        Ok(Some(transition)) => {
            state.engine.dispatch_transition(transition).await;
            (
                StatusCode::OK,
                Json(json!({
                    "ok": true,
                    "monitor_id": id,
                    "received_at": now.to_rfc3339(),
                })),
            )
                .into_response()
        }
        Ok(None) => (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": format!("unknown heartbeat monitor '{}'", id) })),
        )
            .into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": e.to_string() })),
        )
            .into_response(),
    }
}

async fn handle_status(State(state): State<AppState>, headers: HeaderMap) -> Response {
    if !is_authorized(&headers, &state.auth_token) {
        return unauthorized_response();
    }

    match state.storage.status_summary(Utc::now()) {
        Ok(summary) => (StatusCode::OK, Json(summary)).into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": e.to_string() })),
        )
            .into_response(),
    }
}

async fn handle_monitor_detail(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    if !is_authorized(&headers, &state.auth_token) {
        return unauthorized_response();
    }

    match state.storage.monitor_detail(&id, Utc::now()) {
        Ok(Some(detail)) => (StatusCode::OK, Json(detail)).into_response(),
        Ok(None) => (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": format!("unknown monitor '{}'", id) })),
        )
            .into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": e.to_string() })),
        )
            .into_response(),
    }
}

fn escape_prom_label(s: &str) -> String {
    s.replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}

/// Prometheus text exposition format (`GET /metrics`) for Grafana / Prometheus scraping.
async fn handle_metrics(State(state): State<AppState>, headers: HeaderMap) -> Response {
    if !is_authorized(&headers, &state.auth_token) {
        return unauthorized_response();
    }

    let summary = match state.storage.status_summary(Utc::now()) {
        Ok(s) => s,
        Err(e) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "error": e.to_string() })),
            )
                .into_response();
        }
    };

    let mut out = String::new();
    let _ = writeln!(out, "# HELP pulse_monitors_total Total configured monitors.");
    let _ = writeln!(out, "# TYPE pulse_monitors_total gauge");
    let _ = writeln!(out, "pulse_monitors_total {}", summary.total);

    let _ = writeln!(out, "# HELP pulse_monitors_down Number of monitors currently down.");
    let _ = writeln!(out, "# TYPE pulse_monitors_down gauge");
    let _ = writeln!(out, "pulse_monitors_down {}", summary.down);

    let _ = writeln!(out, "# HELP pulse_monitor_up Monitor health (1 = up, 0 = not up).");
    let _ = writeln!(out, "# TYPE pulse_monitor_up gauge");
    for m in &summary.monitors {
        let val = if m.state == MonitorState::Up { 1 } else { 0 };
        let _ = writeln!(
            out,
            "pulse_monitor_up{{id=\"{}\",name=\"{}\",kind=\"{}\"}} {}",
            escape_prom_label(&m.id),
            escape_prom_label(&m.name),
            m.kind,
            val
        );
    }

    let _ = writeln!(out, "# HELP pulse_monitor_latency_ms Last recorded check latency in milliseconds.");
    let _ = writeln!(out, "# TYPE pulse_monitor_latency_ms gauge");
    for m in &summary.monitors {
        if let Some(ms) = m.last_latency_ms {
            let _ = writeln!(
                out,
                "pulse_monitor_latency_ms{{id=\"{}\",name=\"{}\",kind=\"{}\"}} {}",
                escape_prom_label(&m.id),
                escape_prom_label(&m.name),
                m.kind,
                ms
            );
        }
    }

    let _ = writeln!(out, "# HELP pulse_monitor_uptime_24h_pct Rolling 24h uptime percentage.");
    let _ = writeln!(out, "# TYPE pulse_monitor_uptime_24h_pct gauge");
    for m in &summary.monitors {
        if let Some(pct) = m.uptime_24h_pct {
            let _ = writeln!(
                out,
                "pulse_monitor_uptime_24h_pct{{id=\"{}\",name=\"{}\",kind=\"{}\"}} {:.2}",
                escape_prom_label(&m.id),
                escape_prom_label(&m.name),
                m.kind,
                pct
            );
        }
    }

    (
        StatusCode::OK,
        [(
            header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        out,
    )
        .into_response()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::AppConfig;
    use crate::notifier::NoopNotifier;
    use axum::body::Body;
    use axum::http::Request;
    use std::collections::HashMap;
    use tower::ServiceExt;

    fn test_app(auth_token: Option<String>) -> Router {
        let cfg = AppConfig::parse_str_with_env(
            r#"
[[heartbeat]]
id = "nightly-agent"
name = "Nightly Agent"
period_secs = 60
"#,
            &HashMap::new(),
        )
        .unwrap();
        let storage = Storage::open_in_memory().unwrap();
        storage.sync_config(&cfg).unwrap();
        let engine = Arc::new(MonitorEngine::new(
            cfg,
            storage.clone(),
            Arc::new(NoopNotifier),
        ));
        build_router(AppState {
            storage,
            engine,
            auth_token,
        })
    }

    #[tokio::test]
    async fn ping_updates_heartbeat_and_status_returns_up() {
        let app = test_app(None);

        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/ping/nightly-agent")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);

        let status_resp = app
            .oneshot(
                Request::builder()
                    .uri("/api/status")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(status_resp.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn bearer_auth_protects_api_but_allows_healthz() {
        let app = test_app(Some("secret-token".into()));

        let health = app
            .clone()
            .oneshot(Request::builder().uri("/healthz").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(health.status(), StatusCode::OK);

        let unauth = app
            .clone()
            .oneshot(Request::builder().uri("/api/status").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);

        let authed = app
            .oneshot(
                Request::builder()
                    .uri("/api/status")
                    .header("Authorization", "Bearer secret-token")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(authed.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn metrics_endpoint_exposes_prometheus_format() {
        let app = test_app(None);
        let _ = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/ping/nightly-agent")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        let resp = app
            .oneshot(
                Request::builder()
                    .uri("/metrics")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = axum::body::to_bytes(resp.into_body(), 1024 * 64)
            .await
            .unwrap();
        let text = String::from_utf8(body.to_vec()).unwrap();
        assert!(text.contains("pulse_monitors_total 1"));
        assert!(text.contains("pulse_monitor_up{id=\"nightly-agent\",name=\"Nightly Agent\",kind=\"heartbeat\"} 1"));
    }
}
