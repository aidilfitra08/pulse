use crate::config::TelegramConfig;
use crate::notifier::{AlertEvent, Notifier};
use anyhow::{Context, Result, bail};
use async_trait::async_trait;
use serde::Serialize;
use std::time::Duration;

pub struct TelegramNotifier {
    client: reqwest::Client,
    base_url: String,
    bot_token: String,
    chat_id: String,
}

#[derive(Serialize)]
struct SendMessageBody<'a> {
    chat_id: &'a str,
    text: String,
}

impl TelegramNotifier {
    pub fn new(cfg: &TelegramConfig) -> Self {
        Self::with_base_url(cfg, "https://api.telegram.org")
    }

    pub fn with_base_url(cfg: &TelegramConfig, base_url: &str) -> Self {
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .build()
            .expect("failed to construct reqwest client");
        Self {
            client,
            base_url: base_url.trim_end_matches('/').to_string(),
            bot_token: cfg.bot_token.clone(),
            chat_id: cfg.chat_id.clone(),
        }
    }
}

#[async_trait]
impl Notifier for TelegramNotifier {
    async fn send(&self, event: &AlertEvent) -> Result<()> {
        let url = format!("{}/bot{}/sendMessage", self.base_url, self.bot_token);
        let body = SendMessageBody {
            chat_id: &self.chat_id,
            text: event.format_text(),
        };

        let resp = self
            .client
            .post(&url)
            .json(&body)
            .send()
            .await
            .context("failed to send Telegram alert request")?;

        if !resp.status().is_success() {
            let status = resp.status();
            let err_body = resp.text().await.unwrap_or_default();
            bail!("Telegram API returned {}: {}", status, err_body);
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{Json, Router, extract::State, routing::post};
    use serde_json::Value;
    use std::sync::{Arc, Mutex};
    use tokio::net::TcpListener;

    #[tokio::test]
    async fn sends_expected_telegram_payload() {
        let captured: Arc<Mutex<Option<Value>>> = Arc::new(Mutex::new(None));
        let cap_clone = captured.clone();

        let app = Router::new()
            .route(
                "/botTOKEN123/sendMessage",
                post(
                    |State(store): State<Arc<Mutex<Option<Value>>>>, Json(payload): Json<Value>| async move {
                        *store.lock().unwrap() = Some(payload);
                        Json(serde_json::json!({ "ok": true }))
                    },
                ),
            )
            .with_state(cap_clone);

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });

        let notifier = TelegramNotifier::with_base_url(
            &TelegramConfig {
                bot_token: "TOKEN123".into(),
                chat_id: "424242".into(),
            },
            &format!("http://{}", addr),
        );

        notifier
            .send(&AlertEvent::Down {
                monitor_id: "api".into(),
                monitor_name: "Production API".into(),
                cause: "HTTP 503".into(),
            })
            .await
            .unwrap();

        let payload = captured.lock().unwrap().clone().expect("payload captured");
        assert_eq!(payload["chat_id"], "424242");
        assert!(payload["text"].as_str().unwrap().contains("[DOWN] Production API (api)"));
        assert!(payload["text"].as_str().unwrap().contains("HTTP 503"));
    }
}
