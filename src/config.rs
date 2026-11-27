use serde::Deserialize;
use std::collections::{HashMap, HashSet};
use std::path::Path;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum ConfigError {
    #[error("failed to read config file '{path}': {source}")]
    Io {
        path: String,
        #[source]
        source: std::io::Error,
    },
    #[error("missing required environment variable '{0}' referenced in config")]
    MissingEnvVar(String),
    #[error("invalid TOML config: {0}")]
    Parse(#[from] toml::de::Error),
    #[error("invalid config: {0}")]
    Validation(String),
}

#[derive(Debug, Clone, Deserialize)]
pub struct AppConfig {
    #[serde(default)]
    pub server: ServerConfig,
    pub telegram: Option<TelegramConfig>,
    #[serde(default)]
    pub http: Vec<HttpMonitorConfig>,
    #[serde(default)]
    pub tcp: Vec<TcpMonitorConfig>,
    #[serde(default)]
    pub heartbeat: Vec<HeartbeatMonitorConfig>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ServerConfig {
    #[serde(default = "default_bind")]
    pub bind: String,
    #[serde(default = "default_db_path")]
    pub db_path: String,
    pub auth_token: Option<String>,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            bind: default_bind(),
            db_path: default_db_path(),
            auth_token: None,
        }
    }
}

fn default_bind() -> String {
    "127.0.0.1:8080".to_string()
}

fn default_db_path() -> String {
    "pulse.db".to_string()
}

fn default_failures_before_alert() -> u32 {
    2
}

fn default_expected_status() -> u16 {
    200
}

fn default_grace_secs() -> u64 {
    300
}

#[derive(Debug, Clone, Deserialize)]
pub struct TelegramConfig {
    pub bot_token: String,
    pub chat_id: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct HttpMonitorConfig {
    pub id: String,
    pub name: String,
    pub url: String,
    pub interval_secs: u64,
    pub timeout_secs: u64,
    #[serde(default = "default_expected_status")]
    pub expected_status: u16,
    pub expected_body: Option<String>,
    #[serde(default = "default_failures_before_alert")]
    pub failures_before_alert: u32,
}

#[derive(Debug, Clone, Deserialize)]
pub struct TcpMonitorConfig {
    pub id: String,
    pub name: String,
    pub host: String,
    pub port: u16,
    pub interval_secs: u64,
    pub timeout_secs: u64,
    #[serde(default = "default_failures_before_alert")]
    pub failures_before_alert: u32,
}

#[derive(Debug, Clone, Deserialize)]
pub struct HeartbeatMonitorConfig {
    pub id: String,
    pub name: String,
    pub period_secs: u64,
    #[serde(default = "default_grace_secs")]
    pub grace_secs: u64,
}

impl AppConfig {
    pub fn load_from_path(path: &Path) -> Result<Self, ConfigError> {
        let raw = std::fs::read_to_string(path).map_err(|source| ConfigError::Io {
            path: path.display().to_string(),
            source,
        })?;
        let env: HashMap<String, String> = std::env::vars().collect();
        Self::parse_str_with_env(&raw, &env)
    }

    pub fn parse_str_with_env(
        raw: &str,
        env: &HashMap<String, String>,
    ) -> Result<Self, ConfigError> {
        let expanded = expand_env_vars(raw, env)?;
        let config: AppConfig = toml::from_str(&expanded)?;
        config.validate()?;
        Ok(config)
    }

    pub fn validate(&self) -> Result<(), ConfigError> {
        let mut seen_ids = HashSet::new();

        if self.http.is_empty() && self.tcp.is_empty() && self.heartbeat.is_empty() {
            return Err(ConfigError::Validation(
                "at least one monitor (http, tcp, or heartbeat) must be configured".to_string(),
            ));
        }

        if let Some(tg) = &self.telegram
            && (tg.bot_token.trim().is_empty() || tg.chat_id.trim().is_empty())
        {
            return Err(ConfigError::Validation(
                "telegram.bot_token and telegram.chat_id must be non-empty".to_string(),
            ));
        }

        for m in &self.http {
            validate_id(&m.id, &mut seen_ids)?;
            validate_timing(&m.id, m.interval_secs, m.timeout_secs)?;
            if m.failures_before_alert == 0 {
                return Err(ConfigError::Validation(format!(
                    "monitor '{}': failures_before_alert must be >= 1",
                    m.id
                )));
            }
            if !(m.url.starts_with("http://") || m.url.starts_with("https://")) {
                return Err(ConfigError::Validation(format!(
                    "monitor '{}': url must start with http:// or https://",
                    m.id
                )));
            }
        }

        for m in &self.tcp {
            validate_id(&m.id, &mut seen_ids)?;
            validate_timing(&m.id, m.interval_secs, m.timeout_secs)?;
            if m.failures_before_alert == 0 {
                return Err(ConfigError::Validation(format!(
                    "monitor '{}': failures_before_alert must be >= 1",
                    m.id
                )));
            }
            if m.host.trim().is_empty() || m.port == 0 {
                return Err(ConfigError::Validation(format!(
                    "monitor '{}': host must be non-empty and port > 0",
                    m.id
                )));
            }
        }

        for m in &self.heartbeat {
            validate_id(&m.id, &mut seen_ids)?;
            if m.period_secs < 10 {
                return Err(ConfigError::Validation(format!(
                    "heartbeat '{}': period_secs must be >= 10",
                    m.id
                )));
            }
        }

        Ok(())
    }
}

fn validate_id(id: &str, seen: &mut HashSet<String>) -> Result<(), ConfigError> {
    let valid = !id.is_empty()
        && id
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-');
    if !valid {
        return Err(ConfigError::Validation(format!(
            "monitor id '{}' must be non-empty kebab-case ([a-z0-9-]+)",
            id
        )));
    }
    if !seen.insert(id.to_string()) {
        return Err(ConfigError::Validation(format!(
            "duplicate monitor id '{}'",
            id
        )));
    }
    Ok(())
}

fn validate_timing(id: &str, interval_secs: u64, timeout_secs: u64) -> Result<(), ConfigError> {
    if interval_secs < 5 {
        return Err(ConfigError::Validation(format!(
            "monitor '{}': interval_secs must be >= 5",
            id
        )));
    }
    if timeout_secs < 1 {
        return Err(ConfigError::Validation(format!(
            "monitor '{}': timeout_secs must be >= 1",
            id
        )));
    }
    if timeout_secs >= interval_secs {
        return Err(ConfigError::Validation(format!(
            "monitor '{}': timeout_secs ({}) must be < interval_secs ({})",
            id, timeout_secs, interval_secs
        )));
    }
    Ok(())
}

/// Expands `${VAR_NAME}` placeholders in non-comment text.
/// Lines whose first non-whitespace character is `#` are left untouched so commented examples don't fail.
pub fn expand_env_vars(raw: &str, env: &HashMap<String, String>) -> Result<String, ConfigError> {
    let mut out = String::with_capacity(raw.len());
    for line in raw.split_inclusive('\n') {
        if line.trim_start().starts_with('#') {
            out.push_str(line);
            continue;
        }
        let mut rest = line;
        while let Some(start) = rest.find("${") {
            out.push_str(&rest[..start]);
            let after_open = &rest[start + 2..];
            let Some(end) = after_open.find('}') else {
                out.push_str(&rest[start..]);
                rest = "";
                break;
            };
            let var_name = &after_open[..end];
            let value = env
                .get(var_name)
                .ok_or_else(|| ConfigError::MissingEnvVar(var_name.to_string()))?;
            out.push_str(value);
            rest = &after_open[end + 1..];
        }
        out.push_str(rest);
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_env() -> HashMap<String, String> {
        HashMap::from([
            ("TELEGRAM_BOT_TOKEN".to_string(), "123:abc".to_string()),
            ("TELEGRAM_CHAT_ID".to_string(), "99999".to_string()),
        ])
    }

    #[test]
    fn parses_valid_config_with_env_expansion() {
        let toml = r#"
[server]
bind = "127.0.0.1:9090"
db_path = "test.db"

[telegram]
bot_token = "${TELEGRAM_BOT_TOKEN}"
chat_id = "${TELEGRAM_CHAT_ID}"

[[http]]
id = "api-health"
name = "API"
url = "https://example.com/health"
interval_secs = 30
timeout_secs = 5

[[tcp]]
id = "pg-local"
name = "Postgres"
host = "127.0.0.1"
port = 5432
interval_secs = 30
timeout_secs = 3

[[heartbeat]]
id = "nightly-agent"
name = "Nightly Agent"
period_secs = 3600
"#;
        let cfg = AppConfig::parse_str_with_env(toml, &sample_env()).unwrap();
        assert_eq!(cfg.server.bind, "127.0.0.1:9090");
        assert_eq!(cfg.telegram.as_ref().unwrap().bot_token, "123:abc");
        assert_eq!(cfg.http.len(), 1);
        assert_eq!(cfg.tcp.len(), 1);
        assert_eq!(cfg.heartbeat.len(), 1);
    }

    #[test]
    fn ignores_env_placeholders_in_comments() {
        let toml = r#"
# auth_token = "${MISSING_COMMENT_VAR}"
[[heartbeat]]
id = "agent-job"
name = "Agent Job"
period_secs = 60
"#;
        let cfg = AppConfig::parse_str_with_env(toml, &HashMap::new()).unwrap();
        assert_eq!(cfg.heartbeat.len(), 1);
    }

    #[test]
    fn fails_on_missing_env_var() {
        let toml = r#"
[telegram]
bot_token = "${MISSING_TOKEN}"
chat_id = "123"

[[heartbeat]]
id = "agent-job"
name = "Agent Job"
period_secs = 60
"#;
        let err = AppConfig::parse_str_with_env(toml, &HashMap::new()).unwrap_err();
        assert!(matches!(err, ConfigError::MissingEnvVar(v) if v == "MISSING_TOKEN"));
    }

    #[test]
    fn rejects_duplicate_monitor_ids() {
        let toml = r#"
[[http]]
id = "dup-id"
name = "One"
url = "https://example.com"
interval_secs = 30
timeout_secs = 5

[[heartbeat]]
id = "dup-id"
name = "Two"
period_secs = 60
"#;
        let err = AppConfig::parse_str_with_env(toml, &HashMap::new()).unwrap_err();
        assert!(err.to_string().contains("duplicate monitor id"));
    }

    #[test]
    fn rejects_timeout_ge_interval() {
        let toml = r#"
[[http]]
id = "bad-timing"
name = "Bad"
url = "https://example.com"
interval_secs = 10
timeout_secs = 10
"#;
        let err = AppConfig::parse_str_with_env(toml, &HashMap::new()).unwrap_err();
        assert!(err.to_string().contains("timeout_secs"));
    }
}
