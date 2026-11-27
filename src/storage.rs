use crate::config::AppConfig;
use crate::models::{
    CheckOutcome, IncidentRecord, MonitorDetail, MonitorKind, MonitorSnapshot, MonitorState,
    StatusSummary,
};
use anyhow::{Context, Result};
use chrono::{DateTime, Duration, Utc};
use rusqlite::{Connection, OptionalExtension, params};
use std::path::Path;
use std::sync::{Arc, Mutex};

#[derive(Debug, Clone)]
pub enum StateTransition {
    None,
    WentDown {
        monitor_id: String,
        cause: String,
    },
    Recovered {
        monitor_id: String,
        downtime_secs: i64,
    },
}

#[derive(Clone)]
pub struct Storage {
    conn: Arc<Mutex<Connection>>,
}

struct MonitorRow {
    id: String,
    name: String,
    kind: String,
    state: String,
    failures: u32,
    checked: Option<String>,
    ping: Option<String>,
    latency: Option<i64>,
    err: Option<String>,
}

impl Storage {
    pub fn open(path: &Path) -> Result<Self> {
        let conn = Connection::open(path)
            .with_context(|| format!("failed to open SQLite database at {}", path.display()))?;
        Self::init(conn)
    }

    pub fn open_in_memory() -> Result<Self> {
        let conn = Connection::open_in_memory().context("failed to open in-memory SQLite")?;
        Self::init(conn)
    }

    fn init(conn: Connection) -> Result<Self> {
        conn.execute_batch(
            r#"
            PRAGMA journal_mode = WAL;
            PRAGMA foreign_keys = ON;
            PRAGMA busy_timeout = 5000;

            CREATE TABLE IF NOT EXISTS monitors (
                id TEXT PRIMARY KEY,
                name TEXT NOT NULL,
                kind TEXT NOT NULL,
                state TEXT NOT NULL DEFAULT 'unknown',
                consecutive_failures INTEGER NOT NULL DEFAULT 0,
                last_checked_at TEXT,
                last_ping_at TEXT,
                last_latency_ms INTEGER,
                last_error TEXT
            );

            CREATE TABLE IF NOT EXISTS check_results (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                monitor_id TEXT NOT NULL,
                ok INTEGER NOT NULL,
                latency_ms INTEGER,
                error TEXT,
                checked_at TEXT NOT NULL
            );

            CREATE INDEX IF NOT EXISTS idx_check_results_monitor_time
                ON check_results (monitor_id, checked_at DESC);

            CREATE TABLE IF NOT EXISTS incidents (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                monitor_id TEXT NOT NULL,
                started_at TEXT NOT NULL,
                resolved_at TEXT,
                cause TEXT NOT NULL
            );

            CREATE INDEX IF NOT EXISTS idx_incidents_monitor_open
                ON incidents (monitor_id, resolved_at);
            "#,
        )
        .context("failed to initialize SQLite schema")?;

        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
        })
    }

    /// Upserts all monitors declared in `pulse.toml` without wiping historical state.
    pub fn sync_config(&self, cfg: &AppConfig) -> Result<()> {
        let conn = self.conn.lock().expect("sqlite mutex poisoned");
        let mut stmt = conn.prepare(
            r#"
            INSERT INTO monitors (id, name, kind, state)
            VALUES (?1, ?2, ?3, 'unknown')
            ON CONFLICT(id) DO UPDATE SET name = excluded.name, kind = excluded.kind
            "#,
        )?;

        for m in &cfg.http {
            stmt.execute(params![m.id, m.name, MonitorKind::Http.to_string()])?;
        }
        for m in &cfg.tcp {
            stmt.execute(params![m.id, m.name, MonitorKind::Tcp.to_string()])?;
        }
        for m in &cfg.heartbeat {
            stmt.execute(params![m.id, m.name, MonitorKind::Heartbeat.to_string()])?;
        }
        Ok(())
    }

    /// Records a check result, updates monitor state, manages incidents, and returns any alert transition.
    pub fn record_check(
        &self,
        outcome: &CheckOutcome,
        failures_before_alert: u32,
    ) -> Result<StateTransition> {
        let mut conn = self.conn.lock().expect("sqlite mutex poisoned");
        let tx = conn.transaction()?;

        let (prev_state_str, prev_failures): (String, u32) = tx.query_row(
            "SELECT state, consecutive_failures FROM monitors WHERE id = ?1",
            params![outcome.monitor_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        let prev_state = MonitorState::from_db(&prev_state_str);

        tx.execute(
            r#"
            INSERT INTO check_results (monitor_id, ok, latency_ms, error, checked_at)
            VALUES (?1, ?2, ?3, ?4, ?5)
            "#,
            params![
                outcome.monitor_id,
                if outcome.ok { 1 } else { 0 },
                outcome.latency_ms.map(|v| v as i64),
                outcome.error,
                outcome.checked_at.to_rfc3339(),
            ],
        )?;

        let (next_state, next_failures, transition) = if outcome.ok {
            let transition = if prev_state == MonitorState::Down {
                let downtime_secs = close_open_incident(&tx, &outcome.monitor_id, outcome.checked_at)?;
                StateTransition::Recovered {
                    monitor_id: outcome.monitor_id.clone(),
                    downtime_secs,
                }
            } else {
                StateTransition::None
            };
            (MonitorState::Up, 0, transition)
        } else {
            let failures = prev_failures.saturating_add(1);
            if failures >= failures_before_alert {
                let transition = if prev_state != MonitorState::Down {
                    let cause = outcome
                        .error
                        .clone()
                        .unwrap_or_else(|| "check failed".to_string());
                    open_incident(&tx, &outcome.monitor_id, outcome.checked_at, &cause)?;
                    StateTransition::WentDown {
                        monitor_id: outcome.monitor_id.clone(),
                        cause,
                    }
                } else {
                    StateTransition::None
                };
                (MonitorState::Down, failures, transition)
            } else {
                (MonitorState::Degraded, failures, StateTransition::None)
            }
        };

        tx.execute(
            r#"
            UPDATE monitors
            SET state = ?2,
                consecutive_failures = ?3,
                last_checked_at = ?4,
                last_latency_ms = ?5,
                last_error = ?6
            WHERE id = ?1
            "#,
            params![
                outcome.monitor_id,
                next_state.as_str(),
                next_failures,
                outcome.checked_at.to_rfc3339(),
                outcome.latency_ms.map(|v| v as i64),
                outcome.error,
            ],
        )?;

        tx.commit()?;
        Ok(transition)
    }

    /// Records a heartbeat check-in (`POST/GET /ping/:id`) and recovers the monitor if it was down.
    pub fn record_heartbeat_ping(
        &self,
        monitor_id: &str,
        now: DateTime<Utc>,
    ) -> Result<Option<StateTransition>> {
        let mut conn = self.conn.lock().expect("sqlite mutex poisoned");
        let tx = conn.transaction()?;

        let row: Option<(String, String)> = tx
            .query_row(
                "SELECT kind, state FROM monitors WHERE id = ?1",
                params![monitor_id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?;

        let Some((kind, prev_state_str)) = row else {
            return Ok(None);
        };
        if kind != "heartbeat" {
            return Ok(None);
        }

        let prev_state = MonitorState::from_db(&prev_state_str);
        let transition = if prev_state == MonitorState::Down {
            let downtime_secs = close_open_incident(&tx, monitor_id, now)?;
            StateTransition::Recovered {
                monitor_id: monitor_id.to_string(),
                downtime_secs,
            }
        } else {
            StateTransition::None
        };

        tx.execute(
            r#"
            INSERT INTO check_results (monitor_id, ok, latency_ms, error, checked_at)
            VALUES (?1, 1, 0, NULL, ?2)
            "#,
            params![monitor_id, now.to_rfc3339()],
        )?;

        tx.execute(
            r#"
            UPDATE monitors
            SET state = 'up',
                consecutive_failures = 0,
                last_checked_at = ?2,
                last_ping_at = ?2,
                last_latency_ms = 0,
                last_error = NULL
            WHERE id = ?1
            "#,
            params![monitor_id, now.to_rfc3339()],
        )?;

        tx.commit()?;
        Ok(Some(transition))
    }

    /// Evaluates whether a heartbeat monitor has exceeded `period_secs + grace_secs`.
    pub fn evaluate_heartbeat_deadline(
        &self,
        monitor_id: &str,
        period_secs: u64,
        grace_secs: u64,
        now: DateTime<Utc>,
    ) -> Result<StateTransition> {
        let mut conn = self.conn.lock().expect("sqlite mutex poisoned");
        let tx = conn.transaction()?;

        let (state_str, last_ping_str): (String, Option<String>) = tx.query_row(
            "SELECT state, last_ping_at FROM monitors WHERE id = ?1",
            params![monitor_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;

        let Some(last_ping_str) = last_ping_str else {
            return Ok(StateTransition::None);
        };
        let last_ping = DateTime::parse_from_rfc3339(&last_ping_str)?.with_timezone(&Utc);
        let allowed = Duration::seconds((period_secs + grace_secs) as i64);

        if now - last_ping <= allowed {
            return Ok(StateTransition::None);
        }

        let prev_state = MonitorState::from_db(&state_str);
        if prev_state == MonitorState::Down {
            return Ok(StateTransition::None);
        }

        let overdue_secs = (now - last_ping - allowed).num_seconds().max(0);
        let cause = format!(
            "heartbeat missed (last ping {}, overdue by {}s)",
            last_ping.to_rfc3339(),
            overdue_secs
        );
        open_incident(&tx, monitor_id, now, &cause)?;

        tx.execute(
            r#"
            INSERT INTO check_results (monitor_id, ok, latency_ms, error, checked_at)
            VALUES (?1, 0, NULL, ?2, ?3)
            "#,
            params![monitor_id, cause, now.to_rfc3339()],
        )?;

        tx.execute(
            r#"
            UPDATE monitors
            SET state = 'down',
                consecutive_failures = consecutive_failures + 1,
                last_checked_at = ?2,
                last_error = ?3
            WHERE id = ?1
            "#,
            params![monitor_id, now.to_rfc3339(), cause],
        )?;

        tx.commit()?;
        Ok(StateTransition::WentDown {
            monitor_id: monitor_id.to_string(),
            cause,
        })
    }

    pub fn status_summary(&self, now: DateTime<Utc>) -> Result<StatusSummary> {
        let conn = self.conn.lock().expect("sqlite mutex poisoned");
        let mut stmt = conn.prepare(
            r#"
            SELECT id, name, kind, state, consecutive_failures,
                   last_checked_at, last_ping_at, last_latency_ms, last_error
            FROM monitors
            ORDER BY id ASC
            "#,
        )?;

        let rows = stmt.query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, String>(3)?,
                row.get::<_, u32>(4)?,
                row.get::<_, Option<String>>(5)?,
                row.get::<_, Option<String>>(6)?,
                row.get::<_, Option<i64>>(7)?,
                row.get::<_, Option<String>>(8)?,
            ))
        })?;

        let mut monitors = Vec::new();
        for row in rows {
            let (id, name, kind_str, state_str, failures, checked, ping, latency, err) = row?;
            let uptime_24h_pct = compute_uptime_24h(&conn, &id, now)?;
            monitors.push(MonitorSnapshot {
                id,
                name,
                kind: parse_kind(&kind_str),
                state: MonitorState::from_db(&state_str),
                consecutive_failures: failures,
                last_checked_at: parse_opt_dt(checked)?,
                last_ping_at: parse_opt_dt(ping)?,
                last_latency_ms: latency.map(|v| v.max(0) as u64),
                last_error: err,
                uptime_24h_pct,
            });
        }

        let up = monitors.iter().filter(|m| m.state == MonitorState::Up).count();
        let degraded = monitors
            .iter()
            .filter(|m| m.state == MonitorState::Degraded)
            .count();
        let down = monitors
            .iter()
            .filter(|m| m.state == MonitorState::Down)
            .count();
        let unknown = monitors
            .iter()
            .filter(|m| m.state == MonitorState::Unknown)
            .count();

        Ok(StatusSummary {
            generated_at: now,
            total: monitors.len(),
            up,
            degraded,
            down,
            unknown,
            monitors,
        })
    }

    pub fn monitor_detail(&self, id: &str, now: DateTime<Utc>) -> Result<Option<MonitorDetail>> {
        let conn = self.conn.lock().expect("sqlite mutex poisoned");
        let row: Option<MonitorRow> = conn
            .query_row(
                r#"
                SELECT id, name, kind, state, consecutive_failures,
                       last_checked_at, last_ping_at, last_latency_ms, last_error
                FROM monitors WHERE id = ?1
                "#,
                params![id],
                |row| {
                    Ok(MonitorRow {
                        id: row.get(0)?,
                        name: row.get(1)?,
                        kind: row.get(2)?,
                        state: row.get(3)?,
                        failures: row.get(4)?,
                        checked: row.get(5)?,
                        ping: row.get(6)?,
                        latency: row.get(7)?,
                        err: row.get(8)?,
                    })
                },
            )
            .optional()?;

        let Some(row) = row else {
            return Ok(None);
        };

        let monitor = MonitorSnapshot {
            uptime_24h_pct: compute_uptime_24h(&conn, &row.id, now)?,
            id: row.id.clone(),
            name: row.name,
            kind: parse_kind(&row.kind),
            state: MonitorState::from_db(&row.state),
            consecutive_failures: row.failures,
            last_checked_at: parse_opt_dt(row.checked)?,
            last_ping_at: parse_opt_dt(row.ping)?,
            last_latency_ms: row.latency.map(|v| v.max(0) as u64),
            last_error: row.err,
        };
        let id = row.id;

        let mut check_stmt = conn.prepare(
            r#"
            SELECT monitor_id, ok, latency_ms, error, checked_at
            FROM check_results
            WHERE monitor_id = ?1
            ORDER BY id DESC
            LIMIT 20
            "#,
        )?;
        let recent_checks = check_stmt
            .query_map(params![id], |row| {
                let checked_str: String = row.get(4)?;
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, i64>(1)? != 0,
                    row.get::<_, Option<i64>>(2)?,
                    row.get::<_, Option<String>>(3)?,
                    checked_str,
                ))
            })?
            .map(|r| {
                let (monitor_id, ok, latency_ms, error, checked_str) = r?;
                Ok(CheckOutcome {
                    monitor_id,
                    ok,
                    latency_ms: latency_ms.map(|v| v.max(0) as u64),
                    error,
                    checked_at: DateTime::parse_from_rfc3339(&checked_str)?.with_timezone(&Utc),
                })
            })
            .collect::<Result<Vec<_>>>()?;

        let mut inc_stmt = conn.prepare(
            r#"
            SELECT id, monitor_id, started_at, resolved_at, cause
            FROM incidents
            WHERE monitor_id = ?1
            ORDER BY id DESC
            LIMIT 20
            "#,
        )?;
        let recent_incidents = inc_stmt
            .query_map(params![id], |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, Option<String>>(3)?,
                    row.get::<_, String>(4)?,
                ))
            })?
            .map(|r| {
                let (inc_id, monitor_id, started_str, resolved_str, cause) = r?;
                Ok(IncidentRecord {
                    id: inc_id,
                    monitor_id,
                    started_at: DateTime::parse_from_rfc3339(&started_str)?.with_timezone(&Utc),
                    resolved_at: parse_opt_dt(resolved_str)?,
                    cause,
                })
            })
            .collect::<Result<Vec<_>>>()?;

        Ok(Some(MonitorDetail {
            monitor,
            recent_checks,
            recent_incidents,
        }))
    }

    /// Deletes check_results older than `retention_days` so SQLite stays compact on long-running VPS deploys.
    pub fn prune_old_checks(&self, retention_days: i64, now: DateTime<Utc>) -> Result<usize> {
        let cutoff = (now - Duration::days(retention_days)).to_rfc3339();
        let conn = self.conn.lock().expect("sqlite mutex poisoned");
        let deleted = conn.execute(
            "DELETE FROM check_results WHERE checked_at < ?1",
            params![cutoff],
        )?;
        Ok(deleted)
    }
}

fn open_incident(
    tx: &rusqlite::Transaction<'_>,
    monitor_id: &str,
    started_at: DateTime<Utc>,
    cause: &str,
) -> Result<()> {
    tx.execute(
        "INSERT INTO incidents (monitor_id, started_at, cause) VALUES (?1, ?2, ?3)",
        params![monitor_id, started_at.to_rfc3339(), cause],
    )?;
    Ok(())
}

fn close_open_incident(
    tx: &rusqlite::Transaction<'_>,
    monitor_id: &str,
    resolved_at: DateTime<Utc>,
) -> Result<i64> {
    let open: Option<(i64, String)> = tx
        .query_row(
            r#"
            SELECT id, started_at FROM incidents
            WHERE monitor_id = ?1 AND resolved_at IS NULL
            ORDER BY id DESC LIMIT 1
            "#,
            params![monitor_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;

    let Some((inc_id, started_str)) = open else {
        return Ok(0);
    };
    let started_at = DateTime::parse_from_rfc3339(&started_str)?.with_timezone(&Utc);
    tx.execute(
        "UPDATE incidents SET resolved_at = ?2 WHERE id = ?1",
        params![inc_id, resolved_at.to_rfc3339()],
    )?;
    Ok((resolved_at - started_at).num_seconds().max(0))
}

fn compute_uptime_24h(
    conn: &Connection,
    monitor_id: &str,
    now: DateTime<Utc>,
) -> Result<Option<f64>> {
    let since = (now - Duration::hours(24)).to_rfc3339();
    let (total, ok_count): (i64, i64) = conn.query_row(
        r#"
        SELECT COUNT(*), COALESCE(SUM(ok), 0)
        FROM check_results
        WHERE monitor_id = ?1 AND checked_at >= ?2
        "#,
        params![monitor_id, since],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;

    if total == 0 {
        return Ok(None);
    }
    let pct = (ok_count as f64 / total as f64) * 100.0;
    Ok(Some((pct * 100.0).round() / 100.0))
}

fn parse_kind(s: &str) -> MonitorKind {
    match s {
        "http" => MonitorKind::Http,
        "tcp" => MonitorKind::Tcp,
        _ => MonitorKind::Heartbeat,
    }
}

fn parse_opt_dt(s: Option<String>) -> Result<Option<DateTime<Utc>>> {
    match s {
        Some(v) => Ok(Some(DateTime::parse_from_rfc3339(&v)?.with_timezone(&Utc))),
        None => Ok(None),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn test_config() -> AppConfig {
        let raw = r#"
[[http]]
id = "api"
name = "API"
url = "https://example.com"
interval_secs = 30
timeout_secs = 5
failures_before_alert = 2

[[heartbeat]]
id = "nightly"
name = "Nightly Agent"
period_secs = 60
grace_secs = 10
"#;
        AppConfig::parse_str_with_env(raw, &HashMap::new()).unwrap()
    }

    #[test]
    fn deduplicates_alerts_and_recovers_cleanly() {
        let storage = Storage::open_in_memory().unwrap();
        storage.sync_config(&test_config()).unwrap();
        let t0 = Utc::now();

        // Failure 1 -> Degraded (no alert)
        let tr1 = storage
            .record_check(
                &CheckOutcome {
                    monitor_id: "api".into(),
                    ok: false,
                    latency_ms: Some(120),
                    error: Some("500".into()),
                    checked_at: t0,
                },
                2,
            )
            .unwrap();
        assert!(matches!(tr1, StateTransition::None));

        // Failure 2 -> Down (fires WentDown alert)
        let tr2 = storage
            .record_check(
                &CheckOutcome {
                    monitor_id: "api".into(),
                    ok: false,
                    latency_ms: Some(120),
                    error: Some("500".into()),
                    checked_at: t0 + Duration::seconds(30),
                },
                2,
            )
            .unwrap();
        assert!(matches!(tr2, StateTransition::WentDown { .. }));

        // Failure 3 while still down -> no duplicate alert
        let tr3 = storage
            .record_check(
                &CheckOutcome {
                    monitor_id: "api".into(),
                    ok: false,
                    latency_ms: None,
                    error: Some("timeout".into()),
                    checked_at: t0 + Duration::seconds(60),
                },
                2,
            )
            .unwrap();
        assert!(matches!(tr3, StateTransition::None));

        // Recovery -> fires Recovered alert with downtime
        let tr4 = storage
            .record_check(
                &CheckOutcome {
                    monitor_id: "api".into(),
                    ok: true,
                    latency_ms: Some(45),
                    error: None,
                    checked_at: t0 + Duration::seconds(150),
                },
                2,
            )
            .unwrap();
        assert!(matches!(
            tr4,
            StateTransition::Recovered {
                downtime_secs: 120,
                ..
            }
        ));

        let detail = storage
            .monitor_detail("api", t0 + Duration::seconds(150))
            .unwrap()
            .unwrap();
        assert_eq!(detail.monitor.state, MonitorState::Up);
        assert_eq!(detail.monitor.uptime_24h_pct, Some(25.0));
        assert_eq!(detail.recent_incidents.len(), 1);
        assert!(detail.recent_incidents[0].resolved_at.is_some());
    }

    #[test]
    fn heartbeat_triggers_down_when_overdue_and_recovers_on_ping() {
        let storage = Storage::open_in_memory().unwrap();
        storage.sync_config(&test_config()).unwrap();
        let t0 = Utc::now();

        let tr = storage.record_heartbeat_ping("nightly", t0).unwrap().unwrap();
        assert!(matches!(tr, StateTransition::None));

        // Within period + grace (70s) -> still up
        let tr_ok = storage
            .evaluate_heartbeat_deadline("nightly", 60, 10, t0 + Duration::seconds(65))
            .unwrap();
        assert!(matches!(tr_ok, StateTransition::None));

        // Past period + grace -> Down
        let tr_down = storage
            .evaluate_heartbeat_deadline("nightly", 60, 10, t0 + Duration::seconds(85))
            .unwrap();
        assert!(matches!(tr_down, StateTransition::WentDown { .. }));

        // New ping -> Recovered
        let tr_rec = storage
            .record_heartbeat_ping("nightly", t0 + Duration::seconds(120))
            .unwrap()
            .unwrap();
        assert!(matches!(tr_rec, StateTransition::Recovered { .. }));
    }

    #[test]
    fn prunes_old_check_results_beyond_retention() {
        let storage = Storage::open_in_memory().unwrap();
        storage.sync_config(&test_config()).unwrap();
        let now = Utc::now();

        storage
            .record_check(
                &CheckOutcome {
                    monitor_id: "api".into(),
                    ok: true,
                    latency_ms: Some(20),
                    error: None,
                    checked_at: now - Duration::days(40),
                },
                2,
            )
            .unwrap();
        storage
            .record_check(
                &CheckOutcome {
                    monitor_id: "api".into(),
                    ok: true,
                    latency_ms: Some(25),
                    error: None,
                    checked_at: now,
                },
                2,
            )
            .unwrap();

        let deleted = storage.prune_old_checks(30, now).unwrap();
        assert_eq!(deleted, 1);

        let detail = storage.monitor_detail("api", now).unwrap().unwrap();
        assert_eq!(detail.recent_checks.len(), 1);
    }
}
