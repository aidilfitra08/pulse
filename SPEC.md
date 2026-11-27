# `pulse` v1 Specification

## 1. Purpose
`pulse` is a single-binary, GitOps-configured uptime and cron/agent heartbeat monitor written in Rust. It replaces paid SaaS monitors (UptimeRobot Pro, Better Stack, Cronitor/Healthchecks.io) with a ~10 MB RAM daemon and CLI designed for a Linux VPS and multi-agent AI workflows.

## 2. Non-Goals (v1)
- No web UI / frontend build step (CLI + JSON API only).
- No multi-tenant user accounts or RBAC.
- No Docker, Redis, or external database required (embedded SQLite only).
- Only Telegram alerting in v1 (architected behind a `Notifier` trait for future channels).

## 3. Configuration (`pulse.toml`)
All monitors and settings live in a version-controlled TOML file. Secrets (like `bot_token` or `api_token`) support `${ENV_VAR}` interpolation so `pulse.toml` stays safe to commit to git.

```toml
[server]
bind = "127.0.0.1:8080"
db_path = "pulse.db"
# Optional bearer token for /ping/* and /api/* (supports ${PULSE_TOKEN})
auth_token = "${PULSE_TOKEN}"

[telegram]
bot_token = "${TELEGRAM_BOT_TOKEN}"
chat_id = "${TELEGRAM_CHAT_ID}"

[[http]]
id = "api-health"
name = "Production API"
url = "https://example.com/health"
interval_secs = 60
timeout_secs = 10
expected_status = 200
expected_body = "ok"         # optional substring match
failures_before_alert = 2    # consecutive failures before alerting (default: 2)

[[tcp]]
id = "postgres-local"
name = "Postgres"
host = "127.0.0.1"
port = 5432
interval_secs = 30
timeout_secs = 5
failures_before_alert = 2

[[heartbeat]]
id = "nightly-agent"
name = "Nightly AI Agent"
period_secs = 86400          # expected check-in interval
grace_secs = 300             # extra grace window before alerting
```

### Validation Rules
- Every monitor `id` must be unique across `http`, `tcp`, and `heartbeat` (kebab-case `[a-z0-9-]+`).
- `interval_secs >= 5`, `timeout_secs >= 1`, `timeout_secs < interval_secs`.
- `failures_before_alert >= 1`.
- Missing required `${ENV_VAR}` fails fast at startup with a clear error naming the missing variable.

## 4. Core Behavior

### 4.1 Monitor Types
1. **HTTP/HTTPS (`[[http]]`):** Performs `GET` with configured timeout, records latency (`ms`), HTTP status code, and optional body substring check.
2. **TCP (`[[tcp]]`):** Opens a TCP connection to `host:port` with configured timeout, records latency (`ms`).
3. **Dead-Man's-Switch Heartbeat (`[[heartbeat]]`):**
   - Starts in `pending` until first ping (or immediately tracks from `last_ping_at` stored in SQLite across restarts).
   - External cron job or AI agent calls `POST /ping/{id}` (or `GET /ping/{id}`).
   - Background evaluator marks monitor `down` if `now - last_ping_at > period_secs + grace_secs`.

### 4.2 State Machine & Alerting (No Alert Spam)
- States: `unknown` | `up` | `degraded` (failing, below threshold) | `down`.
- Transition to `down`: after `failures_before_alert` consecutive failures (or heartbeat timeout) → opens an incident in SQLite and sends **one** Telegram `DOWN` alert.
- Transition to `up` (from `down`): closes the incident in SQLite (recording duration) and sends **one** Telegram `RECOVERED` alert.
- Repeated failures while already `down` do NOT spam Telegram.

### 4.3 Embedded SQLite Storage
- WAL mode enabled for safe concurrent reads/writes.
- Tables:
  - `monitors`: latest state, `consecutive_failures`, `last_checked_at`, `last_ping_at`, `last_latency_ms`, `last_error`.
  - `check_results`: bounded rolling history (`id`, `monitor_id`, `status`, `latency_ms`, `error`, `checked_at`) used to compute 24h/7d uptime %.
  - `incidents`: (`id`, `monitor_id`, `started_at`, `resolved_at`, `cause`).

## 5. HTTP API (Axum)
- `POST /ping/:id` and `GET /ping/:id` → records heartbeat check-in (`200 OK` JSON). Returns `404` for unknown heartbeat ID.
- `GET /api/status` → JSON summary of all monitors (state, last latency, 24h uptime %, open incidents).
- `GET /api/status/:id` → detailed JSON for one monitor + recent checks + recent incidents.
- `GET /healthz` → `200 OK` (unauthenticated liveness check for `pulse` itself).
- Optional Bearer token auth (`Authorization: Bearer <token>`) when `server.auth_token` is configured.

## 6. CLI Interface (`clap`)
- `pulse run --config pulse.toml` — Starts scheduler, heartbeat evaluator, and HTTP server with graceful `SIGINT`/`SIGTERM` shutdown.
- `pulse check --config pulse.toml` — Validates `pulse.toml` (syntax, unique IDs, env vars) and exits `0` or non-zero.
- `pulse status [--url http://127.0.0.1:8080] [--json]` — Queries running `pulse` daemon and prints a clean status summary (or raw JSON for AI agents).
- `pulse test-alert --config pulse.toml` — Sends a single test message to Telegram to verify credentials.

## 7. Acceptance Criteria
- Compiles cleanly with `cargo build --release` and zero `cargo clippy` warnings.
- Unit + integration tests pass (`cargo test`) covering:
  - Config parsing, env interpolation, and validation errors.
  - State machine transitions & incident deduplication (no alert spam).
  - HTTP checker (using local mock server), TCP checker (using local `TcpListener`), and Heartbeat deadline evaluator.
  - SQLite persistence across restarts and uptime % calculation.
  - Axum `/ping/:id` and `/api/status` endpoints + Bearer auth.
  - Telegram `Notifier` payload formatting against a mock HTTP server.
