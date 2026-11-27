# `pulse` v1 Implementation Plan

## Architecture & Module Ownership (Exclusive Write Surfaces)

```text
pulse/
├── Cargo.toml
├── pulse.example.toml
├── SPEC.md
├── PLAN.md
└── src/
    ├── main.rs            # Entry point, tracing setup, CLI dispatch
    ├── cli.rs             # clap command definitions (`run`, `check`, `status`, `test-alert`)
    ├── config.rs          # TOML parsing, ${ENV_VAR} expansion, validation
    ├── models.rs          # Shared domain types (MonitorState, CheckOutcome, Incident, StatusDto)
    ├── storage.rs         # SQLite (rusqlite bundled) schema, WAL, state & history queries
    ├── checker/
    │   ├── mod.rs         # CheckResult + runner helpers
    │   ├── http.rs        # HTTP/HTTPS checker (reqwest)
    │   └── tcp.rs         # TCP port checker (tokio::net::TcpStream)
    ├── notifier/
    │   ├── mod.rs         # Notifier trait + AlertEvent
    │   └── telegram.rs    # Telegram Bot API implementation
    ├── engine.rs          # State machine, scheduler loop, heartbeat evaluator, graceful shutdown
    └── server.rs          # Axum HTTP server (/ping/:id, /api/status, /api/status/:id, /healthz)
```

## Key Crates (Lean, Battle-Tested)
- `tokio` (`rt-multi-thread`, `macros`, `net`, `time`, `signal`, `sync`)
- `axum` (HTTP API + heartbeat endpoint)
- `reqwest` (`rustls-tls`, `json` — zero OpenSSL dependency for easy Linux static builds!)
- `rusqlite` (`bundled` — zero system SQLite dependency on Windows or Linux!)
- `clap` (`derive`)
- `serde`, `serde_json`, `toml`
- `chrono` (`serde`)
- `thiserror`, `anyhow`, `tracing`, `tracing-subscriber`

## Ordered Tasks (TDD: Write Failing Tests First)

1. **Task 1 — Scaffold & Domain Models (`Cargo.toml`, `src/models.rs`, `pulse.example.toml`)**
   - Initialize Cargo project with dependencies and shared domain types.
   - Verify `cargo check` passes.

2. **Task 2 — Config Loader & Validator (`src/config.rs`)**
   - Implement TOML parsing, `${ENV_VAR}` interpolation, and strict validation rules.
   - Unit tests for valid configs, duplicate IDs, invalid timeouts, and missing env vars.

3. **Task 3 — SQLite Storage Layer (`src/storage.rs`)**
   - Implement WAL-mode SQLite schema (`monitors`, `check_results`, `incidents`), state transitions, uptime % calculation, and pruning.
   - Unit tests using in-memory / temp SQLite databases.

4. **Task 4 — Checkers (`src/checker/http.rs`, `src/checker/tcp.rs`)** *(can run in parallel with Task 5)*
   - Implement HTTP checker (status, body match, latency, timeout) and TCP checker.
   - Integration tests against local `axum`/`TcpListener` mock servers.

5. **Task 5 — Telegram Notifier (`src/notifier/mod.rs`, `src/notifier/telegram.rs`)** *(can run in parallel with Task 4)*
   - Define `Notifier` trait + `AlertEvent` and implement Telegram Bot API client (with injectable base URL for unit testing).
   - Unit tests verifying request payload and error handling against a local mock server.

6. **Task 6 — Monitoring Engine & Heartbeat Evaluator (`src/engine.rs`)**
   - Wire state machine (`unknown -> up/degraded -> down -> recovered`), alert deduplication, per-monitor Tokio tasks, heartbeat deadline loop, and `CancellationToken`/shutdown broadcast.
   - Unit tests for failure threshold, incident dedup, recovery alert, and heartbeat timeout.

7. **Task 7 — HTTP Server (`src/server.rs`)**
   - Implement `/healthz`, `GET|POST /ping/:id`, `GET /api/status`, `GET /api/status/:id`, and optional Bearer token middleware.
   - Integration tests using `tower::ServiceExt` / Axum `oneshot`.

8. **Task 8 — CLI & Wiring (`src/cli.rs`, `src/main.rs`)**
   - Wire `pulse run`, `pulse check`, `pulse status [--json]`, and `pulse test-alert`.
   - End-to-end verification: `cargo test`, `cargo clippy -- -D warnings`, `cargo build --release`.
