# pulse

Single-binary, GitOps-configured uptime and cron/agent heartbeat monitor written in Rust.

- **Zero Docker / ~10 MB RAM:** Embedded SQLite (`WAL` mode + 30-day automatic pruning) and `rustls` (no system OpenSSL/SQLite needed).
- **3 Monitor Types:** HTTP/HTTPS checks, TCP port checks, and dead-man's-switch Heartbeats for cron jobs & VPS AI agents.
- **No Alert Spam:** Alerts via Telegram only on `DOWN` and `RECOVERED` state transitions.
- **Agent & Grafana Ready:** `GET /api/status` (JSON), `pulse status --json`, and Prometheus `GET /metrics`.

---

## 1. Create Your Telegram Bot (2 Minutes)

1. Open Telegram, message **`@BotFather`**, send `/newbot`, and copy your **`TELEGRAM_BOT_TOKEN`**.
2. Send any message (e.g. `hi`) to your newly created bot so Telegram creates a chat.
3. Fetch your **`TELEGRAM_CHAT_ID`**:
   ```bash
   curl -s "https://api.telegram.org/bot<YOUR_BOT_TOKEN>/getUpdates"
   ```
   Look for `"chat":{"id": 123456789}` in the response.

---

## 2. Quick Start (Local Test)

```bash
cp pulse.example.toml pulse.toml
# Edit pulse.toml with your URLs, TCP ports, and heartbeats

export TELEGRAM_BOT_TOKEN="123456:ABC..."
export TELEGRAM_CHAT_ID="123456789"

# 1. Validate config & env vars
cargo run -- check --config pulse.toml

# 2. Send a test Telegram alert
cargo run -- test-alert --config pulse.toml

# 3. Start daemon
cargo run -- run --config pulse.toml
```

In a second terminal:
```bash
# Human-readable status or raw JSON (for AI agents)
cargo run -- status
cargo run -- status --json

# Trigger a heartbeat check-in
curl -fsS -X POST http://127.0.0.1:8080/ping/nightly-agent
```

---

## 3. Run in the Background on a Linux VPS (`systemd`)

```bash
# Build release binary on the VPS
cargo build --release

# Install binary, system user, config, and data directory
sudo install -m 0755 target/release/pulse /usr/local/bin/pulse
sudo useradd --system --no-create-home --shell /usr/sbin/nologin pulse || true
sudo mkdir -p /etc/pulse /var/lib/pulse
sudo cp pulse.example.toml /etc/pulse/pulse.toml
sudo cp deploy/pulse.env.example /etc/pulse/pulse.env
sudo cp deploy/pulse.service /etc/systemd/system/pulse.service

# Point db_path in /etc/pulse/pulse.toml to /var/lib/pulse/pulse.db
sudo nano /etc/pulse/pulse.toml
sudo nano /etc/pulse/pulse.env

# Lock down permissions and start
sudo chown -R pulse:pulse /var/lib/pulse
sudo chmod 600 /etc/pulse/pulse.env
sudo systemctl daemon-reload
sudo systemctl enable --now pulse

# Check logs & status
sudo systemctl status pulse
journalctl -u pulse -f
```

---

## 4. Cron Job & VPS AI Agent Heartbeats

Add a ping at the end of any cron job or agent script—if it stops running or crashes before the end, `pulse` alerts you on Telegram:

```bash
# Without auth token
0 2 * * * /usr/local/bin/run-nightly-agent.sh && curl -fsS -m 10 -X POST http://127.0.0.1:8080/ping/nightly-agent

# With PULSE_TOKEN enabled
0 2 * * * /usr/local/bin/run-nightly-agent.sh && curl -fsS -m 10 -H "Authorization: Bearer $PULSE_TOKEN" -X POST http://127.0.0.1:8080/ping/nightly-agent
```

---

## 5. Connect to Prometheus & Grafana (Optional)

`pulse` exposes Prometheus metrics at `GET /metrics`:
- `pulse_monitors_total`
- `pulse_monitors_down`
- `pulse_monitor_up{id, name, kind}` (`1` = up, `0` = not up)
- `pulse_monitor_latency_ms{id, name, kind}`
- `pulse_monitor_uptime_24h_pct{id, name, kind}`

Add this scrape job to `prometheus.yml` and point Grafana at your Prometheus data source:

```yaml
scrape_configs:
  - job_name: "pulse"
    scrape_interval: 30s
    static_configs:
      - targets: ["127.0.0.1:8080"]
    # Uncomment if server.auth_token is set in pulse.toml:
    # authorization:
    #   credentials: "your-pulse-token"
```

## License

Licensed under the [MIT License](LICENSE).

