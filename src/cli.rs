use clap::{Parser, Subcommand};
use std::path::PathBuf;

#[derive(Debug, Parser)]
#[command(
    name = "pulse",
    version,
    about = "Single-binary GitOps uptime and cron/agent heartbeat monitor"
)]
pub struct Cli {
    #[command(subcommand)]
    pub command: Commands,
}

#[derive(Debug, Subcommand)]
pub enum Commands {
    /// Start the monitoring daemon and HTTP server
    Run {
        #[arg(short, long, default_value = "pulse.toml")]
        config: PathBuf,
    },
    /// Validate pulse.toml syntax, monitor IDs, and environment variables
    Check {
        #[arg(short, long, default_value = "pulse.toml")]
        config: PathBuf,
    },
    /// Query status from a running pulse daemon
    Status {
        #[arg(long, default_value = "http://127.0.0.1:8080")]
        url: String,
        #[arg(long)]
        token: Option<String>,
        /// Output raw JSON (ideal for AI agents and scripts)
        #[arg(long)]
        json: bool,
    },
    /// Send a test alert to verify Telegram credentials
    TestAlert {
        #[arg(short, long, default_value = "pulse.toml")]
        config: PathBuf,
    },
}
