#![forbid(unsafe_code)]
use anyhow::{Context, Result};
use clap::Parser;
use std::path::PathBuf;

/// The service's gateway: tenants connect to it and not to the nodes.
#[derive(Parser)]
struct Cli {
    /// A JSON file: `precog_gateway::Config`.
    #[arg(long)]
    config: PathBuf,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_writer(std::io::stderr)
        .init();
    let cli = Cli::parse();
    let cfg = serde_json::from_slice(&std::fs::read(&cli.config).context("read config")?)?;
    precog_gateway::open(cfg).await?;
    stopped().await;
    Ok(())
}

/// The supervisor's stop, SIGTERM. Everything acknowledged is on disk already (and under write
/// caching rests on the other copies, as after a kill), so the process just ends: as the first
/// process of a container it would otherwise not see the signal at all, and be killed only
/// after the supervisor's grace period.
async fn stopped() {
    use tokio::signal::unix::{SignalKind, signal};
    let mut term = signal(SignalKind::terminate()).expect("a handler for SIGTERM");
    term.recv().await;
}
