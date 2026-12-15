//! `leader0-kafka <config.json>`: the experimental Kafka listener (docs/KAFKA-COMPATIBILITY.md),
//! Core's admission (`admit::Operator`: the config's one token for its one prefix). It runs
//! beside the nodes, a client of theirs, and is off unless an operator starts it.
use anyhow::{Context, Result};
use clap::Parser;
use leader0_kafka::{Config, Door, admit::Operator};
use std::path::PathBuf;

#[derive(Parser)]
#[command(
    version,
    about = "An experimental Kafka wire-protocol listener over Leader0's owned streams"
)]
struct Args {
    /// The listener's config file (JSON: `leader0_kafka::Config`).
    config: PathBuf,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_writer(std::io::stderr)
        .init();
    let args = Args::parse();
    let raw = std::fs::read(&args.config).with_context(|| format!("{:?}", args.config))?;
    let cfg: Config = serde_json::from_slice(&raw).with_context(|| format!("{:?}", args.config))?;
    cfg.check()?;
    let admit = Operator {
        token: cfg.token.clone(),
        prefix: cfg.prefix.clone(),
    };
    let bound = Door::open(cfg, admit)?.spawn().await?;
    println!("kafka {}", bound.kafka);
    if let Some(m) = bound.metrics {
        println!("metrics {m}");
    }
    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    tokio::select! {
        _ = tokio::signal::ctrl_c() => {}
        _ = term.recv() => {}
    }
    Ok(())
}
