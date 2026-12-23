#![forbid(unsafe_code)]
//! The export's compactor, beside the nodes (`leader0_node::export::compactor`).

use anyhow::Context;
use clap::Parser;
use leader0_node::export::{ExportConfig, compactor::Compactor};

/// Merges the small files of a Delta table that Leader0 nodes export.
#[derive(Parser)]
#[command(version)]
struct Args {
    /// A node's config (its `export` section is read), or that section alone, as JSON.
    #[arg(long)]
    config: std::path::PathBuf,
    /// A partition's files under `target_file_bytes` are merged once it holds this many (the
    /// nodes' own `export.compact_files` is 0, and is not read).
    #[arg(long, default_value_t = 10)]
    compact_files: usize,
    /// One pass, then exit: 1 if it failed.
    #[arg(long)]
    once: bool,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env();
    tracing_subscriber::fmt()
        .with_env_filter(filter.unwrap_or_else(|_| "info".into()))
        .init();
    let args = Args::parse();
    let text = std::fs::read(&args.config)
        .with_context(|| format!("reading {}", args.config.display()))?;
    let mut cfg: serde_json::Value = serde_json::from_slice(&text).context("the config")?;
    if let Some(export) = cfg.get_mut("export") {
        cfg = export.take();
    }
    let mut cfg: ExportConfig = serde_json::from_value(cfg).context("the export section")?;
    cfg.compact_files = args.compact_files;
    let mut c = Compactor::open(&cfg)?;
    loop {
        let was = c.merged();
        let r = c.pass(leader0_node::store::now_ms()).await;
        if c.merged() > was {
            tracing::info!("{} merges committed", c.merged() - was);
        }
        match r {
            _ if args.once => return r,
            Ok(()) => {}
            Err(e) => tracing::warn!("a pass failed, the next tries again: {e:#}"),
        }
        tokio::time::sleep(c.interval()).await;
    }
}
