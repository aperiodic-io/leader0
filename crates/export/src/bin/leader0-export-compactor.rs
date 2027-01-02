#![forbid(unsafe_code)]
//! The export's compactor, beside the nodes (`leader0_export::export::compactor`).

use anyhow::Context;
use clap::Parser;
use leader0_export::export::{ExportConfig, compactor::Compactors};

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
    // (the nodes write the table too, and what a directory keeps for several writers after a
    // failed write is its filesystem's)
    let scheme = cfg.url.split(':').next().unwrap_or_default();
    anyhow::ensure!(
        !scheme.eq_ignore_ascii_case("file"),
        "{}: a file:// directory has one writer, so no compactor beside the nodes: \
         use a table in an object store",
        cfg.url
    );
    let mut c = Compactors::open(&cfg)?;
    loop {
        let r = c.pass(leader0_wire::cursor::now_ms()).await;
        match r {
            _ if args.once => return r,
            Ok(()) => {}
            Err(e) => tracing::warn!("a pass failed, the next tries again: {e:#}"),
        }
        tokio::time::sleep(c.interval()).await;
    }
}
