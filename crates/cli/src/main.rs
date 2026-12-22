#![forbid(unsafe_code)]
use anyhow::{Context, Result};
use clap::Parser;
use std::path::PathBuf;
use std::process::ExitCode;

async fn run() -> Result<()> {
    let cli = leader0_cli::Cli::parse();
    let env = |name: &str| std::env::var(name).with_context(|| format!("set {name}"));
    let (url, key) = (env("LEADER0_URL")?, env("LEADER0_KEY")?);
    let ca = std::env::var_os("LEADER0_CA").map(PathBuf::from);
    let (mut input, mut out) = (std::io::stdin(), std::io::stdout());
    cli.run(&url, &key, ca.as_deref(), &mut input, &mut out)
        .await
}

/// One line on standard error for whatever went wrong (a refusal starts with its status).
#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    match run().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("leader0: {e:#}");
            ExitCode::FAILURE
        }
    }
}
