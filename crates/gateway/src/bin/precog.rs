#![forbid(unsafe_code)]
use anyhow::{Context, Result};
use clap::Parser;
use std::path::PathBuf;
use std::process::ExitCode;

async fn run() -> Result<()> {
    let cli = precog_gateway::cli::Cli::parse();
    let env = |name: &str| std::env::var(name).with_context(|| format!("set {name}"));
    let (url, key) = (env("PRECOG_URL")?, env("PRECOG_KEY")?);
    let ca = std::env::var_os("PRECOG_CA").map(PathBuf::from);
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
            eprintln!("precog: {e:#}");
            ExitCode::FAILURE
        }
    }
}
