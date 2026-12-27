//! A gateway's process (`leader0-gateway-community`, and another gateway's
//! over its own `Admit`): its arguments, its doors with the tenancy it is given, and its stop.

use anyhow::{Context, Result};
use clap::{Parser, Subcommand};
use leader0_gateway::MakeAdmit;
use std::net::SocketAddr;
use std::path::PathBuf;

/// The service's gateway: tenants connect to it and not to the nodes.
#[derive(Parser)]
#[command(args_conflicts_with_subcommands = true)]
struct Cli {
    /// A JSON file: `leader0_gateway::Config`.
    #[arg(long)]
    config: Option<PathBuf>,
    #[command(subcommand)]
    cmd: Option<Cmd>,
}

#[derive(Subcommand)]
enum Cmd {
    /// A node and its HTTP door, with no config: the data under ./.leader0,
    /// and a token for the streams under dev/ (docs/QUICKSTART.md).
    Dev {
        /// Where the HTTP door listens: a loopback address unless --listen is given.
        #[arg(long, default_value = "127.0.0.1:8080")]
        http: SocketAddr,
        /// Serve on an address beyond this machine (whoever reaches it with the token reads
        /// and writes the streams).
        #[arg(long)]
        listen: bool,
        /// The node binary: by default, leader0-node-single-agents beside this one or on PATH.
        #[arg(long)]
        node_bin: Option<PathBuf>,
    },
}

/// Runs the gateway named `name` with the tenancy `make` makes, until it is told to stop;
/// `routes`: it runs the agent trace router (a gateway with its own admission), else a config with
/// a `router` section is refused (its spans would be copied and never delivered).
pub async fn main(name: &str, make: MakeAdmit, routes: bool) -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_writer(std::io::stderr)
        .init();
    match Cli::parse() {
        Cli {
            cmd:
                Some(Cmd::Dev {
                    http,
                    listen,
                    node_bin,
                }),
            ..
        } => {
            let dev = crate::dev::start(crate::dev::DIR.as_ref(), http, listen, node_bin).await?;
            let stop = stops()?;
            print!("{}", dev.banner());
            std::process::exit(dev.serve(stop).await?);
        }
        Cli {
            config: Some(config),
            ..
        } => {
            let cfg: leader0_gateway::Config =
                serde_json::from_slice(&std::fs::read(&config).context("read config")?)?;
            anyhow::ensure!(
                routes || cfg.router.is_none(),
                "router: the agent trace router runs in a gateway with its own admission: \
                 leave the section out of {name}'s config"
            );
            leader0_gateway::open_with(cfg, make, crate::PRODUCTS).await?;
        }
        _ => anyhow::bail!("give --config <file>, or run `{name} dev`"),
    }
    // (everything acknowledged is on disk already, and under write caching rests on the other
    // copies, as after a kill: the gateway just ends, and is not killed only after the
    // supervisor's grace period)
    stops()?.recv().await;
    Ok(())
}

/// The supervisor's stop, SIGTERM, or an interrupt (`dev` in a terminal, or a container's first
/// process, which sees no signal it does not handle): a message for each.
fn stops() -> Result<tokio::sync::mpsc::Receiver<()>> {
    use tokio::signal::unix::{SignalKind, signal};
    let mut term = signal(SignalKind::terminate()).context("a handler for SIGTERM")?;
    let mut int = signal(SignalKind::interrupt()).context("a handler for SIGINT")?;
    let (tx, rx) = tokio::sync::mpsc::channel(2);
    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = term.recv() => {}
                _ = int.recv() => {}
            }
            if tx.send(()).await.is_err() {
                return;
            }
        }
    });
    Ok(rx)
}
