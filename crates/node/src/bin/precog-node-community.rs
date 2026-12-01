//! The Community node and its admin CLI: one node, one copy, no cluster (docs/OPEN-CORE-PLAN.md,
//! "Edition boundary"). The Enterprise node is precog-cluster's `precog-node`, with the same
//! commands and more; their configs and `cluster.json` are the same files.

use anyhow::{Context, Result};
use clap::{Parser, Subcommand};
use precog_node::client::MeshClient;
use precog_node::node::{LocalNode, NodeConfig};
use precog_node::proto::Control;
use precog_node::transport::Addr;
use std::path::PathBuf;

#[derive(Parser)]
#[command(about = "Precog Community node and admin CLI")]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Run the node.
    Serve {
        #[arg(long)]
        config: PathBuf,
        /// Tokio worker threads (default: one thread, the current-thread runtime).
        #[arg(long)]
        threads: Option<usize>,
    },
    /// Write the config of a node and its `cluster.json`.
    Init {
        /// A Community node runs alone: more is the Enterprise edition's, and refused.
        #[arg(long, default_value_t = 1)]
        nodes: u32,
        #[arg(long)]
        dir: PathBuf,
        #[arg(long, default_value_t = 7000)]
        base_port: u16,
        /// Segment file size in MiB.
        #[arg(long, default_value_t = 1024)]
        segment_mb: u64,
        /// Keep at most this many MiB of log (unbounded if unset).
        #[arg(long)]
        retention_mb: Option<u64>,
    },
    /// Query the node's status.
    Status {
        #[arg(long)]
        cluster: PathBuf,
    },
    /// The names of the streams with a prefix that hold something, one a line.
    Streams {
        #[arg(long)]
        cluster: PathBuf,
        #[arg(long, default_value = "")]
        prefix: String,
    },
    /// What the streams with a prefix hold on the node.
    Stored {
        #[arg(long)]
        cluster: PathBuf,
        #[arg(long, default_value = "")]
        prefix: String,
    },
    /// Read a stream's events from the node.
    Read {
        #[arg(long)]
        cluster: PathBuf,
        #[arg(long, default_value = "market")]
        stream: String,
        #[arg(long, default_value_t = 100)]
        limit: u32,
    },
    /// Reread every batch the node holds from its disk (a node alone restores none).
    Scrub {
        #[arg(long)]
        cluster: PathBuf,
    },
    /// The Enterprise edition's commands (`tenant`, `key`, `class`, `place`, `repair`, ...):
    /// refused by name.
    #[command(external_subcommand)]
    Enterprise(Vec<String>),
}

/// `cluster.json`: what a client needs to reach the node (the Enterprise CLI's file).
#[derive(serde::Serialize, serde::Deserialize)]
struct ClusterFile {
    token: String,
    nodes: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    ca: Option<PathBuf>,
}

fn read_json<T: serde::de::DeserializeOwned>(path: &std::path::Path) -> Result<T> {
    Ok(serde_json::from_slice(&std::fs::read(path)?)?)
}

fn client_from(path: &std::path::Path) -> Result<std::sync::Arc<MeshClient>> {
    let c: ClusterFile = read_json(path)?;
    if let Some(ca) = &c.ca {
        precog_node::transport::trust(ca)?;
    }
    let addrs = (c.nodes.iter().map(|s| s.parse())).collect::<Result<Vec<Addr>>>()?;
    MeshClient::new(addrs, c.token)
}

fn main() -> Result<()> {
    let cli = Cli::parse();
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .init();
    let mut b = match &cli.cmd {
        Cmd::Serve {
            threads: Some(t), ..
        } => {
            let mut b = tokio::runtime::Builder::new_multi_thread();
            b.worker_threads(*t);
            b
        }
        Cmd::Serve { .. } => tokio::runtime::Builder::new_current_thread(),
        _ => tokio::runtime::Builder::new_current_thread(),
    };
    b.enable_all().build()?.block_on(run(cli.cmd))
}

/// The supervisor's stop, SIGTERM: everything acknowledged is on disk, so the process ends at
/// once, in the handler (as the Enterprise node's).
#[allow(unsafe_code)]
fn exit_on_sigterm() {
    extern "C" fn exit(_: libc::c_int) {
        // SAFETY: `_exit` is async-signal-safe.
        unsafe { libc::_exit(0) }
    }
    // SAFETY: the handler calls `_exit` and nothing else.
    unsafe { libc::signal(libc::SIGTERM, exit as *const () as libc::sighandler_t) };
}

async fn run(cmd: Cmd) -> Result<()> {
    match cmd {
        Cmd::Serve { config, .. } => {
            let bytes = std::fs::read(&config).context("read config")?;
            let cfg = NodeConfig::parse(&bytes, false).context("read config")?;
            exit_on_sigterm();
            LocalNode::start(cfg).await?.until_fault().await;
            std::process::exit(70) // a storage fault: restart and recover
        }
        Cmd::Init {
            nodes,
            dir,
            base_port,
            segment_mb,
            retention_mb,
        } => {
            precog_node::node::edition_command(nodes, false, false)?;
            precog_node::node::private_dir(&dir)?;
            let token = precog_node::proto::hex_encode(&rand::random::<[u8; 16]>());
            let mut cfg = NodeConfig::single(
                0,
                "domain-0",
                std::path::absolute(dir.join("n0"))?,
                token.clone(),
            );
            // (the Community edition's copies, whatever this build's features)
            cfg.target_copies = precog_node::node::copies_of(false);
            cfg.listen_tcp = Some(format!("127.0.0.1:{base_port}").parse()?);
            cfg.segment_size = segment_mb << 20;
            cfg.retention_bytes = retention_mb.map(|m| m << 20);
            precog_node::node::private_file(
                &dir.join("node-0.json"),
                &serde_json::to_vec_pretty(&cfg)?,
            )?;
            let cluster = ClusterFile {
                token,
                nodes: vec![format!("tcp://127.0.0.1:{base_port}")],
                ca: None,
            };
            precog_node::node::private_file(
                &dir.join("cluster.json"),
                &serde_json::to_vec_pretty(&cluster)?,
            )?;
            println!("wrote node-0.json and cluster.json to {}", dir.display());
            Ok(())
        }
        Cmd::Status { cluster } => {
            let r = client_from(&cluster)?.control(0, &Control::Status).await?;
            println!("{}", serde_json::to_string_pretty(&r)?);
            Ok(())
        }
        Cmd::Streams { cluster, prefix } => {
            for name in client_from(&cluster)?.streams(&prefix, 0).await? {
                println!("{name}");
            }
            Ok(())
        }
        Cmd::Stored { cluster, prefix } => {
            let said = client_from(&cluster)?.stored(&prefix).await;
            for (node, s) in said.iter().enumerate() {
                if let Some((streams, bytes)) = s {
                    println!("node {node}: {streams} streams, {bytes} bytes");
                }
            }
            anyhow::ensure!(said.iter().all(Option::is_some), "the node did not answer");
            Ok(())
        }
        Cmd::Read {
            cluster,
            stream,
            limit,
        } => {
            let q = Control::Read {
                stream,
                from_time_us: 0,
                limit,
            };
            let r = client_from(&cluster)?.control(0, &q).await?;
            println!("{}", serde_json::to_string_pretty(&r)?);
            Ok(())
        }
        Cmd::Enterprise(args) => {
            let name = args.first().map_or("", String::as_str);
            // (a restore of the whole node is the Community's, from the archive that is still
            // the cluster crate's: docs/OPEN-CORE-PLAN.md, step D)
            if name == "restore" && !args.iter().any(|a| a == "--tenant") {
                anyhow::bail!("`restore` is not in this build yet: it comes with the archive");
            }
            anyhow::bail!(
                "refused: `{name}` needs the Enterprise edition: a Community node runs alone with \
                 one copy"
            )
        }
        Cmd::Scrub { cluster } => {
            let r = client_from(&cluster)?.control(0, &Control::Scrub).await?;
            println!("{}", serde_json::to_string_pretty(&r)?);
            Ok(())
        }
    }
}
