//! The Community node and its admin CLI: one node, one copy, no cluster (the design notes,
//! "Edition boundary"). The clustered node is leader0-cluster's `leader0-node`, with the same
//! commands and more; their configs and `cluster.json` are the same files.

use crate::backup;
use crate::client::MeshClient;
use crate::node::{LocalNode, NodeConfig};
use crate::proto::Control;
use crate::transport::Addr;
use anyhow::{Context, Result};
use clap::{Parser, Subcommand};
use std::path::PathBuf;

#[derive(Parser)]
#[command(
    name = "leader0-node-single",
    version,
    about = "Leader0 single node and admin CLI"
)]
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
        /// This binary runs one node: more is `leader0-node`'s (Core), and refused.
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
    /// Back the stopped node up to one file: every stream's batches and the reader groups'
    /// positions (`restore` puts them back).
    Backup {
        #[arg(long)]
        config: PathBuf,
        #[arg(long)]
        to: PathBuf,
    },
    /// Restore the node from its backup file into an empty data directory. Killed in the
    /// middle, the node refuses to start until it is run again.
    Restore {
        #[arg(long)]
        config: PathBuf,
        #[arg(long, required_unless_present = "tenant")]
        from: Option<PathBuf>,
        /// One tenant's restore is the Enterprise edition's, and refused.
        #[arg(long, hide = true)]
        tenant: Option<String>,
    },
    /// A cluster's commands (`place`, `repair`: `leader0-node`'s) and the tenants' (`tenant`, `key`,
    /// `class`: the Enterprise edition's): refused by name.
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
        crate::transport::trust(ca)?;
    }
    let addrs = (c.nodes.iter().map(|s| s.parse())).collect::<Result<Vec<Addr>>>()?;
    MeshClient::new(addrs, c.token)
}

/// The binary's `main` (`leader0-node-single`; a build with an addon installs it first).
pub fn main() -> Result<()> {
    main_as::<crate::addon::NoAddon>()
}

/// `main` of a build whose node has addon `A` (the binary of a build with one).
pub fn main_as<A: crate::addon::Addon>() -> Result<()> {
    // (first: a page the allocator touches before it is huge for good)
    no_huge_pages();
    large_blocks_back_at_once();
    let cli = Cli::parse();
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .init();
    // (a panic on a core thread ends the process; a request's fails the request)
    crate::panics::abort_on_core_panic();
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
    // (before the runtime starts a thread: each takes SIGTERM's mask)
    let stop = matches!(cli.cmd, Cmd::Serve { .. }).then(crate::sigterm::watch);
    b.enable_all().build()?.block_on(run::<A>(cli.cmd, stop))
}

/// No transparent huge pages for this process, whatever the host's setting: on a host set to
/// `always` each 2 MiB the allocator touched is backed by a whole page, and the node's resident
/// memory grows by what it never used (`features/memory.feature`: 30-40 MiB at 20,000 streams).
/// Databases ask the same (Redis, MongoDB). A kernel without the call keeps its setting.
#[allow(unsafe_code)]
fn no_huge_pages() {
    // SAFETY: a prctl of this process's own flag, with no pointer argument.
    let r = unsafe { libc::prctl(libc::PR_SET_THP_DISABLE, 1, 0, 0, 0) };
    if r != 0 {
        tracing::warn!(
            "transparent huge pages left on: {}",
            std::io::Error::last_os_error()
        );
    }
}

/// glibc's malloc gives a block of 16 MiB or more its own mapping, unmapped when it is freed.
/// Left to itself it raises that threshold to the largest block freed (up to 32 MiB), after
/// which such blocks come from the threads' arenas and stay resident there: a client's
/// compressed batch decompresses into up to 32 MiB (`client_refuses`), freed at once, and
/// each worker thread then kept one (`features/memory.feature`: 155 MiB on 4 cores, 65 with
/// the threshold set). Setting it turns the raising off. (The Enterprise binary runs mimalloc.)
#[allow(unsafe_code)]
fn large_blocks_back_at_once() {
    // SAFETY: mallopt sets a parameter of this process's allocator: no pointer.
    if unsafe { libc::mallopt(libc::M_MMAP_THRESHOLD, 16 << 20) } != 1 {
        tracing::warn!("malloc's mmap threshold left to glibc");
    }
}

async fn run<A: crate::addon::Addon>(cmd: Cmd, stop: Option<crate::sigterm::Stop>) -> Result<()> {
    match cmd {
        Cmd::Serve { config, .. } => {
            let bytes = std::fs::read(&config).context("read config")?;
            let mut cfg = NodeConfig::parse(&bytes).context("read config")?;
            cfg.alone = true;
            // SIGTERM: at once until the node serves, then a drain (`sigterm`)
            let deadline = std::time::Duration::from_millis(cfg.drain_timeout_ms);
            let node = LocalNode::<A>::start_as(cfg).await?;
            let stop = stop
                .expect("watched")
                .serving(deadline, node.wal.fatal.clone());
            tokio::select! {
                _ = node.until_fault() => std::process::exit(70), // a storage fault: restart and recover
                _ = stop => {
                    if let Err(e) = node.drain().await {
                        tracing::error!("the drain's sync failed: {e:#}");
                        std::process::exit(70)
                    }
                    tracing::info!("drained: exiting");
                    std::process::exit(0)
                }
            }
        }
        Cmd::Init {
            nodes,
            dir,
            base_port,
            segment_mb,
            retention_mb,
        } => {
            crate::node::edition_command(nodes, false, false)?;
            leader0_wire::serve::private_dir(&dir)?;
            let token = crate::proto::hex_encode(&rand::random::<[u8; 16]>());
            let mut cfg = NodeConfig::single(
                0,
                "domain-0",
                std::path::absolute(dir.join("n0"))?,
                token.clone(),
            );
            // (the Community edition's copies, whatever this build's features)
            cfg.target_copies = crate::node::copies_of(1);
            cfg.listen_tcp = Some(format!("127.0.0.1:{base_port}").parse()?);
            cfg.segment_size = segment_mb << 20;
            cfg.retention_bytes = retention_mb.map(|m| m << 20);
            leader0_wire::serve::private_file(
                &dir.join("node-0.json"),
                &serde_json::to_vec_pretty(&cfg.as_written())?,
            )?;
            let cluster = ClusterFile {
                token,
                nodes: vec![format!("tcp://127.0.0.1:{base_port}")],
                ca: None,
            };
            leader0_wire::serve::private_file(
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
        Cmd::Backup { config, to } => {
            let cfg = NodeConfig::parse(&std::fs::read(&config)?).context("read config")?;
            crate::node::edition(&cfg, false)?;
            backup::holds_a_log(&cfg.data_dir)?;
            let node = LocalNode::<A>::open_with_as(cfg, Default::default(), false).await?;
            let d = backup::backup(&node, &to).await?;
            println!(
                "backed up node {} to {}: {} logs, {} batches in {} chunks, {} bytes",
                node.cfg.id,
                to.display(),
                d.logs,
                d.batches,
                d.chunks,
                d.bytes
            );
            if let Some(note) = backup::note(&node.cfg) {
                println!("{note}");
            }
            Ok(())
        }
        Cmd::Restore {
            config,
            from,
            tenant,
        } => {
            crate::node::edition_command(1, tenant.is_some(), false)?;
            let from = from.context("--from: the backup file")?;
            let cfg = NodeConfig::parse(&std::fs::read(&config)?).context("read config")?;
            crate::node::edition(&cfg, false)?;
            // (every chunk read before the node is written: a damaged file leaves it as it was)
            let file = backup::verify(&from)?;
            let node = LocalNode::<A>::open_restoring_as(cfg).await?;
            let d = backup::restore(&node, file, |i, n| {
                println!("restored chunk {i} of {n}");
                Ok(())
            })
            .await?;
            println!(
                "restored node {} from {}: {} logs, {} batches, {} bytes; {} batches below what the \
                 node trimmed or deleted of their log, not taken",
                node.cfg.id,
                from.display(),
                d.logs,
                d.batches,
                d.bytes,
                d.dropped
            );
            Ok(())
        }
        Cmd::Enterprise(args) => {
            let name = args.first().map_or("", String::as_str);
            // (a cluster's command is `leader0-node`'s, Core; a tenant's is the Enterprise edition's)
            let said = match name {
                "place" | "repair" | "placement" => crate::node::one_node(format!("`{name}`")),
                _ => crate::node::needs_enterprise(format!("`{name}`")),
            };
            anyhow::bail!("refused: {said}")
        }
        Cmd::Scrub { cluster } => {
            let r = client_from(&cluster)?.control(0, &Control::Scrub).await?;
            println!("{}", serde_json::to_string_pretty(&r)?);
            Ok(())
        }
    }
}

#[cfg(test)]
mod props_version {
    use super::*;

    /// Why: the release's check of its images and archives (release.yml), and an operator, ask
    /// the binary which release it is; it answered `--version` with an unknown argument.
    #[test]
    fn the_binary_says_its_release() {
        let argv = ["leader0-node-single", "--version"];
        let e = Cli::try_parse_from(argv).err().unwrap();
        assert_eq!(e.kind(), clap::error::ErrorKind::DisplayVersion);
        let release = env!("CARGO_PKG_VERSION");
        assert_eq!(e.to_string(), format!("leader0-node-single {release}\n"));
    }
}
