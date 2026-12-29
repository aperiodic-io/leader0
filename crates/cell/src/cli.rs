//! The commands that only ask a cell's nodes, over the wire: what an operator of leader0 knew as
//! `leader0-node status`, `streams`, `owner`, `stored`, `read`, `demo`, `repair`, `scrub`,
//! `suspend`, `resume` and `copy`, which the binary `leader0-node` runs (`main_of`).
use anyhow::{Context, Result};
use clap::{Parser, Subcommand};
use leader0_wire::client::{MeshClient, Writer};
use leader0_wire::control::Level;
use leader0_wire::cursor::now_ms;
use leader0_wire::proto::{Control, ControlResp};
use leader0_wire::transport::Addr;
use std::path::PathBuf;

#[derive(Parser)]
#[command(name = "leader0-node", version, about = "Leader0 node and admin CLI")]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Query node status.
    Status {
        #[arg(long)]
        cluster: PathBuf,
        #[arg(long, default_value_t = 0)]
        node: usize,
    },
    /// The names of the streams with a prefix that hold something, one a line.
    Streams {
        #[arg(long)]
        cluster: PathBuf,
        #[arg(long, default_value = "")]
        prefix: String,
    },
    /// Who holds an owned stream's pen, as each node has it: the epoch it is fenced at (the
    /// newest owner's), the runs of its log it holds to (each owner's epoch and first sequence
    /// number),
    /// the events it holds, and the epoch the stream is deleted below. A line a node; a node
    /// that does not answer says why, and the command fails if none does.
    Owner {
        stream: String,
        #[arg(long)]
        cluster: PathBuf,
        /// One JSON object in place of the lines.
        #[arg(long)]
        json: bool,
    },
    /// What the streams with a prefix hold on each node, a line a node (the usage meter's
    /// sample; a node that does not answer is left out, and the command fails).
    Stored {
        #[arg(long)]
        cluster: PathBuf,
        #[arg(long, default_value = "")]
        prefix: String,
    },
    /// Append N demo events (descending event time, ascending sequence).
    Demo {
        #[arg(long)]
        cluster: PathBuf,
        #[arg(long, default_value_t = 10)]
        count: u64,
        /// Copies to wait for: by default the SDKs' producers', two, or fewer on a smaller cluster
        #[arg(long)]
        copies: Option<u8>,
        #[arg(long, default_value = "market")]
        stream: String,
        #[arg(long, default_value = "demo-writer")]
        writer: String,
        #[arg(long, default_value_t = 0)]
        node: usize,
    },
    /// Event-time ordered read of a stream from one node.
    Read {
        #[arg(long)]
        cluster: PathBuf,
        #[arg(long, default_value = "market")]
        stream: String,
        #[arg(long, default_value_t = 0)]
        node: usize,
        #[arg(long, default_value_t = 100)]
        limit: u32,
    },
    /// Suspend the writes to every stream of a prefix, and with `--reads` its reads too, until
    /// `resume`: clients are answered to ask again. Ends once every node has said that it goes
    /// by it and has answered what it took before; `--cluster` has to name every node.
    Suspend {
        #[arg(long)]
        cluster: PathBuf,
        #[arg(long, required = true)]
        prefix: Vec<String>,
        #[arg(long)]
        reads: bool,
        /// Go on from a run that died: a prefix that it had lifted, or never suspended, stays so,
        /// and the command says that and fails; none of that run's commands counts after this.
        #[arg(long)]
        take: bool,
        /// This run's number: a command of a lower one than a prefix has seen is refused, so
        /// one that arrives late changes nothing. The time in milliseconds, unless given.
        #[arg(long)]
        token: Option<u64>,
    },
    /// Lift the suspension of a prefix (`suspend`).
    Resume {
        #[arg(long)]
        cluster: PathBuf,
        #[arg(long, required = true)]
        prefix: Vec<String>,
        #[arg(long)]
        token: Option<u64>,
    },
    /// Copy every stream of a prefix, and the readers' positions in them, from one cell (or a
    /// cluster of releases up to 0.10) into a cell: the same batches, under the same sequences and
    /// with their accept times. Copied again it goes on from what the target has. Suspend the
    /// prefix's writes in the source (`suspend`) before the last copy, or what it takes meanwhile
    /// may stay behind.
    Copy {
        /// The source's client config, which names every node of it.
        #[arg(long)]
        from: PathBuf,
        /// The target's.
        #[arg(long)]
        cluster: PathBuf,
        #[arg(long, required = true)]
        prefix: Vec<String>,
        /// The token of the target's suspension of the prefix (`suspend`), if it is under one.
        #[arg(long)]
        token: Option<u64>,
    },
    /// Trigger an anti-entropy pass on one node.
    Repair {
        #[arg(long)]
        cluster: PathBuf,
        #[arg(long, default_value_t = 0)]
        node: usize,
    },
    /// Reread every batch one node holds from its disk, and restore each that does not read
    /// from a peer holding the bytes the node acknowledged.
    Scrub {
        #[arg(long)]
        cluster: PathBuf,
        #[arg(long, default_value_t = 0)]
        node: usize,
    },
}

/// Waits until every node has answered: one that is down is waited for before anything is
/// suspended.
async fn known(c: &MeshClient, prefix: &str, token: u64) -> Result<()> {
    let asked = Control::Suspension {
        prefix: prefix.into(),
        token,
    };
    for at in 0..c.node_count() {
        let mut told = false;
        while let Err(e) = c.control(at, &asked).await {
            let e = format!("{e:#}");
            if !std::mem::replace(&mut told, true) {
                eprintln!("waiting for node {at} of --cluster: {e}");
            }
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        }
    }
    Ok(())
}

/// Commits a suspension, or its end (None), through a node that answers. Sent again while there
/// is no leader (one may have just died): its token makes it the same command.
async fn suspend(
    c: &MeshClient,
    of: &[String],
    level: Option<Level>,
    token: u64,
    take: bool,
) -> Result<()> {
    let asked = Control::Suspend {
        prefixes: of.to_vec(),
        level,
        token,
        take,
    };
    println!("token {token}");
    let mut last = None;
    for _ in 0..30 {
        for node in 0..c.node_count() {
            match c.control(node, &asked).await {
                Ok(ControlResp::Suspended { refused: None }) => return Ok(()),
                Ok(ControlResp::Suspended { refused: Some(why) }) => {
                    anyhow::bail!("refused: {why}")
                }
                Ok(r) => anyhow::bail!("unexpected {r:?}"),
                Err(e) => last = Some(e),
            }
        }
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    }
    let last = last.unwrap_or_else(|| anyhow::anyhow!("no nodes"));
    Err(last.context(format!(
        "whether it took is not known: run it again with --token {token}"
    )))
}

/// Waits until every node says that the prefixes are quiet (the Suspend model, `every`). A node
/// that is down is waited for: it may still have what it took on its way.
async fn quiet(c: &MeshClient, of: &[String], token: u64) -> Result<()> {
    let mut said = std::collections::BTreeSet::new();
    let mut nodes = std::collections::BTreeSet::new();
    for at in 0..c.node_count() {
        for prefix in of {
            let asked = Control::Suspension {
                prefix: prefix.clone(),
                token,
            };
            let mut told = false;
            loop {
                match c.control(at, &asked).await {
                    Ok(ControlResp::Suspension {
                        node, quiet: true, ..
                    }) => {
                        said.insert(node);
                        break;
                    }
                    Ok(ControlResp::Suspension { now: Some(now), .. }) if now.token > token => {
                        anyhow::bail!("a later run has suspended or lifted {prefix:?}")
                    }
                    Ok(ControlResp::Suspension { now: Some(now), .. })
                        if now.token == token && now.level.is_none() =>
                    {
                        anyhow::bail!("{prefix:?} is not suspended: its clients may be back")
                    }
                    r if !std::mem::replace(&mut told, true) => {
                        eprintln!("waiting for node {at} of --cluster: {r:?}")
                    }
                    _ => {}
                }
                tokio::time::sleep(std::time::Duration::from_millis(200)).await;
            }
        }
        // (every node's list: one may not have the newest yet)
        if let ControlResp::Placement { nodes: list, .. } = c
            .control(
                at,
                &Control::Placement {
                    have: None,
                    last: None,
                },
            )
            .await?
        {
            nodes.extend(list.iter().map(|n| n.id));
        }
    }
    let missing: Vec<&u32> = nodes.difference(&said).collect();
    anyhow::ensure!(
        missing.is_empty(),
        "nodes {missing:?} are in the cluster and not in --cluster: it has to name every one"
    );
    println!("quiet on {} nodes", nodes.len());
    Ok(())
}

/// `cluster.json`: what clients need to reach the nodes.
#[derive(serde::Deserialize)]
struct ClusterFile {
    token: String,
    nodes: Vec<String>,
    /// CA certificates (PEM) the nodes' certificates are checked against, for `tls://` nodes.
    #[serde(default)]
    ca: Option<PathBuf>,
}

fn client_from(path: &std::path::Path) -> Result<std::sync::Arc<MeshClient>> {
    let text = std::fs::read(path).with_context(|| format!("read {}", path.display()))?;
    let c: ClusterFile = serde_json::from_slice(&text)?;
    if let Some(ca) = &c.ca {
        leader0_wire::transport::trust(ca)?;
    }
    let addrs = c
        .nodes
        .iter()
        .map(|s| s.parse())
        .collect::<Result<Vec<Addr>>>()?;
    MeshClient::new(addrs, c.token)
}

/// The clients of `paths`, each trusting the CA of every one (a copy's two may each have its own).
fn clients_from(paths: &[&std::path::Path]) -> Result<Vec<std::sync::Arc<MeshClient>>> {
    let (mut all, mut cas) = (vec![], vec![]);
    for path in paths {
        let mut c = client_from(path)?;
        let own = std::sync::Arc::get_mut(&mut c).expect("not shared");
        // (a copy's request carries many batches)
        own.rpc_timeout = std::time::Duration::from_secs(30);
        all.push(c);
        let text = std::fs::read(path).with_context(|| format!("read {}", path.display()))?;
        cas.extend(serde_json::from_slice::<ClusterFile>(&text)?.ca);
    }
    if !cas.is_empty() {
        let cas: Vec<&std::path::Path> = cas.iter().map(|c| c.as_ref()).collect();
        leader0_wire::transport::trust_all(&cas)?;
    }
    Ok(all)
}

async fn run(cmd: Cmd) -> Result<()> {
    match cmd {
        Cmd::Status { cluster, node } => {
            let c = client_from(&cluster)?;
            println!(
                "{}",
                serde_json::to_string_pretty(&c.control(node, &Control::Status).await?)?
            );
            Ok(())
        }
        Cmd::Suspend {
            cluster,
            prefix,
            reads,
            take,
            token,
        } => {
            let level = if reads { Level::Reads } else { Level::Writes };
            let token = token.unwrap_or_else(now_ms);
            let c = client_from(&cluster)?;
            known(&c, &prefix[0], token).await?;
            suspend(&c, &prefix, Some(level), token, take).await?;
            quiet(&c, &prefix, token).await
        }
        Cmd::Resume {
            cluster,
            prefix,
            token,
        } => {
            let token = token.unwrap_or_else(now_ms);
            let c = client_from(&cluster)?;
            suspend(&c, &prefix, None, token, false).await
        }
        Cmd::Copy {
            from,
            cluster,
            prefix,
            token,
        } => {
            let [from, to] = &clients_from(&[&from, &cluster])?[..] else {
                unreachable!("two paths, two clients")
            };
            for p in prefix {
                let c = crate::copier::copy(from, to, &p, token).await?;
                print!("{}", c.said(&p));
            }
            Ok(())
        }
        Cmd::Streams { cluster, prefix } => {
            for name in client_from(&cluster)?.streams(&prefix, 0).await? {
                println!("{name}");
            }
            Ok(())
        }
        Cmd::Owner {
            stream,
            cluster,
            json,
        } => {
            let c = client_from(&cluster)?;
            let mut nodes = vec![];
            for i in 0..c.node_count() {
                nodes.push(
                    owner_copy(&c, i, &stream)
                        .await
                        .map_err(|e| format!("{e:#}")),
                );
            }
            match json {
                true => println!("{}", owner_json(&stream, &nodes)),
                false => print!("{}", owner_text(&stream, &nodes)),
            }
            anyhow::ensure!(
                nodes.iter().any(Result::is_ok),
                "no node of {stream:?} answered"
            );
            Ok(())
        }
        Cmd::Stored { cluster, prefix } => {
            let said = client_from(&cluster)?.stored(&prefix).await;
            for (node, s) in said.iter().enumerate() {
                if let Some((streams, bytes)) = s {
                    println!("node {node}: {streams} streams, {bytes} bytes");
                }
            }
            anyhow::ensure!(said.iter().all(Option::is_some), "a node did not answer");
            Ok(())
        }
        Cmd::Repair { cluster, node } => {
            let c = client_from(&cluster)?;
            println!(
                "{}",
                serde_json::to_string_pretty(&c.control(node, &Control::Repair).await?)?
            );
            Ok(())
        }
        Cmd::Scrub { cluster, node } => {
            let c = client_from(&cluster)?;
            println!(
                "{}",
                serde_json::to_string_pretty(&c.control(node, &Control::Scrub).await?)?
            );
            Ok(())
        }
        Cmd::Read {
            cluster,
            stream,
            node,
            limit,
        } => {
            let c = client_from(&cluster)?;
            let r = c
                .control(
                    node,
                    &Control::Read {
                        stream,
                        from_time_us: 0,
                        limit,
                    },
                )
                .await?;
            println!("{}", serde_json::to_string_pretty(&r)?);
            Ok(())
        }
        Cmd::Demo {
            cluster,
            count,
            copies,
            stream,
            writer,
            node,
        } => {
            let c = client_from(&cluster)?;
            let copies = copies.unwrap_or(c.node_count().min(2) as u8);
            let epoch = leader0_storage::clock::since_epoch().as_secs();
            let mut w = Writer::new(c, &stream, &writer, epoch, node, copies);
            for i in 0..count {
                let payload = format!("event {i}");
                // Event time runs backwards to show that read order is event
                // time, not writer sequence.
                let r = w
                    .append(&[(demo_time(i, count), payload.as_bytes())])
                    .await?;
                println!(
                    "seq {} -> node {} copies {} nodes {:?}",
                    w.next_seq - 1,
                    r.node,
                    r.ack.copies,
                    r.ack.nodes
                );
            }
            Ok(())
        }
    }
}

/// Runs the command of these arguments, the first the program's name (the process's).
pub fn main_of(args: impl IntoIterator<Item = std::ffi::OsString>) -> Result<()> {
    let cli = Cli::parse_from(args);
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?
        .block_on(run(cli.cmd))
}

/// A node's copy of an owned stream (`Control::Owned`), and its delete floor (`Control::Floor`).
#[derive(Debug, PartialEq)]
struct OwnerCopy {
    fence: u64,
    /// (owner epoch, first sequence number) a run.
    runs: Vec<(u64, u64)>,
    held: u64,
    deleted_below: u64,
}

impl OwnerCopy {
    /// Deleted: the delete's floor is above every owner the node promised (`owned::Copy`,
    /// rule `delete_refuses`); an owner that took the name over since is at or above it.
    fn deleted(&self) -> bool {
        self.deleted_below > self.fence
    }
}

async fn owner_copy(c: &MeshClient, node: usize, stream: &str) -> Result<OwnerCopy> {
    let stream = stream.to_string();
    let owned = Control::Owned {
        stream: stream.clone(),
    };
    let ControlResp::Copy {
        fence, log, held, ..
    } = c.control(node, &owned).await?
    else {
        anyhow::bail!("not a copy of an owned stream");
    };
    let floor = Control::Floor { stream };
    let ControlResp::Deleted { epoch } = c.control(node, &floor).await? else {
        anyhow::bail!("no delete floor");
    };
    Ok(OwnerCopy {
        fence,
        runs: log,
        held,
        deleted_below: epoch,
    })
}

/// `owner --json`: `{"stream", "nodes": [{"node", "fence", "runs": [{"epoch", "first_seq"}],
/// "held", "deleted_below", "deleted"} | {"node", "error"}]}`.
fn owner_json(stream: &str, nodes: &[Result<OwnerCopy, String>]) -> serde_json::Value {
    let node = |(i, n): (usize, &Result<OwnerCopy, String>)| match n {
        Ok(c) => serde_json::json!({
            "node": i,
            "fence": c.fence,
            "runs": c.runs.iter().map(|&(epoch, first_seq)| {
                serde_json::json!({ "epoch": epoch, "first_seq": first_seq })
            }).collect::<Vec<_>>(),
            "held": c.held,
            "deleted_below": c.deleted_below,
            "deleted": c.deleted(),
        }),
        Err(e) => serde_json::json!({ "node": i, "error": e }),
    };
    serde_json::json!({ "stream": stream, "nodes": nodes.iter().enumerate().map(node).collect::<Vec<_>>() })
}

/// `owner`: the stream, then a line a node.
fn owner_text(stream: &str, nodes: &[Result<OwnerCopy, String>]) -> String {
    let mut out = format!("stream {stream}\n");
    for (i, n) in nodes.iter().enumerate() {
        let line = match n {
            Err(e) => format!("no answer: {e}"),
            Ok(c) => {
                let runs = match c.runs.is_empty() {
                    true => "none".to_string(),
                    false => (c.runs.iter())
                        .map(|(e, s)| format!("epoch {e} from seq {s}"))
                        .collect::<Vec<_>>()
                        .join(", "),
                };
                let copy = format!("fence {}, {} events, runs: {runs}", c.fence, c.held);
                match c.deleted() {
                    true => format!("deleted below epoch {} ({copy})", c.deleted_below),
                    false => copy,
                }
            }
        };
        out.push_str(&format!("node {i}: {line}\n"));
    }
    out
}

/// The event time of demo event `i` of `count`: running backwards, a second apart.
fn demo_time(i: u64, count: u64) -> u64 {
    (count - i) * 1000
}

#[cfg(test)]
mod props {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        /// Why: `demo --count 2000` panicked in a debug build (the time went below zero
        /// after event 1000).
        #[test]
        fn demo_times_run_backwards_for_any_count(count in 1u64..100_000) {
            let times: Vec<u64> = (0..count).map(|i| demo_time(i, count)).collect();
            prop_assert!(times.windows(2).all(|w| w[0] > w[1]));
        }
    }

    /// Why: an operator reads from `owner` who holds the pen, and a script reads its JSON.
    /// Each node's copy is shown as it is, a deleted copy says so (and one taken over at the
    /// floor since does not), and a node that did not answer says why.
    #[test]
    fn owner_shows_each_node_s_copy_and_says_which_are_deleted() {
        let copy = |fence, deleted_below| OwnerCopy {
            fence,
            runs: vec![(3, 0), (7, 4)],
            held: 6,
            deleted_below,
        };
        let nodes = [
            Ok(copy(7, 0)),
            Ok(copy(7, 8)),
            Ok(copy(8, 8)),
            Err("connection refused".to_string()),
            Ok(OwnerCopy {
                runs: vec![],
                ..copy(0, 0)
            }),
        ];
        assert_eq!(
            owner_text("s", &nodes),
            "stream s\n\
             node 0: fence 7, 6 events, runs: epoch 3 from seq 0, epoch 7 from seq 4\n\
             node 1: deleted below epoch 8 (fence 7, 6 events, runs: epoch 3 from seq 0, epoch 7 from seq 4)\n\
             node 2: fence 8, 6 events, runs: epoch 3 from seq 0, epoch 7 from seq 4\n\
             node 3: no answer: connection refused\n\
             node 4: fence 0, 6 events, runs: none\n"
        );
        let json = owner_json("s", &nodes);
        assert_eq!(json["stream"], "s");
        assert_eq!(
            json["nodes"][1],
            serde_json::json!({
                "node": 1, "fence": 7, "held": 6, "deleted_below": 8, "deleted": true,
                "runs": [{"epoch": 3, "first_seq": 0}, {"epoch": 7, "first_seq": 4}],
            })
        );
        assert_eq!(json["nodes"][2]["deleted"], false);
        assert_eq!(
            json["nodes"][3],
            serde_json::json!({ "node": 3, "error": "connection refused" })
        );
    }
}
